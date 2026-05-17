"""RocketMQ 消费者 — SimpleConsumer 实现真正的优先消费 + ACK/NACK 重投递。"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Coroutine

from loguru import logger

from shared.config import get_config
from shared.messages.task_message import TaskMessage
from worker.core.metrics import MQ_CONSUMER_DURATION, MQ_LAG_SECONDS, SERVICE

_INVISIBLE_DURATION = 120


class TaskConsumer:
    """RocketMQ 5.x SimpleConsumer，优先拉取 scan Topic，无消息时再拉取 download Topic。

    ACK 策略：
    - 处理成功 → ACK（从 MQ 移除）
    - 处理失败 → 不 ACK → invisible_duration 到期后 MQ 自动重投递给其他 Worker
    """

    def __init__(
        self,
        on_message: Callable[[TaskMessage], Coroutine[Any, Any, bool]],
    ) -> None:
        self._on_message = on_message
        self._rocketmq_config = get_config().rocketmq
        self._worker_config = get_config().worker
        self._semaphore = asyncio.Semaphore(self._worker_config.max_concurrency)
        self._running = True
        self._consumers: list = []
        self._consecutive_failures = 0
        self._max_consecutive_failures = 5
        self._session_manager = None
        self._paused = False

    def set_session_manager(self, session_manager) -> None:
        """注入 SessionManager 供自保护切换账号使用。"""
        self._session_manager = session_manager

    def shutdown(self) -> None:
        """停止消费新消息。"""
        self._running = False
        for consumer in self._consumers:
            try:
                consumer.shutdown()
            except Exception:
                pass

    async def start(self) -> None:
        """启动 SimpleConsumer 优先消费循环（或 Mock 模式）。"""
        try:
            from rocketmq import (
                ClientConfiguration,
                Credentials,
                FilterExpression,
                SimpleConsumer,
            )

            if self._rocketmq_config.access_key and self._rocketmq_config.secret_key:
                credentials = Credentials(
                    self._rocketmq_config.access_key,
                    self._rocketmq_config.secret_key,
                )
            else:
                credentials = Credentials()

            if self._rocketmq_config.namespace:
                client_config = ClientConfiguration(
                    self._rocketmq_config.endpoints, credentials,
                    self._rocketmq_config.namespace,
                )
            else:
                client_config = ClientConfiguration(
                    self._rocketmq_config.endpoints, credentials,
                )

            scan_consumer = SimpleConsumer(
                client_config,
                self._rocketmq_config.consumer_group,
                {self._rocketmq_config.scan_topic: FilterExpression()},
            )
            scan_consumer.startup()
            self._consumers.append(scan_consumer)

            download_consumer = SimpleConsumer(
                client_config,
                self._rocketmq_config.consumer_group,
                {self._rocketmq_config.download_topic: FilterExpression()},
            )
            download_consumer.startup()
            self._consumers.append(download_consumer)

            logger.info(
                "RocketMQ SimpleConsumer 启动成功（优先消费模式）",
                scan_topic=self._rocketmq_config.scan_topic,
                download_topic=self._rocketmq_config.download_topic,
            )

            while self._running:
                if self._paused:
                    await asyncio.sleep(1)
                    continue

                processed = await self._poll_topic(
                    scan_consumer, self._rocketmq_config.scan_topic,
                )
                if processed:
                    continue

                processed = await self._poll_topic(
                    download_consumer, self._rocketmq_config.download_topic,
                )
                if not processed:
                    await asyncio.sleep(0.1)

        except ImportError:
            logger.warning("rocketmq-python-client 未安装，使用 Mock 消费模式")
            await self._mock_consume_loop()
        except Exception as e:
            logger.error("RocketMQ 消费者启动失败，使用 Mock", error=str(e))
            await self._mock_consume_loop()

    async def _poll_topic(self, consumer, topic: str) -> bool:
        """从指定 Topic 拉取并处理消息。

        Returns:
            True 表示处理了至少一条消息。
        """
        try:
            messages = await asyncio.to_thread(consumer.receive, 1, _INVISIBLE_DURATION)
        except Exception as e:
            logger.warning("MQ receive 失败", topic=topic, error=str(e))
            return False

        if messages is None or len(messages) == 0:
            return False

        for msg in messages:
            async with self._semaphore:
                success = await self._process_message(msg, topic)
                if success:
                    try:
                        await asyncio.to_thread(consumer.ack, msg)
                    except Exception as e:
                        logger.error("消息 ACK 失败", topic=topic, error=str(e))
                else:
                    logger.warning(
                        "消息处理失败，不 ACK，等待 MQ 重投递",
                        topic=topic, invisible_duration=_INVISIBLE_DURATION,
                    )
        return True

    async def _process_message(self, msg, topic: str) -> bool:
        """处理单条消息（含连续失败检测）。"""
        try:
            body = msg.body.decode("utf-8") if isinstance(msg.body, bytes) else str(msg.body)
            task_msg = TaskMessage.from_json(body)

            process_start = time.monotonic()
            from datetime import datetime
            created = datetime.fromisoformat(task_msg.created_at)
            if created.tzinfo:
                lag = time.time() - created.timestamp()
                MQ_LAG_SECONDS.labels(service=SERVICE).set(max(0, lag))

            logger.bind(
                task_id=task_msg.task_id,
                task_type=task_msg.task_type,
            ).info("开始处理任务")

            success = await self._on_message(task_msg)
            process_duration = time.monotonic() - process_start
            status = "success" if success else "failed"
            MQ_CONSUMER_DURATION.labels(
                service=SERVICE, topic=topic,
                task_type=task_msg.task_type, status=status,
            ).observe(process_duration)

            if success:
                self._consecutive_failures = 0
            else:
                self._consecutive_failures += 1
                self._check_self_protection()

            return success
        except Exception as e:
            logger.error("消息反序列化或处理异常", topic=topic, error=str(e))
            self._consecutive_failures += 1
            self._check_self_protection()
            return False

    def _check_self_protection(self) -> None:
        """Worker 自保护：连续失败达到阈值时暂停消费并尝试切换账号。"""
        if self._consecutive_failures >= self._max_consecutive_failures:
            logger.critical(
                "连续失败达到阈值，触发自保护：暂停 30 秒 + 尝试切换账号",
                consecutive_failures=self._consecutive_failures,
            )
            self._consecutive_failures = 0
            asyncio.create_task(self._self_protection_pause())

    async def _self_protection_pause(self) -> None:
        """自保护暂停：停止消费 30 秒，尝试切换账号后恢复。"""
        self._paused = True
        logger.warning("Worker 进入自保护暂停，30 秒后恢复")

        if self._session_manager:
            try:
                new_account = await self._session_manager.handle_401()
                if new_account:
                    logger.info("自保护期间账号切换成功", new_account_id=new_account["id"])
                else:
                    logger.warning("自保护期间无可用账号")
            except Exception as e:
                logger.error("自保护切换账号异常", error=str(e))

        await asyncio.sleep(30)
        self._paused = False
        logger.info("Worker 自保护暂停结束，恢复消费")

    async def _mock_consume_loop(self) -> None:
        """Mock 模式消费循环。"""
        logger.info("Mock 消费模式启动，等待任务…")
        while self._running:
            await asyncio.sleep(5)
