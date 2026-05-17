"""Scheduler MQ Producer — 使用 rocketmq-python-client 5.x gRPC 发布任务消息。"""

from __future__ import annotations

import asyncio
from typing import Dict

from loguru import logger

from shared.config import get_config
from shared.messages.task_message import TaskMessage


class SchedulerMQProducer:
    """RocketMQ 5.x Producer，将 TaskMessage 发送到对应 Topic。"""

    def __init__(self) -> None:
        self._config = get_config().rocketmq
        self._producers: Dict[str, object] = {}
        self._available = False

    async def start(self) -> None:
        """初始化 Producer 连接。"""
        try:
            from rocketmq import ClientConfiguration, Credentials, Producer

            if self._config.access_key and self._config.secret_key:
                credentials = Credentials(self._config.access_key, self._config.secret_key)
            else:
                credentials = Credentials()

            if self._config.namespace:
                self._client_config = ClientConfiguration(
                    self._config.endpoints, credentials, self._config.namespace,
                )
            else:
                self._client_config = ClientConfiguration(
                    self._config.endpoints, credentials,
                )

            for topic in (self._config.scan_topic, self._config.download_topic):
                producer = Producer(self._client_config, (topic,))
                producer.startup()
                self._producers[topic] = producer

            self._available = True
            logger.info("Scheduler MQ Producer 启动成功", endpoints=self._config.endpoints)
        except ImportError:
            logger.warning("rocketmq-python-client 未安装，使用 Mock Producer")
        except Exception as e:
            logger.warning("RocketMQ Producer 启动失败，使用 Mock", error=str(e))

    async def publish(self, message: TaskMessage) -> str | None:
        """发布任务消息到对应 Topic。

        Returns:
            MQ 消息 ID，发布失败返回 None。
        """
        topic = (
            self._config.scan_topic
            if message.task_type == "scan"
            else self._config.download_topic
        )

        if not self._available:
            logger.debug(
                "Mock 发布消息", topic=topic,
                task_id=message.task_id, task_type=message.task_type,
            )
            return f"mock-msg-{message.task_id}"

        try:
            from rocketmq import Message

            msg = Message()
            msg.topic = topic
            msg.body = message.to_json().encode("utf-8")
            msg.tag = message.task_type
            msg.keys = str(message.task_id)

            producer = self._producers.get(topic)
            if producer is None:
                logger.error("未找到 Topic 对应的 Producer", topic=topic)
                return None

            result = await asyncio.to_thread(producer.send, msg)
            msg_id = result.message_id if result else None
            logger.info(
                "消息发布成功", topic=topic,
                task_id=message.task_id, msg_id=msg_id,
            )
            return msg_id
        except Exception as e:
            logger.error("消息发布失败", topic=topic, task_id=message.task_id, error=str(e))
            return None

    async def shutdown(self) -> None:
        """关闭所有 Producer。"""
        for topic, producer in self._producers.items():
            try:
                producer.shutdown()
            except Exception as e:
                logger.error("Producer 关闭失败", topic=topic, error=str(e))
        self._producers.clear()
        logger.info("Scheduler MQ Producer 已关闭")
