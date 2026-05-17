"""任务路由 — 任务抢占乐观锁 + 按类型路由 + 指标埋点。"""

from __future__ import annotations

from loguru import logger
from sqlalchemy import func, update

from shared.enums.task_status import TaskStatus
from shared.messages.task_message import TaskMessage
from shared.models.base import get_db_session
from shared.models.task import Task
from worker.core.metrics import (
    DEDUP_HITS_TOTAL,
    MQ_CONSUMER_MESSAGES_TOTAL,
    SERVICE,
    TASK_RUNNING_GAUGE,
)
from worker.executors.base import BaseExecutor


class TaskRouter:
    """根据 task_type 路由到对应的执行器。"""

    def __init__(self, redis_client=None) -> None:
        self._executors: dict[str, BaseExecutor] = {}
        self._redis = redis_client

    def register(self, task_type: str, executor: BaseExecutor) -> None:
        """注册执行器。"""
        self._executors[task_type] = executor

    async def route(self, message: TaskMessage) -> bool:
        """路由消息到执行器，含任务抢占和状态管理。

        Returns:
            True 表示成功处理，False 表示失败。
        """
        topic = "task-scan-high" if message.task_type == "scan" else "task-download-low"
        MQ_CONSUMER_MESSAGES_TOTAL.labels(
            service=SERVICE, topic=topic,
            task_type=message.task_type, status="received",
        ).inc()

        if self._redis and message.task_id:
            dedup_key = f"task:done:{message.task_id}"
            is_dup = await self._redis.exists(dedup_key)
            if is_dup:
                DEDUP_HITS_TOTAL.labels(service=SERVICE, task_type=message.task_type).inc()
                logger.debug("任务已完成，跳过", task_id=message.task_id)
                return True

        executor = self._executors.get(message.task_type)
        if executor is None:
            logger.error("未知任务类型，NACK", task_type=message.task_type)
            return False

        from shared.config import get_config
        worker_id = get_config().worker.worker_id

        claimed = await self._claim_task(message.task_id, worker_id)
        if not claimed:
            logger.debug("任务已被其他 Worker 抢占或已完成，ACK 跳过", task_id=message.task_id)
            return True

        from worker.core.watchdog import TaskWatchdog
        task_wd = TaskWatchdog(self._redis, message.task_id) if self._redis and message.task_id else None
        if task_wd:
            await task_wd.start()

        executor.set_task_watchdog(task_wd)
        TASK_RUNNING_GAUGE.labels(service=SERVICE).inc()
        try:
            result = await executor.execute(message)
            if result and self._redis:
                await self._redis.set(f"task:done:{message.task_id}", "1", ex=86400)
            return result
        except Exception as e:
            logger.error(
                "任务执行异常", task_id=message.task_id,
                task_type=message.task_type, error=str(e),
            )
            await self._mark_failed(message.task_id, worker_id, str(e))
            return False
        finally:
            executor.set_task_watchdog(None)
            if task_wd:
                await task_wd.stop()
            TASK_RUNNING_GAUGE.labels(service=SERVICE).dec()

    async def _claim_task(self, task_id: int | None, worker_id: str) -> bool:
        """乐观锁抢占任务执行权（含重试上限检查）。"""
        if task_id is None:
            return True

        async with get_db_session() as session:
            result = await session.execute(
                update(Task)
                .where(
                    Task.id == task_id,
                    Task.status.in_([TaskStatus.INIT, TaskStatus.FAILED]),
                    Task.retry_count < Task.max_retries,
                )
                .values(
                    status=TaskStatus.RUNNING,
                    worker_id=worker_id,
                    start_time=func.now(),
                ),
            )
            await session.commit()

        if result.rowcount == 0:
            logger.debug(
                "任务抢占失败（已被占用或达到最大重试次数）",
                task_id=task_id,
            )

        return result.rowcount > 0

    async def _mark_failed(self, task_id: int | None, worker_id: str, error_msg: str) -> None:
        """标记任务失败并递增 retry_count。"""
        if task_id is None:
            return
        try:
            async with get_db_session() as session:
                await session.execute(
                    update(Task)
                    .where(Task.id == task_id)
                    .values(
                        status=TaskStatus.FAILED, worker_id=worker_id,
                        error_msg=error_msg[:500], end_time=func.now(),
                        retry_count=Task.retry_count + 1,
                    ),
                )
                await session.commit()
        except Exception as e:
            logger.error("标记失败状态时 DB 异常", task_id=task_id, error=str(e))
