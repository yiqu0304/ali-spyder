"""断点续跑 — 恢复 INIT/RUNNING 中断任务，修复 Redis srem 逻辑。"""

from __future__ import annotations

from loguru import logger
from sqlalchemy import select, update

from scheduler.core.metrics import scheduler_recovery_tasks_total
from shared.enums.task_status import TaskStatus
from shared.messages.task_message import RuleSnapshot, TaskMessage
from shared.models.base import get_db_session
from shared.models.crawl_rule import CrawlRule
from shared.models.task import Task


class RecoveryManager:
    """扫描 INIT（未发 MQ）和 RUNNING（Worker 已死）状态的任务，重置并重发。"""

    def __init__(self, mq_producer, redis_client=None) -> None:
        self._mq_producer = mq_producer
        self._redis = redis_client

    async def recover(self) -> int:
        """执行一轮恢复。

        恢复逻辑：
        1. INIT 状态 + 无 mq_msg_id → 从未成功发布到 MQ，直接重发
        2. RUNNING 状态 + task:alive Key 不存在 → Worker 已死/超时，重置为 INIT 并重发

        Returns:
            恢复的任务数。
        """
        recovered = 0

        recovered += await self._recover_init_tasks()
        recovered += await self._recover_running_tasks()

        if recovered > 0:
            logger.info("断点恢复完成", total=recovered)
            scheduler_recovery_tasks_total.labels(service="scheduler").inc(recovered)
        return recovered

    async def _recover_init_tasks(self) -> int:
        """恢复 INIT 状态且未发 MQ 的任务。"""
        count = 0
        async with get_db_session() as session:
            result = await session.execute(
                select(Task).where(
                    Task.status == TaskStatus.INIT,
                    Task.mq_msg_id.is_(None),
                ),
            )
            tasks = result.scalars().all()

        for task in tasks:
            await self._republish_task(task)
            count += 1
            logger.info("INIT 任务恢复重发", task_id=task.id, task_type=task.task_type)

        return count

    async def _recover_running_tasks(self) -> int:
        """恢复 RUNNING 状态但 Worker 已死的任务。"""
        count = 0
        async with get_db_session() as session:
            result = await session.execute(
                select(Task).where(Task.status == TaskStatus.RUNNING),
            )
            running_tasks = result.scalars().all()

        for task in running_tasks:
            is_alive = False
            if self._redis:
                try:
                    is_alive = bool(await self._redis.exists(f"task:alive:{task.id}"))
                except Exception as e:
                    logger.warning("Redis 存活检查失败，默认任务不存活", task_id=task.id, error=str(e))

            if is_alive:
                continue

            async with get_db_session() as session:
                res = await session.execute(
                    update(Task)
                    .where(Task.id == task.id, Task.status == TaskStatus.RUNNING)
                    .values(status=TaskStatus.INIT, worker_id=None, start_time=None),
                )
                await session.commit()
                if res.rowcount == 0:
                    continue

            if self._redis and task.rule_id:
                try:
                    pattern = f"dedup:{task.rule_id}:*"
                    async for key in self._redis.scan_iter(match=pattern):
                        await self._redis.srem(key, task.target_path)
                except Exception as e:
                    logger.warning("Redis 去重标记清除失败", error=str(e))

            await self._republish_task(task)
            count += 1
            logger.info("RUNNING 任务恢复重发", task_id=task.id, task_type=task.task_type)

        return count

    async def _republish_task(self, task: Task) -> None:
        """构建 TaskMessage 并重新发布到 MQ。

        若关联的 CrawlRule 已被删除，无法构建有效的 RuleSnapshot，
        跳过重发并标记任务为 FAILED，避免 Worker 反序列化异常。
        """
        rule = None
        if task.rule_id:
            async with get_db_session() as session:
                rule_result = await session.execute(
                    select(CrawlRule).where(CrawlRule.id == task.rule_id),
                )
                rule = rule_result.scalar_one_or_none()

        if rule is None:
            logger.warning(
                "任务关联的采集规则已删除，跳过恢复并标记 FAILED",
                task_id=task.id, rule_id=task.rule_id,
            )
            async with get_db_session() as session:
                await session.execute(
                    update(Task)
                    .where(Task.id == task.id)
                    .values(status=TaskStatus.FAILED, error_msg="关联规则已删除，无法恢复"),
                )
                await session.commit()
            return

        rule_snapshot = RuleSnapshot(
            rule_id=rule.id,
            account_id=rule.account_id,
            root_path=rule.root_path,
            max_depth=rule.max_depth,
        )

        message = TaskMessage(
            task_id=task.id,
            task_type=task.task_type,
            target_path=task.target_path,
            file_id=task.file_id,
            priority=task.priority,
            rule_snapshot=rule_snapshot,
        )
        await self._mq_producer.publish(message)
