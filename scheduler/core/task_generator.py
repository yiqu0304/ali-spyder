"""任务生成逻辑 — 读取活跃规则，创建根目录扫描任务。"""

from __future__ import annotations

import time

from loguru import logger
from sqlalchemy import select, text

from scheduler.core.metrics import (
    scheduler_active_rules_gauge,
    scheduler_tasks_generated_total,
    scheduler_tasks_publish_errors_total,
    scheduler_tasks_published_total,
)
from shared.messages.task_message import RuleSnapshot, TaskMessage
from shared.models.base import get_db_session
from shared.models.crawl_rule import CrawlRule
from shared.models.task import Task


class TaskGenerator:
    """根据活跃 CrawlRule 生成扫描任务。"""

    def __init__(self, mq_producer, redis_client=None) -> None:
        self._mq_producer = mq_producer
        self._redis = redis_client

    async def generate_for_rule(self, rule: CrawlRule) -> int:
        """为单条规则生成根目录扫描任务。

        Args:
            rule: 采集规则。

        Returns:
            成功发布的任务数。
        """
        batch_id = int(time.time())
        published = 0

        async with get_db_session() as session:
            result = await session.execute(
                text(
                    "INSERT INTO tasks (task_type, target_path, rule_id, priority, status) "
                    "VALUES (:task_type, :target_path, :rule_id, :priority, 'init') "
                    "ON DUPLICATE KEY UPDATE id=id"
                ),
                {
                    "task_type": "scan",
                    "target_path": rule.root_path,
                    "rule_id": rule.id,
                    "priority": 1,
                },
            )
            await session.commit()

            if result.rowcount == 0:
                logger.debug("任务已存在，跳过", rule_id=rule.id, path=rule.root_path)
                return 0

            task_row = await session.execute(
                select(Task).where(
                    Task.task_type == "scan",
                    Task.target_path == rule.root_path,
                    Task.rule_id == rule.id,
                ),
            )
            task = task_row.scalar_one()

            if self._redis:
                dedup_key = f"dedup:{rule.id}:{batch_id}"
                try:
                    await self._redis.sadd(dedup_key, rule.root_path)
                    await self._redis.expire(dedup_key, rule.schedule_interval * 2)
                except Exception as e:
                    logger.warning("Redis 去重标记失败（不影响正确性）", error=str(e))

            message = TaskMessage(
                task_id=task.id,
                task_type="scan",
                target_path=rule.root_path,
                priority=1,
                rule_snapshot=RuleSnapshot(
                    rule_id=rule.id,
                    account_id=rule.account_id,
                    root_path=rule.root_path,
                    max_depth=rule.max_depth,
                ),
            )

            scheduler_tasks_generated_total.labels(service="scheduler", task_type="scan", rule_id=str(rule.id)).inc()

            msg_id = await self._mq_producer.publish(message)
            if msg_id:
                task.mq_msg_id = msg_id
                await session.commit()
                published += 1
                scheduler_tasks_published_total.labels(service="scheduler", task_type="scan", topic="task-scan-high").inc()
                logger.info(
                    "任务生成成功",
                    task_id=task.id,
                    rule_id=rule.id,
                    path=rule.root_path,
                    msg_id=msg_id,
                )
            else:
                scheduler_tasks_publish_errors_total.labels(service="scheduler", task_type="scan", error_type="publish_failed").inc()

        return published

    async def generate_for_rule_by_id(self, rule_id: int) -> int:
        """按规则 ID 生成任务。

        Returns:
            发布的任务数，规则不存在或不活跃返回 0。
        """
        async with get_db_session() as session:
            result = await session.execute(
                select(CrawlRule).where(CrawlRule.id == rule_id, CrawlRule.is_active.is_(True)),
            )
            rule = result.scalar_one_or_none()
        if rule is None:
            logger.warning("规则不存在或不活跃", rule_id=rule_id)
            return 0
        return await self.generate_for_rule(rule)

    async def generate_all(self) -> int:
        """为所有活跃规则生成任务。

        Returns:
            总发布任务数。
        """
        total = 0
        async with get_db_session() as session:
            result = await session.execute(
                select(CrawlRule).where(CrawlRule.is_active.is_(True)),
            )
            rules = result.scalars().all()

        for rule in rules:
            try:
                count = await self.generate_for_rule(rule)
                total += count
            except Exception as e:
                logger.error("规则任务生成失败", rule_id=rule.id, error=str(e))

        scheduler_active_rules_gauge.labels(service="scheduler").set(len(rules))
        logger.info("批量任务生成完成", total=total, rules_count=len(rules))
        return total
