"""APScheduler 定时调度 — 按规则间隔触发任务生成。"""

from __future__ import annotations

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from loguru import logger

from scheduler.core.task_generator import TaskGenerator


class TaskScheduler:
    """基于 APScheduler 的定时任务调度器。"""

    def __init__(self, task_generator: TaskGenerator) -> None:
        self._generator = task_generator
        self._scheduler = AsyncIOScheduler(
            job_defaults={
                "max_instances": 1,
                "coalesce": True,
                "misfire_grace_time": 60,
            },
        )
        self._running = False

    def start(self, interval_seconds: int = 300) -> None:
        """启动定时调度。

        Args:
            interval_seconds: 调度间隔（秒），默认 5 分钟。
        """
        self._scheduler.add_job(
            self._run_generation,
            "interval",
            seconds=interval_seconds,
            id="task_generation",
            replace_existing=True,
        )
        self._scheduler.start()
        self._running = True
        logger.info("定时调度器已启动", interval=interval_seconds)

    async def _run_generation(self) -> None:
        """调度回调：执行一轮任务生成。"""
        try:
            total = await self._generator.generate_all()
            logger.info("定时任务生成完成", generated=total)
        except Exception as e:
            logger.error("定时任务生成异常", error=str(e))

    async def trigger_once(self, rule_id: int | None = None) -> int:
        """手动触发一次任务生成。

        Args:
            rule_id: 指定规则 ID，为 None 时触发所有活跃规则。

        Returns:
            生成的任务数。
        """
        if rule_id is not None:
            return await self._generator.generate_for_rule_by_id(rule_id)
        return await self._generator.generate_all()

    def shutdown(self) -> None:
        """关闭调度器。"""
        if self._running:
            self._scheduler.shutdown(wait=False)
            self._running = False
            logger.info("定时调度器已关闭")

    @property
    def is_running(self) -> bool:
        return self._running
