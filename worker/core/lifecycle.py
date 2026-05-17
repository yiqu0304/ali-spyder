"""Worker 生命周期管理 — 优雅停机。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from loguru import logger

from shared.config import get_config

if TYPE_CHECKING:
    from worker.core.consumer import TaskConsumer
    from worker.core.session_manager import SessionManager
    from worker.core.watchdog import AccountWatchdog


class WorkerLifecycle:
    """管理 Worker 的启动和优雅停机流程。"""

    def __init__(
        self,
        consumer: TaskConsumer,
        session_manager: SessionManager | None = None,
        account_watchdog: AccountWatchdog | None = None,
    ) -> None:
        self._consumer = consumer
        self._session_manager = session_manager
        self._account_watchdog = account_watchdog
        self._pending_tasks: list[asyncio.Task] = []

    def track_task(self, task: asyncio.Task) -> None:
        """注册进行中的任务用于停机等待。"""
        self._pending_tasks.append(task)
        task.add_done_callback(lambda t: self._pending_tasks.remove(t) if t in self._pending_tasks else None)

    async def graceful_shutdown(self) -> None:
        """执行优雅停机序列。"""
        config = get_config().worker
        timeout = config.graceful_shutdown_timeout
        logger.info("开始优雅停机", timeout=timeout)

        self._consumer.shutdown()

        if self._pending_tasks:
            logger.info("等待进行中的任务完成", count=len(self._pending_tasks))
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._pending_tasks, return_exceptions=True),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                logger.warning("部分任务未在超时内完成，将由恢复机制处理")

        if self._account_watchdog:
            await self._account_watchdog.stop()

        if self._session_manager:
            await self._session_manager.release_account()

        logger.info("优雅停机完成")
