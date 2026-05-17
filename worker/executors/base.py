"""执行器基类 — 注入 HTTP 客户端、MQ Producer、去重、账号会话。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

import httpx

from worker.core.dedup import DedupChecker
from worker.core.mq_producer import WorkerMQProducer

if TYPE_CHECKING:
    from shared.messages.task_message import TaskMessage
    from worker.core.session_manager import SessionManager


class BaseExecutor(ABC):
    """所有执行器的抽象基类。"""

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        mq_producer: WorkerMQProducer,
        dedup: DedupChecker,
        session_manager: SessionManager | None = None,
    ) -> None:
        self._http = http_client
        self._mq_producer = mq_producer
        self._dedup = dedup
        self._session_manager = session_manager
        self._task_watchdog = None

    def set_task_watchdog(self, watchdog) -> None:
        """注入当前任务的 TaskWatchdog（由 TaskRouter 在每次路由前设置）。"""
        self._task_watchdog = watchdog

    async def _renew_watchdog(self) -> None:
        """续期 TaskWatchdog（每页/每分片后调用）。"""
        if self._task_watchdog:
            await self._task_watchdog.renew()

    @abstractmethod
    async def execute(self, message: TaskMessage) -> bool:
        """执行任务。

        Args:
            message: 任务消息。

        Returns:
            True 表示成功，False 表示失败。
        """

    async def get_token(self, message: TaskMessage) -> str:
        """从 SessionManager 获取当前绑定的 Token。"""
        if self._session_manager and self._session_manager.token:
            return self._session_manager.token
        username = f"user{message.rule_snapshot.account_id}"
        return f"mock-token-{username}"

    async def handle_auth_error(self, status_code: int) -> bool:
        """处理认证/限流错误，尝试切换账号。

        Returns:
            True 表示已切换成功，可以重试；False 表示无法恢复。
        """
        if not self._session_manager:
            return False

        if status_code == 401:
            from worker.core.metrics import ACCOUNT_SWITCH_TOTAL, SERVICE
            ACCOUNT_SWITCH_TOTAL.labels(service=SERVICE, reason="token_expired").inc()
            result = await self._session_manager.handle_401()
            return result is not None
        if status_code == 429:
            from worker.core.metrics import ACCOUNT_SWITCH_TOTAL, SERVICE
            ACCOUNT_SWITCH_TOTAL.labels(service=SERVICE, reason="rate_limited").inc()
            result = await self._session_manager.handle_429()
            return result is not None
        return False
