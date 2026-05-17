"""BaseExecutor 单元测试 — watchdog 注入、token 获取、auth 错误处理。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage
from worker.executors.base import BaseExecutor


class ConcreteExecutor(BaseExecutor):
    """测试用的具体执行器。"""
    async def execute(self, message):
        return True


@pytest.fixture
def executor():
    return ConcreteExecutor(
        http_client=AsyncMock(),
        mq_producer=AsyncMock(),
        dedup=AsyncMock(),
        session_manager=None,
    )


@pytest.fixture
def sample_msg():
    return TaskMessage(
        task_id=1, task_type="scan", target_path="/",
        rule_snapshot=RuleSnapshot(rule_id=1, account_id=10, root_path="/", max_depth=3),
    )


class TestWatchdogInjection:
    def test_set_task_watchdog(self, executor):
        wd = AsyncMock()
        executor.set_task_watchdog(wd)
        assert executor._task_watchdog is wd

    def test_set_task_watchdog_none(self, executor):
        executor.set_task_watchdog(AsyncMock())
        executor.set_task_watchdog(None)
        assert executor._task_watchdog is None

    async def test_renew_watchdog_calls_renew(self, executor):
        wd = AsyncMock()
        executor.set_task_watchdog(wd)
        await executor._renew_watchdog()
        wd.renew.assert_called_once()

    async def test_renew_watchdog_noop_without_wd(self, executor):
        await executor._renew_watchdog()


class TestGetToken:
    async def test_fallback_token(self, executor, sample_msg):
        token = await executor.get_token(sample_msg)
        assert token == "mock-token-user10"

    async def test_session_manager_token(self, sample_msg):
        sm = AsyncMock()
        sm.token = "custom-token"
        ex = ConcreteExecutor(
            http_client=AsyncMock(), mq_producer=AsyncMock(),
            dedup=AsyncMock(), session_manager=sm,
        )
        token = await ex.get_token(sample_msg)
        assert token == "custom-token"

    async def test_session_manager_no_token(self, sample_msg):
        sm = AsyncMock()
        sm.token = None
        ex = ConcreteExecutor(
            http_client=AsyncMock(), mq_producer=AsyncMock(),
            dedup=AsyncMock(), session_manager=sm,
        )
        token = await ex.get_token(sample_msg)
        assert token == "mock-token-user10"


class TestHandleAuthError:
    async def test_401_without_session_manager(self, executor):
        result = await executor.handle_auth_error(401)
        assert result is False

    async def test_429_without_session_manager(self, executor):
        result = await executor.handle_auth_error(429)
        assert result is False

    async def test_other_status_without_session_manager(self, executor):
        result = await executor.handle_auth_error(500)
        assert result is False

    async def test_401_with_successful_switch(self, sample_msg):
        sm = AsyncMock()
        sm.handle_401.return_value = {"id": 2, "username": "bob"}
        ex = ConcreteExecutor(
            http_client=AsyncMock(), mq_producer=AsyncMock(),
            dedup=AsyncMock(), session_manager=sm,
        )
        result = await ex.handle_auth_error(401)
        assert result is True
        sm.handle_401.assert_called_once()

    async def test_429_with_successful_switch(self, sample_msg):
        sm = AsyncMock()
        sm.handle_429.return_value = {"id": 2, "username": "bob"}
        ex = ConcreteExecutor(
            http_client=AsyncMock(), mq_producer=AsyncMock(),
            dedup=AsyncMock(), session_manager=sm,
        )
        result = await ex.handle_auth_error(429)
        assert result is True

    async def test_401_switch_fails(self, sample_msg):
        sm = AsyncMock()
        sm.handle_401.return_value = None
        ex = ConcreteExecutor(
            http_client=AsyncMock(), mq_producer=AsyncMock(),
            dedup=AsyncMock(), session_manager=sm,
        )
        result = await ex.handle_auth_error(401)
        assert result is False
