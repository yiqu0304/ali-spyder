"""scheduler.core.scheduler TaskScheduler 单元测试。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from scheduler.core.scheduler import TaskScheduler


@pytest.fixture
def mock_generator():
    gen = AsyncMock()
    gen.generate_all.return_value = 5
    gen.generate_for_rule_by_id.return_value = 2
    return gen


class TestTaskScheduler:
    """TaskScheduler 基本生命周期。"""

    def test_initial_state(self, mock_generator):
        s = TaskScheduler(mock_generator)
        assert s.is_running is False

    async def test_start_sets_running(self, mock_generator):
        s = TaskScheduler(mock_generator)
        s.start(interval_seconds=999)
        assert s.is_running is True
        s.shutdown()

    async def test_shutdown_clears_running(self, mock_generator):
        s = TaskScheduler(mock_generator)
        s.start()
        s.shutdown()
        assert s.is_running is False

    async def test_double_shutdown_is_safe(self, mock_generator):
        s = TaskScheduler(mock_generator)
        s.start()
        s.shutdown()
        s.shutdown()
        assert s.is_running is False


class TestTriggerOnce:
    """trigger_once 调用路由。"""

    async def test_trigger_all(self, mock_generator):
        s = TaskScheduler(mock_generator)
        count = await s.trigger_once()
        assert count == 5
        mock_generator.generate_all.assert_called_once()

    async def test_trigger_by_rule_id(self, mock_generator):
        s = TaskScheduler(mock_generator)
        count = await s.trigger_once(rule_id=42)
        assert count == 2
        mock_generator.generate_for_rule_by_id.assert_called_once_with(42)


class TestRunGeneration:
    """_run_generation 回调错误处理。"""

    async def test_run_generation_success(self, mock_generator):
        s = TaskScheduler(mock_generator)
        await s._run_generation()
        mock_generator.generate_all.assert_called_once()

    async def test_run_generation_exception(self, mock_generator):
        mock_generator.generate_all.side_effect = RuntimeError("boom")
        s = TaskScheduler(mock_generator)
        await s._run_generation()
