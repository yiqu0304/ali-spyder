"""WorkerLifecycle 单元测试 — 优雅停机、任务追踪、超时处理。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from worker.core.lifecycle import WorkerLifecycle


@pytest.fixture
def components():
    consumer = MagicMock()
    consumer.shutdown = MagicMock()
    session_mgr = AsyncMock()
    session_mgr.release_account = AsyncMock()
    watchdog = AsyncMock()
    watchdog.stop = AsyncMock()
    return consumer, session_mgr, watchdog


class TestWorkerLifecycle:

    @patch("worker.core.lifecycle.get_config")
    async def test_graceful_shutdown_basic(self, mock_config, components):
        consumer, session_mgr, watchdog = components
        cfg = MagicMock()
        cfg.worker.graceful_shutdown_timeout = 5
        mock_config.return_value = cfg

        lc = WorkerLifecycle(consumer, session_mgr, watchdog)
        await lc.graceful_shutdown()

        consumer.shutdown.assert_called_once()
        watchdog.stop.assert_awaited_once()
        session_mgr.release_account.assert_awaited_once()

    @patch("worker.core.lifecycle.get_config")
    async def test_shutdown_waits_for_pending_tasks(self, mock_config, components):
        consumer, session_mgr, watchdog = components
        cfg = MagicMock()
        cfg.worker.graceful_shutdown_timeout = 5
        mock_config.return_value = cfg

        lc = WorkerLifecycle(consumer, session_mgr, watchdog)

        completed = False

        async def slow_task():
            nonlocal completed
            await asyncio.sleep(0.1)
            completed = True

        task = asyncio.create_task(slow_task())
        lc.track_task(task)

        await lc.graceful_shutdown()
        assert completed is True

    @patch("worker.core.lifecycle.get_config")
    async def test_shutdown_timeout_on_stuck_task(self, mock_config, components):
        consumer, session_mgr, watchdog = components
        cfg = MagicMock()
        cfg.worker.graceful_shutdown_timeout = 0.1
        mock_config.return_value = cfg

        lc = WorkerLifecycle(consumer, session_mgr, watchdog)

        async def stuck_task():
            await asyncio.sleep(100)

        task = asyncio.create_task(stuck_task())
        lc.track_task(task)

        await lc.graceful_shutdown()

        consumer.shutdown.assert_called_once()
        session_mgr.release_account.assert_awaited_once()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    @patch("worker.core.lifecycle.get_config")
    async def test_track_task_auto_removes_on_done(self, mock_config, components):
        consumer, _, _ = components
        cfg = MagicMock()
        cfg.worker.graceful_shutdown_timeout = 5
        mock_config.return_value = cfg

        lc = WorkerLifecycle(consumer)

        async def quick():
            return True

        task = asyncio.create_task(quick())
        lc.track_task(task)

        await asyncio.sleep(0.05)
        assert task not in lc._pending_tasks

    @patch("worker.core.lifecycle.get_config")
    async def test_shutdown_without_optional_components(self, mock_config, components):
        consumer, _, _ = components
        cfg = MagicMock()
        cfg.worker.graceful_shutdown_timeout = 5
        mock_config.return_value = cfg

        lc = WorkerLifecycle(consumer)
        await lc.graceful_shutdown()
        consumer.shutdown.assert_called_once()
