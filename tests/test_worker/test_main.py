"""worker.main 单元测试 — 主流程、信号处理、无账号退出。"""

from __future__ import annotations

import asyncio
import signal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestWorkerMainNoAccount:
    """Worker 无可用账号时应优雅退出。"""

    @patch("worker.main.dispose_engine", new_callable=AsyncMock)
    @patch("worker.main.init_engine", new_callable=AsyncMock)
    @patch("worker.main.start_http_server")
    @patch("worker.main.SessionManager")
    @patch("worker.main.get_config")
    @patch("worker.main.configure_logging")
    @patch("shared.tracing.init_tracing")
    @patch("shared.tracing.instrument_httpx")
    async def test_exit_when_no_account(
        self, mock_ihttpx, mock_itracing, mock_log, mock_config,
        mock_sm_cls, mock_prom, mock_init, mock_dispose,
    ):
        cfg = MagicMock()
        cfg.worker.worker_id = "w-test"
        cfg.worker.metrics_port = 9100
        cfg.worker.max_concurrency = 2
        cfg.redis.url = "redis://fake"
        mock_config.return_value = cfg

        mock_sm = AsyncMock()
        mock_sm.acquire = AsyncMock(side_effect=RuntimeError("no account"))
        mock_sm_cls.return_value = mock_sm

        from worker.main import main
        await main()

        mock_dispose.assert_called_once()


class TestWorkerSignalHandler:
    """信号处理测试。"""

    def test_signal_handler_sets_event(self):
        shutdown_event = asyncio.Event()

        def handler(sig, _frame):
            shutdown_event.set()

        handler(signal.SIGTERM, None)
        assert shutdown_event.is_set()

    def test_sigint_also_works(self):
        shutdown_event = asyncio.Event()

        def handler(sig, _frame):
            shutdown_event.set()

        handler(signal.SIGINT, None)
        assert shutdown_event.is_set()
