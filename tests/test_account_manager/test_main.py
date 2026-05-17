"""account_manager.main 端点单元测试 — health / metrics / _recovery_loop。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient


@pytest.fixture
async def client():
    """通过 ASGI transport 测试 account_manager 端点，跳过 lifespan。"""
    from fastapi import FastAPI
    from account_manager.main import health, metrics

    test_app = FastAPI()
    test_app.get("/health")(health)
    test_app.get("/metrics")(metrics)

    transport = ASGITransport(app=test_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestHealthEndpoint:
    @patch("shared.models.base.get_engine")
    @patch("account_manager.main._pool", None)
    async def test_health_returns_ok_with_db(self, mock_engine, client):
        mock_conn = AsyncMock()
        mock_conn.execute = AsyncMock()
        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=mock_conn)
        ctx.__aexit__ = AsyncMock(return_value=False)
        mock_engine.return_value.connect = MagicMock(return_value=ctx)

        resp = await client.get("/health")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert "db_connected" in data
        assert "redis_connected" in data

    @patch("shared.models.base.get_engine", side_effect=Exception("no db"))
    @patch("account_manager.main._pool", None)
    async def test_health_db_failure(self, mock_engine, client):
        resp = await client.get("/health")
        data = resp.json()
        assert data["status"] == "ok"
        assert data["db_connected"] is False


class TestMetricsEndpoint:
    async def test_metrics_returns_prometheus(self, client):
        resp = await client.get("/metrics")
        assert resp.status_code == 200
        assert "text/plain" in resp.headers.get("content-type", "")


class TestRecoveryLoop:
    async def test_recovery_loop_calls_recover(self):
        from account_manager.main import _recovery_loop

        pool = AsyncMock()
        pool.recover_cooling = AsyncMock()
        pool.recover_stuck_accounts = AsyncMock()

        iterations = 0
        original_sleep = asyncio.sleep

        async def mock_sleep(seconds):
            nonlocal iterations
            iterations += 1
            if iterations >= 2:
                raise asyncio.CancelledError
            await original_sleep(0)

        with patch("account_manager.main.asyncio.sleep", side_effect=mock_sleep):
            with pytest.raises(asyncio.CancelledError):
                await _recovery_loop(pool)

        assert pool.recover_cooling.call_count >= 1
        assert pool.recover_stuck_accounts.call_count >= 1

    async def test_recovery_loop_handles_exception(self):
        from account_manager.main import _recovery_loop

        pool = AsyncMock()
        pool.recover_cooling = AsyncMock(side_effect=Exception("db error"))
        pool.recover_stuck_accounts = AsyncMock()

        call_count = 0

        async def mock_sleep(seconds):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise asyncio.CancelledError

        with patch("account_manager.main.asyncio.sleep", side_effect=mock_sleep):
            with pytest.raises(asyncio.CancelledError):
                await _recovery_loop(pool)
