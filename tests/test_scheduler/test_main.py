"""scheduler.main 端点单元测试 — health / metrics / proxy 账号 API。"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient


@pytest.fixture
async def client():
    """通过 ASGI transport 测试 scheduler 端点，跳过 lifespan。"""
    from fastapi import FastAPI
    from scheduler.main import (
        health,
        metrics,
        proxy_account_stats,
        proxy_account_list,
        proxy_account_create,
        proxy_account_update,
        proxy_account_delete,
    )

    test_app = FastAPI()
    test_app.get("/health")(health)
    test_app.get("/metrics")(metrics)
    test_app.get("/api/v1/accounts/stats")(proxy_account_stats)
    test_app.get("/api/v1/accounts")(proxy_account_list)
    test_app.post("/api/v1/accounts")(proxy_account_create)
    test_app.put("/api/v1/accounts/{account_id}")(proxy_account_update)
    test_app.delete("/api/v1/accounts/{account_id}")(proxy_account_delete)

    transport = ASGITransport(app=test_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestHealthEndpoint:
    async def test_health_returns_ok(self, client):
        resp = await client.get("/health")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert "uptime_seconds" in data

    @patch("scheduler.main._task_scheduler", None)
    async def test_health_scheduler_not_running(self, client):
        resp = await client.get("/health")
        data = resp.json()
        assert data["scheduler_running"] is False


class TestMetricsEndpoint:
    async def test_metrics_returns_prometheus(self, client):
        resp = await client.get("/metrics")
        assert resp.status_code == 200
        assert "text/plain" in resp.headers.get("content-type", "")


class TestProxyAccountAPIs:
    """通过 httpx mock 测试 Scheduler 对 AccountManager 的代理。"""

    @patch("shared.config.get_config")
    async def test_proxy_list_success(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        mock_config.return_value = cfg

        import httpx

        mock_resp = httpx.Response(200, json={"code": 0, "data": [{"id": 1, "username": "u1"}]})

        with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_resp):
            resp = await client.get("/api/v1/accounts")
            assert resp.status_code == 200
            assert resp.json()["code"] == 0

    @patch("shared.config.get_config")
    async def test_proxy_stats_success(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        mock_config.return_value = cfg

        import httpx

        mock_resp = httpx.Response(200, json={"code": 0, "data": {"total": 5}})

        with patch("httpx.AsyncClient.get", new_callable=AsyncMock, return_value=mock_resp):
            resp = await client.get("/api/v1/accounts/stats")
            assert resp.status_code == 200
            assert resp.json()["data"]["total"] == 5

    @patch("shared.config.get_config")
    async def test_proxy_create_success(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        mock_config.return_value = cfg

        import httpx

        mock_resp = httpx.Response(201, json={"code": 0, "data": {"id": 10, "username": "new"}})

        with patch("httpx.AsyncClient.post", new_callable=AsyncMock, return_value=mock_resp):
            resp = await client.post("/api/v1/accounts", json={"username": "new"})
            assert resp.status_code == 201

    @patch("shared.config.get_config")
    async def test_proxy_update_success(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        mock_config.return_value = cfg

        import httpx

        mock_resp = httpx.Response(200, json={"code": 0, "data": {"id": 1, "username": "updated"}})

        with patch("httpx.AsyncClient.put", new_callable=AsyncMock, return_value=mock_resp):
            resp = await client.put("/api/v1/accounts/1", json={"username": "updated"})
            assert resp.status_code == 200

    @patch("shared.config.get_config")
    async def test_proxy_delete_success(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        mock_config.return_value = cfg

        import httpx

        mock_resp = httpx.Response(200, json={"code": 0, "message": "deleted"})

        with patch("httpx.AsyncClient.delete", new_callable=AsyncMock, return_value=mock_resp):
            resp = await client.delete("/api/v1/accounts/1")
            assert resp.status_code == 200

    @patch("shared.config.get_config")
    async def test_proxy_failure_returns_502(self, mock_config, client):
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://unreachable:9999"
        mock_config.return_value = cfg

        with patch("scheduler.main._proxy_am", new_callable=AsyncMock) as mock_proxy:
            from fastapi.responses import JSONResponse
            mock_proxy.return_value = JSONResponse(
                content={"code": -1, "message": "conn refused"}, status_code=502,
            )
            resp = await client.get("/api/v1/accounts")
            assert resp.status_code == 502
            assert resp.json()["code"] == -1
