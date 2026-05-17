"""AccountManager API 单元测试 — 通过 mock AccountPool 测试 REST 端点。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from account_manager.api import accounts as accounts_mod


@pytest.fixture
def mock_pool():
    pool = AsyncMock()
    pool.acquire.return_value = {"id": 1, "username": "alice", "token": "mock-token-alice"}
    pool.release.return_value = True
    pool.report.return_value = {"id": 2, "username": "bob", "token": "mock-token-bob"}
    pool.get_stats.return_value = {
        "total": 4, "available": 2, "in_use": 1, "cooling": 1, "invalid": 0,
    }
    return pool


@pytest.fixture
async def client(mock_pool):
    from account_manager.api.accounts import set_pool

    original_pool = accounts_mod._pool
    set_pool(mock_pool)
    try:
        from fastapi import FastAPI
        test_app = FastAPI()
        test_app.include_router(accounts_mod.router)

        transport = ASGITransport(app=test_app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c
    finally:
        accounts_mod._pool = original_pool


class TestAcquireEndpoint:
    """POST /api/v1/accounts/acquire"""

    async def test_acquire_success(self, client, mock_pool):
        resp = await client.post("/api/v1/accounts/acquire", json={"worker_id": "w1"})
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0
        assert data["data"]["id"] == 1
        mock_pool.acquire.assert_called_once_with("w1")

    async def test_acquire_no_available(self, client, mock_pool):
        mock_pool.acquire.return_value = None
        resp = await client.post("/api/v1/accounts/acquire", json={"worker_id": "w1"})
        assert resp.status_code == 404


class TestReleaseEndpoint:
    """POST /api/v1/accounts/{id}/release"""

    async def test_release_success(self, client, mock_pool):
        resp = await client.post("/api/v1/accounts/1/release", json={"worker_id": "w1"})
        assert resp.status_code == 200
        mock_pool.release.assert_called_once_with(1, "w1")


class TestReportEndpoint:
    """POST /api/v1/accounts/{id}/report"""

    async def test_report_invalid(self, client, mock_pool):
        resp = await client.post("/api/v1/accounts/1/report", json={
            "worker_id": "w1", "event": "invalid", "reason": "token expired",
        })
        assert resp.status_code == 200
        data = resp.json()
        assert data["data"]["new_account"]["id"] == 2

    async def test_report_rate_limited(self, client, mock_pool):
        resp = await client.post("/api/v1/accounts/1/report", json={
            "worker_id": "w1", "event": "rate_limited",
        })
        assert resp.status_code == 200

    async def test_report_invalid_event_type(self, client, mock_pool):
        resp = await client.post("/api/v1/accounts/1/report", json={
            "worker_id": "w1", "event": "unknown_event",
        })
        assert resp.status_code == 422


class TestStatsEndpoint:
    """GET /api/v1/accounts/stats"""

    async def test_stats(self, client, mock_pool):
        resp = await client.get("/api/v1/accounts/stats")
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["total"] == 4
        assert data["available"] == 2


class TestPoolNotInitialized:
    """池未初始化时的 500 错误。"""

    async def test_acquire_without_pool(self):
        from fastapi import FastAPI
        test_app = FastAPI()
        test_app.include_router(accounts_mod.router)

        original = accounts_mod._pool
        accounts_mod._pool = None
        try:
            transport = ASGITransport(app=test_app)
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                resp = await c.post("/api/v1/accounts/acquire", json={"worker_id": "w1"})
                assert resp.status_code == 500
        finally:
            accounts_mod._pool = original
