"""Scheduler API 端点单元测试（trigger 端点通过 mock scheduler 测试）。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from scheduler.api import tasks as tasks_mod


@pytest.fixture
def mock_scheduler():
    s = AsyncMock()
    s.trigger_once.return_value = 3
    return s


@pytest.fixture
async def client(mock_scheduler):
    original = tasks_mod._scheduler_ref
    tasks_mod._scheduler_ref = mock_scheduler
    try:
        from fastapi import FastAPI
        test_app = FastAPI()
        test_app.include_router(tasks_mod.router)

        transport = ASGITransport(app=test_app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c
    finally:
        tasks_mod._scheduler_ref = original


class TestTriggerEndpoint:
    """POST /api/v1/tasks/trigger"""

    async def test_trigger_all(self, client, mock_scheduler):
        resp = await client.post("/api/v1/tasks/trigger")
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0
        assert data["data"]["triggered_count"] == 3
        assert data["data"]["rule_id"] is None
        mock_scheduler.trigger_once.assert_called_once_with(rule_id=None)

    async def test_trigger_by_rule(self, client, mock_scheduler):
        resp = await client.post("/api/v1/tasks/trigger?rule_id=5")
        assert resp.status_code == 200
        data = resp.json()
        assert data["data"]["rule_id"] == 5
        mock_scheduler.trigger_once.assert_called_once_with(rule_id=5)


class TestTriggerWithoutScheduler:
    async def test_no_scheduler_returns_500(self):
        original = tasks_mod._scheduler_ref
        tasks_mod._scheduler_ref = None
        try:
            from fastapi import FastAPI
            test_app = FastAPI()
            test_app.include_router(tasks_mod.router)

            transport = ASGITransport(app=test_app)
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                resp = await c.post("/api/v1/tasks/trigger")
                assert resp.status_code == 200
                assert resp.json()["code"] == 500
        finally:
            tasks_mod._scheduler_ref = original
