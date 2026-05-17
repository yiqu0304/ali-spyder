"""scheduler.api.dashboard 单元测试。"""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from scheduler.api.dashboard import router


@pytest.fixture
async def client():
    from fastapi import FastAPI
    app = FastAPI()
    app.include_router(router)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestDashboard:
    async def test_dashboard_returns_html(self, client):
        resp = await client.get("/dashboard")
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        assert len(resp.text) > 0
