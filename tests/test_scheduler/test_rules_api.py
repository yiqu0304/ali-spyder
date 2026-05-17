"""Rules API 单元测试 — CRUD 端点、输入验证、FK 检查。"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from shared.models.crawl_rule import CrawlRule


@pytest.fixture
def app():
    from fastapi import FastAPI
    from scheduler.api.rules import router
    app = FastAPI()
    app.include_router(router)
    return app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestRulesAPI:

    async def test_create_rule(self, client, sqlite_engine, patch_db_session):
        resp = await client.post("/api/v1/rules", json={
            "name": "test-rule",
            "account_id": 1,
            "root_path": "/",
            "max_depth": 5,
            "schedule_interval": 60,
        })
        assert resp.status_code == 201
        data = resp.json()
        assert data["code"] == 0
        assert data["data"]["name"] == "test-rule"

    async def test_create_rule_invalid_name(self, client):
        resp = await client.post("/api/v1/rules", json={
            "name": "",
            "account_id": 1,
        })
        assert resp.status_code == 422

    async def test_create_rule_invalid_account_id(self, client):
        resp = await client.post("/api/v1/rules", json={
            "name": "ok",
            "account_id": 0,
        })
        assert resp.status_code == 422

    async def test_list_rules(self, client, sqlite_engine, patch_db_session):
        await client.post("/api/v1/rules", json={
            "name": "rule-a", "account_id": 1,
        })
        await client.post("/api/v1/rules", json={
            "name": "rule-b", "account_id": 2,
        })

        resp = await client.get("/api/v1/rules")
        assert resp.status_code == 200
        rules = resp.json()["data"]
        assert len(rules) >= 2

    async def test_update_rule(self, client, sqlite_engine, patch_db_session):
        create = await client.post("/api/v1/rules", json={
            "name": "old-name", "account_id": 1,
        })
        rule_id = create.json()["data"]["id"]

        resp = await client.put(f"/api/v1/rules/{rule_id}", json={
            "name": "new-name",
        })
        assert resp.status_code == 200

    async def test_update_nonexistent_rule(self, client, sqlite_engine, patch_db_session):
        resp = await client.put("/api/v1/rules/9999", json={
            "name": "new",
        })
        assert resp.status_code == 404

    async def test_update_with_no_fields(self, client, sqlite_engine, patch_db_session):
        resp = await client.put("/api/v1/rules/1", json={})
        assert resp.status_code == 400

    async def test_delete_rule(self, client, sqlite_engine, patch_db_session):
        create = await client.post("/api/v1/rules", json={
            "name": "del-me", "account_id": 1,
        })
        rule_id = create.json()["data"]["id"]

        resp = await client.delete(f"/api/v1/rules/{rule_id}")
        assert resp.status_code == 200

    async def test_delete_nonexistent_rule(self, client, sqlite_engine, patch_db_session):
        resp = await client.delete("/api/v1/rules/9999")
        assert resp.status_code == 404

    async def test_schedule_interval_validation(self, client):
        resp = await client.post("/api/v1/rules", json={
            "name": "rule", "account_id": 1, "schedule_interval": 5,
        })
        assert resp.status_code == 422

    async def test_max_depth_validation(self, client):
        resp = await client.post("/api/v1/rules", json={
            "name": "rule", "account_id": 1, "max_depth": 0,
        })
        assert resp.status_code == 422
