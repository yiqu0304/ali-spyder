"""scheduler.api.tasks list_tasks / task_stats 端点单元测试（SQLite Mock）。"""

from __future__ import annotations

import sqlite3

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, select

from scheduler.api import tasks as tasks_mod
from shared.enums.task_status import TaskStatus
from shared.models.account import Account
from shared.models.crawl_rule import CrawlRule
from shared.models.task import Task


def _register_timestampdiff(dbapi_conn, connection_record):
    """SQLite 中注册 TIMESTAMPDIFF 替代函数，返回 0。"""
    if isinstance(dbapi_conn, sqlite3.Connection):
        dbapi_conn.create_function("TIMESTAMPDIFF", 3, lambda *args: 0)


@pytest.fixture
async def seeded_db(db_session, patch_db_session, sqlite_engine):
    event.listen(sqlite_engine.sync_engine, "connect", _register_timestampdiff)

    acc = Account(username="user1", token="t1", status="available")
    db_session.add(acc)
    await db_session.flush()

    rule = CrawlRule(name="test-rule", account_id=acc.id, root_path="/", max_depth=3)
    db_session.add(rule)
    await db_session.flush()

    for i, (ttype, status) in enumerate([
        ("scan", "init"),
        ("scan", "success"),
        ("download", "success"),
        ("download", "failed"),
        ("scan", "running"),
    ]):
        task = Task(
            task_type=ttype,
            target_path=f"/path/{i}",
            status=status,
            rule_id=rule.id,
            priority=5 if ttype == "scan" else 1,
        )
        db_session.add(task)

    await db_session.commit()
    return rule.id


@pytest.fixture
async def client(seeded_db):
    from fastapi import FastAPI
    test_app = FastAPI()
    test_app.include_router(tasks_mod.router)
    transport = ASGITransport(app=test_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestListTasks:
    """GET /api/v1/tasks — 分页/过滤。"""

    async def test_list_all(self, client):
        resp = await client.get("/api/v1/tasks")
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0
        assert data["data"]["total"] == 5
        assert len(data["data"]["items"]) == 5

    async def test_filter_by_status(self, client):
        resp = await client.get("/api/v1/tasks?status=success")
        data = resp.json()
        assert data["data"]["total"] == 2
        for item in data["data"]["items"]:
            assert item["status"] == "success"

    async def test_filter_by_task_type(self, client):
        resp = await client.get("/api/v1/tasks?task_type=scan")
        data = resp.json()
        assert data["data"]["total"] == 3

    async def test_filter_by_rule_id(self, client, seeded_db):
        resp = await client.get(f"/api/v1/tasks?rule_id={seeded_db}")
        data = resp.json()
        assert data["data"]["total"] == 5

    async def test_pagination(self, client):
        resp = await client.get("/api/v1/tasks?page=1&page_size=2")
        data = resp.json()
        assert data["data"]["total"] == 5
        assert len(data["data"]["items"]) == 2
        assert data["data"]["page"] == 1

    async def test_combined_filters(self, client):
        resp = await client.get("/api/v1/tasks?status=success&task_type=download")
        data = resp.json()
        assert data["data"]["total"] == 1

    async def test_item_schema(self, client):
        resp = await client.get("/api/v1/tasks?page_size=1")
        item = resp.json()["data"]["items"][0]
        required_keys = {"id", "task_type", "target_path", "status", "priority",
                         "account_id", "worker_id", "retry_count", "error_msg", "created_at"}
        assert required_keys.issubset(set(item.keys()))


class TestTaskStats:
    """GET /api/v1/tasks/stats — 完全 mock DB 会话以绕过 MySQL-only SQL。"""

    async def test_stats_structure(self, patch_db_session):
        from unittest.mock import AsyncMock, MagicMock, patch
        from contextlib import asynccontextmanager

        mock_session = AsyncMock()

        scalars = [5, 1, 1, 2, 1, 3, 2]
        call_idx = {"i": 0}

        async def mock_execute(q, *args, **kwargs):
            result = MagicMock()
            result.scalar.return_value = scalars[call_idx["i"]] if call_idx["i"] < len(scalars) else 0
            call_idx["i"] += 1
            return result

        mock_session.execute = mock_execute

        @asynccontextmanager
        async def mock_get_db_session():
            yield mock_session

        with patch("scheduler.api.tasks.get_db_session", mock_get_db_session):
            from fastapi import FastAPI
            test_app = FastAPI()
            test_app.include_router(tasks_mod.router)
            transport = ASGITransport(app=test_app)
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                resp = await c.get("/api/v1/tasks/stats")
                assert resp.status_code == 200
                data = resp.json()["data"]
                assert "total" in data
                assert "by_status" in data
                assert "by_type" in data
                assert "success_rate" in data
                assert "avg_duration_ms" in data
