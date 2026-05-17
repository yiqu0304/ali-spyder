"""AccountPool DB 逻辑测试 — 使用 SQLite 内存数据库。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from account_manager.core.account_pool import AccountPool
from shared.enums.account_status import AccountStatus
from shared.models.account import Account


async def _insert_account(db_session, username, status="available", worker_id=None):
    """辅助函数：插入测试账号。"""
    account = Account(
        username=username, token=f"mock-token-{username}",
        status=status, bound_worker_id=worker_id,
    )
    db_session.add(account)
    await db_session.commit()
    await db_session.refresh(account)
    return account


class TestRelease:
    """AccountPool.release 释放逻辑（ORM 操作）。"""

    async def test_release_bound_account(self, db_session, patch_db_session, fresh_session):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")
        pool = AccountPool()
        released = await pool.release(acc.id, "w1")
        assert released is True

        s = await fresh_session()
        result = await s.execute(select(Account).where(Account.id == acc.id))
        refreshed = result.scalar_one()
        assert refreshed.status == "available"
        assert refreshed.bound_worker_id is None
        await s.close()

    async def test_release_wrong_worker(self, db_session, patch_db_session):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")
        pool = AccountPool()
        released = await pool.release(acc.id, "w2")
        assert released is False

    async def test_release_already_available(self, db_session, patch_db_session):
        acc = await _insert_account(db_session, "alice", status="available")
        pool = AccountPool()
        released = await pool.release(acc.id, "w1")
        assert released is False


class TestRecoverCooling:
    """AccountPool.recover_cooling 冷却恢复。"""

    async def test_recover_expired_cooling(self, db_session, patch_db_session, fresh_session):
        acc = Account(
            username="alice", token="t", status="cooling",
            cooling_until=datetime.now(timezone.utc) - timedelta(seconds=10),
        )
        db_session.add(acc)
        await db_session.commit()
        await db_session.refresh(acc)

        pool = AccountPool()
        count = await pool.recover_cooling()
        assert count == 1

        s = await fresh_session()
        result = await s.execute(select(Account).where(Account.id == acc.id))
        refreshed = result.scalar_one()
        assert refreshed.status == "available"
        await s.close()

    async def test_no_recover_if_still_cooling(self, db_session, patch_db_session):
        acc = Account(
            username="alice", token="t", status="cooling",
            cooling_until=datetime.now(timezone.utc) + timedelta(seconds=600),
        )
        db_session.add(acc)
        await db_session.commit()

        pool = AccountPool()
        count = await pool.recover_cooling()
        assert count == 0

    async def test_recover_multiple(self, db_session, patch_db_session):
        expired = datetime.now(timezone.utc) - timedelta(seconds=10)
        for name in ("a", "b", "c"):
            acc = Account(username=name, token="t", status="cooling", cooling_until=expired)
            db_session.add(acc)
        await db_session.commit()

        pool = AccountPool()
        count = await pool.recover_cooling()
        assert count == 3


class TestRecoverStuckAccounts:
    """AccountPool.recover_stuck_accounts Redis 超时释放。"""

    async def test_stuck_account_released(self, db_session, patch_db_session, fake_redis, fresh_session):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")
        pool = AccountPool(redis_client=fake_redis)
        count = await pool.recover_stuck_accounts()
        assert count == 1

        s = await fresh_session()
        result = await s.execute(select(Account).where(Account.id == acc.id))
        refreshed = result.scalar_one()
        assert refreshed.status == "available"
        await s.close()

    async def test_alive_account_not_released(self, db_session, patch_db_session, fake_redis):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")
        await fake_redis.set(f"account:bound:{acc.id}", "w1", ex=60)

        pool = AccountPool(redis_client=fake_redis)
        count = await pool.recover_stuck_accounts()
        assert count == 0

    async def test_no_redis_returns_zero(self, db_session, patch_db_session):
        await _insert_account(db_session, "alice", status="in_use", worker_id="w1")
        pool = AccountPool(redis_client=None)
        count = await pool.recover_stuck_accounts()
        assert count == 0


class TestAcquire:
    """AccountPool.acquire 分配逻辑。

    注意：acquire 使用 MySQL raw SQL (FOR UPDATE SKIP LOCKED)，
    在 SQLite 中无法直接执行，这里通过 mock get_db_session 测试。
    """

    async def test_acquire_success(self, db_session, patch_db_session):
        from unittest.mock import AsyncMock, MagicMock
        from contextlib import asynccontextmanager
        from unittest.mock import patch

        acc = await _insert_account(db_session, "alice", status="available")

        mock_session = AsyncMock()
        mock_row = MagicMock()
        mock_row.__iter__ = MagicMock(return_value=iter([acc.id, "alice", f"mock-token-alice"]))

        select_result = MagicMock()
        select_result.fetchone.return_value = mock_row
        update_result = MagicMock()

        call_idx = {"i": 0}
        async def mock_execute(q, *a, **kw):
            call_idx["i"] += 1
            if call_idx["i"] == 1:
                return select_result
            return update_result

        mock_session.execute = mock_execute
        mock_session.commit = AsyncMock()

        @asynccontextmanager
        async def mock_get_db():
            yield mock_session

        with patch("account_manager.core.account_pool.get_db_session", mock_get_db):
            pool = AccountPool()
            result = await pool.acquire("w1")
            assert result is not None
            assert result["username"] == "alice"

    async def test_acquire_no_available(self, patch_db_session):
        from unittest.mock import AsyncMock, MagicMock
        from contextlib import asynccontextmanager
        from unittest.mock import patch

        mock_session = AsyncMock()
        select_result = MagicMock()
        select_result.fetchone.return_value = None
        mock_session.execute = AsyncMock(return_value=select_result)

        @asynccontextmanager
        async def mock_get_db():
            yield mock_session

        with patch("account_manager.core.account_pool.get_db_session", mock_get_db):
            pool = AccountPool()
            result = await pool.acquire("w1")
            assert result is None


class TestReport:
    """AccountPool.report 上报逻辑。"""

    async def test_report_invalid_marks_account(self, db_session, patch_db_session, fresh_session):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")

        from unittest.mock import AsyncMock, MagicMock, patch as mpatch
        from contextlib import asynccontextmanager

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()

        update_result = MagicMock()
        acquire_select_result = MagicMock()
        acquire_select_result.fetchone.return_value = None

        call_idx = {"i": 0}
        async def mock_execute(q, *a, **kw):
            call_idx["i"] += 1
            if call_idx["i"] == 1:
                return update_result
            return acquire_select_result

        mock_session.execute = mock_execute

        @asynccontextmanager
        async def mock_get_db():
            yield mock_session

        with mpatch("account_manager.core.account_pool.get_db_session", mock_get_db):
            pool = AccountPool()
            result = await pool.report(acc.id, "w1", "invalid", "token expired")
            assert result is None

    async def test_report_rate_limited_with_redis(self, db_session, patch_db_session, fake_redis):
        acc = await _insert_account(db_session, "alice", status="in_use", worker_id="w1")

        from unittest.mock import AsyncMock, MagicMock, patch as mpatch
        from contextlib import asynccontextmanager

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock()

        update_result = MagicMock()
        acquire_select_result = MagicMock()
        acquire_select_result.fetchone.return_value = None

        call_idx = {"i": 0}
        async def mock_execute(q, *a, **kw):
            call_idx["i"] += 1
            if call_idx["i"] <= 1:
                return update_result
            return acquire_select_result

        mock_session.execute = mock_execute

        @asynccontextmanager
        async def mock_get_db():
            yield mock_session

        with mpatch("account_manager.core.account_pool.get_db_session", mock_get_db):
            pool = AccountPool(redis_client=fake_redis, cooling_seconds=30)
            result = await pool.report(acc.id, "w1", "rate_limited", "429")

        cooling_key = await fake_redis.get(f"account:cooling:{acc.id}")
        assert cooling_key == b"1"


class TestGetStats:
    """AccountPool.get_stats 统计。"""

    async def test_get_stats_structure(self, patch_db_session):
        from unittest.mock import AsyncMock, MagicMock, patch as mpatch
        from contextlib import asynccontextmanager

        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(return_value=MagicMock(scalar=MagicMock(return_value=2)))

        @asynccontextmanager
        async def mock_get_db():
            yield mock_session

        with mpatch("account_manager.core.account_pool.get_db_session", mock_get_db):
            pool = AccountPool()
            stats = await pool.get_stats()
            assert "total" in stats
            assert stats["total"] == 8
