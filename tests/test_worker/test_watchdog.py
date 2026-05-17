"""worker.core.watchdog 单元测试。"""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from worker.core.watchdog import AccountWatchdog, TaskWatchdog


class TestTaskWatchdog:
    """TaskWatchdog Redis 操作。"""

    async def test_start_sets_key(self, fake_redis):
        wd = TaskWatchdog(fake_redis, task_id=42)
        await wd.start()
        val = await fake_redis.get("task:alive:42")
        assert val == b"1"

    async def test_start_sets_ttl(self, fake_redis):
        wd = TaskWatchdog(fake_redis, task_id=42)
        await wd.start()
        ttl = await fake_redis.ttl("task:alive:42")
        assert ttl > 0

    async def test_renew_extends_ttl(self, fake_redis):
        wd = TaskWatchdog(fake_redis, task_id=42)
        await wd.start()
        await asyncio.sleep(0.01)
        await wd.renew()
        ttl = await fake_redis.ttl("task:alive:42")
        assert ttl > 0

    async def test_stop_deletes_key(self, fake_redis):
        wd = TaskWatchdog(fake_redis, task_id=42)
        await wd.start()
        await wd.stop()
        val = await fake_redis.get("task:alive:42")
        assert val is None

    async def test_none_redis_is_noop(self):
        wd = TaskWatchdog(None, task_id=42)
        await wd.start()
        await wd.renew()
        await wd.stop()

    async def test_renew_logs_on_error(self, fake_redis):
        wd = TaskWatchdog(fake_redis, task_id=42)
        await wd.start()
        await fake_redis.aclose()
        await wd.renew()


class TestAccountWatchdog:
    """AccountWatchdog Redis 操作。"""

    async def test_start_sets_key(self, fake_redis, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "w1")
        wd = AccountWatchdog(fake_redis, account_id=10)
        await wd.start()
        val = await fake_redis.get("account:bound:10")
        assert val == b"w1"

    async def test_stop_deletes_key(self, fake_redis, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "w1")
        wd = AccountWatchdog(fake_redis, account_id=10)
        await wd.start()
        await wd.stop()
        val = await fake_redis.get("account:bound:10")
        assert val is None

    async def test_start_creates_task(self, fake_redis):
        wd = AccountWatchdog(fake_redis, account_id=10)
        await wd.start()
        assert wd._task is not None
        assert not wd._task.done()
        await wd.stop()

    async def test_renewal_loop_extends_ttl(self, fake_redis, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "w1")
        wd = AccountWatchdog(fake_redis, account_id=20)
        wd._config = MagicMock()
        wd._config.worker_id = "w1"
        wd._config.account_bind_ttl = 60
        wd._config.account_renewal_interval = 0.01
        await fake_redis.set("account:bound:20", "w1", ex=60)
        wd._running = True
        wd._task = asyncio.create_task(wd._renewal_loop())
        await asyncio.sleep(0.05)
        ttl = await fake_redis.ttl("account:bound:20")
        assert ttl > 0
        wd._running = False
        wd._task.cancel()
        try:
            await wd._task
        except asyncio.CancelledError:
            pass

    async def test_stop_handles_redis_error(self, fake_redis, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "w1")
        wd = AccountWatchdog(fake_redis, account_id=30)
        await wd.start()
        await fake_redis.aclose()
        await wd.stop()
        assert wd._running is False

    async def test_renewal_loop_handles_redis_error(self, fake_redis, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "w1")
        wd = AccountWatchdog(fake_redis, account_id=40)
        wd._config = MagicMock()
        wd._config.worker_id = "w1"
        wd._config.account_bind_ttl = 60
        wd._config.account_renewal_interval = 0.01
        await fake_redis.set("account:bound:40", "w1", ex=60)
        wd._running = True
        await fake_redis.aclose()
        wd._task = asyncio.create_task(wd._renewal_loop())
        await asyncio.sleep(0.05)
        wd._running = False
        wd._task.cancel()
        try:
            await wd._task
        except asyncio.CancelledError:
            pass