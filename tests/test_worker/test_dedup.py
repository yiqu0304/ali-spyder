"""worker.core.dedup DedupChecker 单元测试（Redis 部分）。"""

from __future__ import annotations

import pytest

from worker.core.dedup import DedupChecker


class TestIsDuplicateInRedis:
    """Redis Set 去重检查。"""

    async def test_not_duplicate_initially(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        assert await checker.is_duplicate_in_redis("key", "member") is False

    async def test_duplicate_after_mark(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await checker.mark_in_redis("key", "member")
        assert await checker.is_duplicate_in_redis("key", "member") is True

    async def test_different_members(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await checker.mark_in_redis("key", "a")
        assert await checker.is_duplicate_in_redis("key", "a") is True
        assert await checker.is_duplicate_in_redis("key", "b") is False

    async def test_different_keys(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await checker.mark_in_redis("key1", "member")
        assert await checker.is_duplicate_in_redis("key1", "member") is True
        assert await checker.is_duplicate_in_redis("key2", "member") is False


class TestIsDuplicateWithoutRedis:
    """无 Redis 时的降级逻辑。"""

    async def test_no_redis_returns_false(self):
        checker = DedupChecker(redis_client=None)
        assert await checker.is_duplicate_in_redis("key", "member") is False


class TestMarkInRedis:
    """Redis 标记。"""

    async def test_sets_member(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await checker.mark_in_redis("key", "v")
        assert await fake_redis.sismember("key", "v")

    async def test_sets_ttl(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await checker.mark_in_redis("key", "v", ttl=120)
        ttl = await fake_redis.ttl("key")
        assert 0 < ttl <= 120

    async def test_no_redis_is_noop(self):
        checker = DedupChecker(redis_client=None)
        await checker.mark_in_redis("key", "v")

    async def test_redis_error_degrades_gracefully(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        await fake_redis.aclose()
        await checker.mark_in_redis("key", "v")


class TestExtraColumnsValidation:
    """try_insert_task 列名白名单。"""

    async def test_invalid_column_raises(self, fake_redis):
        checker = DedupChecker(redis_client=fake_redis)
        with pytest.raises(ValueError, match="非法列名"):
            await checker.try_insert_task(
                task_type="scan",
                target_path="/",
                rule_id=1,
                evil_column="drop table",
            )
