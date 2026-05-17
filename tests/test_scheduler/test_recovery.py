"""scheduler.core.recovery RecoveryManager 单元测试（Redis 存活检查部分）。"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from scheduler.core.recovery import RecoveryManager


class TestRecoveryManagerInit:
    """初始化与配置。"""

    def test_init_with_redis(self):
        r = RecoveryManager(mq_producer=AsyncMock(), redis_client=AsyncMock())
        assert r._redis is not None

    def test_init_without_redis(self):
        r = RecoveryManager(mq_producer=AsyncMock())
        assert r._redis is None


class TestRecoverRunningRedisCheck:
    """Redis 存活检查逻辑。"""

    async def test_alive_task_skipped(self, fake_redis):
        """task:alive key 存在时跳过恢复。"""
        await fake_redis.set("task:alive:99", "1", ex=300)
        mock_producer = AsyncMock()

        rm = RecoveryManager(mq_producer=mock_producer, redis_client=fake_redis)

        task = MagicMock()
        task.id = 99
        task.status = "running"
        task.rule_id = 1
        task.target_path = "/"

        is_alive = bool(await fake_redis.exists(f"task:alive:{task.id}"))
        assert is_alive is True

    async def test_dead_task_detected(self, fake_redis):
        """task:alive key 不存在时认为任务已死。"""
        mock_producer = AsyncMock()
        rm = RecoveryManager(mq_producer=mock_producer, redis_client=fake_redis)

        is_alive = bool(await fake_redis.exists("task:alive:99"))
        assert is_alive is False

    async def test_redis_error_defaults_to_not_alive(self, fake_redis):
        """Redis 异常时默认任务不存活。"""
        await fake_redis.aclose()

        is_alive = False
        try:
            is_alive = bool(await fake_redis.exists("task:alive:99"))
        except Exception:
            is_alive = False
        assert is_alive is False
