"""shared.config 单元测试。"""

from __future__ import annotations

import os

from shared.config import AppConfig, get_config


class TestAppConfig:
    """AppConfig dataclass 默认值与环境变量覆盖。"""

    def test_defaults(self):
        cfg = AppConfig()
        assert cfg.worker.worker_id == "worker-1"
        assert cfg.worker.max_concurrency == 10
        assert cfg.scheduler.schedule_interval == 300
        assert cfg.log.level == "INFO"
        assert cfg.rocketmq.scan_topic == "task-scan-high"
        assert cfg.rocketmq.download_topic == "task-download-low"

    def test_env_override(self, monkeypatch):
        monkeypatch.setenv("WORKER_ID", "worker-42")
        monkeypatch.setenv("MAX_CONCURRENCY", "20")
        monkeypatch.setenv("SCHEDULE_INTERVAL", "60")
        cfg = AppConfig()
        assert cfg.worker.worker_id == "worker-42"
        assert cfg.worker.max_concurrency == 20
        assert cfg.scheduler.schedule_interval == 60

    def test_mysql_url_default(self):
        cfg = AppConfig()
        assert "ali_spyder" in cfg.mysql.url

    def test_redis_url_default(self):
        cfg = AppConfig()
        assert cfg.redis.url.startswith("redis://")


class TestGetConfig:
    """get_config 单例行为。"""

    def test_singleton(self):
        c1 = get_config()
        c2 = get_config()
        assert c1 is c2

    def test_singleton_reset_between_tests(self):
        """conftest 的 autouse fixture 会重置单例。"""
        c = get_config()
        assert isinstance(c, AppConfig)

    def test_env_override_via_singleton(self, monkeypatch):
        monkeypatch.setenv("LOG_LEVEL", "DEBUG")
        cfg = get_config()
        assert cfg.log.level == "DEBUG"

    def test_frozen(self):
        cfg = get_config()
        import dataclasses
        with pytest.raises(dataclasses.FrozenInstanceError):
            cfg.worker = None  # type: ignore[misc]


import pytest
