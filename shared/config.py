"""共享配置模块 — 通过环境变量提供类型安全的配置访问。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default)


def _env_int(key: str, default: int = 0) -> int:
    return int(os.environ.get(key, str(default)))


def _env_float(key: str, default: float = 0.0) -> float:
    return float(os.environ.get(key, str(default)))


@dataclass(frozen=True)
class MySQLConfig:
    url: str = field(default_factory=lambda: _env(
        "MYSQL_URL", "mysql+aiomysql://root:root@localhost:3306/ali_spyder",
    ))
    pool_size: int = field(default_factory=lambda: _env_int("MYSQL_POOL_SIZE", 12))
    pool_recycle: int = field(default_factory=lambda: _env_int("MYSQL_POOL_RECYCLE", 3600))


@dataclass(frozen=True)
class RedisConfig:
    url: str = field(default_factory=lambda: _env("REDIS_URL", "redis://localhost:6379/0"))


@dataclass(frozen=True)
class RocketMQConfig:
    endpoints: str = field(default_factory=lambda: _env(
        "ROCKETMQ_ENDPOINTS", "localhost:8081",
    ))
    access_key: str = field(default_factory=lambda: _env("ROCKETMQ_ACCESS_KEY", ""))
    secret_key: str = field(default_factory=lambda: _env("ROCKETMQ_SECRET_KEY", ""))
    namespace: str = field(default_factory=lambda: _env("ROCKETMQ_NAMESPACE", ""))
    scan_topic: str = "task-scan-high"
    download_topic: str = "task-download-low"
    consumer_group: str = "ali-spyder-worker-group"


@dataclass(frozen=True)
class ServiceConfig:
    mock_api_url: str = field(default_factory=lambda: _env(
        "MOCK_API_URL", "http://localhost:8000",
    ))
    account_manager_url: str = field(default_factory=lambda: _env(
        "ACCOUNT_MANAGER_URL", "http://localhost:8001",
    ))


@dataclass(frozen=True)
class WorkerConfig:
    worker_id: str = field(default_factory=lambda: _env("WORKER_ID", "worker-1"))
    max_concurrency: int = field(default_factory=lambda: _env_int("MAX_CONCURRENCY", 10))
    metrics_port: int = field(default_factory=lambda: _env_int("METRICS_PORT", 9090))
    account_bind_ttl: int = field(default_factory=lambda: _env_int("ACCOUNT_BIND_TTL", 60))
    account_renewal_interval: int = field(
        default_factory=lambda: _env_int("ACCOUNT_RENEWAL_INTERVAL", 20),
    )
    task_alive_ttl: int = field(default_factory=lambda: _env_int("TASK_ALIVE_TTL", 300))
    max_local_retries: int = field(default_factory=lambda: _env_int("MAX_LOCAL_RETRIES", 3))
    retry_base_delay: float = field(
        default_factory=lambda: _env_float("RETRY_BASE_DELAY", 1.0),
    )
    graceful_shutdown_timeout: int = 25


@dataclass(frozen=True)
class SchedulerConfig:
    schedule_interval: int = field(
        default_factory=lambda: _env_int("SCHEDULE_INTERVAL", 300),
    )


@dataclass(frozen=True)
class LogConfig:
    level: str = field(default_factory=lambda: _env("LOG_LEVEL", "INFO"))
    fmt: str = field(default_factory=lambda: _env("LOG_FORMAT", "json"))


@dataclass(frozen=True)
class AppConfig:
    """应用全局配置聚合。"""

    mysql: MySQLConfig = field(default_factory=MySQLConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    rocketmq: RocketMQConfig = field(default_factory=RocketMQConfig)
    service: ServiceConfig = field(default_factory=ServiceConfig)
    worker: WorkerConfig = field(default_factory=WorkerConfig)
    scheduler: SchedulerConfig = field(default_factory=SchedulerConfig)
    log: LogConfig = field(default_factory=LogConfig)


_config_instance: AppConfig | None = None


def get_config() -> AppConfig:
    """获取应用配置单例（首次调用时创建，后续复用同一实例）。"""
    global _config_instance
    if _config_instance is None:
        _config_instance = AppConfig()
    return _config_instance
