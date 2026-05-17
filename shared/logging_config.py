"""统一结构化日志配置 — JSON 格式 + request context。"""

from __future__ import annotations

import sys
from contextvars import ContextVar
from pathlib import Path

from loguru import logger

request_id_var: ContextVar[str] = ContextVar("request_id", default="-")
task_id_var: ContextVar[str] = ContextVar("task_id", default="-")
worker_id_var: ContextVar[str] = ContextVar("worker_id", default="-")


def configure_logging(
    service_name: str = "unknown",
    worker_id: str = "-",
    log_dir: str = "logs",
    log_level: str = "INFO",
    use_json: bool = True,
) -> None:
    """配置 loguru 结构化日志。

    Args:
        service_name: 服务名称。
        worker_id: Worker ID（Worker 服务专用）。
        log_dir: 日志目录。
        log_level: 日志级别。
        use_json: 是否使用 JSON 序列化输出。
    """
    log_path = Path(log_dir)
    log_path.mkdir(exist_ok=True)

    logger.remove()

    worker_id_var.set(worker_id)

    def _patcher(record):
        record["extra"].setdefault("service", service_name)
        record["extra"].setdefault("worker_id", worker_id_var.get("-"))
        record["extra"].setdefault("task_id", task_id_var.get("-"))
        record["extra"].setdefault("request_id", request_id_var.get("-"))

    logger.configure(patcher=_patcher)

    if use_json:
        logger.add(
            sys.stderr,
            format="{message}",
            level=log_level,
            serialize=True,
        )
        logger.add(
            log_path / f"{service_name}_{{time:YYYY-MM-DD}}.log",
            format="{message}",
            level=log_level,
            rotation="00:00",
            retention="30 days",
            serialize=True,
            encoding="utf-8",
        )
    else:
        fmt = (
            "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
            "svc={extra[service]} wkr={extra[worker_id]} "
            "task={extra[task_id]} req={extra[request_id]} - "
            "<level>{message}</level>"
        )
        logger.add(sys.stderr, format=fmt, level=log_level, colorize=True)
        logger.add(
            log_path / f"{service_name}_{{time:YYYY-MM-DD}}.log",
            format=fmt.replace("<green>", "").replace("</green>", "")
            .replace("<level>", "").replace("</level>", "")
            .replace("<cyan>", "").replace("</cyan>", ""),
            level=log_level,
            rotation="00:00",
            retention="30 days",
            encoding="utf-8",
        )

    logger.add(
        log_path / f"{service_name}_error_{{time:YYYY-MM-DD}}.log",
        level="ERROR",
        rotation="00:00",
        retention="30 days",
        serialize=use_json,
        encoding="utf-8",
    )
