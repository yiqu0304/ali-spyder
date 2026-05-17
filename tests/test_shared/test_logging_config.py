"""shared.logging_config 单元测试。"""

from __future__ import annotations

import os
import shutil
import sys

import pytest

from shared.logging_config import (
    configure_logging,
    request_id_var,
    task_id_var,
    worker_id_var,
)


class TestContextVars:
    def test_default_values(self):
        assert request_id_var.get() == "-"
        assert task_id_var.get() == "-"
        assert worker_id_var.get() == "-"

    def test_set_and_get(self):
        token = request_id_var.set("req-123")
        assert request_id_var.get() == "req-123"
        request_id_var.reset(token)
        assert request_id_var.get() == "-"


class TestConfigureLogging:
    def test_json_mode(self, tmp_path):
        configure_logging(
            service_name="test_svc",
            log_dir=str(tmp_path),
            log_level="DEBUG",
            use_json=True,
        )
        from loguru import logger
        logger.info("test log json mode")

    def test_text_mode(self, tmp_path):
        configure_logging(
            service_name="test_svc",
            log_dir=str(tmp_path),
            log_level="INFO",
            use_json=False,
        )
        from loguru import logger
        logger.info("test log text mode")

    def test_creates_log_directory(self, tmp_path):
        log_dir = str(tmp_path / "new_logs")
        configure_logging(service_name="test", log_dir=log_dir)
        assert os.path.isdir(log_dir)

    def test_worker_id_set(self, tmp_path):
        configure_logging(
            service_name="test", worker_id="w42", log_dir=str(tmp_path),
        )
        assert worker_id_var.get() == "w42"
