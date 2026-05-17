"""shared.tracing 单元测试 — 使用 mock 验证 OTEL 初始化逻辑。"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest


class TestInitTracing:
    """init_tracing 函数测试。"""

    @patch("shared.tracing.logger")
    def test_console_exporter_when_no_endpoint(self, mock_logger):
        from shared.tracing import init_tracing
        init_tracing(service_name="test-svc")
        mock_logger.info.assert_called()
        args, kwargs = mock_logger.info.call_args
        assert "OpenTelemetry" in args[0]

    @patch("shared.tracing.logger")
    def test_otlp_exporter_with_endpoint(self, mock_logger):
        from shared.tracing import init_tracing
        init_tracing(service_name="test-svc", otlp_endpoint="http://localhost:4317")
        mock_logger.info.assert_called()

    def test_import_error_graceful(self):
        """模拟 opentelemetry 未安装时的降级。"""
        from shared.tracing import init_tracing

        with patch.dict("sys.modules", {
            "opentelemetry": None,
            "opentelemetry.trace": None,
            "opentelemetry.sdk.resources": None,
            "opentelemetry.sdk.trace": None,
            "opentelemetry.sdk.trace.export": None,
        }):
            import importlib
            import shared.tracing as tracing_mod
            importlib.reload(tracing_mod)
            tracing_mod.init_tracing(service_name="test")
            importlib.reload(tracing_mod)


class TestInstrumentFastapi:
    """instrument_fastapi 函数测试。"""

    def test_instrument_fastapi_with_otel(self):
        from shared.tracing import instrument_fastapi
        from fastapi import FastAPI
        app = FastAPI()
        instrument_fastapi(app)

    def test_instrument_fastapi_import_error(self):
        from shared.tracing import instrument_fastapi
        from fastapi import FastAPI
        app = FastAPI()
        with patch.dict("sys.modules", {"opentelemetry.instrumentation.fastapi": None}):
            instrument_fastapi(app)


class TestInstrumentHttpx:
    """instrument_httpx 函数测试。"""

    def test_instrument_httpx_with_otel(self):
        from shared.tracing import instrument_httpx
        instrument_httpx()

    def test_instrument_httpx_import_error(self):
        from shared.tracing import instrument_httpx
        with patch.dict("sys.modules", {"opentelemetry.instrumentation.httpx": None}):
            instrument_httpx()


class TestTracingIntegration:
    """综合初始化流程。"""

    def test_full_init_console_mode(self):
        from shared.tracing import init_tracing, instrument_fastapi, instrument_httpx
        from fastapi import FastAPI

        init_tracing(service_name="integration-test")
        app = FastAPI()
        instrument_fastapi(app)
        instrument_httpx()

    def test_full_init_otlp_mode(self):
        from shared.tracing import init_tracing
        init_tracing(service_name="otlp-test", otlp_endpoint="http://localhost:4317")
