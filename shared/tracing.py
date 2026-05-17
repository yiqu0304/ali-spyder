"""OpenTelemetry 链路追踪 — SDK 初始化 + FastAPI/httpx 自动埋点。"""

from __future__ import annotations

from loguru import logger


def init_tracing(service_name: str, otlp_endpoint: str | None = None) -> None:
    """初始化 OpenTelemetry SDK。

    Args:
        service_name: 服务名称。
        otlp_endpoint: OTLP Collector 地址，None 时使用 ConsoleSpanExporter。
    """
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import (
            BatchSpanProcessor,
            ConsoleSpanExporter,
        )

        resource = Resource.create({"service.name": service_name})
        provider = TracerProvider(resource=resource)

        if otlp_endpoint:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
                OTLPSpanExporter,
            )
            exporter = OTLPSpanExporter(endpoint=otlp_endpoint)
        else:
            exporter = ConsoleSpanExporter()

        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        logger.info("OpenTelemetry 已初始化", service=service_name, endpoint=otlp_endpoint)
    except ImportError:
        logger.info("OpenTelemetry SDK 未安装，跳过链路追踪初始化")


def instrument_fastapi(app) -> None:
    """为 FastAPI 应用添加自动埋点。"""
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        FastAPIInstrumentor.instrument_app(app)
        logger.info("FastAPI OTEL 自动埋点已启用")
    except ImportError:
        pass


def instrument_httpx() -> None:
    """为 httpx 客户端添加自动埋点。"""
    try:
        from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
        HTTPXClientInstrumentor().instrument()
        logger.info("httpx OTEL 自动埋点已启用")
    except ImportError:
        pass
