"""异步 HTTP 客户端 — 带 Prometheus 打点 + request_id 传递。"""

from __future__ import annotations

import time
from typing import Any
from urllib.parse import urlparse

import httpx
from loguru import logger
from prometheus_client import Counter, Histogram

from shared.logging_config import request_id_var

REQUEST_ID_HEADER = "X-Request-ID"

HTTP_CLIENT_DURATION = Histogram(
    "http_client_request_duration_seconds",
    "HTTP client request duration in seconds",
    ["service", "target_service", "method", "path", "status_code"],
)

HTTP_CLIENT_REQUESTS_TOTAL = Counter(
    "http_client_requests_total",
    "Total HTTP client requests",
    ["service", "target_service", "method", "path", "status_code"],
)


def _extract_path(url: str) -> str:
    """从 URL 提取路径（用于指标标签，高基数截断）。"""
    try:
        parsed = urlparse(url)
        path = parsed.path or "/"
        parts = path.rstrip("/").split("/")
        if len(parts) > 4:
            return "/".join(parts[:4])
        return path
    except Exception:
        return "/"


def _record_metrics(
    service: str,
    target_service: str,
    method: str,
    path: str,
    status_code: str,
    duration: float,
) -> None:
    """记录 Prometheus HTTP 客户端指标。"""
    labels = dict(
        service=service,
        target_service=target_service,
        method=method,
        path=path,
        status_code=status_code,
    )
    HTTP_CLIENT_DURATION.labels(**labels).observe(duration)
    HTTP_CLIENT_REQUESTS_TOTAL.labels(**labels).inc()


async def async_http_request(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    service: str = "worker",
    target_service: str = "unknown",
    timeout: float = 30.0,
    headers: dict[str, str] | None = None,
    **kwargs: Any,
) -> httpx.Response:
    """带 Prometheus 打点的异步 HTTP 请求。

    Args:
        client: httpx.AsyncClient 实例。
        method: HTTP 方法（GET/POST/...）。
        url: 请求 URL。
        service: 当前服务名称（用于指标标签）。
        target_service: 目标服务名称（用于指标标签）。
        timeout: 超时时间（秒）。
        headers: 附加请求头。
        **kwargs: 传给 httpx 的其他参数。

    Returns:
        httpx.Response 对象。
    """
    start = time.monotonic()
    path = _extract_path(url)

    merged_headers = dict(headers) if headers else {}
    rid = request_id_var.get("")
    if rid:
        merged_headers[REQUEST_ID_HEADER] = rid

    try:
        resp = await client.request(
            method, url, headers=merged_headers, timeout=timeout, **kwargs,
        )
        duration = time.monotonic() - start
        status_code = str(resp.status_code)

        logger.info(
            "HTTP request",
            method=method, url=url, status_code=resp.status_code,
            duration_ms=round(duration * 1000, 1),
            target_service=target_service,
        )

        _record_metrics(service, target_service, method, path, status_code, duration)
        return resp

    except Exception as e:
        duration = time.monotonic() - start
        logger.error(
            "HTTP request error",
            method=method, url=url, error=str(e),
            duration_ms=round(duration * 1000, 1),
            target_service=target_service,
        )
        _record_metrics(service, target_service, method, path, "error", duration)
        raise


async def async_http_get(
    client: httpx.AsyncClient,
    url: str,
    *,
    service: str = "worker",
    target_service: str = "unknown",
    **kwargs: Any,
) -> httpx.Response:
    """GET 请求（带打点）。"""
    return await async_http_request(
        client, "GET", url, service=service, target_service=target_service, **kwargs,
    )


async def async_http_post(
    client: httpx.AsyncClient,
    url: str,
    *,
    service: str = "worker",
    target_service: str = "unknown",
    **kwargs: Any,
) -> httpx.Response:
    """POST 请求（带打点）。"""
    return await async_http_request(
        client, "POST", url, service=service, target_service=target_service, **kwargs,
    )
