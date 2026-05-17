"""shared.http_client 单元测试。"""

from __future__ import annotations

import pytest
import httpx
from httpx import ASGITransport, AsyncClient
from fastapi import FastAPI

from shared.http_client import (
    _extract_path,
    async_http_get,
    async_http_post,
    async_http_request,
)

_echo_app = FastAPI()


@_echo_app.get("/api/v1/test")
async def echo_get():
    return {"method": "GET", "ok": True}


@_echo_app.post("/api/v1/test")
async def echo_post():
    return {"method": "POST", "ok": True}


@_echo_app.get("/error")
async def error_endpoint():
    from fastapi import HTTPException
    raise HTTPException(status_code=500, detail="boom")


@pytest.fixture
async def http_client():
    transport = ASGITransport(app=_echo_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestExtractPath:
    def test_simple_path(self):
        assert _extract_path("http://example.com/api/v1/list") == "/api/v1/list"

    def test_deep_path_truncated(self):
        path = _extract_path("http://example.com/a/b/c/d/e/f")
        parts = path.split("/")
        assert len(parts) <= 5

    def test_root_path(self):
        assert _extract_path("http://example.com/") == "/"

    def test_no_path(self):
        assert _extract_path("http://example.com") == "/"

    def test_invalid_url_returns_slash(self):
        assert _extract_path("") == "/"


class TestAsyncHttpRequest:
    async def test_get_request(self, http_client):
        resp = await async_http_request(
            http_client, "GET", "http://test/api/v1/test",
            service="test", target_service="echo",
        )
        assert resp.status_code == 200
        assert resp.json()["method"] == "GET"

    async def test_post_request(self, http_client):
        resp = await async_http_request(
            http_client, "POST", "http://test/api/v1/test",
            service="test", target_service="echo",
        )
        assert resp.status_code == 200
        assert resp.json()["method"] == "POST"

    async def test_error_response(self, http_client):
        resp = await async_http_request(
            http_client, "GET", "http://test/error",
            service="test", target_service="echo",
        )
        assert resp.status_code == 500

    async def test_custom_headers(self, http_client):
        resp = await async_http_request(
            http_client, "GET", "http://test/api/v1/test",
            service="test", target_service="echo",
            headers={"X-Custom": "value"},
        )
        assert resp.status_code == 200

    async def test_connection_error_raises(self):
        async with AsyncClient(base_url="http://127.0.0.1:1") as c:
            with pytest.raises(Exception):
                await async_http_request(
                    c, "GET", "http://127.0.0.1:1/nope",
                    service="test", target_service="echo", timeout=0.5,
                )

    async def test_request_id_propagation(self, http_client):
        from shared.logging_config import request_id_var
        token = request_id_var.set("req-abc-123")
        try:
            resp = await async_http_request(
                http_client, "GET", "http://test/api/v1/test",
                service="test", target_service="echo",
            )
            assert resp.status_code == 200
        finally:
            request_id_var.reset(token)


class TestAsyncHttpGet:
    async def test_get_shortcut(self, http_client):
        resp = await async_http_get(
            http_client, "http://test/api/v1/test",
            service="test", target_service="echo",
        )
        assert resp.status_code == 200


class TestAsyncHttpPost:
    async def test_post_shortcut(self, http_client):
        resp = await async_http_post(
            http_client, "http://test/api/v1/test",
            service="test", target_service="echo",
        )
        assert resp.status_code == 200
