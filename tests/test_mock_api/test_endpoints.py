"""MockAPI FastAPI 端点测试。"""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from mock_api.main import app


@pytest.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestAuthEndpoint:
    """POST /api/v1/auth/login"""

    async def test_login_success(self, client):
        resp = await client.post("/api/v1/auth/login", json={
            "username": "alice", "password": "mock-password-alice",
        })
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0
        assert data["data"]["token"] == "mock-token-alice"
        assert data["data"]["expires_in"] == 3600

    async def test_login_wrong_password(self, client):
        resp = await client.post("/api/v1/auth/login", json={
            "username": "alice", "password": "wrong",
        })
        assert resp.status_code == 401


class TestDriveListEndpoint:
    """GET /api/v1/drive/list"""

    async def test_list_root(self, client):
        resp = await client.get(
            "/api/v1/drive/list",
            params={"path": "/"},
            headers={"Authorization": "Bearer mock-token-test"},
        )
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["total"] == 2
        assert len(data["items"]) == 2

    async def test_list_without_token(self, client):
        resp = await client.get("/api/v1/drive/list", params={"path": "/"})
        assert resp.status_code == 401

    async def test_list_nonexistent_dir(self, client):
        resp = await client.get(
            "/api/v1/drive/list",
            params={"path": "/nope"},
            headers={"Authorization": "Bearer mock-token-test"},
        )
        assert resp.status_code == 404

    async def test_list_pagination(self, client):
        resp = await client.get(
            "/api/v1/drive/list",
            params={"path": "/docs", "page": 1, "page_size": 2},
            headers={"Authorization": "Bearer mock-token-test"},
        )
        data = resp.json()["data"]
        assert len(data["items"]) == 2
        assert data["has_more"] is True


class TestDriveDownloadEndpoint:
    """GET /api/v1/drive/download/{file_id}"""

    async def test_download_success(self, client):
        resp = await client.get(
            "/api/v1/drive/download/f001",
            headers={"Authorization": "Bearer mock-token-test"},
        )
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["file_id"] == "f001"
        assert data["file_name"] == "readme.txt"
        assert "checksum" in data

    async def test_download_not_found(self, client):
        resp = await client.get(
            "/api/v1/drive/download/nonexistent",
            headers={"Authorization": "Bearer mock-token-test"},
        )
        assert resp.status_code == 404

    async def test_download_without_token(self, client):
        resp = await client.get("/api/v1/drive/download/f001")
        assert resp.status_code == 401


class TestHealthAndMetrics:
    """基础端点。"""

    async def test_health(self, client):
        resp = await client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    async def test_metrics(self, client):
        resp = await client.get("/metrics")
        assert resp.status_code == 200
        assert "text/plain" in resp.headers.get("content-type", "")


class TestAdminEndpoint:
    """POST /api/v1/admin/config"""

    async def test_update_config(self, client):
        resp = await client.post("/api/v1/admin/config", json={
            "fail_after_n_requests": 5,
            "rate_limit_probability": 0.5,
            "error_probability": 0.1,
        })
        assert resp.status_code == 200
        assert resp.json()["code"] == 0

    async def test_update_config_defaults(self, client):
        resp = await client.post("/api/v1/admin/config", json={})
        assert resp.status_code == 200

    async def test_update_config_invalid_probability(self, client):
        resp = await client.post("/api/v1/admin/config", json={
            "rate_limit_probability": 1.5,
        })
        assert resp.status_code == 422


class TestTokenValidation:
    """Token 校验边界。"""

    async def test_list_with_invalid_bearer(self, client):
        resp = await client.get(
            "/api/v1/drive/list",
            params={"path": "/"},
            headers={"Authorization": "InvalidScheme token123"},
        )
        assert resp.status_code == 401

    async def test_download_with_empty_auth(self, client):
        resp = await client.get(
            "/api/v1/drive/download/f001",
            headers={"Authorization": ""},
        )
        assert resp.status_code == 401