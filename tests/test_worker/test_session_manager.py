"""SessionManager 单元测试 — 账号获取、401/429 切换、释放、并发锁。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from worker.core.session_manager import SessionManager


def _mock_response(data=None, status=200):
    resp = MagicMock(spec=httpx.Response)
    resp.status_code = status
    resp.json.return_value = {"data": data or {}}
    return resp


@pytest.fixture
def mock_http():
    return AsyncMock(spec=httpx.AsyncClient)


@pytest.fixture
def mgr(mock_http):
    with patch("worker.core.session_manager.get_config") as mock_config:
        cfg = MagicMock()
        cfg.service.account_manager_url = "http://am:8001"
        cfg.worker.worker_id = "worker-1"
        mock_config.return_value = cfg
        yield SessionManager(mock_http)


class TestSessionManager:

    @patch("worker.core.session_manager.async_http_post")
    async def test_acquire_success(self, mock_post, mgr):
        account = {"id": 1, "username": "alice"}
        mock_post.return_value = _mock_response(data=account)

        result = await mgr.acquire()

        assert result == account
        assert mgr.account_id == 1
        assert mgr.token == "mock-token-alice"

    @patch("worker.core.session_manager.async_http_post")
    @patch("worker.core.session_manager.asyncio.sleep", new_callable=AsyncMock)
    async def test_acquire_retries_on_404(self, mock_sleep, mock_post, mgr):
        account = {"id": 1, "username": "alice"}
        mock_post.side_effect = [
            _mock_response(status=404),
            _mock_response(data=account),
        ]

        result = await mgr.acquire()
        assert result["id"] == 1
        assert mock_post.call_count == 2

    @patch("worker.core.session_manager.async_http_post")
    @patch("worker.core.session_manager.asyncio.sleep", new_callable=AsyncMock)
    async def test_acquire_fails_after_max_retries(self, mock_sleep, mock_post, mgr):
        mock_post.return_value = _mock_response(status=404)

        with pytest.raises(RuntimeError, match="无法获取可用账号"):
            await mgr.acquire()

    @patch("worker.core.session_manager.async_http_post")
    async def test_handle_401_switches_account(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        new_account = {"id": 2, "username": "bob"}
        mock_post.return_value = _mock_response(
            data={"new_account": new_account},
        )

        result = await mgr.handle_401()

        assert result == new_account
        assert mgr.account_id == 2

    @patch("worker.core.session_manager.async_http_post")
    async def test_handle_401_no_replacement(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        mock_post.return_value = _mock_response(data={})

        result = await mgr.handle_401()

        assert result is None
        assert mgr._account is None

    async def test_handle_401_with_no_account(self, mgr):
        result = await mgr.handle_401()
        assert result is None

    @patch("worker.core.session_manager.async_http_post")
    async def test_handle_429_switches_account(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        new_account = {"id": 3, "username": "charlie"}
        mock_post.return_value = _mock_response(
            data={"new_account": new_account},
        )

        result = await mgr.handle_429()

        assert result == new_account
        assert mgr.account_id == 3

    @patch("worker.core.session_manager.async_http_post")
    async def test_handle_429_no_replacement(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        mock_post.return_value = _mock_response(data={})

        result = await mgr.handle_429()
        assert result is None
        assert mgr._account is None

    @patch("worker.core.session_manager.async_http_post")
    async def test_release_account(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        mock_post.return_value = _mock_response()

        await mgr.release_account()

        assert mgr._account is None
        mock_post.assert_called_once()

    async def test_release_account_when_none(self, mgr):
        await mgr.release_account()
        assert mgr._account is None

    @patch("worker.core.session_manager.async_http_post")
    async def test_release_account_handles_error(self, mock_post, mgr):
        mgr._account = {"id": 1, "username": "alice"}
        mock_post.side_effect = Exception("network error")

        await mgr.release_account()
        assert mgr._account is None

    def test_token_with_no_account(self, mgr):
        assert mgr.token is None

    def test_account_id_with_no_account(self, mgr):
        assert mgr.account_id is None

    @patch("worker.core.session_manager.async_http_post")
    async def test_concurrent_handle_401_uses_lock(self, mock_post, mgr):
        """验证并发 401 处理的 double-checked locking。"""
        mgr._account = {"id": 1, "username": "alice"}
        new_account = {"id": 2, "username": "bob"}

        call_count = 0

        async def delayed_post(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            await asyncio.sleep(0.05)
            if call_count == 1:
                return _mock_response(data={"new_account": new_account})
            return _mock_response(data={})

        mock_post.side_effect = delayed_post

        results = await asyncio.gather(
            mgr.handle_401(),
            mgr.handle_401(),
        )

        non_none = [r for r in results if r is not None]
        assert len(non_none) <= 1
