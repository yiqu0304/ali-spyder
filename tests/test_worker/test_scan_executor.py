"""ScanExecutor 单元测试 — 目录扫描、子任务生成、认证重试、深度限制。"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage
from worker.executors.scan_executor import ScanExecutor


def _make_message(
    task_id=1, target_path="/", rule_id=10, account_id=1, max_depth=3,
) -> TaskMessage:
    return TaskMessage(
        task_id=task_id,
        task_type="scan",
        target_path=target_path,
        rule_snapshot=RuleSnapshot(
            rule_id=rule_id, account_id=account_id,
            root_path="/", max_depth=max_depth,
        ),
    )


def _mock_list_response(items, has_more=False, status=200):
    mock_resp = MagicMock(spec=httpx.Response)
    mock_resp.status_code = status
    mock_resp.json.return_value = {
        "data": {
            "items": items,
            "total": len(items),
            "has_more": has_more,
        },
    }
    return mock_resp


@pytest.fixture
def mock_deps():
    http = AsyncMock(spec=httpx.AsyncClient)
    mq = AsyncMock()
    mq.publish = AsyncMock(return_value="mock-msg-id")
    dedup = AsyncMock()
    dedup.is_duplicate_in_redis = AsyncMock(return_value=False)
    dedup.try_insert_task = AsyncMock(return_value=100)
    dedup.mark_in_redis = AsyncMock()
    session = AsyncMock()
    session.token = "mock-token-alice"
    return http, mq, dedup, session


class TestScanExecutor:

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_scan_root_directory(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps

        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        items = [
            {"id": "d001", "type": "folder", "path": "/docs"},
            {"id": "f001", "type": "file", "path": "/readme.txt"},
        ]
        mock_http_get.return_value = _mock_list_response(items)

        db_ctx = AsyncMock()
        db_session_obj = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=db_session_obj)
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        msg = _make_message()
        result = await executor.execute(msg)

        assert result is True
        assert dedup.try_insert_task.call_count == 2
        assert mq.publish.call_count == 2

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_depth_exceeded_skips_recursion(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        mock_config.return_value = cfg

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        msg = _make_message(target_path="/a/b/c/d", max_depth=2)
        result = await executor.execute(msg)

        assert result is True
        mock_http_get.assert_not_called()

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_path_outside_root_fails(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        mock_config.return_value = cfg

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        msg = _make_message(target_path="/outside/path")
        msg.rule_snapshot.root_path = "/safe"
        result = await executor.execute(msg)

        assert result is False

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_401_triggers_auth_retry(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        resp_401 = _mock_list_response([], status=401)
        mock_http_get.return_value = resp_401

        session.handle_401 = AsyncMock(return_value=None)

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        msg = _make_message()
        result = await executor.execute(msg)

        assert result is False

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_dedup_skips_duplicate_items(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        items = [{"id": "d001", "type": "folder", "path": "/docs"}]
        mock_http_get.return_value = _mock_list_response(items)
        dedup.is_duplicate_in_redis = AsyncMock(return_value=True)

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_message())

        assert result is True
        dedup.try_insert_task.assert_not_called()
        mq.publish.assert_not_called()

    @patch("worker.executors.scan_executor.get_db_session")
    @patch("worker.executors.scan_executor.async_http_get")
    @patch("worker.executors.scan_executor.get_config")
    async def test_500_raises_retry_error(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        mock_http_get.return_value = _mock_list_response([], status=500)

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = ScanExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_message())

        assert result is False
