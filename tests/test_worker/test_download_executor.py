"""DownloadExecutor 单元测试 — 文件下载、认证处理、缺失 file_id。"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage
from worker.executors.download_executor import DownloadExecutor


def _make_download_msg(task_id=1, file_id="f001", account_id=1) -> TaskMessage:
    return TaskMessage(
        task_id=task_id,
        task_type="download",
        target_path="/docs/readme.txt",
        file_id=file_id,
        rule_snapshot=RuleSnapshot(
            rule_id=10, account_id=account_id,
            root_path="/", max_depth=3,
        ),
    )


def _mock_download_response(file_data=None, status=200):
    mock_resp = MagicMock(spec=httpx.Response)
    mock_resp.status_code = status
    if file_data is None:
        file_data = {
            "file_id": "f001",
            "file_name": "readme.txt",
            "file_path": "/docs/readme.txt",
            "file_size": 1024,
            "mime_type": "text/plain",
        }
    mock_resp.json.return_value = {"data": file_data}
    return mock_resp


@pytest.fixture
def mock_deps():
    http = AsyncMock(spec=httpx.AsyncClient)
    mq = AsyncMock()
    dedup = AsyncMock()
    session = AsyncMock()
    session.token = "mock-token-alice"
    return http, mq, dedup, session


class TestDownloadExecutor:

    @patch("worker.executors.download_executor.get_db_session")
    @patch("worker.executors.download_executor.async_http_get")
    @patch("worker.executors.download_executor.get_config")
    async def test_successful_download(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        mock_http_get.return_value = _mock_download_response()

        db_session_obj = AsyncMock()
        db_session_obj.execute = AsyncMock()
        db_session_obj.begin = MagicMock()
        begin_ctx = AsyncMock()
        begin_ctx.__aenter__ = AsyncMock(return_value=None)
        begin_ctx.__aexit__ = AsyncMock(return_value=False)
        db_session_obj.begin.return_value = begin_ctx

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=db_session_obj)
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = DownloadExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_download_msg())

        assert result is True
        assert db_session_obj.execute.call_count == 2

    @patch("worker.executors.download_executor.get_db_session")
    @patch("worker.executors.download_executor.async_http_get")
    @patch("worker.executors.download_executor.get_config")
    async def test_missing_file_id_fails(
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

        executor = DownloadExecutor(http, mq, dedup, session)
        msg = _make_download_msg(file_id=None)
        result = await executor.execute(msg)

        assert result is False

    @patch("worker.executors.download_executor.get_db_session")
    @patch("worker.executors.download_executor.async_http_get")
    @patch("worker.executors.download_executor.get_config")
    async def test_404_file_not_found(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        mock_http_get.return_value = _mock_download_response(status=404)

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = DownloadExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_download_msg())

        assert result is False

    @patch("worker.executors.download_executor.get_db_session")
    @patch("worker.executors.download_executor.async_http_get")
    @patch("worker.executors.download_executor.get_config")
    async def test_401_with_switch_triggers_retry(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        mock_http_get.return_value = _mock_download_response(status=401)
        session.handle_401 = AsyncMock(return_value={"id": 2, "username": "bob"})

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = DownloadExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_download_msg())

        assert result is False

    @patch("worker.executors.download_executor.get_db_session")
    @patch("worker.executors.download_executor.async_http_get")
    @patch("worker.executors.download_executor.get_config")
    async def test_500_server_error_retries(
        self, mock_config, mock_http_get, mock_db_session, mock_deps,
    ):
        http, mq, dedup, session = mock_deps
        cfg = MagicMock()
        cfg.worker.worker_id = "w-1"
        cfg.service.mock_api_url = "http://mock:8000"
        mock_config.return_value = cfg

        mock_http_get.return_value = _mock_download_response(status=500)

        db_ctx = AsyncMock()
        db_ctx.__aenter__ = AsyncMock(return_value=AsyncMock())
        db_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db_session.return_value = db_ctx

        executor = DownloadExecutor(http, mq, dedup, session)
        result = await executor.execute(_make_download_msg())

        assert result is False
