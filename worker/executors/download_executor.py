"""文件下载执行器 — 调用 MockAPI 获取文件元数据，单事务写入 DB，完整状态机 + 重试。"""

from __future__ import annotations

import time

from loguru import logger
from sqlalchemy import func, text, update

from shared.config import get_config
from shared.enums.task_status import TaskStatus
from shared.http_client import async_http_get
from shared.messages.task_message import TaskMessage
from shared.models.base import get_db_session
from shared.models.task import Task
from worker.core.metrics import (
    SERVICE,
    TASK_DURATION,
    TASK_EXECUTION_TOTAL,
)
from worker.core.retry import FatalError, RetryError, with_retry
from worker.executors.base import BaseExecutor


class DownloadExecutor(BaseExecutor):
    """下载文件元数据，单事务写入 FileRecord + 更新 Task 状态，含重试。"""

    async def execute(self, message: TaskMessage) -> bool:
        """执行文件下载（含重试包装）。"""
        start = time.monotonic()
        try:
            result = await with_retry(self._do_download, message, task_type="download")
            duration = time.monotonic() - start
            TASK_DURATION.labels(service=SERVICE, task_type="download").observe(duration)
            TASK_EXECUTION_TOTAL.labels(service=SERVICE, task_type="download", status="success").inc()
            return result
        except (RetryError, FatalError) as e:
            duration = time.monotonic() - start
            TASK_DURATION.labels(service=SERVICE, task_type="download").observe(duration)
            TASK_EXECUTION_TOTAL.labels(service=SERVICE, task_type="download", status="failed").inc()
            logger.error("文件下载最终失败", task_id=message.task_id, error=str(e))
            await self._mark_failed(message.task_id, str(e))
            return False

    async def _do_download(self, message: TaskMessage) -> bool:
        """实际下载逻辑（可被 with_retry 包装）。"""
        worker_id = get_config().worker.worker_id
        file_id = message.file_id

        if not file_id:
            raise FatalError("download 任务缺少 file_id")

        mock_api_url = get_config().service.mock_api_url
        token = await self.get_token(message)

        resp = await async_http_get(
            self._http,
            f"{mock_api_url}/api/v1/drive/download/{file_id}",
            service="worker",
            target_service="mock_api",
            headers={"Authorization": f"Bearer {token}"},
        )

        if resp.status_code in (401, 429):
            switched = await self.handle_auth_error(resp.status_code)
            if switched:
                raise RetryError(f"账号已切换，需重试 ({resp.status_code})")
            raise FatalError(f"账号不可用且无法切换 ({resp.status_code})")

        if resp.status_code == 404:
            raise FatalError(f"文件不存在: {file_id}")

        if resp.status_code != 200:
            raise RetryError(f"MockAPI 返回 {resp.status_code}")

        file_data = resp.json()["data"]
        await self._renew_watchdog()
        account_id = message.rule_snapshot.account_id

        async with get_db_session() as session:
            async with session.begin():
                await session.execute(
                    text(
                        "INSERT INTO file_records "
                        "(file_id, file_name, file_path, file_size, mime_type, "
                        "download_status, account_id, task_id) "
                        "VALUES (:file_id, :file_name, :file_path, :file_size, :mime_type, "
                        "'downloaded', :account_id, :task_id) "
                        "ON DUPLICATE KEY UPDATE "
                        "download_status='downloaded', account_id=:account_id"
                    ),
                    {
                        "file_id": file_data["file_id"],
                        "file_name": file_data["file_name"],
                        "file_path": file_data["file_path"],
                        "file_size": file_data["file_size"],
                        "mime_type": file_data.get("mime_type", ""),
                        "account_id": account_id,
                        "task_id": message.task_id,
                    },
                )
                await session.execute(
                    update(Task).where(Task.id == message.task_id).values(
                        status=TaskStatus.SUCCESS, worker_id=worker_id, end_time=func.now(),
                    ),
                )

        logger.info(
            "文件元数据采集完成",
            task_id=message.task_id, file_id=file_id, file_name=file_data["file_name"],
        )
        return True

    async def _mark_failed(self, task_id: int, error_msg: str) -> None:
        """标记任务失败并递增 retry_count。"""
        worker_id = get_config().worker.worker_id
        try:
            async with get_db_session() as session:
                await session.execute(
                    update(Task).where(Task.id == task_id).values(
                        status=TaskStatus.FAILED, worker_id=worker_id,
                        error_msg=error_msg[:500], end_time=func.now(),
                        retry_count=Task.retry_count + 1,
                    ),
                )
                await session.commit()
        except Exception as e:
            logger.error("标记任务失败时 DB 异常", task_id=task_id, error=str(e))
