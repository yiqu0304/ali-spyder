"""目录扫描执行器 — 调用 MockAPI 目录列表，发现子任务，完整状态机 + 重试。"""

from __future__ import annotations

import time

from loguru import logger
from sqlalchemy import update

from shared.config import get_config
from shared.enums.task_status import TaskStatus
from shared.http_client import async_http_get
from shared.messages.task_message import RuleSnapshot, TaskMessage
from shared.models.base import get_db_session
from shared.models.task import Task
from worker.core.metrics import (
    DEDUP_HITS_TOTAL,
    SERVICE,
    TASK_DURATION,
    TASK_EXECUTION_TOTAL,
)
from worker.core.retry import FatalError, RetryError, with_retry
from worker.executors.base import BaseExecutor


class ScanExecutor(BaseExecutor):
    """扫描目录，发现子目录和文件后创建新任务并发布到 MQ。"""

    async def execute(self, message: TaskMessage) -> bool:
        """执行目录扫描（含重试包装）。"""
        start = time.monotonic()
        try:
            result = await with_retry(self._do_scan, message, task_type="scan")
            duration = time.monotonic() - start
            TASK_DURATION.labels(service=SERVICE, task_type="scan").observe(duration)
            TASK_EXECUTION_TOTAL.labels(service=SERVICE, task_type="scan", status="success").inc()
            return result
        except (RetryError, FatalError) as e:
            duration = time.monotonic() - start
            TASK_DURATION.labels(service=SERVICE, task_type="scan").observe(duration)
            TASK_EXECUTION_TOTAL.labels(service=SERVICE, task_type="scan", status="failed").inc()
            logger.error("目录扫描最终失败", task_id=message.task_id, error=str(e))
            await self._mark_failed(message.task_id, str(e))
            return False

    async def _do_scan(self, message: TaskMessage) -> bool:
        """实际扫描逻辑（可被 with_retry 包装）。"""
        rule = message.rule_snapshot
        target_path = message.target_path
        worker_id = get_config().worker.worker_id

        root_prefix = rule.root_path.rstrip("/")
        if not target_path.startswith(root_prefix):
            logger.error(
                "目标路径不在根目录范围内",
                target_path=target_path, root_path=rule.root_path,
            )
            await self._mark_failed(message.task_id, f"路径越界: {target_path} 不在 {rule.root_path} 下")
            return False
        relative_part = target_path[len(root_prefix):]
        current_depth = relative_part.count("/")
        if current_depth > rule.max_depth:
            logger.warning(
                "目录深度超过 max_depth，跳过递归",
                path=target_path, depth=current_depth, max_depth=rule.max_depth,
            )
            await self._mark_success(message.task_id, worker_id)
            return True

        page = 1
        sub_task_count = 0
        batch_id = int(time.time())
        _MAX_AUTH_RETRIES = 3
        auth_retries = 0

        while True:
            mock_api_url = get_config().service.mock_api_url
            token = await self.get_token(message)

            resp = await async_http_get(
                self._http,
                f"{mock_api_url}/api/v1/drive/list",
                service="worker",
                target_service="mock_api",
                params={"path": target_path, "page": page, "page_size": 20},
                headers={"Authorization": f"Bearer {token}"},
            )

            if resp.status_code in (401, 429):
                auth_retries += 1
                if auth_retries > _MAX_AUTH_RETRIES:
                    raise FatalError(f"页级 auth 重试超限 ({resp.status_code})，已重试 {_MAX_AUTH_RETRIES} 次")
                switched = await self.handle_auth_error(resp.status_code)
                if switched:
                    continue
                raise FatalError(f"账号不可用 ({resp.status_code})")

            if resp.status_code != 200:
                raise RetryError(f"MockAPI 返回 {resp.status_code}")

            data = resp.json()["data"]

            for item in data["items"]:
                dedup_key = f"dedup:{rule.rule_id}:{batch_id}"
                is_dup = await self._dedup.is_duplicate_in_redis(dedup_key, item["path"])
                if is_dup:
                    DEDUP_HITS_TOTAL.labels(service=SERVICE, task_type="scan").inc()
                    continue

                task_type = "scan" if item["type"] == "folder" else "download"
                priority = 1 if task_type == "scan" else 0

                extra = {"priority": priority, "parent_task_id": message.task_id}
                if item["type"] == "file":
                    extra["file_id"] = item["id"]

                task_id = await self._dedup.try_insert_task(
                    task_type=task_type,
                    target_path=item["path"],
                    rule_id=rule.rule_id,
                    **extra,
                )

                if task_id is not None:
                    await self._dedup.mark_in_redis(dedup_key, item["path"])
                    sub_msg = TaskMessage(
                        task_id=task_id,
                        task_type=task_type,
                        target_path=item["path"],
                        file_id=item["id"] if item["type"] == "file" else None,
                        priority=priority,
                        parent_task_id=message.task_id,
                        rule_snapshot=RuleSnapshot(
                            rule_id=rule.rule_id,
                            account_id=rule.account_id,
                            root_path=rule.root_path,
                            max_depth=rule.max_depth,
                        ),
                    )
                    msg_id = await self._mq_producer.publish(sub_msg)
                    if msg_id:
                        await self._update_mq_msg_id(task_id, msg_id)
                    sub_task_count += 1

            await self._renew_watchdog()

            if not data["has_more"]:
                break
            page += 1

        await self._mark_success(message.task_id, worker_id)
        logger.info(
            "目录扫描完成",
            task_id=message.task_id, path=target_path, sub_tasks=sub_task_count,
        )
        return True

    async def _mark_success(self, task_id: int, worker_id: str) -> None:
        """标记任务成功。"""
        from sqlalchemy import func

        async with get_db_session() as session:
            await session.execute(
                update(Task).where(Task.id == task_id).values(
                    status=TaskStatus.SUCCESS, worker_id=worker_id, end_time=func.now(),
                ),
            )
            await session.commit()

    @staticmethod
    async def _update_mq_msg_id(task_id: int, mq_msg_id: str) -> None:
        """回写子任务的 MQ 消息 ID，防止 Scheduler 恢复时误判为未发布。"""
        try:
            async with get_db_session() as session:
                await session.execute(
                    update(Task).where(Task.id == task_id).values(mq_msg_id=mq_msg_id),
                )
                await session.commit()
        except Exception as e:
            logger.warning("回写 mq_msg_id 失败", task_id=task_id, error=str(e))

    async def _mark_failed(self, task_id: int, error_msg: str) -> None:
        """标记任务失败并递增 retry_count。"""
        from sqlalchemy import func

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
