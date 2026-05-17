"""任务查询与管理 API。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import APIRouter, Query
from sqlalchemy import func, select, text

from shared.models.base import get_db_session
from shared.models.task import Task

if TYPE_CHECKING:
    from scheduler.core.scheduler import TaskScheduler

router = APIRouter(prefix="/api/v1/tasks", tags=["tasks"])

_scheduler_ref: TaskScheduler | None = None


def set_scheduler(scheduler: TaskScheduler) -> None:
    """注入 TaskScheduler 引用供手动触发使用。"""
    global _scheduler_ref
    _scheduler_ref = scheduler


@router.get("")
async def list_tasks(
    status: str | None = Query(None),
    task_type: str | None = Query(None),
    rule_id: int | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
) -> dict:
    """查询任务列表（支持分页和过滤）。"""
    async with get_db_session() as session:
        query = select(Task)
        count_query = select(func.count()).select_from(Task)

        if status:
            query = query.where(Task.status == status)
            count_query = count_query.where(Task.status == status)
        if task_type:
            query = query.where(Task.task_type == task_type)
            count_query = count_query.where(Task.task_type == task_type)
        if rule_id:
            query = query.where(Task.rule_id == rule_id)
            count_query = count_query.where(Task.rule_id == rule_id)

        total = (await session.execute(count_query)).scalar() or 0
        query = query.offset((page - 1) * page_size).limit(page_size)
        result = await session.execute(query)
        tasks = result.scalars().all()

    return {
        "code": 0,
        "data": {
            "items": [
                {
                    "id": t.id,
                    "task_type": t.task_type,
                    "target_path": t.target_path,
                    "status": t.status,
                    "priority": t.priority,
                    "account_id": t.account_id,
                    "worker_id": t.worker_id,
                    "retry_count": t.retry_count,
                    "error_msg": t.error_msg,
                    "created_at": t.created_at.isoformat() if t.created_at else None,
                }
                for t in tasks
            ],
            "total": total,
            "page": page,
        },
    }


@router.get("/stats")
async def task_stats() -> dict:
    """任务统计概览（Web 看板用）。"""
    async with get_db_session() as session:
        total = (await session.execute(select(func.count()).select_from(Task))).scalar() or 0

        status_counts = {}
        for s in ("init", "running", "success", "failed"):
            cnt = (
                await session.execute(
                    select(func.count()).select_from(Task).where(Task.status == s),
                )
            ).scalar() or 0
            status_counts[s] = cnt

        type_counts = {}
        for t in ("scan", "download"):
            cnt = (
                await session.execute(
                    select(func.count()).select_from(Task).where(Task.task_type == t),
                )
            ).scalar() or 0
            type_counts[t] = cnt

        success_rate = status_counts["success"] / total if total > 0 else 0.0

        avg_result = await session.execute(
            text(
                "SELECT AVG(TIMESTAMPDIFF(SECOND, start_time, end_time))"
                " FROM tasks"
                " WHERE status = 'success' AND start_time IS NOT NULL AND end_time IS NOT NULL"
            ),
        )
        avg_duration_ms = round(float(avg_result.scalar() or 0) * 1000, 1)

    return {
        "code": 0,
        "data": {
            "total": total,
            "by_status": status_counts,
            "by_type": type_counts,
            "success_rate": round(success_rate, 4),
            "avg_duration_ms": avg_duration_ms,
        },
    }


@router.post("/trigger")
async def trigger_tasks(rule_id: int | None = None) -> dict:
    """手动触发一次采集（可按规则 ID 过滤）。"""
    if _scheduler_ref is None:
        return {"code": 500, "message": "调度器未初始化"}
    count = await _scheduler_ref.trigger_once(rule_id=rule_id)
    return {"code": 0, "data": {"triggered_count": count, "rule_id": rule_id}}
