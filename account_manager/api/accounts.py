"""AccountManager REST API — 账号 CRUD + 获取/释放/上报。"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError

from shared.enums.account_status import AccountStatus
from shared.models.account import Account
from shared.models.base import get_db_session

router = APIRouter(prefix="/api/v1/accounts", tags=["accounts"])

_pool = None


def set_pool(pool) -> None:
    global _pool
    _pool = pool


class AccountCreateRequest(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    token: str | None = None


class AccountUpdateRequest(BaseModel):
    username: str | None = None
    token: str | None = None


class AcquireRequest(BaseModel):
    worker_id: str


class ReleaseRequest(BaseModel):
    worker_id: str


class ReportRequest(BaseModel):
    worker_id: str
    event: Literal["invalid", "rate_limited"]
    reason: str = ""


@router.get("")
async def list_accounts() -> dict:
    async with get_db_session() as session:
        result = await session.execute(select(Account))
        accounts = result.scalars().all()
    return {
        "code": 0,
        "data": [
            {
                "id": a.id,
                "username": a.username,
                "status": a.status,
                "bound_worker_id": a.bound_worker_id,
                "failure_count": a.failure_count,
                "last_used_at": a.last_used_at.isoformat() if a.last_used_at else None,
            }
            for a in accounts
        ],
    }


@router.post("", status_code=201)
async def create_account(req: AccountCreateRequest) -> dict:
    async with get_db_session() as session:
        account = Account(username=req.username, token=req.token)
        session.add(account)
        await session.commit()
        await session.refresh(account)
    return {"code": 0, "data": {"id": account.id, "username": account.username, "status": AccountStatus.AVAILABLE}}


@router.put("/{account_id}")
async def update_account(account_id: int, req: AccountUpdateRequest) -> dict:
    values = {k: v for k, v in req.model_dump().items() if v is not None}
    if not values:
        raise HTTPException(status_code=400, detail="无更新字段")
    async with get_db_session() as session:
        result = await session.execute(
            update(Account).where(Account.id == account_id).values(**values),
        )
        await session.commit()
        if result.rowcount == 0:
            raise HTTPException(status_code=404, detail={"code": 404, "message": "账号不存在"})
        account = (await session.execute(select(Account).where(Account.id == account_id))).scalar_one()
    return {"code": 0, "data": {"id": account.id, "username": account.username}}


@router.delete("/{account_id}")
async def delete_account(account_id: int) -> dict:
    async with get_db_session() as session:
        from sqlalchemy import text

        fk_check_rules = await session.execute(
            text("SELECT COUNT(*) FROM crawl_rules WHERE account_id = :id"),
            {"id": account_id},
        )
        fk_check_tasks = await session.execute(
            text("SELECT COUNT(*) FROM tasks WHERE account_id = :id"),
            {"id": account_id},
        )
        if (fk_check_rules.scalar() or 0) > 0 or (fk_check_tasks.scalar() or 0) > 0:
            raise HTTPException(
                status_code=409,
                detail={"code": 409, "message": "账号有关联的采集规则或任务记录，无法删除"},
            )
        try:
            result = await session.execute(
                delete(Account).where(Account.id == account_id),
            )
            await session.commit()
        except IntegrityError:
            raise HTTPException(
                status_code=409,
                detail={"code": 409, "message": "账号有关联的采集规则或任务记录，无法删除"},
            )
        if result.rowcount == 0:
            raise HTTPException(status_code=404, detail="账号不存在")
    return {"code": 0, "message": "账号已删除"}


@router.post("/acquire")
async def acquire_account(req: AcquireRequest) -> dict:
    if _pool is None:
        raise HTTPException(status_code=500, detail="账号池未初始化")
    result = await _pool.acquire(req.worker_id)
    if result is None:
        raise HTTPException(status_code=404, detail={"code": 404, "message": "无可用账号"})
    return {"code": 0, "data": result}


@router.post("/{account_id}/release")
async def release_account(account_id: int, req: ReleaseRequest) -> dict:
    if _pool is None:
        raise HTTPException(status_code=500, detail="账号池未初始化")
    await _pool.release(account_id, req.worker_id)
    return {"code": 0, "message": "账号已释放"}


@router.post("/{account_id}/report")
async def report_account(account_id: int, req: ReportRequest) -> dict:
    if _pool is None:
        raise HTTPException(status_code=500, detail="账号池未初始化")
    new_account = await _pool.report(account_id, req.worker_id, req.event, req.reason)
    return {"code": 0, "data": {"new_account": new_account}}


@router.get("/stats")
async def account_stats() -> dict:
    if _pool is None:
        raise HTTPException(status_code=500, detail="账号池未初始化")
    stats = await _pool.get_stats()
    return {"code": 0, "data": stats}
