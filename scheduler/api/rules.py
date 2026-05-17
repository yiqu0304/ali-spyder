"""采集规则 CRUD API。"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError

from shared.models.base import get_db_session
from shared.models.crawl_rule import CrawlRule

router = APIRouter(prefix="/api/v1/rules", tags=["rules"])


class RuleCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    account_id: int = Field(gt=0)
    root_path: str = "/"
    max_depth: int = Field(default=10, ge=1, le=100)
    schedule_interval: int = Field(default=300, ge=10)


class RuleUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    root_path: str | None = None
    max_depth: int | None = Field(default=None, ge=1, le=100)
    schedule_interval: int | None = Field(default=None, ge=10)
    is_active: bool | None = None


@router.get("")
async def list_rules() -> dict:
    async with get_db_session() as session:
        result = await session.execute(select(CrawlRule))
        rules = result.scalars().all()
    return {
        "code": 0,
        "data": [
            {
                "id": r.id,
                "name": r.name,
                "account_id": r.account_id,
                "root_path": r.root_path,
                "max_depth": r.max_depth,
                "schedule_interval": r.schedule_interval,
                "is_active": r.is_active,
                "last_run_at": r.last_run_at.isoformat() if r.last_run_at else None,
            }
            for r in rules
        ],
    }


@router.post("", status_code=201)
async def create_rule(req: RuleCreateRequest) -> dict:
    async with get_db_session() as session:
        rule = CrawlRule(
            name=req.name,
            account_id=req.account_id,
            root_path=req.root_path,
            max_depth=req.max_depth,
            schedule_interval=req.schedule_interval,
        )
        session.add(rule)
        await session.commit()
        await session.refresh(rule)
    return {"code": 0, "data": {"id": rule.id, "name": rule.name}}


@router.put("/{rule_id}")
async def update_rule(rule_id: int, req: RuleUpdateRequest) -> dict:
    values = {k: v for k, v in req.model_dump().items() if v is not None}
    if not values:
        raise HTTPException(status_code=400, detail="无更新字段")
    async with get_db_session() as session:
        result = await session.execute(
            update(CrawlRule).where(CrawlRule.id == rule_id).values(**values),
        )
        await session.commit()
        if result.rowcount == 0:
            raise HTTPException(status_code=404, detail="规则不存在")
    return {"code": 0}


@router.delete("/{rule_id}")
async def delete_rule(rule_id: int) -> dict:
    async with get_db_session() as session:
        from sqlalchemy import text

        fk_check = await session.execute(
            text("SELECT COUNT(*) FROM tasks WHERE rule_id = :id AND status IN ('init', 'running')"),
            {"id": rule_id},
        )
        if (fk_check.scalar() or 0) > 0:
            raise HTTPException(
                status_code=409,
                detail={"code": 409, "message": "规则有进行中的任务（INIT/RUNNING），无法删除"},
            )

        try:
            result = await session.execute(
                delete(CrawlRule).where(CrawlRule.id == rule_id),
            )
            await session.commit()
        except IntegrityError:
            raise HTTPException(
                status_code=409,
                detail={"code": 409, "message": "规则有关联的任务记录，无法删除"},
            )
        if result.rowcount == 0:
            raise HTTPException(status_code=404, detail="规则不存在")
    return {"code": 0}
