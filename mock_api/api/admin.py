"""MockAPI 管理接口 — 控制异常模拟参数。"""

from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel, Field

from mock_api.core.token_manager import get_token_manager

router = APIRouter(prefix="/api/v1/admin", tags=["admin"])


class AdminConfigRequest(BaseModel):
    fail_after_n_requests: int = Field(default=0, ge=0)
    rate_limit_probability: float = Field(default=0.0, ge=0.0, le=1.0)
    error_probability: float = Field(default=0.0, ge=0.0, le=1.0)


@router.post("/config")
async def update_config(req: AdminConfigRequest) -> dict:
    """更新异常模拟配置。"""
    mgr = get_token_manager()
    mgr.configure(
        fail_after_n_requests=req.fail_after_n_requests,
        rate_limit_probability=req.rate_limit_probability,
        error_probability=req.error_probability,
    )
    return {"code": 0, "message": "配置已更新"}
