"""MockAPI 登录认证路由。"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


class LoginRequest(BaseModel):
    username: str
    password: str


@router.post("/login")
async def login(req: LoginRequest) -> dict:
    """模拟登录，返回固定格式 Token。

    密码格式固定为 mock-password-{username}，Token 格式为 mock-token-{username}。
    """
    expected_password = f"mock-password-{req.username}"
    if req.password != expected_password:
        raise HTTPException(status_code=401, detail={"code": 401, "message": "用户名或密码错误"})

    return {
        "code": 0,
        "data": {
            "token": f"mock-token-{req.username}",
            "expires_in": 3600,
        },
    }
