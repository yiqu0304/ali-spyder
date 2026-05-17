"""MockAPI 文件和目录操作路由。"""

from __future__ import annotations

import time

from fastapi import APIRouter, Header, HTTPException, Query

from mock_api.core.fake_drive import get_fake_drive
from mock_api.core.metrics import (
    mockapi_request_duration_seconds,
    mockapi_requests_total,
    mockapi_simulated_errors_total,
)

router = APIRouter(prefix="/api/v1/drive", tags=["drive"])


def _validate_token(authorization: str | None) -> str:
    """校验 Bearer Token 并返回 token 值。"""
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail={"code": 401, "message": "缺少认证信息"})
    return authorization[7:]


@router.get("/list")
async def list_directory(
    path: str = Query(..., description="目录路径"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    authorization: str | None = Header(None),
) -> dict:
    """列出目录内容（支持分页）。"""
    start = time.monotonic()
    token = _validate_token(authorization)

    from mock_api.core.token_manager import get_token_manager
    mgr = get_token_manager()
    try:
        mgr.check_token(token)
    except HTTPException as e:
        mockapi_simulated_errors_total.labels(service="mock_api", error_type=str(e.status_code)).inc()
        mockapi_requests_total.labels(service="mock_api", endpoint="list", method="GET", status_code=str(e.status_code)).inc()
        raise

    drive = get_fake_drive()
    try:
        data = drive.list_dir(path, page=page, page_size=page_size)
    except FileNotFoundError:
        mockapi_requests_total.labels(service="mock_api", endpoint="list", method="GET", status_code="404").inc()
        raise HTTPException(status_code=404, detail={"code": 404, "message": f"目录不存在: {path}"})

    duration = time.monotonic() - start
    mockapi_requests_total.labels(service="mock_api", endpoint="list", method="GET", status_code="200").inc()
    mockapi_request_duration_seconds.labels(service="mock_api", endpoint="list", method="GET").observe(duration)
    return {"code": 0, "data": data}


@router.get("/download/{file_id}")
async def download_file(
    file_id: str,
    authorization: str | None = Header(None),
) -> dict:
    """获取文件元数据（模拟下载，不下载实际内容）。"""
    start = time.monotonic()
    token = _validate_token(authorization)

    from mock_api.core.token_manager import get_token_manager
    mgr = get_token_manager()
    try:
        mgr.check_token(token)
    except HTTPException as e:
        mockapi_simulated_errors_total.labels(service="mock_api", error_type=str(e.status_code)).inc()
        mockapi_requests_total.labels(service="mock_api", endpoint="download", method="GET", status_code=str(e.status_code)).inc()
        raise

    drive = get_fake_drive()
    try:
        data = drive.get_file(file_id)
    except FileNotFoundError:
        mockapi_requests_total.labels(service="mock_api", endpoint="download", method="GET", status_code="404").inc()
        raise HTTPException(status_code=404, detail={"code": 404, "message": "文件不存在"})

    duration = time.monotonic() - start
    mockapi_requests_total.labels(service="mock_api", endpoint="download", method="GET", status_code="200").inc()
    mockapi_request_duration_seconds.labels(service="mock_api", endpoint="download", method="GET").observe(duration)
    return {"code": 0, "data": data}
