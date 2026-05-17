"""集成测试 conftest — 确保 Docker Compose 服务就绪。"""

from __future__ import annotations

import asyncio
import os

import httpx
import pytest

MOCK_API_URL = os.environ.get("MOCK_API_URL", "http://localhost:8000")
ACCOUNT_MANAGER_URL = os.environ.get("ACCOUNT_MANAGER_URL", "http://localhost:8001")
SCHEDULER_URL = os.environ.get("SCHEDULER_URL", "http://localhost:8002")

MAX_WAIT = 60
POLL_INTERVAL = 2


async def _wait_for_service(url: str, label: str, timeout: int = MAX_WAIT) -> None:
    """等待服务健康检查通过。"""
    deadline = asyncio.get_event_loop().time() + timeout
    async with httpx.AsyncClient(timeout=5) as client:
        while asyncio.get_event_loop().time() < deadline:
            try:
                resp = await client.get(f"{url}/health")
                if resp.status_code == 200:
                    return
            except (httpx.ConnectError, httpx.ReadTimeout):
                pass
            await asyncio.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{label} ({url}/health) 未在 {timeout}s 内就绪")


@pytest.fixture(scope="session")
def event_loop():
    """使用 session 级事件循环。"""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session", autouse=True)
async def ensure_services_ready():
    """等待所有服务就绪后再运行集成测试。"""
    await _wait_for_service(MOCK_API_URL, "MockAPI")
    await _wait_for_service(ACCOUNT_MANAGER_URL, "AccountManager")
    await _wait_for_service(SCHEDULER_URL, "Scheduler")


@pytest.fixture
async def api():
    """提供包含各服务 URL 的 httpx 客户端。"""
    async with httpx.AsyncClient(timeout=30) as client:
        yield {
            "client": client,
            "mock_api": MOCK_API_URL,
            "account_manager": ACCOUNT_MANAGER_URL,
            "scheduler": SCHEDULER_URL,
        }
