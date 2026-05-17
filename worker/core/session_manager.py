"""账号会话管理 — per-Worker 绑定，401 切换，429 上报，HTTP 调用带 Prometheus 打点。"""

from __future__ import annotations

import asyncio

import httpx
from loguru import logger

from shared.config import get_config
from shared.http_client import async_http_post


class SessionManager:
    """管理 Worker 与账号的绑定关系。"""

    def __init__(self, http_client: httpx.AsyncClient) -> None:
        self._http = http_client
        self._config = get_config()
        self._account: dict | None = None
        self._lock = asyncio.Lock()

    @property
    def token(self) -> str | None:
        if self._account:
            return f"mock-token-{self._account['username']}"
        return None

    @property
    def account_id(self) -> int | None:
        return self._account["id"] if self._account else None

    async def acquire(self) -> dict:
        """从 AccountManager 获取可用账号。

        Returns:
            账号信息字典。

        Raises:
            RuntimeError: 无可用账号。
        """
        url = f"{self._config.service.account_manager_url}/api/v1/accounts/acquire"
        worker_id = self._config.worker.worker_id

        for attempt in range(30):
            try:
                resp = await async_http_post(
                    self._http, url,
                    service="worker", target_service="account_manager",
                    json={"worker_id": worker_id},
                )
                if resp.status_code == 200:
                    self._account = resp.json()["data"]
                    logger.info("账号绑定成功", account_id=self._account["id"], worker_id=worker_id)
                    return self._account
                if resp.status_code == 404:
                    logger.warning("无可用账号，等待重试", attempt=attempt + 1)
            except Exception as e:
                logger.warning("AccountManager 连接失败", error=str(e), attempt=attempt + 1)

            delay = min(2 ** min(attempt, 5), 30)
            await asyncio.sleep(delay)

        raise RuntimeError("无法获取可用账号")

    async def handle_401(self) -> dict | None:
        """处理 Token 过期，切换新账号（double-checked locking）。"""
        async with self._lock:
            if self._account is None:
                return None

            url = f"{self._config.service.account_manager_url}/api/v1/accounts/{self._account['id']}/report"
            resp = await async_http_post(
                self._http, url,
                service="worker", target_service="account_manager",
                json={
                    "worker_id": self._config.worker.worker_id,
                    "event": "invalid",
                    "reason": "Token 过期 (401)",
                },
            )
            if resp.status_code == 200:
                new_account = resp.json()["data"].get("new_account")
                if new_account:
                    self._account = new_account
                    logger.info("账号切换成功", new_account_id=new_account["id"])
                    return new_account
                logger.warning("无可用替代账号")
                self._account = None
            return None

    async def handle_429(self) -> dict | None:
        """处理限流，冷却当前账号并获取新账号。"""
        async with self._lock:
            if self._account is None:
                return None

            url = f"{self._config.service.account_manager_url}/api/v1/accounts/{self._account['id']}/report"
            resp = await async_http_post(
                self._http, url,
                service="worker", target_service="account_manager",
                json={
                    "worker_id": self._config.worker.worker_id,
                    "event": "rate_limited",
                    "reason": "请求频率过高 (429)",
                },
            )
            if resp.status_code == 200:
                new_account = resp.json()["data"].get("new_account")
                if new_account:
                    self._account = new_account
                    return new_account
                self._account = None
            return None

    async def release_account(self) -> None:
        """释放当前绑定的账号。"""
        if self._account is None:
            return
        url = f"{self._config.service.account_manager_url}/api/v1/accounts/{self._account['id']}/release"
        try:
            await async_http_post(
                self._http, url,
                service="worker", target_service="account_manager",
                json={"worker_id": self._config.worker.worker_id},
            )
            logger.info("账号已释放", account_id=self._account["id"])
        except Exception as e:
            logger.warning("账号释放失败", error=str(e))
        finally:
            self._account = None
