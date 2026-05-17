"""看门狗 — AccountWatchdog（Redisson 模式）+ TaskWatchdog。"""

from __future__ import annotations

import asyncio

from loguru import logger

from shared.config import get_config


class AccountWatchdog:
    """账号绑定看门狗，定期续期 Redis Key 防止 Worker 崩溃后账号锁死。"""

    def __init__(self, redis_client, account_id: int) -> None:
        self._redis = redis_client
        self._account_id = account_id
        self._config = get_config().worker
        self._task: asyncio.Task | None = None
        self._running = False

    async def start(self) -> None:
        """设置初始 Key 并启动后台续期循环。"""
        key = f"account:bound:{self._account_id}"
        await self._redis.set(key, self._config.worker_id, ex=self._config.account_bind_ttl)
        self._running = True
        self._task = asyncio.create_task(self._renewal_loop())
        logger.info("AccountWatchdog 启动", account_id=self._account_id, ttl=self._config.account_bind_ttl)

    async def _renewal_loop(self) -> None:
        """每 renewal_interval 秒续期一次。"""
        key = f"account:bound:{self._account_id}"
        interval = self._config.account_renewal_interval
        while self._running:
            await asyncio.sleep(interval)
            if not self._running:
                break
            try:
                await self._redis.expire(key, self._config.account_bind_ttl)
            except Exception as e:
                logger.warning("AccountWatchdog 续期失败", error=str(e))

    async def stop(self) -> None:
        """停止续期并删除 Key。"""
        self._running = False
        if self._task:
            self._task.cancel()
        try:
            await self._redis.delete(f"account:bound:{self._account_id}")
        except Exception as e:
            logger.warning("AccountWatchdog Key 删除失败", account_id=self._account_id, error=str(e))
        logger.info("AccountWatchdog 停止", account_id=self._account_id)


class TaskWatchdog:
    """任务执行看门狗，防止长任务被 Scheduler 误判超时。"""

    def __init__(self, redis_client, task_id: int) -> None:
        self._redis = redis_client
        self._task_id = task_id
        self._ttl = get_config().worker.task_alive_ttl

    async def start(self) -> None:
        """设置任务存活 Key。"""
        if self._redis:
            await self._redis.set(f"task:alive:{self._task_id}", "1", ex=self._ttl)

    async def renew(self) -> None:
        """续期任务存活 Key（每个分页/分片后调用）。"""
        if self._redis:
            try:
                await self._redis.expire(f"task:alive:{self._task_id}", self._ttl)
            except Exception as e:
                logger.warning("TaskWatchdog 续期失败", task_id=self._task_id, error=str(e))

    async def stop(self) -> None:
        """任务完成后删除 Key。"""
        if self._redis:
            try:
                await self._redis.delete(f"task:alive:{self._task_id}")
            except Exception as e:
                logger.warning("TaskWatchdog Key 删除失败", task_id=self._task_id, error=str(e))
