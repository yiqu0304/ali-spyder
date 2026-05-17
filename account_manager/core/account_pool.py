"""账号池管理 — 分配/轮换/冷却 + CRUD 业务逻辑。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from loguru import logger
from sqlalchemy import select, text, update

from account_manager.core.metrics import (
    account_acquire_duration_seconds,
    account_acquire_total,
    account_cooling_events_total,
    account_invalid_events_total,
    account_pool_total,
    account_release_total,
)
from shared.enums.account_status import AccountStatus
from shared.models.account import Account
from shared.models.base import get_db_session


class AccountPool:
    """账号池，使用 DB 行级锁保证并发安全。"""

    def __init__(self, redis_client=None, cooling_seconds: int = 60) -> None:
        self._redis = redis_client
        self._cooling_seconds = cooling_seconds

    async def acquire(self, worker_id: str) -> dict | None:
        """为 Worker 分配一个可用账号（FOR UPDATE SKIP LOCKED）。

        Args:
            worker_id: 请求账号的 Worker ID。

        Returns:
            账号信息字典，无可用账号返回 None。
        """
        import time as _time
        _acquire_start = _time.monotonic()

        async with get_db_session() as session:
            result = await session.execute(
                text(
                    "SELECT id, username, token FROM accounts "
                    "WHERE status = 'available' "
                    "ORDER BY last_used_at ASC "
                    "LIMIT 1 "
                    "FOR UPDATE SKIP LOCKED"
                ),
            )
            row = result.fetchone()
            if row is None:
                account_acquire_total.labels(service="account_manager", result="no_available").inc()
                return None

            account_id, username, token = row
            await session.execute(
                update(Account)
                .where(Account.id == account_id)
                .values(
                    status=AccountStatus.IN_USE,
                    bound_worker_id=worker_id,
                    last_used_at=datetime.now(timezone.utc),
                ),
            )
            await session.commit()

        account_acquire_total.labels(service="account_manager", result="success").inc()
        account_acquire_duration_seconds.labels(service="account_manager").observe(_time.monotonic() - _acquire_start)
        logger.info("账号分配成功", account_id=account_id, worker_id=worker_id)
        return {"id": account_id, "username": username, "token": token}

    async def release(self, account_id: int, worker_id: str) -> bool:
        """释放绑定的账号（幂等操作）。"""
        async with get_db_session() as session:
            result = await session.execute(
                update(Account)
                .where(
                    Account.id == account_id,
                    Account.status == AccountStatus.IN_USE,
                    Account.bound_worker_id == worker_id,
                )
                .values(status=AccountStatus.AVAILABLE, bound_worker_id=None),
            )
            await session.commit()
        released = result.rowcount > 0
        if released:
            account_release_total.labels(service="account_manager").inc()
            logger.info("账号已释放", account_id=account_id, worker_id=worker_id)
        return released

    async def report(
        self, account_id: int, worker_id: str, event: str, reason: str = "",
    ) -> dict | None:
        """上报账号状态（失效/限流），自动分配新账号。

        Args:
            account_id: 账号 ID。
            worker_id: Worker ID。
            event: 事件类型（invalid / rate_limited）。
            reason: 原因描述。

        Returns:
            新分配的账号信息，无可用账号返回 None。
        """
        async with get_db_session() as session:
            if event == "invalid":
                await session.execute(
                    update(Account)
                    .where(Account.id == account_id)
                    .values(status=AccountStatus.INVALID, bound_worker_id=None, failure_count=Account.failure_count + 1),
                )
                account_invalid_events_total.labels(service="account_manager").inc()
                logger.warning("账号标记为失效", account_id=account_id, reason=reason)
            elif event == "rate_limited":
                cooling_until = datetime.now(timezone.utc) + timedelta(seconds=self._cooling_seconds)
                await session.execute(
                    update(Account)
                    .where(Account.id == account_id)
                    .values(
                        status=AccountStatus.COOLING,
                        bound_worker_id=None,
                        cooling_until=cooling_until,
                    ),
                )
                if self._redis:
                    try:
                        await self._redis.set(
                            f"account:cooling:{account_id}", "1", ex=self._cooling_seconds,
                        )
                    except Exception as e:
                        logger.warning("Redis 冷却标记失败", error=str(e))
                account_cooling_events_total.labels(service="account_manager").inc()
                logger.info("账号进入冷却", account_id=account_id, cooling_seconds=self._cooling_seconds)
            await session.commit()

        return await self.acquire(worker_id)

    async def recover_cooling(self) -> int:
        """恢复冷却到期的账号为可用状态。

        Returns:
            恢复的账号数量。
        """
        now = datetime.now(timezone.utc)
        async with get_db_session() as session:
            result = await session.execute(
                update(Account)
                .where(
                    Account.status == AccountStatus.COOLING,
                    Account.cooling_until <= now,
                )
                .values(status=AccountStatus.AVAILABLE, cooling_until=None),
            )
            await session.commit()

        if result.rowcount > 0:
            logger.info("冷却账号恢复", count=result.rowcount)
        return result.rowcount

    async def recover_stuck_accounts(self) -> int:
        """检测并释放 Redis 绑定 Key 已过期的 in_use 账号。

        Returns:
            释放的账号数量。
        """
        if self._redis is None:
            return 0

        recovered = 0
        async with get_db_session() as session:
            result = await session.execute(
                select(Account).where(Account.status == AccountStatus.IN_USE),
            )
            accounts = result.scalars().all()

        for account in accounts:
            key_exists = await self._redis.exists(f"account:bound:{account.id}")
            if not key_exists:
                async with get_db_session() as session:
                    await session.execute(
                        update(Account)
                        .where(Account.id == account.id, Account.status == AccountStatus.IN_USE)
                        .values(status=AccountStatus.AVAILABLE, bound_worker_id=None, failure_count=0),
                    )
                    await session.commit()
                logger.critical("账号绑定超时，自动释放", account_id=account.id)
                recovered += 1

        return recovered

    async def get_stats(self) -> dict:
        """获取账号池统计信息。"""
        async with get_db_session() as session:
            counts = {}
            for s in (AccountStatus.AVAILABLE, AccountStatus.IN_USE, AccountStatus.COOLING, AccountStatus.INVALID):
                result = await session.execute(
                    text("SELECT COUNT(*) FROM accounts WHERE status = :status"),
                    {"status": s},
                )
                counts[s] = result.scalar() or 0
            total = sum(counts.values())

        for status, count in counts.items():
            account_pool_total.labels(service="account_manager", status=status).set(count)

        return {"total": total, **counts}
