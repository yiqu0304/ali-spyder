"""AccountManager 服务入口 — 账号管理 API + 冷却恢复 + /metrics。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from account_manager.api.accounts import router as accounts_router
from account_manager.api.accounts import set_pool
from account_manager.core.account_pool import AccountPool
from shared.config import get_config
from shared.logging_config import configure_logging
from shared.models.base import dispose_engine, init_engine

_pool: AccountPool | None = None
_recovery_task: asyncio.Task | None = None


async def _recovery_loop(pool: AccountPool) -> None:
    """后台定期恢复冷却账号和检测崩溃 Worker。"""
    while True:
        try:
            await pool.recover_cooling()
            await pool.recover_stuck_accounts()
        except Exception as e:
            from loguru import logger
            logger.error("账号恢复任务异常", error=str(e))
        await asyncio.sleep(10)


@asynccontextmanager
async def lifespan(application: FastAPI):
    global _pool, _recovery_task

    configure_logging(service_name="account_manager")

    from shared.tracing import init_tracing
    init_tracing(service_name="account_manager")

    await init_engine()

    from shared.models import Base
    from shared.models.base import get_engine
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    from loguru import logger as _log
    _log.info("数据库表自动初始化完成")

    redis_client = None
    try:
        import redis.asyncio as aioredis
        config = get_config()
        redis_client = aioredis.from_url(config.redis.url)
        await redis_client.ping()
    except Exception as e:
        from loguru import logger as _rlog
        _rlog.warning("Redis 连接失败，降级运行", error=str(e))
        redis_client = None

    _pool = AccountPool(redis_client=redis_client)
    set_pool(_pool)
    _recovery_task = asyncio.create_task(_recovery_loop(_pool))

    yield

    if _recovery_task:
        _recovery_task.cancel()
    if redis_client:
        await redis_client.close()
    await dispose_engine()


app = FastAPI(title="AccountManager - 账号管理服务", version="1.0.0", lifespan=lifespan)

from shared.tracing import instrument_fastapi
instrument_fastapi(app)

app.include_router(accounts_router)


@app.get("/health")
async def health() -> dict:
    db_ok = False
    redis_ok = False
    try:
        from shared.models.base import get_engine
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        pass
    if _pool and _pool._redis:
        try:
            await _pool._redis.ping()
            redis_ok = True
        except Exception:
            pass
    return {"status": "ok", "db_connected": db_ok, "redis_connected": redis_ok}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8001)
