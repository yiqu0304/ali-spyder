"""Scheduler 服务入口 — 定时调度 + 断点恢复 + 任务管理 API + /metrics。"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response, Request
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from scheduler.api.dashboard import router as dashboard_router
from scheduler.api.rules import router as rules_router
from scheduler.api.tasks import router as tasks_router
from scheduler.api.tasks import set_scheduler
from scheduler.core.mq_producer import SchedulerMQProducer
from scheduler.core.recovery import RecoveryManager
from scheduler.core.scheduler import TaskScheduler
from scheduler.core.task_generator import TaskGenerator
from shared.logging_config import configure_logging
from shared.models.base import dispose_engine, init_engine

_start_time = time.time()
_task_scheduler: TaskScheduler | None = None


@asynccontextmanager
async def lifespan(application: FastAPI):
    global _task_scheduler

    configure_logging(service_name="scheduler")

    from shared.tracing import init_tracing
    init_tracing(service_name="scheduler")

    await init_engine()

    from shared.models import Base
    from shared.models.base import get_engine
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    from loguru import logger as _log
    _log.info("数据库表自动初始化完成")

    from shared.config import get_config
    config = get_config()

    redis_client = None
    try:
        import redis.asyncio as aioredis
        redis_client = aioredis.from_url(config.redis.url)
        await redis_client.ping()
    except Exception as e:
        from loguru import logger as _rlog
        _rlog.warning("Redis 连接失败，降级运行（去重/看门狗不可用）", error=str(e))
        redis_client = None

    producer = SchedulerMQProducer()
    await producer.start()

    recovery = RecoveryManager(mq_producer=producer, redis_client=redis_client)
    recovered = await recovery.recover()
    from loguru import logger
    logger.info("启动断点恢复完成", recovered_tasks=recovered)

    generator = TaskGenerator(mq_producer=producer, redis_client=redis_client)
    scheduler_config = config.scheduler

    _task_scheduler = TaskScheduler(task_generator=generator)
    _task_scheduler.start(interval_seconds=scheduler_config.schedule_interval)
    set_scheduler(_task_scheduler)

    yield

    _task_scheduler.shutdown()
    await producer.shutdown()
    if redis_client:
        await redis_client.close()
    await dispose_engine()


app = FastAPI(title="Scheduler - 任务调度服务", version="1.0.0", lifespan=lifespan)

from shared.tracing import instrument_fastapi
instrument_fastapi(app)

app.include_router(rules_router)
app.include_router(tasks_router)
app.include_router(dashboard_router)


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "uptime_seconds": round(time.time() - _start_time, 1),
        "scheduler_running": _task_scheduler.is_running if _task_scheduler else False,
    }


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/v1/accounts/stats")
async def proxy_account_stats():
    """代理 AccountManager 账号统计（让 Dashboard 在 Docker 内也可用）。"""
    return await _proxy_am("GET", "/api/v1/accounts/stats")


@app.get("/api/v1/accounts")
async def proxy_account_list():
    """代理 AccountManager 账号列表。"""
    return await _proxy_am("GET", "/api/v1/accounts")


@app.post("/api/v1/accounts")
async def proxy_account_create(request: "Request"):
    """代理 AccountManager 创建账号。"""
    body = await request.json()
    return await _proxy_am("POST", "/api/v1/accounts", body=body)


@app.put("/api/v1/accounts/{account_id}")
async def proxy_account_update(account_id: int, request: "Request"):
    """代理 AccountManager 更新账号。"""
    body = await request.json()
    return await _proxy_am("PUT", f"/api/v1/accounts/{account_id}", body=body)


@app.delete("/api/v1/accounts/{account_id}")
async def proxy_account_delete(account_id: int):
    """代理 AccountManager 删除账号。"""
    return await _proxy_am("DELETE", f"/api/v1/accounts/{account_id}")


async def _proxy_am(method: str, path: str, body: dict | None = None):
    """通用 AccountManager 代理。"""
    import httpx

    from shared.config import get_config
    url = f"{get_config().service.account_manager_url}{path}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            if method == "GET":
                resp = await client.get(url)
            elif method == "POST":
                resp = await client.post(url, json=body)
            elif method == "PUT":
                resp = await client.put(url, json=body)
            elif method == "DELETE":
                resp = await client.delete(url)
            else:
                resp = await client.get(url)

            from fastapi.responses import JSONResponse
            return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except Exception as e:
        from loguru import logger as _plog
        _plog.warning("代理 AccountManager 请求失败", method=method, path=path, error=str(e))
        from fastapi.responses import JSONResponse
        return JSONResponse(content={"code": -1, "message": str(e)}, status_code=502)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8002)
