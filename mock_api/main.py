"""MockAPI 服务入口 — 模拟阿里云网盘 API + /metrics。"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from mock_api.api.admin import router as admin_router
from mock_api.api.auth import router as auth_router
from mock_api.api.files import router as files_router
from shared.logging_config import configure_logging


@asynccontextmanager
async def lifespan(application: FastAPI):
    configure_logging(service_name="mock_api")

    from shared.tracing import init_tracing
    init_tracing(service_name="mock_api")

    yield


app = FastAPI(title="MockAPI - 模拟阿里云网盘", version="1.0.0", lifespan=lifespan)

from shared.tracing import instrument_fastapi
instrument_fastapi(app)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth_router)
app.include_router(files_router)
app.include_router(admin_router)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
