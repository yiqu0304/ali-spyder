"""Worker 服务入口 — 完整集成 SessionManager/Watchdog/Lifecycle/Prometheus。"""

from __future__ import annotations

import asyncio
import signal

import httpx
from loguru import logger
from prometheus_client import start_http_server

from shared.config import get_config
from shared.logging_config import configure_logging
from shared.models.base import dispose_engine, init_engine
from worker.core.consumer import TaskConsumer
from worker.core.dedup import DedupChecker
from worker.core.lifecycle import WorkerLifecycle
from worker.core.mq_producer import WorkerMQProducer
from worker.core.session_manager import SessionManager
from worker.core.task_router import TaskRouter
from worker.core.watchdog import AccountWatchdog
from worker.executors.download_executor import DownloadExecutor
from worker.executors.scan_executor import ScanExecutor


async def main() -> None:
    """Worker 主入口。"""
    config = get_config()
    worker_id = config.worker.worker_id

    configure_logging(service_name="worker", worker_id=worker_id)

    from shared.tracing import init_tracing, instrument_httpx
    init_tracing(service_name=f"worker-{worker_id}")
    instrument_httpx()

    logger.info("Worker 启动中", worker_id=worker_id)

    metrics_port = config.worker.metrics_port
    start_http_server(metrics_port)
    logger.info("Prometheus 指标端口已启动", port=metrics_port)

    await init_engine()

    from shared.models import Base
    from shared.models.base import get_engine
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("数据库表自动初始化完成")

    redis_client = None
    try:
        import redis.asyncio as aioredis

        redis_client = aioredis.from_url(config.redis.url)
        await redis_client.ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.warning("Redis 连接失败，降级运行", error=str(e))
        redis_client = None

    mq_producer = WorkerMQProducer()
    await mq_producer.start()

    http_client = httpx.AsyncClient(timeout=30.0)

    session_manager = SessionManager(http_client)
    try:
        await session_manager.acquire()
    except RuntimeError:
        logger.critical("无法获取可用账号，Worker 退出")
        await http_client.aclose()
        await dispose_engine()
        return

    account_watchdog: AccountWatchdog | None = None
    if redis_client and session_manager.account_id:
        account_watchdog = AccountWatchdog(redis_client, session_manager.account_id)
        await account_watchdog.start()

    dedup = DedupChecker(redis_client=redis_client)

    router = TaskRouter(redis_client=redis_client)
    router.register(
        "scan",
        ScanExecutor(http_client, mq_producer, dedup, session_manager=session_manager),
    )
    router.register(
        "download",
        DownloadExecutor(http_client, mq_producer, dedup, session_manager=session_manager),
    )

    consumer = TaskConsumer(on_message=router.route)
    consumer.set_session_manager(session_manager)
    lifecycle = WorkerLifecycle(consumer, session_manager, account_watchdog)

    shutdown_event = asyncio.Event()

    def _handle_signal(sig: int, _frame) -> None:
        logger.info("收到停机信号", signal=signal.Signals(sig).name)
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    consumer_task = asyncio.create_task(consumer.start())

    await shutdown_event.wait()

    await lifecycle.graceful_shutdown()
    consumer_task.cancel()
    await http_client.aclose()
    await mq_producer.shutdown()
    if redis_client:
        await redis_client.close()
    await dispose_engine()
    logger.info("Worker 已停机", worker_id=worker_id)


if __name__ == "__main__":
    asyncio.run(main())
