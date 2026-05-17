"""混合重试策略 — 本地重试 + MQ 重投递。"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Coroutine

from loguru import logger

from shared.config import get_config


class RetryError(Exception):
    """可重试异常。"""


class FatalError(Exception):
    """不可恢复异常，交由 MQ 重投递。"""


async def with_retry(
    func: Callable[..., Coroutine[Any, Any, Any]],
    *args: Any,
    max_retries: int | None = None,
    base_delay: float | None = None,
    task_type: str = "unknown",
    **kwargs: Any,
) -> Any:
    """带指数退避的本地重试包装器。

    Args:
        func: 要重试的异步函数。
        *args: 函数参数。
        max_retries: 最大重试次数，None 使用配置默认值。
        base_delay: 基础延迟（秒），None 使用配置默认值。
        task_type: 任务类型标签，用于 Prometheus 指标。
        **kwargs: 函数关键字参数。

    Returns:
        函数返回值。

    Raises:
        FatalError: 不可恢复异常直接抛出。
        RetryError: 超过最大重试次数后抛出最后一次异常。
    """
    config = get_config().worker
    retries = max_retries or config.max_local_retries
    delay = base_delay or config.retry_base_delay

    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            return await func(*args, **kwargs)
        except FatalError:
            raise
        except Exception as e:
            last_error = e
            if attempt < retries:
                wait = delay * (2 ** attempt)
                logger.warning(
                    "任务执行失败，准备重试",
                    attempt=attempt + 1,
                    max_retries=retries,
                    wait_seconds=wait,
                    error=str(e),
                )
                try:
                    from worker.core.metrics import RETRY_TOTAL, SERVICE
                    RETRY_TOTAL.labels(
                        service=SERVICE, task_type=task_type,
                        retry_reason=type(e).__name__,
                    ).inc()
                except ImportError:
                    pass
                await asyncio.sleep(wait)
            else:
                logger.error("达到最大重试次数", attempts=retries + 1, error=str(e))

    raise RetryError(f"超过最大重试次数({retries})") from last_error
