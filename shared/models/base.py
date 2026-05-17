"""SQLAlchemy 异步基础设施 — Base、Engine、Session 工厂。"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from shared.config import get_config


class Base(DeclarativeBase):
    """所有 ORM 模型的声明基类。"""


_engine = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def get_engine():
    """获取或创建全局异步引擎（惰性初始化）。"""
    global _engine
    if _engine is None:
        cfg = get_config().mysql
        _engine = create_async_engine(
            cfg.url,
            pool_size=cfg.pool_size,
            pool_recycle=cfg.pool_recycle,
            echo=False,
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """获取或创建全局 Session 工厂。"""
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
        )
    return _session_factory


@asynccontextmanager
async def get_db_session() -> AsyncGenerator[AsyncSession]:
    """获取数据库 Session 的异步上下文管理器。

    Yields:
        AsyncSession: 活跃的数据库会话，退出时自动关闭。

    Raises:
        Exception: 事务内发生异常时自动回滚并重新抛出。
    """
    factory = get_session_factory()
    session = factory()
    try:
        yield session
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


async def init_engine(url: str | None = None, pool_size: int | None = None) -> None:
    """显式初始化引擎（用于测试或自定义配置）。

    Args:
        url: 数据库连接 URL，为 None 时使用环境变量配置。
        pool_size: 连接池大小，为 None 时使用默认值。
    """
    import asyncio

    from loguru import logger

    global _engine, _session_factory
    cfg = get_config().mysql
    _engine = create_async_engine(
        url or cfg.url,
        pool_size=pool_size or cfg.pool_size,
        pool_recycle=cfg.pool_recycle,
        echo=False,
    )
    _session_factory = async_sessionmaker(
        bind=_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    for attempt in range(15):
        try:
            async with _engine.connect() as conn:
                await conn.execute(__import__("sqlalchemy").text("SELECT 1"))
            logger.info("数据库连接就绪", attempt=attempt + 1)
            return
        except Exception as e:
            logger.warning("数据库连接未就绪，等待重试", attempt=attempt + 1, error=str(e))
            await asyncio.sleep(min(2 ** min(attempt, 3), 8))

    logger.warning("数据库连接重试次数用尽，继续启动（可能后续恢复）")


async def dispose_engine() -> None:
    """关闭引擎并释放连接池资源。"""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None
