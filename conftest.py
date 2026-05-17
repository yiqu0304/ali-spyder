"""全局 pytest fixtures — DB/Redis/Config 基础设施。"""

from __future__ import annotations

import os
import sys

import pytest
from sqlalchemy import BigInteger
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.ext.compiler import compiles

ROOT = os.path.dirname(__file__)
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


@compiles(BigInteger, "sqlite")
def _bi_c(element, compiler, **kw):
    """SQLite 中将 BigInteger 编译为 INTEGER，以支持 autoincrement。"""
    return "INTEGER"


@pytest.fixture(autouse=True)
def _reset_config_singleton():
    """每个测试前重置 config 单例。"""
    import shared.config as cfg_mod
    cfg_mod._config_instance = None
    yield
    cfg_mod._config_instance = None


@pytest.fixture
def fake_redis():
    """提供 fakeredis 异步客户端。"""
    import fakeredis.aioredis as aioredis
    return aioredis.FakeRedis()


@pytest.fixture
async def sqlite_engine():
    """创建 SQLite 内存引擎 + 建表，测试结束后清理。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)

    from shared.models import Base
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield engine

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.fixture
async def db_session(sqlite_engine):
    """提供绑定到 SQLite 的 AsyncSession。"""
    factory = async_sessionmaker(
        bind=sqlite_engine, class_=AsyncSession, expire_on_commit=False,
    )
    session = factory()
    try:
        yield session
    finally:
        await session.close()


@pytest.fixture
def patch_db_session(monkeypatch, sqlite_engine):
    """Monkeypatch shared.models.base 的全局引擎和 session 工厂，
    使得被测代码中 get_db_session() 使用 SQLite。"""
    import shared.models.base as base_mod

    factory = async_sessionmaker(
        bind=sqlite_engine, class_=AsyncSession, expire_on_commit=False,
    )
    monkeypatch.setattr(base_mod, "_engine", sqlite_engine)
    monkeypatch.setattr(base_mod, "_session_factory", factory)
    return factory


@pytest.fixture
def fresh_session(sqlite_engine):
    """返回一个工厂函数，每次调用创建独立 session 用于验证 DB 状态。"""
    factory = async_sessionmaker(
        bind=sqlite_engine, class_=AsyncSession, expire_on_commit=False,
    )

    async def _make():
        return factory()

    return _make
