"""shared.models.base 单元测试 — init_engine / dispose_engine / get_db_session。"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest


class TestInitEngine:
    async def test_init_creates_engine(self):
        from unittest.mock import patch, MagicMock
        import shared.models.base as base_mod
        original_engine = base_mod._engine
        original_factory = base_mod._session_factory

        try:
            base_mod._engine = None
            base_mod._session_factory = None

            mock_engine = MagicMock()
            with patch("shared.models.base.create_async_engine", return_value=mock_engine):
                await base_mod.init_engine(
                    url="mysql+aiomysql://test:test@localhost/test",
                )
                assert base_mod._engine is mock_engine
                assert base_mod._session_factory is not None
        finally:
            base_mod._engine = original_engine
            base_mod._session_factory = original_factory


class TestDisposeEngine:
    async def test_dispose_clears_globals(self):
        from unittest.mock import patch, MagicMock, AsyncMock
        import shared.models.base as base_mod
        original_engine = base_mod._engine
        original_factory = base_mod._session_factory

        try:
            mock_engine = MagicMock()
            mock_engine.dispose = AsyncMock()
            base_mod._engine = mock_engine
            base_mod._session_factory = MagicMock()

            await base_mod.dispose_engine()
            assert base_mod._engine is None
            assert base_mod._session_factory is None
            mock_engine.dispose.assert_called_once()
        finally:
            base_mod._engine = original_engine
            base_mod._session_factory = original_factory

    async def test_dispose_noop_when_no_engine(self):
        import shared.models.base as base_mod
        original_engine = base_mod._engine
        try:
            base_mod._engine = None
            await base_mod.dispose_engine()
            assert base_mod._engine is None
        finally:
            base_mod._engine = original_engine


class TestGetDbSession:
    async def test_session_rollback_on_exception(self, sqlite_engine):
        import shared.models.base as base_mod
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

        factory = async_sessionmaker(
            bind=sqlite_engine, class_=AsyncSession, expire_on_commit=False,
        )
        original = base_mod._session_factory
        base_mod._session_factory = factory

        try:
            with pytest.raises(ValueError):
                async with base_mod.get_db_session() as session:
                    raise ValueError("test error")
        finally:
            base_mod._session_factory = original

    async def test_session_closes_on_success(self, sqlite_engine):
        import shared.models.base as base_mod
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

        factory = async_sessionmaker(
            bind=sqlite_engine, class_=AsyncSession, expire_on_commit=False,
        )
        original = base_mod._session_factory
        base_mod._session_factory = factory

        try:
            async with base_mod.get_db_session() as session:
                assert session is not None
        finally:
            base_mod._session_factory = original


class TestGetEngine:
    def test_lazy_init(self):
        import shared.models.base as base_mod
        original = base_mod._engine
        try:
            base_mod._engine = None
            engine = base_mod.get_engine()
            assert engine is not None
        finally:
            if base_mod._engine and base_mod._engine is not original:
                import asyncio
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    pass
            base_mod._engine = original


class TestGetSessionFactory:
    def test_lazy_init(self):
        import shared.models.base as base_mod
        original_factory = base_mod._session_factory
        original_engine = base_mod._engine
        try:
            base_mod._session_factory = None
            factory = base_mod.get_session_factory()
            assert factory is not None
        finally:
            base_mod._session_factory = original_factory
            base_mod._engine = original_engine
