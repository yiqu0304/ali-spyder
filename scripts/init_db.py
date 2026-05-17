"""数据库初始化脚本 — 创建所有表。"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from shared.models import Base  # noqa: E402
from shared.models.base import get_engine  # noqa: E402


async def init_database() -> None:
    """使用 SQLAlchemy create_all 创建所有 ORM 定义的表。"""
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    print(f"数据库初始化完成，已创建 {len(Base.metadata.tables)} 张表：")
    for table_name in Base.metadata.tables:
        print(f"  - {table_name}")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(init_database())
