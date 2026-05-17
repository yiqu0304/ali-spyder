"""CrawlRule ORM 模型 — 按"账号+规则"维度的采集配置。"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from shared.models.base import Base


class CrawlRule(Base):
    """采集规则实体，定义从哪个根目录开始、采集深度、触发间隔。"""

    __tablename__ = "crawl_rules"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    account_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("accounts.id"), nullable=False,
    )
    root_path: Mapped[str] = mapped_column(
        String(500), nullable=False, server_default="/",
    )
    max_depth: Mapped[int] = mapped_column(Integer, nullable=False, server_default="10")
    schedule_interval: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="300",
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="1",
    )
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(), onupdate=func.now(),
    )

    __table_args__ = (
        Index("idx_account_active", "account_id", "is_active"),
    )
