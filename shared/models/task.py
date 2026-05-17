"""Task ORM 模型 — 采集任务的核心实体。"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, Integer, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from shared.models.base import Base


class Task(Base):
    """采集任务实体，对应一次 MQ 消息。"""

    __tablename__ = "tasks"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    task_type: Mapped[str] = mapped_column(String(20), nullable=False)
    target_path: Mapped[str] = mapped_column(String(500), nullable=False)
    file_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, server_default="init")
    priority: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    account_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("accounts.id"), nullable=True,
    )
    rule_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("crawl_rules.id"), nullable=False)
    worker_id: Mapped[str | None] = mapped_column(String(50), nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False, server_default="3")
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)
    mq_msg_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    parent_task_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("tasks.id"), nullable=True,
    )
    start_time: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    end_time: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(), onupdate=func.now(),
    )

    __table_args__ = (
        Index("idx_status", "status"),
        Index("idx_rule_status", "rule_id", "status"),
        Index("idx_account", "account_id"),
        Index("idx_dedup", "task_type", "target_path", "rule_id", unique=True),
    )
