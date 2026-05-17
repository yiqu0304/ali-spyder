"""FileRecord ORM 模型 — 采集到的文件元数据。"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, String, func
from sqlalchemy.orm import Mapped, mapped_column

from shared.models.base import Base


class FileRecord(Base):
    """文件记录实体，通过 file_id + file_path 去重。"""

    __tablename__ = "file_records"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    file_id: Mapped[str] = mapped_column(String(100), nullable=False)
    file_name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_path: Mapped[str] = mapped_column(String(500), nullable=False)
    file_size: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")
    mime_type: Mapped[str | None] = mapped_column(String(100), nullable=True)
    download_status: Mapped[str] = mapped_column(
        String(20), nullable=False, server_default="pending",
    )
    account_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("accounts.id"), nullable=False,
    )
    task_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("tasks.id"), nullable=False,
    )
    crawled_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now(),
    )

    __table_args__ = (
        Index("idx_file_dedup", "file_id", "file_path", unique=True),
    )
