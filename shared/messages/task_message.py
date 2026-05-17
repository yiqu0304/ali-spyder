"""TaskMessage V1 消息协议 — Scheduler/Worker 间的 MQ 消息格式。"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field, fields as dc_fields
from datetime import datetime, timezone


@dataclass
class RuleSnapshot:
    """规则快照，内嵌在消息中防止规则变更影响执行中的任务。"""

    rule_id: int
    account_id: int
    root_path: str
    max_depth: int


@dataclass
class TaskMessage:
    """MQ 任务消息 V1 格式。"""

    task_id: int
    task_type: str
    target_path: str
    rule_snapshot: RuleSnapshot
    file_id: str | None = None
    priority: int = 0
    retry_count: int = 0
    max_retries: int = 3
    parent_task_id: int | None = None
    version: int = 1
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_json(self) -> str:
        """序列化为 JSON 字符串。"""
        return json.dumps(asdict(self), ensure_ascii=False)

    @classmethod
    def from_json(cls, data: str) -> TaskMessage:
        """从 JSON 字符串反序列化。

        Args:
            data: JSON 格式的消息字符串。

        Returns:
            反序列化后的 TaskMessage 实例。
        """
        return cls.from_dict(json.loads(data))

    @classmethod
    def from_dict(cls, data: dict) -> TaskMessage:
        """从字典反序列化（处理嵌套 RuleSnapshot）。

        Args:
            data: 消息数据字典。

        Returns:
            反序列化后的 TaskMessage 实例。
        """
        known = {f.name for f in dc_fields(cls)} - {"rule_snapshot"}
        filtered = {k: v for k, v in data.items() if k in known}
        snapshot_data = data.get("rule_snapshot", {})
        if isinstance(snapshot_data, dict):
            snapshot = RuleSnapshot(**snapshot_data)
        else:
            snapshot = snapshot_data
        return cls(rule_snapshot=snapshot, **filtered)
