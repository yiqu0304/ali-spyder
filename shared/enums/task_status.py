"""任务状态枚举。"""

from __future__ import annotations

from enum import Enum


class TaskStatus(str, Enum):
    """任务生命周期状态。"""

    INIT = "init"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
