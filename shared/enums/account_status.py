"""账号状态枚举。"""

from __future__ import annotations

from enum import Enum


class AccountStatus(str, Enum):
    """账号生命周期状态。"""

    AVAILABLE = "available"
    IN_USE = "in_use"
    COOLING = "cooling"
    INVALID = "invalid"
