"""Token 管理 — 控制请求计数和异常模拟（US2 阶段补充完整逻辑）。"""

from __future__ import annotations

from fastapi import HTTPException


class TokenManager:
    """管理 Token 有效性和请求计数（MVP 简化版，US2 阶段增强）。"""

    def __init__(self) -> None:
        self._request_counts: dict[str, int] = {}
        self._fail_after_n: int = 0
        self._rate_limit_probability: float = 0.0
        self._error_probability: float = 0.0

    def configure(
        self,
        fail_after_n_requests: int = 0,
        rate_limit_probability: float = 0.0,
        error_probability: float = 0.0,
    ) -> None:
        """更新异常模拟配置（同时重置请求计数器）。"""
        self._fail_after_n = fail_after_n_requests
        self._rate_limit_probability = rate_limit_probability
        self._error_probability = error_probability
        self._request_counts.clear()

    def check_token(self, token: str) -> None:
        """校验 Token 有效性，按配置模拟异常。

        Args:
            token: Bearer token 值。

        Raises:
            HTTPException: Token 过期(401)、限流(429)或服务错误(500)。
        """
        if not token.startswith("mock-token-"):
            raise HTTPException(status_code=401, detail={"code": 401, "message": "无效 Token"})

        self._request_counts[token] = self._request_counts.get(token, 0) + 1
        count = self._request_counts[token]

        if self._fail_after_n > 0 and count > self._fail_after_n:
            raise HTTPException(status_code=401, detail={"code": 401, "message": "Token 已过期"})

        import random

        if self._rate_limit_probability > 0 and random.random() < self._rate_limit_probability:
            raise HTTPException(status_code=429, detail={"code": 429, "message": "请求频率过高"})

        if self._error_probability > 0 and random.random() < self._error_probability:
            raise HTTPException(status_code=500, detail={"code": 500, "message": "服务内部错误"})


_manager: TokenManager | None = None


def get_token_manager() -> TokenManager:
    """获取 TokenManager 单例。"""
    global _manager
    if _manager is None:
        _manager = TokenManager()
    return _manager
