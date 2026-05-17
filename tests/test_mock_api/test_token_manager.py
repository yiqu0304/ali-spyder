"""mock_api.core.token_manager 单元测试。"""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from mock_api.core.token_manager import TokenManager


@pytest.fixture
def mgr():
    return TokenManager()


class TestCheckToken:
    """Token 校验逻辑。"""

    def test_valid_token_passes(self, mgr):
        mgr.check_token("mock-token-alice")

    def test_invalid_prefix_raises_401(self, mgr):
        with pytest.raises(HTTPException) as exc_info:
            mgr.check_token("bad-token-xxx")
        assert exc_info.value.status_code == 401

    def test_empty_token_raises_401(self, mgr):
        with pytest.raises(HTTPException) as exc_info:
            mgr.check_token("")
        assert exc_info.value.status_code == 401


class TestFailAfterN:
    """FR-015/FR-017: 第 N 次请求后返回 401。"""

    def test_fails_after_n_requests(self, mgr):
        mgr.configure(fail_after_n_requests=3)
        token = "mock-token-test"
        mgr.check_token(token)  # 1
        mgr.check_token(token)  # 2
        mgr.check_token(token)  # 3
        with pytest.raises(HTTPException) as exc_info:
            mgr.check_token(token)  # 4 → fail
        assert exc_info.value.status_code == 401

    def test_different_tokens_count_independently(self, mgr):
        mgr.configure(fail_after_n_requests=2)
        mgr.check_token("mock-token-a")  # a:1
        mgr.check_token("mock-token-b")  # b:1
        mgr.check_token("mock-token-a")  # a:2
        mgr.check_token("mock-token-b")  # b:2
        with pytest.raises(HTTPException):
            mgr.check_token("mock-token-a")  # a:3 → fail
        with pytest.raises(HTTPException):
            mgr.check_token("mock-token-b")  # b:3 → fail


class TestRateLimitProbability:
    """FR-017: 429 模拟。"""

    def test_probability_1_always_triggers(self, mgr):
        mgr.configure(rate_limit_probability=1.0)
        with pytest.raises(HTTPException) as exc_info:
            mgr.check_token("mock-token-x")
        assert exc_info.value.status_code == 429

    def test_probability_0_never_triggers(self, mgr):
        mgr.configure(rate_limit_probability=0.0)
        for _ in range(100):
            mgr.check_token("mock-token-x")


class TestErrorProbability:
    """FR-017: 500 模拟。"""

    def test_probability_1_always_triggers(self, mgr):
        mgr.configure(error_probability=1.0)
        with pytest.raises(HTTPException) as exc_info:
            mgr.check_token("mock-token-x")
        assert exc_info.value.status_code == 500


class TestConfigure:
    """配置管理。"""

    def test_configure_resets_counts(self, mgr):
        mgr.configure(fail_after_n_requests=2)
        mgr.check_token("mock-token-a")  # 1
        mgr.check_token("mock-token-a")  # 2
        mgr.configure(fail_after_n_requests=2)
        mgr.check_token("mock-token-a")  # 重置后 1
        mgr.check_token("mock-token-a")  # 重置后 2
        with pytest.raises(HTTPException):
            mgr.check_token("mock-token-a")  # 3 → fail
