"""worker.core.retry 单元测试。"""

from __future__ import annotations

import asyncio

import pytest

from worker.core.retry import FatalError, RetryError, with_retry


class TestWithRetry:
    """with_retry 重试逻辑。"""

    async def test_success_on_first_try(self):
        call_count = 0

        async def ok():
            nonlocal call_count
            call_count += 1
            return "done"

        result = await with_retry(ok, max_retries=3, base_delay=0.001)
        assert result == "done"
        assert call_count == 1

    async def test_retries_on_exception(self):
        call_count = 0

        async def fail_twice():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("boom")
            return "ok"

        result = await with_retry(fail_twice, max_retries=3, base_delay=0.001)
        assert result == "ok"
        assert call_count == 3

    async def test_raises_retry_error_after_max(self):
        async def always_fail():
            raise ValueError("always")

        with pytest.raises(RetryError):
            await with_retry(always_fail, max_retries=2, base_delay=0.001)

    async def test_fatal_error_not_retried(self):
        call_count = 0

        async def fatal():
            nonlocal call_count
            call_count += 1
            raise FatalError("fatal")

        with pytest.raises(FatalError, match="fatal"):
            await with_retry(fatal, max_retries=3, base_delay=0.001)
        assert call_count == 1

    async def test_passes_args(self):
        async def add(a, b):
            return a + b

        result = await with_retry(add, 2, 3, max_retries=1, base_delay=0.001)
        assert result == 5

    async def test_passes_kwargs(self):
        async def greet(name="world"):
            return f"hello {name}"

        result = await with_retry(greet, max_retries=1, base_delay=0.001, name="alice")
        assert result == "hello alice"

    async def test_zero_retries_still_runs_once(self):
        call_count = 0

        async def once():
            nonlocal call_count
            call_count += 1
            return "ok"

        result = await with_retry(once, max_retries=0, base_delay=0.001)
        assert result == "ok"
        assert call_count == 1

    async def test_exponential_backoff_timing(self):
        """验证指数退避延迟的量级大致正确。"""
        call_times = []

        async def fail_then_pass():
            call_times.append(asyncio.get_event_loop().time())
            if len(call_times) < 3:
                raise ValueError("retry")
            return "ok"

        await with_retry(fail_then_pass, max_retries=3, base_delay=0.01)
        assert len(call_times) == 3
        first_gap = call_times[1] - call_times[0]
        second_gap = call_times[2] - call_times[1]
        assert second_gap > first_gap * 1.5


class TestExceptionTypes:
    def test_retry_error_is_exception(self):
        assert issubclass(RetryError, Exception)

    def test_fatal_error_is_exception(self):
        assert issubclass(FatalError, Exception)

    def test_fatal_error_message(self):
        e = FatalError("test msg")
        assert str(e) == "test msg"
