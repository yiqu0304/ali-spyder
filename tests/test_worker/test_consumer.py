"""worker.core.consumer TaskConsumer 单元测试。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage
from worker.core.consumer import TaskConsumer


def _make_task_msg(task_id=1):
    return TaskMessage(
        task_id=task_id, task_type="scan", target_path="/",
        rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
    )


class TestTaskConsumerLifecycle:
    """消费者生命周期管理。"""

    def test_initial_state(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        assert consumer._running is True
        assert consumer._paused is False
        assert consumer._consecutive_failures == 0

    def test_shutdown_sets_running_false(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        consumer.shutdown()
        assert consumer._running is False

    def test_shutdown_closes_consumers(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        mock_c = MagicMock()
        consumer._consumers = [mock_c]
        consumer.shutdown()
        mock_c.shutdown.assert_called_once()

    def test_shutdown_handles_consumer_exception(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        mock_c = MagicMock()
        mock_c.shutdown.side_effect = Exception("err")
        consumer._consumers = [mock_c]
        consumer.shutdown()
        assert consumer._running is False


class TestSelfProtection:
    """自保护机制。"""

    def test_check_self_protection_below_threshold(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        consumer._consecutive_failures = 3
        consumer._check_self_protection()
        assert consumer._paused is False

    async def test_check_self_protection_at_threshold(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        consumer._consecutive_failures = 5
        consumer._check_self_protection()
        assert consumer._consecutive_failures == 0
        await asyncio.sleep(0.01)

    def test_session_manager_injection(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        mock_sm = object()
        consumer.set_session_manager(mock_sm)
        assert consumer._session_manager is mock_sm


class TestSelfProtectionPause:
    """_self_protection_pause 逻辑。"""

    @patch("worker.core.consumer.asyncio.sleep", new_callable=AsyncMock)
    async def test_pause_and_resume(self, mock_sleep):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        consumer._paused = False

        await consumer._self_protection_pause()
        mock_sleep.assert_called_once_with(30)
        assert consumer._paused is False

    @patch("worker.core.consumer.asyncio.sleep", new_callable=AsyncMock)
    async def test_pause_with_session_manager_switch(self, mock_sleep):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_sm = AsyncMock()
        mock_sm.handle_401 = AsyncMock(return_value={"id": 2, "username": "bob"})
        consumer._session_manager = mock_sm

        await consumer._self_protection_pause()
        mock_sm.handle_401.assert_called_once()

    @patch("worker.core.consumer.asyncio.sleep", new_callable=AsyncMock)
    async def test_pause_with_no_available_account(self, mock_sleep):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_sm = AsyncMock()
        mock_sm.handle_401 = AsyncMock(return_value=None)
        consumer._session_manager = mock_sm

        await consumer._self_protection_pause()
        mock_sm.handle_401.assert_called_once()

    @patch("worker.core.consumer.asyncio.sleep", new_callable=AsyncMock)
    async def test_pause_with_session_manager_exception(self, mock_sleep):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_sm = AsyncMock()
        mock_sm.handle_401 = AsyncMock(side_effect=Exception("err"))
        consumer._session_manager = mock_sm

        await consumer._self_protection_pause()


class TestPollTopic:
    """_poll_topic 消息拉取。"""

    async def test_poll_no_messages(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_rpc_consumer = MagicMock()
        mock_rpc_consumer.receive = MagicMock(return_value=[])

        with patch("worker.core.consumer.asyncio.to_thread", new_callable=AsyncMock) as mock_thread:
            mock_thread.return_value = []
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is False

    async def test_poll_none_messages(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_rpc_consumer = MagicMock()

        with patch("worker.core.consumer.asyncio.to_thread", new_callable=AsyncMock) as mock_thread:
            mock_thread.return_value = None
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is False

    async def test_poll_receive_exception(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        mock_rpc_consumer = MagicMock()

        with patch("worker.core.consumer.asyncio.to_thread", new_callable=AsyncMock) as mock_thread:
            mock_thread.side_effect = Exception("network error")
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is False

    async def test_poll_process_success_and_ack(self):
        results = []

        async def handler(msg):
            results.append(msg)
            return True

        consumer = TaskConsumer(on_message=handler)
        task_msg = _make_task_msg()

        class FakeRpcMsg:
            body = task_msg.to_json().encode()

        mock_rpc_consumer = MagicMock()

        call_count = {"ack": 0}

        async def mock_to_thread(fn, *args, **kwargs):
            if fn == mock_rpc_consumer.receive:
                return [FakeRpcMsg()]
            elif fn == mock_rpc_consumer.ack:
                call_count["ack"] += 1
                return None
            return None

        with patch("worker.core.consumer.asyncio.to_thread", side_effect=mock_to_thread):
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is True
            assert len(results) == 1
            assert call_count["ack"] == 1

    async def test_poll_process_failure_no_ack(self):
        async def handler(msg):
            return False

        consumer = TaskConsumer(on_message=handler)
        task_msg = _make_task_msg()

        class FakeRpcMsg:
            body = task_msg.to_json().encode()

        mock_rpc_consumer = MagicMock()
        ack_called = {"v": False}

        async def mock_to_thread(fn, *args, **kwargs):
            if fn == mock_rpc_consumer.receive:
                return [FakeRpcMsg()]
            elif fn == mock_rpc_consumer.ack:
                ack_called["v"] = True
            return None

        with patch("worker.core.consumer.asyncio.to_thread", side_effect=mock_to_thread):
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is True
            assert ack_called["v"] is False

    async def test_poll_ack_failure_handled(self):
        async def handler(msg):
            return True

        consumer = TaskConsumer(on_message=handler)
        task_msg = _make_task_msg()

        class FakeRpcMsg:
            body = task_msg.to_json().encode()

        mock_rpc_consumer = MagicMock()

        async def mock_to_thread(fn, *args, **kwargs):
            if fn == mock_rpc_consumer.receive:
                return [FakeRpcMsg()]
            elif fn == mock_rpc_consumer.ack:
                raise Exception("ack failed")
            return None

        with patch("worker.core.consumer.asyncio.to_thread", side_effect=mock_to_thread):
            result = await consumer._poll_topic(mock_rpc_consumer, "topic-a")
            assert result is True


class TestConsumerStart:
    """start() 真实模式 + Mock 降级。"""

    async def test_start_falls_back_to_mock(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        async def shutdown_soon():
            import asyncio
            await asyncio.sleep(0.05)
            consumer.shutdown()

        asyncio.create_task(shutdown_soon())
        await consumer.start()

    async def test_start_paused_skips_poll(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)
        consumer._paused = True

        poll_count = 0

        async def fake_poll(c, topic):
            nonlocal poll_count
            poll_count += 1
            return False

        original_poll = consumer._poll_topic

        consumer._poll_topic = fake_poll

        async def unpause():
            await asyncio.sleep(0.02)
            consumer._paused = False
            await asyncio.sleep(0.02)
            consumer.shutdown()

        asyncio.create_task(unpause())
        await consumer._mock_consume_loop()


class TestMockConsumeLoop:
    """Mock 消费模式。"""

    async def test_mock_loop_stops_on_shutdown(self):
        async def noop(msg):
            return True
        consumer = TaskConsumer(on_message=noop)

        async def shutdown_after_delay():
            await asyncio.sleep(0.05)
            consumer.shutdown()

        asyncio.create_task(shutdown_after_delay())
        await consumer._mock_consume_loop()


class TestProcessMessage:
    """消息处理逻辑。"""

    async def test_successful_message_resets_failures(self):
        results = []

        async def handler(msg):
            results.append(msg)
            return True

        consumer = TaskConsumer(on_message=handler)
        consumer._consecutive_failures = 3

        msg = TaskMessage(
            task_id=1, task_type="scan", target_path="/",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
        )

        class FakeMsg:
            body = msg.to_json().encode()

        result = await consumer._process_message(FakeMsg(), "test-topic")
        assert result is True
        assert consumer._consecutive_failures == 0
        assert len(results) == 1

    async def test_failed_message_increments_failures(self):
        async def handler(msg):
            return False

        consumer = TaskConsumer(on_message=handler)

        msg = TaskMessage(
            task_id=1, task_type="scan", target_path="/",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
        )

        class FakeMsg:
            body = msg.to_json().encode()

        await consumer._process_message(FakeMsg(), "test-topic")
        assert consumer._consecutive_failures == 1

    async def test_invalid_json_increments_failures(self):
        async def handler(msg):
            return True

        consumer = TaskConsumer(on_message=handler)

        class FakeMsg:
            body = b"not-json"

        await consumer._process_message(FakeMsg(), "test-topic")
        assert consumer._consecutive_failures == 1

    async def test_string_body_parsed(self):
        results = []

        async def handler(msg):
            results.append(msg)
            return True

        consumer = TaskConsumer(on_message=handler)
        msg = _make_task_msg(99)

        class FakeMsg:
            body = msg.to_json()

        result = await consumer._process_message(FakeMsg(), "test-topic")
        assert result is True
        assert results[0].task_id == 99
