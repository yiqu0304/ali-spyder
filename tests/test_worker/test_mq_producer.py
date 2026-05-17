"""worker.core.mq_producer WorkerMQProducer 完整单元测试。"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage
from worker.core.mq_producer import WorkerMQProducer


@pytest.fixture
def sample_msg():
    return TaskMessage(
        task_id=42, task_type="scan", target_path="/docs",
        rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
    )


class TestMockMode:
    """rocketmq-python-client 未安装时的 Mock 行为。"""

    async def test_start_in_mock_mode(self):
        producer = WorkerMQProducer()
        await producer.start()
        assert producer._available is False

    async def test_publish_in_mock_mode(self, sample_msg):
        producer = WorkerMQProducer()
        await producer.start()
        msg_id = await producer.publish(sample_msg)
        assert msg_id == "mock-msg-42"

    async def test_publish_scan_topic(self, sample_msg):
        producer = WorkerMQProducer()
        await producer.start()
        msg_id = await producer.publish(sample_msg)
        assert msg_id is not None

    async def test_publish_download_topic(self):
        msg = TaskMessage(
            task_id=99, task_type="download", target_path="/docs/readme.txt",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
            file_id="f001",
        )
        producer = WorkerMQProducer()
        await producer.start()
        msg_id = await producer.publish(msg)
        assert msg_id == "mock-msg-99"

    async def test_shutdown(self):
        producer = WorkerMQProducer()
        await producer.start()
        await producer.shutdown()
        assert len(producer._producers) == 0


class TestRealMode:
    """模拟 rocketmq SDK 可用时的真实模式路径。"""

    async def test_real_mode_publish_success(self, sample_msg):
        mock_producer_obj = MagicMock()
        mock_result = MagicMock()
        mock_result.message_id = "real-msg-042"
        mock_producer_obj.send = MagicMock(return_value=mock_result)

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(
                ClientConfiguration=MagicMock(),
                Credentials=MagicMock(),
                Producer=MagicMock(return_value=mock_producer_obj),
                Message=MagicMock(),
            )
        }):
            producer = WorkerMQProducer()
            await producer.start()
            assert producer._available is True

            msg_id = await producer.publish(sample_msg)
            assert msg_id == "real-msg-042"

    async def test_real_mode_no_producer_returns_none(self, sample_msg):
        producer = WorkerMQProducer()
        producer._available = True
        producer._producers = {}

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(Message=MagicMock()),
        }):
            msg_id = await producer.publish(sample_msg)
            assert msg_id is None

    async def test_real_mode_send_exception(self, sample_msg):
        mock_prod = MagicMock()
        mock_prod.send = MagicMock(side_effect=Exception("network error"))

        producer = WorkerMQProducer()
        producer._available = True
        producer._producers = {"task-scan-high": mock_prod}
        producer._config = MagicMock()
        producer._config.scan_topic = "task-scan-high"
        producer._config.download_topic = "task-download-low"

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(Message=MagicMock()),
        }):
            msg_id = await producer.publish(sample_msg)
            assert msg_id is None

    async def test_shutdown_with_failing_producer(self):
        mock_prod = MagicMock()
        mock_prod.shutdown = MagicMock(side_effect=Exception("shutdown error"))

        producer = WorkerMQProducer()
        producer._producers = {"topic-a": mock_prod}
        await producer.shutdown()
        assert producer._producers == {}

    async def test_start_exception_falls_back(self):
        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(
                ClientConfiguration=MagicMock(side_effect=Exception("init fail")),
                Credentials=MagicMock(),
            )
        }):
            producer = WorkerMQProducer()
            await producer.start()
            assert producer._available is False
