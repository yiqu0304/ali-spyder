"""SchedulerMQProducer 单元测试 — Mock 模式发布、scan/download topic 路由、真实模式路径。"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from scheduler.core.mq_producer import SchedulerMQProducer
from shared.messages.task_message import RuleSnapshot, TaskMessage


def _make_msg(task_type="scan", task_id=1) -> TaskMessage:
    return TaskMessage(
        task_id=task_id,
        task_type=task_type,
        target_path="/",
        rule_snapshot=RuleSnapshot(
            rule_id=10, account_id=1, root_path="/", max_depth=3,
        ),
    )


def _mock_config():
    cfg = MagicMock()
    cfg.rocketmq.endpoints = "localhost:8081"
    cfg.rocketmq.scan_topic = "task-scan-high"
    cfg.rocketmq.download_topic = "task-download-low"
    cfg.rocketmq.access_key = ""
    cfg.rocketmq.secret_key = ""
    cfg.rocketmq.namespace = ""
    return cfg


class TestSchedulerMQProducer:

    @patch("scheduler.core.mq_producer.get_config")
    async def test_mock_mode_publish_scan(self, mock_config):
        mock_config.return_value = _mock_config()
        producer = SchedulerMQProducer()
        await producer.start()
        assert producer._available is False

        msg_id = await producer.publish(_make_msg("scan"))
        assert msg_id == "mock-msg-1"

    @patch("scheduler.core.mq_producer.get_config")
    async def test_mock_mode_publish_download(self, mock_config):
        mock_config.return_value = _mock_config()
        producer = SchedulerMQProducer()
        await producer.start()

        msg_id = await producer.publish(_make_msg("download", 42))
        assert msg_id == "mock-msg-42"

    @patch("scheduler.core.mq_producer.get_config")
    async def test_shutdown_cleans_producers(self, mock_config):
        mock_config.return_value = _mock_config()
        producer = SchedulerMQProducer()
        await producer.start()
        await producer.shutdown()
        assert producer._producers == {}


class TestSchedulerMQProducerRealMode:
    """模拟 rocketmq SDK 可用时的真实模式路径。"""

    @patch("scheduler.core.mq_producer.get_config")
    async def test_real_mode_publish_success(self, mock_config):
        cfg = _mock_config()
        cfg.rocketmq.access_key = "ak"
        cfg.rocketmq.secret_key = "sk"
        cfg.rocketmq.namespace = "ns"
        mock_config.return_value = cfg

        mock_producer_obj = MagicMock()
        mock_result = MagicMock()
        mock_result.message_id = "real-msg-001"
        mock_producer_obj.send = MagicMock(return_value=mock_result)

        mock_message_cls = MagicMock()

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(
                ClientConfiguration=MagicMock(),
                Credentials=MagicMock(),
                Producer=MagicMock(return_value=mock_producer_obj),
                Message=mock_message_cls,
            )
        }):
            producer = SchedulerMQProducer()
            await producer.start()
            assert producer._available is True

            msg_id = await producer.publish(_make_msg("scan", 77))
            assert msg_id == "real-msg-001"

    @patch("scheduler.core.mq_producer.get_config")
    async def test_real_mode_publish_no_producer_for_topic(self, mock_config):
        mock_config.return_value = _mock_config()

        producer = SchedulerMQProducer()
        producer._available = True
        producer._producers = {}

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(Message=MagicMock()),
        }):
            msg_id = await producer.publish(_make_msg("scan"))
            assert msg_id is None

    @patch("scheduler.core.mq_producer.get_config")
    async def test_real_mode_publish_exception(self, mock_config):
        mock_config.return_value = _mock_config()

        mock_producer_obj = MagicMock()
        mock_producer_obj.send = MagicMock(side_effect=Exception("send failed"))

        producer = SchedulerMQProducer()
        producer._available = True
        producer._producers = {"task-scan-high": mock_producer_obj}

        with patch.dict("sys.modules", {
            "rocketmq": MagicMock(Message=MagicMock()),
        }):
            msg_id = await producer.publish(_make_msg("scan"))
            assert msg_id is None

    @patch("scheduler.core.mq_producer.get_config")
    async def test_shutdown_with_failing_producer(self, mock_config):
        mock_config.return_value = _mock_config()

        mock_prod = MagicMock()
        mock_prod.shutdown = MagicMock(side_effect=Exception("shutdown error"))

        producer = SchedulerMQProducer()
        producer._producers = {"task-scan-high": mock_prod}
        await producer.shutdown()
        assert producer._producers == {}
