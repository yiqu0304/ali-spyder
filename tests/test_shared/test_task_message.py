"""shared.messages.task_message 单元测试。"""

from __future__ import annotations

import json

import pytest

from shared.messages.task_message import RuleSnapshot, TaskMessage


@pytest.fixture
def sample_snapshot():
    return RuleSnapshot(rule_id=1, account_id=10, root_path="/", max_depth=5)


@pytest.fixture
def sample_message(sample_snapshot):
    return TaskMessage(
        task_id=100,
        task_type="scan",
        target_path="/docs",
        rule_snapshot=sample_snapshot,
        priority=1,
    )


class TestRuleSnapshot:
    def test_fields(self, sample_snapshot):
        assert sample_snapshot.rule_id == 1
        assert sample_snapshot.account_id == 10
        assert sample_snapshot.root_path == "/"
        assert sample_snapshot.max_depth == 5


class TestTaskMessageSerialization:
    """to_json / from_json 对称性。"""

    def test_roundtrip(self, sample_message):
        json_str = sample_message.to_json()
        restored = TaskMessage.from_json(json_str)
        assert restored.task_id == 100
        assert restored.task_type == "scan"
        assert restored.target_path == "/docs"
        assert restored.priority == 1
        assert restored.rule_snapshot.rule_id == 1
        assert restored.rule_snapshot.account_id == 10

    def test_to_json_is_valid_json(self, sample_message):
        data = json.loads(sample_message.to_json())
        assert data["task_id"] == 100
        assert data["version"] == 1
        assert "rule_snapshot" in data

    def test_optional_fields(self, sample_snapshot):
        msg = TaskMessage(
            task_id=200,
            task_type="download",
            target_path="/docs/readme.txt",
            rule_snapshot=sample_snapshot,
            file_id="f001",
            parent_task_id=100,
        )
        restored = TaskMessage.from_json(msg.to_json())
        assert restored.file_id == "f001"
        assert restored.parent_task_id == 100

    def test_defaults(self, sample_snapshot):
        msg = TaskMessage(
            task_id=1, task_type="scan", target_path="/",
            rule_snapshot=sample_snapshot,
        )
        assert msg.priority == 0
        assert msg.retry_count == 0
        assert msg.max_retries == 3
        assert msg.version == 1
        assert msg.file_id is None
        assert msg.parent_task_id is None


class TestFromDict:
    """from_dict 容错与向前兼容。"""

    def test_from_dict_basic(self, sample_snapshot):
        data = {
            "task_id": 1,
            "task_type": "scan",
            "target_path": "/",
            "rule_snapshot": {"rule_id": 1, "account_id": 2, "root_path": "/", "max_depth": 3},
        }
        msg = TaskMessage.from_dict(data)
        assert msg.task_id == 1
        assert msg.rule_snapshot.account_id == 2

    def test_ignores_unknown_fields(self):
        data = {
            "task_id": 1,
            "task_type": "scan",
            "target_path": "/",
            "rule_snapshot": {"rule_id": 1, "account_id": 2, "root_path": "/", "max_depth": 3},
            "future_field_v2": "some_value",
            "another_new_field": 42,
        }
        msg = TaskMessage.from_dict(data)
        assert msg.task_id == 1
        assert not hasattr(msg, "future_field_v2")

    def test_does_not_mutate_input(self):
        data = {
            "task_id": 1,
            "task_type": "scan",
            "target_path": "/",
            "rule_snapshot": {"rule_id": 1, "account_id": 2, "root_path": "/", "max_depth": 3},
        }
        original_keys = set(data.keys())
        TaskMessage.from_dict(data)
        assert set(data.keys()) == original_keys

    def test_from_dict_with_rulesnapshot_object(self, sample_snapshot):
        data = {
            "task_id": 1,
            "task_type": "scan",
            "target_path": "/",
            "rule_snapshot": sample_snapshot,
        }
        msg = TaskMessage.from_dict(data)
        assert msg.rule_snapshot is sample_snapshot
