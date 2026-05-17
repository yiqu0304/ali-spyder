"""shared.enums 单元测试。"""

from shared.enums.task_status import TaskStatus
from shared.enums.account_status import AccountStatus


class TestTaskStatus:
    def test_values(self):
        assert TaskStatus.INIT == "init"
        assert TaskStatus.RUNNING == "running"
        assert TaskStatus.SUCCESS == "success"
        assert TaskStatus.FAILED == "failed"

    def test_is_str_subclass(self):
        assert isinstance(TaskStatus.INIT, str)

    def test_all_members(self):
        assert set(TaskStatus) == {
            TaskStatus.INIT, TaskStatus.RUNNING,
            TaskStatus.SUCCESS, TaskStatus.FAILED,
        }


class TestAccountStatus:
    def test_values(self):
        assert AccountStatus.AVAILABLE == "available"
        assert AccountStatus.IN_USE == "in_use"
        assert AccountStatus.COOLING == "cooling"
        assert AccountStatus.INVALID == "invalid"

    def test_is_str_subclass(self):
        assert isinstance(AccountStatus.AVAILABLE, str)

    def test_all_members(self):
        assert set(AccountStatus) == {
            AccountStatus.AVAILABLE, AccountStatus.IN_USE,
            AccountStatus.COOLING, AccountStatus.INVALID,
        }
