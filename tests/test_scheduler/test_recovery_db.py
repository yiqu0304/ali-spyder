"""RecoveryManager 完整 DB 流程测试。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from sqlalchemy import delete, select

from scheduler.core.recovery import RecoveryManager
from shared.enums.task_status import TaskStatus
from shared.models.account import Account
from shared.models.crawl_rule import CrawlRule
from shared.models.task import Task


async def _seed_rule_and_task(db_session, task_status="init", mq_msg_id=None, task_type="scan"):
    """插入 account → rule → task 链。"""
    acc = Account(username="test-user", token="t", status="available")
    db_session.add(acc)
    await db_session.flush()

    rule = CrawlRule(name="rule1", account_id=acc.id, root_path="/", max_depth=5)
    db_session.add(rule)
    await db_session.flush()

    task = Task(
        task_type=task_type, target_path="/", rule_id=rule.id,
        status=task_status, priority=1, mq_msg_id=mq_msg_id,
    )
    db_session.add(task)
    await db_session.commit()
    await db_session.refresh(task)
    return acc, rule, task


class TestRecoverInitTasks:
    """恢复 INIT 状态且未发 MQ 的任务。"""

    async def test_recover_init_without_mq_id(self, db_session, patch_db_session):
        _, rule, task = await _seed_rule_and_task(db_session, task_status="init", mq_msg_id=None)
        mock_producer = AsyncMock()
        mock_producer.publish.return_value = "msg-001"

        rm = RecoveryManager(mq_producer=mock_producer)
        count = await rm.recover()
        assert count == 1
        mock_producer.publish.assert_called_once()

        call_msg = mock_producer.publish.call_args[0][0]
        assert call_msg.task_id == task.id
        assert call_msg.rule_snapshot.rule_id == rule.id

    async def test_no_recover_if_mq_id_exists(self, db_session, patch_db_session):
        await _seed_rule_and_task(db_session, task_status="init", mq_msg_id="existing-msg")
        mock_producer = AsyncMock()
        rm = RecoveryManager(mq_producer=mock_producer)
        count = await rm.recover()
        assert count == 0
        mock_producer.publish.assert_not_called()


class TestRecoverRunningTasks:
    """恢复 RUNNING 状态但 Worker 已死的任务。"""

    async def test_running_task_no_alive_key(self, db_session, patch_db_session, fake_redis, fresh_session):
        _, rule, task = await _seed_rule_and_task(db_session, task_status="running")
        mock_producer = AsyncMock()
        mock_producer.publish.return_value = "msg-recovered"

        rm = RecoveryManager(mq_producer=mock_producer, redis_client=fake_redis)
        count = await rm.recover()
        assert count >= 1

        s = await fresh_session()
        result = await s.execute(select(Task).where(Task.id == task.id))
        t = result.scalar_one()
        assert t.status == TaskStatus.INIT
        await s.close()

    async def test_running_task_with_alive_key(self, db_session, patch_db_session, fake_redis):
        _, rule, task = await _seed_rule_and_task(db_session, task_status="running")
        await fake_redis.set(f"task:alive:{task.id}", "1", ex=300)

        mock_producer = AsyncMock()
        rm = RecoveryManager(mq_producer=mock_producer, redis_client=fake_redis)
        count = await rm._recover_running_tasks()
        assert count == 0

    async def test_running_task_without_redis(self, db_session, patch_db_session):
        await _seed_rule_and_task(db_session, task_status="running")
        mock_producer = AsyncMock()
        mock_producer.publish.return_value = "msg-001"

        rm = RecoveryManager(mq_producer=mock_producer, redis_client=None)
        count = await rm._recover_running_tasks()
        assert count == 1


class TestRepublishWithDeletedRule:
    """规则已删除时的恢复逻辑。"""

    async def test_deleted_rule_marks_task_failed(self, db_session, patch_db_session, fresh_session):
        acc = Account(username="u1", token="t", status="available")
        db_session.add(acc)
        await db_session.flush()

        rule = CrawlRule(name="r1", account_id=acc.id, root_path="/", max_depth=5)
        db_session.add(rule)
        await db_session.flush()

        task = Task(
            task_type="scan", target_path="/", rule_id=rule.id,
            status="init", priority=1,
        )
        db_session.add(task)
        await db_session.commit()
        await db_session.refresh(task)

        await db_session.execute(delete(CrawlRule).where(CrawlRule.id == rule.id))
        await db_session.commit()

        mock_producer = AsyncMock()
        rm = RecoveryManager(mq_producer=mock_producer)
        await rm._republish_task(task)

        s = await fresh_session()
        result = await s.execute(select(Task).where(Task.id == task.id))
        t = result.scalar_one()
        assert t.status == TaskStatus.FAILED
        assert "规则已删除" in t.error_msg
        mock_producer.publish.assert_not_called()
        await s.close()
