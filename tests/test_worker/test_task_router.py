"""TaskRouter DB 逻辑测试 — claim_task / mark_failed + 完整路由流程。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select, update as sa_update

from shared.enums.task_status import TaskStatus
from shared.messages.task_message import RuleSnapshot, TaskMessage
from shared.models.account import Account
from shared.models.crawl_rule import CrawlRule
from shared.models.task import Task
from worker.core.task_router import TaskRouter


async def _seed_data(db_session):
    """插入一条 account → rule → task 链。"""
    acc = Account(username="alice", token="t", status="available")
    db_session.add(acc)
    await db_session.flush()

    rule = CrawlRule(name="test", account_id=acc.id, root_path="/", max_depth=5)
    db_session.add(rule)
    await db_session.flush()

    task = Task(
        task_type="scan", target_path="/", rule_id=rule.id,
        status="init", priority=1, max_retries=3,
    )
    db_session.add(task)
    await db_session.commit()
    await db_session.refresh(task)
    return acc, rule, task


class TestClaimTask:
    """_claim_task 乐观锁抢占。"""

    async def test_claim_init_task(self, db_session, patch_db_session, fresh_session):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter()
        claimed = await router._claim_task(task.id, "w1")
        assert claimed is True

        s = await fresh_session()
        result = await s.execute(select(Task).where(Task.id == task.id))
        t = result.scalar_one()
        assert t.status == TaskStatus.RUNNING
        assert t.worker_id == "w1"
        await s.close()

    async def test_claim_already_running(self, db_session, patch_db_session):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter()
        await router._claim_task(task.id, "w1")
        claimed = await router._claim_task(task.id, "w2")
        assert claimed is False

    async def test_claim_failed_task(self, db_session, patch_db_session):
        _, _, task = await _seed_data(db_session)
        await db_session.execute(
            sa_update(Task).where(Task.id == task.id).values(status="failed"),
        )
        await db_session.commit()

        router = TaskRouter()
        claimed = await router._claim_task(task.id, "w1")
        assert claimed is True

    async def test_claim_respects_max_retries(self, db_session, patch_db_session):
        _, _, task = await _seed_data(db_session)
        await db_session.execute(
            sa_update(Task).where(Task.id == task.id).values(
                status="failed", retry_count=3,
            ),
        )
        await db_session.commit()

        router = TaskRouter()
        claimed = await router._claim_task(task.id, "w1")
        assert claimed is False

    async def test_claim_none_task_id(self, patch_db_session):
        router = TaskRouter()
        claimed = await router._claim_task(None, "w1")
        assert claimed is True


class TestMarkFailed:
    """_mark_failed 标记失败。"""

    async def test_mark_failed(self, db_session, patch_db_session, fresh_session):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter()
        await router._mark_failed(task.id, "w1", "some error")

        s = await fresh_session()
        result = await s.execute(select(Task).where(Task.id == task.id))
        t = result.scalar_one()
        assert t.status == TaskStatus.FAILED
        assert t.error_msg == "some error"
        assert t.retry_count == 1
        await s.close()

    async def test_mark_failed_none_id(self, patch_db_session):
        router = TaskRouter()
        await router._mark_failed(None, "w1", "err")

    async def test_error_msg_truncated(self, db_session, patch_db_session, fresh_session):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter()
        long_msg = "x" * 1000
        await router._mark_failed(task.id, "w1", long_msg)

        s = await fresh_session()
        result = await s.execute(select(Task).where(Task.id == task.id))
        t = result.scalar_one()
        assert len(t.error_msg) == 500
        await s.close()


class TestRouteIntegration:
    """route() 完整路由流程。"""

    async def test_route_unknown_task_type(self, db_session, patch_db_session, fake_redis):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter(redis_client=fake_redis)

        msg = TaskMessage(
            task_id=task.id, task_type="unknown_type", target_path="/",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
        )
        result = await router.route(msg)
        assert result is False

    async def test_route_dedup_hit(self, db_session, patch_db_session, fake_redis):
        _, _, task = await _seed_data(db_session)
        await fake_redis.set(f"task:done:{task.id}", "1", ex=86400)

        router = TaskRouter(redis_client=fake_redis)
        executor = AsyncMock()
        executor.execute.return_value = True
        router.register("scan", executor)

        msg = TaskMessage(
            task_id=task.id, task_type="scan", target_path="/",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
        )
        result = await router.route(msg)
        assert result is True
        executor.execute.assert_not_called()

    async def test_route_successful_execution(self, db_session, patch_db_session, fake_redis):
        _, _, task = await _seed_data(db_session)
        router = TaskRouter(redis_client=fake_redis)

        executor = AsyncMock()
        executor.execute.return_value = True
        executor.set_task_watchdog = lambda x: None
        router.register("scan", executor)

        msg = TaskMessage(
            task_id=task.id, task_type="scan", target_path="/",
            rule_snapshot=RuleSnapshot(rule_id=1, account_id=1, root_path="/", max_depth=3),
        )
        result = await router.route(msg)
        assert result is True
        executor.execute.assert_called_once()
        done = await fake_redis.exists(f"task:done:{task.id}")
        assert done
