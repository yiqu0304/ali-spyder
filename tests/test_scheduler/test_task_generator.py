"""TaskGenerator 单元测试 — 规则任务生成、Redis 去重标记、MQ 发布。

TaskGenerator 内部使用 MySQL 专属的 ON DUPLICATE KEY UPDATE，
无法在 SQLite 上直接测试，因此对 DB 层进行 Mock。
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from scheduler.core.task_generator import TaskGenerator


def _make_rule(rule_id=1, account_id=1, root_path="/", max_depth=3, interval=300):
    rule = MagicMock()
    rule.id = rule_id
    rule.account_id = account_id
    rule.root_path = root_path
    rule.max_depth = max_depth
    rule.schedule_interval = interval
    rule.is_active = True
    return rule


def _mock_db_ctx(task_obj=None):
    """构建 mock 的 get_db_session 上下文管理器。"""
    session = AsyncMock()

    insert_result = MagicMock()
    insert_result.rowcount = 1

    if task_obj is None:
        task_obj = MagicMock()
        task_obj.id = 42
        task_obj.mq_msg_id = None

    select_result = MagicMock()
    select_result.scalar_one.return_value = task_obj

    session.execute = AsyncMock(side_effect=[insert_result, select_result])
    session.commit = AsyncMock()

    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx, session


class TestTaskGenerator:

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule(self, mock_db):
        ctx, session = _mock_db_ctx()
        mock_db.return_value = ctx

        mq = AsyncMock()
        mq.publish = AsyncMock(return_value="mock-msg-1")
        redis = AsyncMock()
        redis.sadd = AsyncMock()
        redis.expire = AsyncMock()

        gen = TaskGenerator(mq, redis)
        rule = _make_rule()

        count = await gen.generate_for_rule(rule)

        assert count == 1
        mq.publish.assert_called_once()
        redis.sadd.assert_called_once()

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule_without_redis(self, mock_db):
        ctx, session = _mock_db_ctx()
        mock_db.return_value = ctx

        mq = AsyncMock()
        mq.publish = AsyncMock(return_value="mock-msg-1")

        gen = TaskGenerator(mq, redis_client=None)
        rule = _make_rule(root_path="/data")

        count = await gen.generate_for_rule(rule)
        assert count == 1

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule_publish_fails(self, mock_db):
        ctx, session = _mock_db_ctx()
        mock_db.return_value = ctx

        mq = AsyncMock()
        mq.publish = AsyncMock(return_value=None)

        gen = TaskGenerator(mq)
        rule = _make_rule(root_path="/fail")

        count = await gen.generate_for_rule(rule)
        assert count == 0

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule_duplicate_task(self, mock_db):
        """任务已存在时 rowcount=0，不重复发布。"""
        session = AsyncMock()
        insert_result = MagicMock()
        insert_result.rowcount = 0
        session.execute = AsyncMock(return_value=insert_result)
        session.commit = AsyncMock()

        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db.return_value = ctx

        mq = AsyncMock()
        gen = TaskGenerator(mq)

        count = await gen.generate_for_rule(_make_rule())
        assert count == 0
        mq.publish.assert_not_called()

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_all(self, mock_db):
        ctx, session = _mock_db_ctx()
        mock_db.return_value = ctx

        mq = AsyncMock()
        mq.publish = AsyncMock(return_value="mock-msg")

        gen = TaskGenerator(mq)

        rules_result = MagicMock()
        scalars_result = MagicMock()
        scalars_result.all.return_value = [_make_rule(i) for i in range(3)]
        rules_result.scalars.return_value = scalars_result

        original_execute = session.execute

        call_count = [0]

        async def multi_call(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                return rules_result

            insert_result = MagicMock()
            insert_result.rowcount = 1
            if call_count[0] % 2 == 0:
                return insert_result

            task_obj = MagicMock()
            task_obj.id = call_count[0]
            task_obj.mq_msg_id = None
            select_result = MagicMock()
            select_result.scalar_one.return_value = task_obj
            return select_result

        session.execute = AsyncMock(side_effect=multi_call)

        total = await gen.generate_all()
        assert total == 3

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule_by_id_not_found(self, mock_db):
        session = AsyncMock()
        result = MagicMock()
        result.scalar_one_or_none.return_value = None
        session.execute = AsyncMock(return_value=result)

        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db.return_value = ctx

        mq = AsyncMock()
        gen = TaskGenerator(mq)

        count = await gen.generate_for_rule_by_id(9999)
        assert count == 0

    @patch("scheduler.core.task_generator.get_db_session")
    async def test_generate_for_rule_by_id_found(self, mock_db):
        rule = _make_rule(rule_id=5)
        session = AsyncMock()

        find_result = MagicMock()
        find_result.scalar_one_or_none.return_value = rule
        insert_result = MagicMock()
        insert_result.rowcount = 1
        task_obj = MagicMock()
        task_obj.id = 99
        task_obj.mq_msg_id = None
        select_result = MagicMock()
        select_result.scalar_one.return_value = task_obj

        session.execute = AsyncMock(side_effect=[
            find_result, insert_result, select_result,
        ])
        session.commit = AsyncMock()

        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        mock_db.return_value = ctx

        mq = AsyncMock()
        mq.publish = AsyncMock(return_value="msg-99")

        gen = TaskGenerator(mq)
        count = await gen.generate_for_rule_by_id(5)
        assert count == 1
