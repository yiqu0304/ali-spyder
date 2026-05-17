"""Redis 去重模块 — DB INSERT 优先 + Redis SADD + 宕机降级。"""

from __future__ import annotations

from loguru import logger
from sqlalchemy import text

from shared.models.base import get_db_session


_ALLOWED_EXTRA_COLUMNS = frozenset({"priority", "parent_task_id", "file_id"})


class DedupChecker:
    """分布式去重检查器（DB 优先，Redis 加速）。"""

    def __init__(self, redis_client=None) -> None:
        self._redis = redis_client

    async def is_duplicate_in_redis(self, key: str, member: str) -> bool:
        """通过 Redis Set 快速检查去重。

        Args:
            key: Redis Set 的 key。
            member: 待检查的成员。

        Returns:
            True 表示已存在（重复），False 表示不存在。
        """
        if self._redis is None:
            return False
        try:
            return bool(await self._redis.sismember(key, member))
        except Exception as e:
            logger.warning("Redis 去重查询失败，降级到 DB", error=str(e))
            return False

    async def try_insert_task(
        self,
        task_type: str,
        target_path: str,
        rule_id: int,
        **extra_fields,
    ) -> int | None:
        """尝试插入任务（利用 UNIQUE INDEX 去重）。

        Args:
            task_type: 任务类型。
            target_path: 目标路径。
            rule_id: 规则 ID。
            **extra_fields: 额外字段（如 file_id, priority, parent_task_id）。

        Returns:
            新任务 ID，已存在返回 None。
        """
        async with get_db_session() as session:
            columns = "task_type, target_path, rule_id"
            values = ":task_type, :target_path, :rule_id"
            params: dict = {
                "task_type": task_type,
                "target_path": target_path,
                "rule_id": rule_id,
            }

            for field_name, field_value in extra_fields.items():
                if field_value is not None:
                    if field_name not in _ALLOWED_EXTRA_COLUMNS:
                        raise ValueError(f"非法列名: {field_name}")
                    columns += f", {field_name}"
                    values += f", :{field_name}"
                    params[field_name] = field_value

            result = await session.execute(
                text(
                    f"INSERT INTO tasks ({columns}) VALUES ({values}) "
                    "ON DUPLICATE KEY UPDATE id=id"
                ),
                params,
            )
            await session.commit()

            if result.rowcount == 0:
                logger.debug("任务已存在", task_type=task_type, path=target_path)
                return None

            id_result = await session.execute(text("SELECT LAST_INSERT_ID()"))
            task_id = id_result.scalar()
            return task_id

    async def mark_in_redis(self, key: str, member: str, ttl: int = 600) -> None:
        """在 Redis Set 中标记已处理。

        Args:
            key: Redis Set 的 key。
            member: 待标记的成员。
            ttl: Key 的 TTL（秒）。
        """
        if self._redis is None:
            return
        try:
            pipe = self._redis.pipeline()
            pipe.sadd(key, member)
            pipe.expire(key, ttl)
            await pipe.execute()
        except Exception as e:
            logger.warning("Redis 去重标记失败（不影响正确性）", error=str(e))
