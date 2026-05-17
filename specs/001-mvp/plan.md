# 实现计划：阿里云网盘多账号分布式数据采集系统 MVP

**分支**：`001-mvp` | **日期**：2026-05-15 | **规范**：specs/001-mvp/spec.md
**输入**：来自 `/specs/001-mvp/spec.md` 的功能规范

## 摘要

构建一个本机可运行的多账号分布式采集系统，包含 4 个应用服务（Scheduler、Worker、AccountManager、MockAPI）和 3 个基础设施（MySQL、Redis、RocketMQ），通过 Docker Compose 一键部署。核心采集链路为：Scheduler 生成任务 → MQ 分发 → Worker 执行（目录扫描/文件下载）→ 元数据入库。

## 技术上下文

**语言/版本**：Python 3.11+
**主要依赖**：FastAPI（HTTP 服务）、SQLAlchemy 2.x（ORM）、rocketmq-python-client 5.x（MQ gRPC 客户端）、redis-py（去重/缓存）、httpx（异步 HTTP 客户端）、uvicorn（ASGI 服务器）、loguru（日志）、prometheus-client（指标）、APScheduler（定时调度）
**存储**：MySQL 8.0（元数据 + 任务状态）
**缓存/去重**：Redis 7.x（Set 去重 + 账号冷却计时）
**消息队列**：RocketMQ 5.x（任务分发，多 Topic 优先级）
**测试**：pytest + pytest-asyncio
**目标平台**：Docker Desktop（macOS / Linux）
**项目类型**：多服务（4 个 Python 服务 + Docker Compose）
**性能目标**：单 Worker asyncio 并发 10 个任务，5 分钟内完成 3 层目录全量扫描
**约束**：本机单机部署，无需跨机器网络；RocketMQ 5.x
**规模/范围**：目录 < 100 个，文件 < 1000 个，账号 3 个，Worker 2 个

## 宪章检查

| 原则 | 合规性 | 说明 |
|------|--------|------|
| I. 高性能优先 | ✅ 通过 | asyncio 异步非阻塞，Worker 并发可配置，httpx 异步客户端 |
| II. 可维护性 | ✅ 通过 | 4 服务 SRP 分离，Protocol/ABC 接口解耦，完整类型标注 |
| III. 安全基线 | ✅ 通过 | 凭据通过环境变量/API 管理，日志脱敏，无 eval/exec |
| IV. 分布式设计 | ✅ 通过 | Worker 无状态，MQ 解耦，Redis 分布式去重，按 Topic 分片 |
| V. 可观测性 | ✅ 通过 | 4 服务均暴露 Prometheus /metrics，结构化 JSON 日志 |

## 项目结构

### 文档（此功能）

```
specs/001-mvp/
├── spec.md              # 功能规范（/speckit.specify 输出）
├── plan.md              # 此文件（/speckit.plan 输出）
├── research.md          # 技术决策记录
├── data-model.md        # 数据模型
├── contracts/           # API 契约
│   ├── mock-api.yaml
│   ├── account-manager.yaml
│   ├── scheduler.yaml
│   ├── worker.yaml
│   └── task-message.yaml
├── quickstart.md        # 快速验证
├── tasks.md             # 任务清单（/speckit.tasks 输出）
└── checklists/
    └── requirements.md  # 规范质量检查清单
```

### 源代码（仓库根目录）

```
ali-spyder/
├── docker-compose.yml           # 一键启动所有服务
├── .env.example                 # 环境变量模板
├── README.md                    # 项目文档（含：项目结构、启动步骤、多账号/多Worker说明、
│                                #   查看结果、已完成/未完成/简化说明/下一步计划）
│
├── shared/                      # 共享库（跨服务复用）
│   ├── __init__.py
│   ├── models/                  # SQLAlchemy 模型（所有服务共用 schema）
│   │   ├── __init__.py
│   │   ├── base.py              # Base, engine, SessionLocal
│   │   ├── task.py              # Task 模型
│   │   ├── file_record.py       # FileRecord 模型
│   │   ├── account.py           # Account 模型
│   │   └── crawl_rule.py        # CrawlRule 模型
│   ├── messages/                # MQ 消息协议
│   │   ├── __init__.py
│   │   └── task_message.py      # TaskMessage V1
│   ├── enums/                   # 枚举定义
│   │   ├── __init__.py
│   │   ├── task_status.py       # INIT/RUNNING/SUCCESS/FAILED
│   │   └── account_status.py   # AVAILABLE/IN_USE/COOLING/INVALID
│   ├── config.py                # 共享配置（环境变量）
│   ├── http_client.py           # 异步 HTTP 客户端（Prometheus 打点 + X-Request-ID）
│   ├── logging_config.py        # loguru 结构化日志配置
│   └── tracing.py               # OpenTelemetry 链路追踪初始化
│
├── scheduler/                   # Scheduler 服务
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                  # FastAPI 入口
│   ├── api/
│   │   ├── __init__.py
│   │   ├── tasks.py             # 任务 CRUD API
│   │   ├── rules.py             # 采集规则 CRUD API
│   │   └── dashboard.py         # Web 看板 API
│   ├── core/
│   │   ├── __init__.py
│   │   ├── scheduler.py         # APScheduler 定时调度
│   │   ├── task_generator.py    # 任务生成逻辑
│   │   ├── mq_producer.py       # RocketMQ Producer
│   │   ├── recovery.py          # 断点续跑（扫 DB 重发）
│   │   └── metrics.py           # Prometheus 指标
│   └── static/                  # Web 看板前端（纯 HTML/JS）
│       └── index.html
│
├── worker/                      # Worker 服务
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                  # 入口（启动消费者）
│   ├── core/
│   │   ├── __init__.py
│   │   ├── consumer.py          # RocketMQ Consumer（asyncio）
│   │   ├── task_router.py       # 任务路由（按类型分发）
│   │   ├── dedup.py             # Redis 去重（DB 优先 + Redis SADD）
│   │   ├── retry.py             # 混合重试策略
│   │   ├── session_manager.py   # 账号会话管理（per-worker 绑定）
│   │   ├── watchdog.py          # 看门狗（AccountWatchdog + TaskWatchdog）
│   │   ├── lifecycle.py         # Worker 生命周期管理（优雅停机）
│   │   ├── mq_producer.py       # MQ Producer（发布子任务）
│   │   └── metrics.py           # Prometheus 指标
│   └── executors/
│       ├── __init__.py
│       ├── base.py              # BaseExecutor ABC
│       ├── scan_executor.py     # 目录扫描执行器
│       └── download_executor.py # 文件下载执行器
│
├── account_manager/             # AccountManager 服务
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                  # FastAPI 入口
│   ├── api/
│   │   ├── __init__.py
│   │   └── accounts.py          # 账号 CRUD + 获取/释放/失效 API
│   └── core/
│       ├── __init__.py
│       ├── account_pool.py      # 账号池管理（分配/轮换/冷却 + CRUD 业务逻辑）
│       └── metrics.py           # Prometheus 指标
│
├── mock_api/                    # MockAPI 服务
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                  # FastAPI 入口
│   ├── api/
│   │   ├── __init__.py
│   │   ├── auth.py              # 登录认证（固定 Token）
│   │   ├── files.py             # 目录列表 + 文件下载
│   │   └── admin.py             # 管理接口（控制异常模拟）
│   ├── core/
│   │   ├── __init__.py
│   │   ├── fake_drive.py        # 模拟网盘数据（3 层目录 + 10+ 文件）
│   │   ├── token_manager.py     # Token 管理（第 N 次返回 401）
│   │   └── metrics.py           # Prometheus 指标
│   └── data/
│       └── drive_structure.json # 预置目录结构
│
├── scripts/                     # 初始化脚本
│   ├── init_accounts.py         # 通过 API 预置 3 个账号
│   ├── init_rules.py            # 通过 API 预置采集规则
│   └── init_db.py               # 数据库 schema 初始化
│
├── config/                      # 配置文件
│   └── rocketmq/
│       └── broker.conf
│
└── tests/                       # 测试
    ├── conftest.py
    ├── test_shared/             # 共享模块单元测试
    ├── test_scheduler/
    ├── test_worker/
    ├── test_account_manager/
    ├── test_mock_api/
    └── integration/             # 跨服务端到端集成测试
```

**结构决策**：采用多服务单仓库（monorepo）结构，通过 `shared/` 目录共享数据模型和消息协议。每个服务独立 Dockerfile 和 requirements.txt。选择 monorepo 是因为 MVP 阶段频繁跨服务修改，单仓库降低同步成本。

## 可观测性架构

### Prometheus 指标采集

```
                      ┌─────────────┐
                      │ Prometheus  │  (未来可选，MVP 手动 curl /metrics)
                      └──────┬──────┘
                             │ scrape
         ┌───────────┬───────┼───────────┬──────────────┐
         ▼           ▼       ▼           ▼              ▼
   ┌──────────┐ ┌─────────┐ ┌─────────┐ ┌────────────┐ ┌────────┐
   │ Scheduler│ │  Worker  │ │ Worker  │ │AccountMgr  │ │MockAPI │
   │ :8002    │ │ :9090    │ │ :9091   │ │ :8001      │ │ :8000  │
   │ /metrics │ │ /metrics │ │ /metrics│ │ /metrics   │ │/metrics│
   └──────────┘ └─────────┘ └─────────┘ └────────────┘ └────────┘
```

**Worker 指标暴露方案**：Worker 进程内使用 `prometheus_client.start_http_server(port)` 启动独立 HTTP 端口（默认 9090，可通过 `METRICS_PORT` 环境变量配置）。Docker Compose 中 worker-1 映射 9090，worker-2 映射 9091，避免端口冲突。

**指标命名规范**：遵循 Prometheus 命名约定 `{service}_{subsystem}_{name}_{unit}`，详见宪章 V.可观测性 指标目录。

### 监控告警设计

MVP 阶段通过应用内日志告警替代独立告警系统：

| 告警条件 | 检测方式 | 触发动作 |
|---------|---------|---------|
| 连续 3 分钟任务成功率 < 50% | Worker 内部滑动窗口计数器 | CRITICAL 日志 + 指标标记 |
| 所有账号不可用 | AccountManager 每次 acquire 检查 | CRITICAL 日志，Worker 暂停消费 |
| MQ 消费延迟 > 60s | Worker 比对消息时间戳 vs 当前时间 | WARNING 日志 |
| 单任务执行 > 120s | Worker asyncio.wait_for 超时 | 任务标记 FAILED + WARNING 日志 |
| Worker 连续 5 任务失败 | Worker 内部连续失败计数器 | CRITICAL 日志，Worker 主动暂停并重新获取账号 |

**Worker 自保护机制**：当连续失败计数达到阈值时，Worker 不会直接退出，而是暂停消费 30 秒，尝试切换账号后恢复。

### 任务追踪设计

MVP 通过结构化日志字段实现跨服务追踪：

```json
{
  "timestamp": "2026-05-15T10:30:00Z",
  "level": "INFO",
  "service": "worker",
  "worker_id": "worker-1",
  "task_id": 42,
  "task_type": "scan",
  "account_id": 1,
  "rule_id": 3,
  "parent_task_id": 10,
  "mq_msg_id": "msg-xxx",
  "duration_ms": 150,
  "message": "任务执行完成"
}
```

所有日志必须包含 `task_id` 和 `worker_id`，通过这两个字段可在日志中完整追踪一个任务从 Scheduler 生成 → MQ 发布 → Worker 消费 → 执行结果 的全链路。

## 并发安全设计

### 1. 账号池并发安全

**问题**：多个 Worker 同时调用 `POST /accounts/acquire`，可能被分配到同一个账号。

**方案**：AccountManager 使用数据库行级锁：

```sql
BEGIN;
SELECT id, username, token FROM accounts
WHERE status = 'available'
ORDER BY last_used_at ASC NULLS FIRST
LIMIT 1
FOR UPDATE SKIP LOCKED;  -- 跳过已被其他事务锁定的行

UPDATE accounts SET status = 'in_use', bound_worker_id = :worker_id WHERE id = :id;
COMMIT;
```

`FOR UPDATE SKIP LOCKED` 确保多个 Worker 并发获取时各自锁定不同行，避免等待和死锁。

### 2. 账号绑定看门狗（Redisson Watchdog 模式）

**问题**：Worker 崩溃后账号永久锁死在 `in_use` 状态。

**方案**：参考 Redisson 的 Watchdog 自动续期机制：

```
                   Worker 进程
                ┌─────────────────────────┐
                │  AccountWatchdog        │
                │  ├─ start()             │
                │  │  SET account:bound:{id} worker_id EX 60  ← 初始 TTL
                │  │  启动后台续期 Task     │
                │  ├─ _renewal_loop()     │
                │  │  每 20s: EXPIRE account:bound:{id} 60    ← 自动续期
                │  └─ stop()              │
                │     DEL account:bound:{id}                  ← 正常释放
                └─────────────────────────┘
                         │ Worker 崩溃
                         ▼
                  续期停止 → 60s 后 Key 过期
                         │
                ┌────────▼──────────┐
                │  AccountManager   │
                │  后台扫描 (每 10s) │
                │  检查 in_use 账号  │
                │  的 Redis Key      │
                │  Key 不存在 →      │
                │  释放为 available  │
                └───────────────────┘
```

**关键参数**：
- `bind_ttl = 60s`：Redis 绑定 Key 的 TTL
- `renewal_interval = bind_ttl / 3 = 20s`：续期间隔
- Worker 正常运行时 Key 永远不会过期（持续续期）
- Worker 崩溃后最多 60s 账号自动释放

**AccountManager 回收逻辑**：

```python
async def recover_stuck_accounts(self):
    in_use_accounts = await db.query(Account).filter(Account.status == 'in_use').all()
    for account in in_use_accounts:
        key_exists = await redis.exists(f"account:bound:{account.id}")
        if not key_exists:
            await db.execute(
                update(Account)
                .where(Account.id == account.id, Account.status == 'in_use')
                .values(status='available', bound_worker_id=None, failure_count=0)
            )
            logger.critical(f"账号 {account.id} 绑定超时，自动释放（Worker 可能已崩溃）")
```

### 3. 去重操作顺序与一致性

**操作顺序（DB 优先）**：

```
步骤 1: INSERT INTO tasks (...) ON DUPLICATE KEY IGNORE
        → affected_rows = 1: 新任务，继续
        → affected_rows = 0: 已存在，跳过
步骤 2: SADD dedup:{rule_id}:{batch_id}:{path}
        → 标记去重（即使失败也不影响正确性）
步骤 3: Publish MQ 消息
```

**崩溃恢复矩阵**：

| 崩溃时机 | DB 状态 | Redis 状态 | MQ 状态 | 恢复方式 |
|---------|---------|-----------|---------|---------|
| 步骤 1 后 | INIT | 无标记 | 无消息 | Scheduler 恢复扫描 INIT 任务重发 |
| 步骤 2 后 | INIT | 已标记 | 无消息 | Scheduler 恢复扫描 INIT 任务重发 |
| 步骤 3 后 | INIT | 已标记 | 有消息 | 完整流程，无需恢复 |

**Redis 去重 Key TTL 管理**：

每次调度批次生成 `batch_id`（Unix 时间戳），Key 格式：`dedup:{rule_id}:{batch_id}:{path_hash}`

```python
batch_id = int(time.time())
key = f"dedup:{rule_id}:{batch_id}"
pipeline = redis.pipeline()
pipeline.sadd(key, path_hash)
pipeline.expire(key, schedule_interval * 2)  # TTL = 2 × 调度间隔
pipeline.execute()
```

**Redis 宕机降级**：Worker 降级为 DB UNIQUE INDEX 去重（`INSERT ... ON DUPLICATE KEY IGNORE`），性能降低但正确性不受影响。

### 4. 任务状态竞态与乐观锁

**MQ 重投递场景**：

```sql
-- Worker 接收任务后的第一步：抢占执行权
UPDATE tasks SET status = 'running', worker_id = :worker_id, start_time = NOW()
WHERE id = :task_id AND status IN ('init', 'failed');
-- affected_rows = 0 → 跳过并 ACK
```

**FileRecord + Task 原子更新**：

```python
async with db_session.begin():
    # 幂等写入 FileRecord
    stmt = insert(FileRecord).values(...).on_duplicate_key_update(
        download_status=insert_stmt.inserted.download_status
    )
    await db_session.execute(stmt)
    # 原子更新 Task 状态
    await db_session.execute(
        update(Task).where(Task.id == task_id).values(status='success', end_time=func.now())
    )
```

### 5. 任务执行看门狗（防止长任务误判超时）

**问题**：Scheduler 恢复时只看 `start_time` 超时判断，但大文件下载可能合法运行很长时间。

**方案**：Worker 对长任务使用 Redis Key 续期（类似账号看门狗）：

```
                Worker 执行任务
                ┌──────────────────────────────┐
                │  TaskWatchdog                │
                │  ├─ start()                  │
                │  │  SET task:alive:{id} 1 EX 300  ← 初始 TTL 5 min
                │  ├─ renew()                  │
                │  │  EXPIRE task:alive:{id} 300     ← 每个分页/分片后续期
                │  └─ stop()                   │
                │     DEL task:alive:{id}            ← 任务完成后删除
                └──────────────────────────────┘
```

**执行器调用 renew 的时机**：
- `ScanExecutor`：每扫描一页目录列表后调用 `renew()`
- `DownloadExecutor`：每获取一个文件元数据后调用 `renew()`（MVP 无实际分片下载，但接口预留）

**Scheduler 恢复逻辑更新**：

```python
async def recover_running_tasks(self):
    running_tasks = await db.query(Task).filter(Task.status == 'running').all()
    for task in running_tasks:
        key_exists = await redis.exists(f"task:alive:{task.id}")
        if not key_exists:
            # Redis Key 已过期 → Worker 已死或任务卡住
            await redis.srem(f"dedup:{task.rule_id}:{batch_id}", task.target_path_hash)
            await db.execute(
                update(Task)
                .where(Task.id == task.id, Task.status == 'running')
                .values(status='init', worker_id=None, start_time=None)
            )
            # 重新发布到 MQ
            await mq_producer.publish(task_message)
```

### 6. 账号冷却一致性

**实现**：
1. Worker 报告 429 → AccountManager 设置 `account.status = 'cooling'`，同时 `SET account:cooling:{id} 1 EX {cooling_seconds}`
2. AccountManager 后台扫描每 10 秒检查：
   - Redis `account:cooling:{id}` Key 是否存在
   - DB `cooling_until < NOW()`
   两者任一满足则恢复为 `available`

**乐观锁保护**：

```sql
UPDATE accounts SET status = 'available', cooling_until = NULL
WHERE id = :id AND status = 'cooling'
```

### 7. Worker 优雅停机

```python
class WorkerLifecycle:
    async def graceful_shutdown(self, sig):
        logger.info(f"收到 {sig}，开始优雅停机")
        
        # 1. 停止消费新消息
        self.consumer.shutdown()
        
        # 2. 等待进行中的任务完成（最多 25s）
        try:
            await asyncio.wait_for(
                asyncio.gather(*self.pending_tasks, return_exceptions=True),
                timeout=25  # Docker stop_grace_period=30, 留 5s buffer
            )
        except asyncio.TimeoutError:
            logger.warning("部分任务未在超时内完成，将由恢复机制处理")
        
        # 3. 停止看门狗续期
        await self.account_watchdog.stop()
        for wd in self.task_watchdogs.values():
            await wd.stop()
        
        # 4. 释放账号
        await self.session_manager.release_account()
        
        # 5. 关闭连接
        await self.db_engine.dispose()
        await self.redis.close()
```

### 8. 基础设施配置约束

- **DB 连接池**：`pool_size = max_concurrency + 2`（余量给管理查询和后台任务）
- **APScheduler**：`max_instances=1, coalesce=True, misfire_grace_time=60`
- **Docker**：`stop_grace_period: 30s`（与 Worker 优雅停机超时匹配）

### 9. 进程锁 vs 分布式锁一致性

所有跨进程临界区均使用分布式级别的锁机制（DB 行级锁或 Redis 原子操作），无进程级锁导致的分布式安全问题。

唯一的进程级锁 `asyncio.Lock` 用于 Worker 内部的 `SessionManager`，保护同一 Worker 内多个 asyncio 任务并发访问 token。此场景不需要分布式锁，因为：(1) 每个 Worker 绑定独立账号，不存在跨进程 token 竞争；(2) `asyncio.Lock` + double-checked locking 保证同一进程内不会重复切换账号。

### 10. 服务启动顺序与依赖

Docker Compose `depends_on` + `healthcheck` 保证启动顺序：

```
MySQL → Redis → RocketMQ → AccountManager → Scheduler → Worker
```

Worker 启动时如果 AccountManager 未就绪，`acquire` 调用失败，Worker 以指数退避重试（最多 10 次，初始间隔 2s，最大间隔 30s）。

### 11. 竞态场景完整覆盖矩阵

| # | 场景 | 涉及组件 | 保护机制 | 锁级别 |
|---|------|---------|---------|-------|
| 1 | 多 Worker 并发 acquire | AccountMgr ↔ DB | FOR UPDATE SKIP LOCKED | DB 行级锁 |
| 2 | Worker 崩溃账号锁死 | Worker → Redis → AccountMgr | AccountWatchdog TTL + 后台扫描 | Redis TTL |
| 3 | 双重 release | Worker → AccountMgr | WHERE 条件幂等 | DB 乐观锁 |
| 4 | acquire 与 report 并发 | Worker ↔ AccountMgr ↔ DB | 行级锁隔离 | DB 行级锁 |
| 5 | 冷却恢复竞态 | AccountMgr → DB + Redis | 乐观锁 + SKIP LOCKED | DB 乐观锁 |
| 6 | 去重 SADD ↔ DB INSERT | Worker ↔ Redis ↔ DB | DB INSERT 优先 | DB UNIQUE |
| 7 | 去重 Key 内存泄漏 | Worker → Redis | batch_id 分组 + TTL | Redis TTL |
| 8 | Redis 宕机降级 | Worker ↔ Redis ↔ DB | DB UNIQUE INDEX 兜底 | DB UNIQUE |
| 9 | Redis 重启数据丢失 | Redis ↔ DB | DB 乐观锁阻止重复执行 | DB 乐观锁 |
| 10 | MQ 重投递任务竞态 | MQ → Worker ↔ DB | 乐观锁 affected_rows | DB 乐观锁 |
| 11 | FileRecord + Task 非原子 | Worker ↔ DB | 单事务 + 幂等 INSERT | DB 事务 |
| 12 | Scheduler 恢复误判 | Scheduler ↔ Redis ↔ DB | TaskWatchdog Key 检测 | Redis TTL |
| 13 | Worker 优雅停机 | Worker → 全部 | SIGTERM handler | 进程级 |
| 14 | DB 连接池耗尽 | Worker ↔ DB | pool_size ≥ concurrency | 配置级 |
| 15 | APScheduler 重叠 | Scheduler | max_instances=1 | 进程级 |
| 16 | 双 Scheduler 实例 | Scheduler ↔ DB | DB 乐观锁 + 单实例约束 | DB 乐观锁 |
| 17 | Worker 启动顺序 | Worker → AccountMgr | 重试机制 + depends_on | 应用级 |
| 18 | 规则路径重叠 | Scheduler → Worker | per-rule 去重 + UNIQUE | DB UNIQUE |
| 19 | asyncio 内 token 切换 | Worker 内部 | asyncio.Lock + double-check | 进程级 |
| 20 | 规则变更与在途任务 | Scheduler → MQ → Worker | RuleSnapshot 快照隔离 | MQ 消息级 |

## 复杂性跟踪

| 违规 | 为什么需要 | 更简单的替代方案被拒绝的原因 |
|------|----------|---------------------------|
| RocketMQ 5.x（3 容器 + gRPC Proxy） | 生产级可靠性，SimpleConsumer ACK/NACK 实现失败消息自动重投递 | Redis Queue 更简单但不支持消息确认和延迟重投 |
| 多 Topic 优先级 + SimpleConsumer 双实例 | 目录扫描必须优先于文件下载，SimpleConsumer 实现真正的优先拉取 | PushConsumer 并行推送无法保证优先级 |
| asyncio 并发模型 | 宪章要求高性能优先，I/O 密集型任务适合协程 | 线程池更简单但资源开销大，扩展性差 |
