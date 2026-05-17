# 技术细节文档

> 本文档基于 `specs/001-mvp/` 规范体系整理，涵盖系统架构设计、核心技术决策、并发安全模型、数据交互协议等关键技术细节。

---

## 目录

- [1. 功能需求与成功标准](#1-功能需求与成功标准)
- [2. 系统架构](#2-系统架构)
- [3. 数据模型](#3-数据模型)
- [4. 状态机设计](#4-状态机设计)
- [5. 消息协议](#5-消息协议)
- [6. 锁与并发控制](#6-锁与并发控制)
- [7. 去重策略](#7-去重策略)
- [8. 重试机制](#8-重试机制)
- [9. 优先级队列](#9-优先级队列)
- [10. 断点续跑](#10-断点续跑)
- [11. 可观测性](#11-可观测性)
- [12. API 契约](#12-api-契约)
- [13. 配置管理](#13-配置管理)
- [14. 技术决策记录](#14-技术决策记录)
- [15. 竞态场景覆盖矩阵](#15-竞态场景覆盖矩阵)
- [16. 关键流程时序图](#16-关键流程时序图)

---

## 1. 功能需求与成功标准

### 1.1 功能需求清单 (FR-001 ~ FR-029)

#### Scheduler 服务

| ID | 需求描述 | 对应模块 |
|----|---------|---------|
| FR-001 | 定时调度能力，按配置间隔扫描规则生成任务 | `scheduler/core/scheduler.py` (APScheduler) |
| FR-002 | 支持两类任务——目录扫描 + 文件下载 | `shared/enums/task_status.py` |
| FR-003 | 通过 RocketMQ 发送 TaskMessage V1 消息 | `scheduler/core/mq_producer.py` |
| FR-004 | 记录任务状态 (INIT→RUNNING→SUCCESS/FAILED) 和 MQ 消息 ID | `shared/models/task.py` |

#### Worker 服务

| ID | 需求描述 | 对应模块 |
|----|---------|---------|
| FR-005 | asyncio 协程并发消费，并发数可配置 | `worker/core/consumer.py` |
| FR-006 | 目录扫描执行器调用 MockAPI，Worker 直发子任务到 MQ | `worker/executors/scan_executor.py` |
| FR-007 | 文件下载执行器调用 MockAPI，直连 MySQL 记录元数据 | `worker/executors/download_executor.py` |
| FR-008 | Redis Set 检查去重，已处理不重复执行 | `worker/core/dedup.py` |
| FR-009 | 混合重试——本地 3 次指数退避 + MQ 重投递 | `worker/core/retry.py` |
| FR-010 | per-Worker 绑定模式，仅失效时切换 | `worker/core/session_manager.py` |

#### AccountManager 服务

| ID | 需求描述 | 对应模块 |
|----|---------|---------|
| FR-011 | REST API 管理账号生命周期 | `account_manager/api/accounts.py` |
| FR-012 | 至少 3 个账号，通过 API CRUD 管理 | `account_manager/core/account_pool.py` |
| FR-013 | 账号轮换——失效后自动分配下一个可用 | `account_pool.acquire()` + `report()` |
| FR-014 | 账号四态：available / in_use / cooling / invalid | `shared/enums/account_status.py` |

#### MockAPI 服务

| ID | 需求描述 | 对应模块 |
|----|---------|---------|
| FR-015 | 模拟登录认证 + 目录列表(分页) + 文件下载 | `mock_api/api/auth.py`, `files.py` |
| FR-016 | 3 层目录结构 + 10+ 模拟文件 | `mock_api/data/filesystem.json` |
| FR-017 | 模拟 401/429/500 异常 | `mock_api/api/admin.py` |

#### 存储 / 部署 / 日志 / 交付

| ID | 需求描述 |
|----|---------|
| FR-018 | file_records 持久化（file_id, file_name, file_path, file_size, download_status, account_id, crawled_at） |
| FR-019 | tasks 持久化（task_type, status, retry_count, error_msg, start_time, end_time） |
| FR-020 | Docker Compose 一键启动 |
| FR-021 | 健康检查 + depends_on 保证启动顺序 |
| FR-022 | 结构化日志（任务开始/成功/失败/账号切换） |
| FR-023 | README 文档完整 |
| FR-024 | 初始化脚本或 API 预置 3 个账号 |
| FR-025 | 样例采集结果 |

#### 增强能力（全部实现）

| ID | 需求描述 |
|----|---------|
| FR-026 | 断点续跑（Scheduler 扫 DB 重发 + Redis 去重跳过已完成） |
| FR-027 | 优先级队列（scan-high / download-low 多 Topic） |
| FR-028 | Web 看板（Scheduler 内置前端，任务/账号/规则管理） |
| FR-029 | 4 个服务全部暴露 Prometheus /metrics |

### 1.2 成功标准 (SC-001 ~ SC-011)

| 编号 | 标准 | 验证方式 |
|------|------|---------|
| SC-001 | 5 分钟内完成 3 层目录全量扫描 | `tasks/stats` API 检查 success_rate |
| SC-002 | 1 个账号失效后自动切换，全部采集完成 | MockAPI admin 模拟 401 + 观察切换 |
| SC-003 | 2 Worker 并发无重复文件记录 | `SELECT file_id, COUNT(*) ... HAVING cnt > 1` |
| SC-004 | 3 次重试内成功，重试记录可追溯 | 日志 + DB retry_count |
| SC-005 | `docker-compose up -d` 后 2 分钟内全部 healthy | `docker-compose ps` |
| SC-006 | 日志展示完整任务生命周期 | `docker-compose logs` grep |
| SC-007 | README 文档清晰，无需额外沟通 | 新用户验证 |
| SC-008 | 中断重启后不重复已完成任务 | 断点续跑测试 |
| SC-009 | 高优先级任务优先被消费 | scan 先于 download 完成 |
| SC-010 | Web 看板展示任务/进度/账号 | 浏览器访问 /dashboard |
| SC-011 | Prometheus 指标可正常抓取 | `curl /metrics` |

---

## 2. 系统架构

### 2.1 服务拓扑

```mermaid
graph TB
    subgraph MQ["RocketMQ 5.x (gRPC Proxy :8081)"]
        T1["task-scan-high (P1)"]
        T2["task-download-low (P0)"]
    end

    subgraph SCH["Scheduler :8002"]
        S1[TaskScheduler / APScheduler]
        S2[TaskGenerator]
        S3[RecoveryManager]
        S4[Web Dashboard + REST API]
    end

    subgraph WK["Worker ×N"]
        W1[TaskConsumer / asyncio 协程池]
        W2[ScanExecutor / DownloadExecutor]
        W3[DedupChecker / RetryHandler]
        W4[AccountWatchdog / TaskWatchdog]
    end

    subgraph AM["AccountManager :8001"]
        A1["AccountPool<br/>(FOR UPDATE SKIP LOCKED)"]
    end

    DB[(MySQL 8.0 :3306<br/>tasks / accounts<br/>file_records / crawl_rules)]
    RD[(Redis 7 :6379<br/>dedup:set / account:* / task:*)]
    MOCK["MockAPI :8000<br/>(模拟阿里云盘)"]

    SCH -->|publish| MQ
    MQ -->|consume| WK
    WK -->|proxy| AM
    SCH --> DB
    WK --> DB
    AM --> DB
    WK --> RD
    WK --> MOCK
```

### 2.2 数据流

```mermaid
graph TD
    subgraph Phase1["1️⃣ 任务生成"]
        S[Scheduler] -->|读取 CrawlRule| DB1[(MySQL)]
        S -->|INSERT task type=scan| DB1
        S -->|publish TaskMessage| MQ1[task-scan-high]
    end

    subgraph Phase2["2️⃣ 目录扫描"]
        MQ1 -->|consume| W1[Worker]
        W1 -->|claim: INIT→RUNNING| DB2[(MySQL)]
        W1 -->|GET /drive/list| API[MockAPI]
        API -->|items: folders + files| W1
        W1 -->|子目录: INSERT + SADD + publish| MQ1
        W1 -->|文件: INSERT + SADD + publish| MQ2[task-download-low]
        W1 -->|RUNNING→SUCCESS| DB2
    end

    subgraph Phase3["3️⃣ 文件采集"]
        MQ2 -->|consume| W2[Worker]
        W2 -->|claim: INIT→RUNNING| DB3[(MySQL)]
        W2 -->|GET /drive/download| API
        W2 -->|INSERT file_records<br/>ON DUPLICATE KEY UPDATE| DB3
        W2 -->|RUNNING→SUCCESS| DB3
    end

    style Phase1 fill:#e3f2fd,stroke:#1565c0
    style Phase2 fill:#e8f5e9,stroke:#2e7d32
    style Phase3 fill:#fff3e0,stroke:#e65100
```

**关键决策**：Worker 直接发布子任务到 MQ（Worker 具备 Producer 能力），不回传 Scheduler，减少网络延迟。

### 2.3 启动顺序

Docker Compose `depends_on` + `healthcheck` 保证：

```mermaid
graph LR
    MySQL --> Redis --> MQ["RocketMQ<br/>(NameServer→Broker→Proxy→Init Topics)"]
    MQ --> AM[AccountManager]
    AM --> SCH[Scheduler]
    SCH --> W1[Worker-1]
    SCH --> W2[Worker-2]
```

---

## 3. 数据模型

### 3.1 ER 关系

```mermaid
erDiagram
    CrawlRule ||--o{ Task : "1:N 生成"
    Account ||--o{ Task : "1:N 绑定"
    Task ||--o| FileRecord : "1:1 仅download"
    Task ||--o{ Task : "1:N parent_task_id 自引用"
```

### 3.2 tasks 表

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 任务 ID |
| task_type | VARCHAR(20) | NOT NULL | `scan` / `download` |
| target_path | VARCHAR(500) | NOT NULL | 目标路径 |
| file_id | VARCHAR(100) | NULLABLE | 文件 ID（仅 download） |
| status | VARCHAR(20) | NOT NULL, DEFAULT 'init' | init / running / success / failed |
| priority | INT | NOT NULL, DEFAULT 0 | 0=低(download), 1=高(scan) |
| account_id | BIGINT | FK → accounts.id | 执行账号 |
| rule_id | BIGINT | FK → crawl_rules.id | 关联规则 |
| worker_id | VARCHAR(50) | NULLABLE | 执行 Worker |
| retry_count | INT | NOT NULL, DEFAULT 0 | 已重试次数 |
| max_retries | INT | NOT NULL, DEFAULT 3 | 最大重试次数 |
| error_msg | TEXT | NULLABLE | 最后错误信息 |
| mq_msg_id | VARCHAR(100) | NULLABLE | MQ 消息 ID |
| parent_task_id | BIGINT | FK → tasks.id | 父任务（递归扫描来源） |
| start_time | DATETIME | NULLABLE | 执行开始时间 |
| end_time | DATETIME | NULLABLE | 执行结束时间 |

**索引**：
- `idx_status` (status) — 断点续跑查询
- `idx_rule_status` (rule_id, status) — 规则维度查询
- `idx_account` (account_id) — 账号维度查询
- `UNIQUE idx_dedup` (task_type, target_path, rule_id) — DB 级去重兜底

### 3.3 accounts 表

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 账号 ID |
| username | VARCHAR(100) | NOT NULL, UNIQUE | 用户名 |
| token | VARCHAR(500) | NULLABLE | Token（mock: `mock-token-{username}`） |
| status | VARCHAR(20) | NOT NULL, DEFAULT 'available' | available / in_use / cooling / invalid |
| bound_worker_id | VARCHAR(50) | NULLABLE | 绑定的 Worker ID |
| cooling_until | DATETIME | NULLABLE | 冷却截止时间 |
| last_used_at | DATETIME | NULLABLE | 最后使用时间 |
| failure_count | INT | NOT NULL, DEFAULT 0 | 连续失败次数 |

### 3.4 file_records 表

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 记录 ID |
| file_id | VARCHAR(100) | NOT NULL | 网盘文件 ID |
| file_name | VARCHAR(255) | NOT NULL | 文件名 |
| file_path | VARCHAR(500) | NOT NULL | 完整路径 |
| file_size | BIGINT | NOT NULL, DEFAULT 0 | 字节大小 |
| mime_type | VARCHAR(100) | NULLABLE | MIME 类型 |
| download_status | VARCHAR(20) | NOT NULL, DEFAULT 'pending' | pending / downloaded / failed |
| account_id | BIGINT | FK → accounts.id | 使用的账号 |
| task_id | BIGINT | FK → tasks.id | 关联的下载任务 |
| crawled_at | DATETIME | NOT NULL, DEFAULT NOW() | 抓取时间 |

**索引**：`UNIQUE idx_file_dedup` (file_id, file_path) — 文件级去重

### 3.5 crawl_rules 表

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 规则 ID |
| name | VARCHAR(100) | NOT NULL | 规则名称 |
| account_id | BIGINT | FK → accounts.id | 关联账号 |
| root_path | VARCHAR(500) | NOT NULL, DEFAULT '/' | 采集根目录 |
| max_depth | INT | NOT NULL, DEFAULT 10 | 最大递归深度 |
| schedule_interval | INT | NOT NULL, DEFAULT 300 | 调度间隔（秒） |
| is_active | BOOLEAN | NOT NULL, DEFAULT TRUE | 是否启用 |
| last_run_at | DATETIME | NULLABLE | 上次执行时间 |

---

## 4. 状态机设计

### 4.1 任务状态机

```mermaid
stateDiagram-v2
    [*] --> INIT : Scheduler/Worker 创建任务
    INIT --> RUNNING : Worker claim
    RUNNING --> SUCCESS : 执行成功
    RUNNING --> FAILED : 执行失败

    FAILED --> RUNNING : MQ 重投递 → Worker re-claim<br/>(retry_count < max_retries)
    FAILED --> [*] : retry_count >= max_retries<br/>永久失败

    state INIT {
        direction LR
        note right of INIT : DB 记录已创建<br/>等待 Worker 消费
    }

    state RUNNING {
        direction LR
        note right of RUNNING : Worker 正在执行<br/>TaskWatchdog 续期中
    }
```

**Claim 机制**（乐观锁）：

```sql
UPDATE tasks SET status = 'running', worker_id = :worker_id, start_time = NOW()
WHERE id = :task_id
  AND status IN ('init', 'failed')
  AND retry_count < max_retries;
-- affected_rows = 0 → 已被其他 Worker claim 或达到最大重试次数，跳过并 ACK
-- affected_rows = 1 → 成功 claim，开始执行
```

FAILED 任务无需回退到 INIT，MQ 重投递后直接从 FAILED 状态被新 Worker re-claim 为 RUNNING。

### 4.2 账号状态机

```mermaid
stateDiagram-v2
    [*] --> AVAILABLE : 创建账号

    AVAILABLE --> IN_USE : acquire(worker_id)<br/>FOR UPDATE SKIP LOCKED
    IN_USE --> AVAILABLE : release(worker_id)<br/>或 Watchdog 超时释放
    IN_USE --> COOLING : report(rate_limited)<br/>收到 429 限流
    IN_USE --> INVALID : report(invalid)<br/>收到 401 + 自动分配新账号

    COOLING --> AVAILABLE : cooling_until 到期<br/>AccountManager 定时恢复

    INVALID --> AVAILABLE : 人工介入恢复

    state IN_USE {
        direction LR
        note right of IN_USE : 已绑定 Worker<br/>Redis Key 续期中<br/>account:bound:{id}
    }

    state COOLING {
        direction LR
        note right of COOLING : 临时限流<br/>到期自动恢复<br/>Redis TTL 计时
    }

    state INVALID {
        direction LR
        note right of INVALID : 永久失效<br/>需人工介入
    }
```

**转换规则**：

| 原状态 | 目标状态 | 触发条件 | SQL 保护 |
|--------|---------|---------|---------|
| AVAILABLE | IN_USE | Worker acquire | `FOR UPDATE SKIP LOCKED` |
| IN_USE | AVAILABLE | Worker release / Watchdog 超时 | `WHERE status='in_use'` |
| IN_USE | COOLING | 收到 429 限流 | 设置 `cooling_until` |
| IN_USE | INVALID | 收到 401 且无法恢复 | `failure_count` 递增 |
| COOLING | AVAILABLE | `cooling_until < NOW()` | `WHERE status='cooling'` |
| INVALID | AVAILABLE | 人工介入 | 手动 API 调用 |

---

## 5. 消息协议

### 5.1 TaskMessage V1

```yaml
TaskMessage:
  version: 1
  fields:
    task_id: int                    # DB 中的任务 ID
    task_type: "scan" | "download"  # 任务类型
    target_path: string             # 目标路径
    file_id: string | null          # 文件 ID（仅 download）
    priority: int                   # 优先级（0=低, 1=高）
    retry_count: int                # 当前重试次数
    max_retries: int                # 最大重试次数
    parent_task_id: int | null      # 父任务 ID
    rule_snapshot: RuleSnapshot     # 规则快照
    created_at: datetime            # 消息创建时间

RuleSnapshot:
  fields:
    rule_id: int
    account_id: int
    root_path: string
    max_depth: int
```

**序列化**：JSON (UTF-8)

**设计要点**：`rule_snapshot` 快照规则配置到消息中，防止规则运行时被修改导致执行中任务行为不一致。

### 5.2 Topic 分配

| Topic | 优先级 | Producer | Consumer | 消息类型 |
|-------|--------|----------|----------|---------|
| `task-scan-high` | 高 | Scheduler, Worker | Worker | TaskMessage (task_type=scan) |
| `task-download-low` | 低 | Worker | Worker | TaskMessage (task_type=download) |

### 5.3 消费策略

```yaml
consumer_config:
  group: "ali-spyder-worker-group"
  strategy: "先拉 task-scan-high，无消息再拉 task-download-low"
  ack_mode: "manual"                  # 执行完成后手动 ACK
  max_reconsume_times: 3              # MQ 级别最大重投递次数
  consume_timeout_ms: 300000          # 5 分钟未 ACK 则重投递
```

---

## 6. 锁与并发控制

系统使用**四层锁机制**保证分布式环境下的数据一致性：

### 6.1 MQ 消费锁（跨 Worker）

RocketMQ ConsumerGroup 保证同一消息只被一个 Worker 消费。使用 SimpleConsumer 的 `receive()` 主动拉取 + 显式 `ack()`。

### 6.2 DB 行锁：`FOR UPDATE SKIP LOCKED`

**场景**：多 Worker 并发调用 `POST /accounts/acquire` 获取账号。

```sql
BEGIN;
SELECT id, username, token FROM accounts
WHERE status = 'available'
ORDER BY last_used_at ASC
LIMIT 1
FOR UPDATE SKIP LOCKED;

UPDATE accounts SET status = 'in_use', bound_worker_id = :worker_id WHERE id = :id;
COMMIT;
```

**效果**：多 Worker 并发时各自锁定不同行，无阻塞、无死锁。

### 6.3 Redis 分布式锁（TTL Key）

**AccountWatchdog（账号绑定续期）**：

```mermaid
sequenceDiagram
    participant W as Worker
    participant R as Redis
    participant AM as AccountManager
    participant DB as MySQL

    rect rgb(232,245,233)
        Note over W,R: 正常运行
        W->>R: SET account:bound:{id} worker_id EX 60
        loop 每 20s
            W->>R: EXPIRE account:bound:{id} 60 (续期)
        end
        W->>R: DEL account:bound:{id} (正常退出释放)
    end

    rect rgb(255,235,238)
        Note over W,R: Worker 崩溃
        Note over R: 续期停止 → 60s 后 Key 过期
        loop AM 每 10s 扫描
            AM->>R: EXISTS account:bound:{id}
            AM->>DB: UPDATE status='available' (Key 不存在时)
        end
    end
```

**参数**：`bind_ttl=60s`，`renewal_interval=20s`（TTL / 3）

**TaskWatchdog（任务存活探测）**：

```mermaid
sequenceDiagram
    participant W as Worker
    participant R as Redis
    participant S as Scheduler
    participant DB as MySQL
    participant MQ as RocketMQ

    rect rgb(232,245,233)
        Note over W,R: 任务执行中
        W->>R: SET task:alive:{task_id} 1 EX 300
        loop 每个分页/分片后
            W->>R: EXPIRE task:alive:{id} 300 (续期)
        end
        W->>R: DEL task:alive:{id} (任务完成清理)
    end

    rect rgb(255,235,238)
        Note over S,DB: Scheduler 恢复检查
        S->>DB: SELECT * FROM tasks WHERE status='running'
        loop 对每个 RUNNING 任务
            S->>R: EXISTS task:alive:{id}
            alt Key 不存在
                S->>DB: UPDATE status='init' (重置)
                S->>MQ: publish(TaskMessage)
            else Key 存在
                Note over S: Worker 仍活跃，跳过
            end
        end
    end
```

### 6.4 进程内锁：`asyncio.Lock`

**场景**：Worker 内部 `SessionManager` 保护账号切换（double-checked locking）。

**为什么不需要分布式锁**：每个 Worker 绑定独立账号，不存在跨进程 token 竞争。`asyncio.Lock` 保护同一进程内多个协程并发触发 401 时不重复请求新账号。

### 6.5 冷却恢复一致性

**双重保障**：
1. **Redis TTL 主触发**：Worker 报告 429 → `SET account:cooling:{id} 1 EX {cooling_seconds}`
2. **DB 定时扫描兜底**：AccountManager 每 10s 扫描 `status='cooling' AND cooling_until < NOW()`

**乐观锁保护**：

```sql
UPDATE accounts SET status = 'available', cooling_until = NULL
WHERE id = :id AND status = 'cooling'
```

---

## 7. 去重策略

### 7.1 双保险架构

```mermaid
flowchart TD
    subgraph Create["任务创建时"]
        C1["INSERT INTO tasks (...)<br/>ON DUPLICATE KEY IGNORE"] --> C1R{affected_rows?}
        C1R -->|"= 1 新任务"| C2["SADD dedup:{rule_id}:{batch_id} {path_hash}"]
        C1R -->|"= 0 已存在"| SKIP1[跳过]
        C2 --> C3[Publish MQ 消息]
    end

    subgraph Consume["任务消费时"]
        D1["SISMEMBER dedup:task:{rule_id}<br/>{task_type}:{target_path}"] --> D1R{命中?}
        D1R -->|命中| SKIP2[跳过 - 快速路径]
        D1R -->|未命中| D2[继续执行]
        D2 --> D3["DB UNIQUE INDEX 兜底<br/>(最终一致性保证)"]
    end

    style Create fill:#e3f2fd,stroke:#1565c0
    style Consume fill:#e8f5e9,stroke:#2e7d32
```

### 7.2 去重 Key 设计

| 维度 | Key 格式 | 成员 | TTL |
|------|---------|------|-----|
| 任务去重 | `dedup:{rule_id}:{batch_id}` | `{task_type}:{target_path_hash}` | `schedule_interval × 2` |
| 文件去重 | DB UNIQUE INDEX | `(file_id, file_path)` | 永久 |

**batch_id** = `int(time.time())`，按调度批次分组，避免 Key 永久驻留 Redis 造成内存泄漏。

### 7.3 崩溃恢复矩阵

| 崩溃时机 | DB 状态 | Redis 状态 | MQ 状态 | 恢复方式 |
|---------|---------|-----------|---------|---------|
| 步骤 1 后 | INIT | 无标记 | 无消息 | Scheduler 恢复扫描 INIT 任务重发 |
| 步骤 2 后 | INIT | 已标记 | 无消息 | Scheduler 恢复扫描 INIT 任务重发 |
| 步骤 3 后 | INIT | 已标记 | 有消息 | 完整流程，无需恢复 |

### 7.4 Redis 宕机降级

Redis 不可用时，Worker 降级为 DB UNIQUE INDEX 去重（`INSERT ... ON DUPLICATE KEY IGNORE`）。性能降低但正确性不受影响。

---

## 8. 重试机制

### 8.1 混合重试策略

| 错误类型 | 策略 | 重试次数 | 延迟 |
|----------|------|---------|------|
| 网络超时 / 500 | Worker 本地指数退避 | 最多 3 次 | `base × 2^attempt` (1s, 2s, 4s) |
| 401 账号失效 | 本地切换账号 + 重试 | 页级最多 3 次 | `SessionManager.handle_401()` 标记失效→分配新账号→重试。切换失败抛 FatalError |
| 429 限流 | 本地切换账号 + 重试 | 页级最多 3 次 | `SessionManager.handle_429()` 触发冷却→获取新账号。无可用账号抛 FatalError |
| Worker 崩溃 | MQ 自动重投递 | max_reconsume_times=3 | invisible_duration (120s) 后自动重投递 |
| 永久失败 | 标记 FAILED | - | `retry_count >= max_retries` → 写 error_msg |

### 8.2 本地重试流程

```python
delay = RETRY_BASE_DELAY * (2 ** attempt)  # 指数退避: 1s → 2s → 4s
```

### 8.3 MQ 重投递

- SimpleConsumer 任务执行失败 → **不 ACK** → RocketMQ 在 `consume_timeout_ms`（5min）后自动重投递
- `max_reconsume_times = 3`：MQ 级别最大重投递 3 次
- 超过重投递上限 → 进入死信队列（可扩展处理）

---

## 9. 优先级队列

### 9.1 多 Topic 实现

RocketMQ 5.x 原生不支持消息级优先级。通过**两个 Topic** 实现：

| Topic | 优先级 | 用途 |
|-------|--------|------|
| `task-scan-high` | priority=1 | 目录扫描优先 |
| `task-download-low` | priority=0 | 文件下载其次 |

### 9.2 消费策略

Worker 使用 SimpleConsumer 主动拉取模式：

```python
_INVISIBLE_DURATION = 120  # 秒，未 ACK 消息在此期间对其他 Consumer 不可见

while running:
    if paused:  # 自保护暂停期间跳过
        await asyncio.sleep(1)
        continue

    # 优先拉取高优先级 Topic（每次拉取 1 条）
    msgs = await asyncio.to_thread(consumer_scan.receive, 1, _INVISIBLE_DURATION)
    if msgs:
        for msg in msgs:
            success = await process(msg)
            if success:
                await asyncio.to_thread(consumer_scan.ack, msg)
            # 失败不 ACK → invisible_duration 到期后 MQ 自动重投递
        continue  # 有 scan 消息时不拉 download

    # scan 为空时拉取低优先级 Topic
    msgs = await asyncio.to_thread(consumer_download.receive, 1, _INVISIBLE_DURATION)
    if not msgs:
        await asyncio.sleep(0.1)  # 两个 Topic 都为空，短暂等待
    for msg in msgs:
        success = await process(msg)
        if success:
            await asyncio.to_thread(consumer_download.ack, msg)
```

**为什么选择 SimpleConsumer**：
- 支持显式 ACK/不 ACK（失败自动重投递）
- 允许实现真正的 Topic 优先消费（PushConsumer 回调模式无法控制优先级）
- `asyncio.to_thread()` 桥接同步 SDK 调用

---

## 10. 断点续跑

### 10.1 Scheduler 端恢复

```python
async def recover(self):
    """Scheduler 启动时调用，分两阶段精确恢复中断的任务。"""

    # 阶段 1：恢复 INIT 且 mq_msg_id 为空的任务（从未成功发布到 MQ）
    init_tasks = await db.query(Task).filter(
        Task.status == 'init',
        Task.mq_msg_id.is_(None),  # 关键：只恢复从未发布到 MQ 的任务
    ).all()
    for task in init_tasks:
        await mq_producer.publish(TaskMessage.from_task(task))
        recovery_counter.inc()

    # 阶段 2：恢复 RUNNING 但 Worker 已死的任务
    running_tasks = await db.query(Task).filter(Task.status == 'running').all()
    for task in running_tasks:
        key_exists = await redis.exists(f"task:alive:{task.id}")
        if key_exists:
            continue  # Worker 仍在执行，跳过

        # Key 不存在 → Worker 已死/任务卡住
        # 清除 Redis 去重标记，允许重新执行
        async for key in redis.scan_iter(match=f"dedup:{task.rule_id}:*"):
            await redis.srem(key, task.target_path)
        # 重置为 INIT（乐观锁保护）
        result = await db.execute(
            update(Task).where(Task.id == task.id, Task.status == 'running')
            .values(status='init', worker_id=None, start_time=None)
        )
        if result.rowcount > 0:
            await mq_producer.publish(TaskMessage.from_task(task))
            recovery_counter.inc()
```

### 10.2 Worker 端去重跳过

Worker 消费任务前通过 `TaskRouter` 执行两层去重保护：

```python
# 层 1：Redis 完成标记检查（TaskRouter._claim_task 之前）
dedup_key = f"task:done:{message.task_id}"
is_dup = await redis.exists(dedup_key)
if is_dup:
    return True  # 已完成，直接 ACK

# 层 2：乐观锁 claim（防止多 Worker 重复执行同一任务）
result = await db.execute(
    update(Task)
    .where(Task.id == task_id,
           Task.status.in_(['init', 'failed']),
           Task.retry_count < Task.max_retries)
    .values(status='running', worker_id=worker_id, start_time=NOW())
)
if result.rowcount == 0:
    return True  # 已被抢占或达到重试上限，跳过并 ACK

# 执行成功后设置完成标记
await redis.set(f"task:done:{task_id}", "1", ex=86400)  # TTL 24h
```

### 10.3 完整断点续跑流程

```mermaid
sequenceDiagram
    participant User as 用户
    participant DC as Docker Compose
    participant S as Scheduler
    participant RM as RecoveryManager
    participant R as Redis
    participant DB as MySQL
    participant MQ as RocketMQ
    participant W as Worker

    User->>DC: docker-compose down (模拟中断)
    Note over DB: 部分任务处于 INIT / RUNNING

    User->>DC: docker-compose up (重启)
    DC->>S: 启动 Scheduler

    S->>RM: recover()

    rect rgb(232,245,233)
        Note over RM: 阶段 1：INIT 且 mq_msg_id IS NULL
        RM->>DB: SELECT tasks WHERE status='init' AND mq_msg_id IS NULL
        loop 对每个 INIT 任务
            RM->>MQ: 直接重新发布到 MQ
        end
    end

    rect rgb(255,243,224)
        Note over RM: 阶段 2：RUNNING 但 Worker 已死
        RM->>DB: SELECT tasks WHERE status='running'
        loop 对每个 RUNNING 任务
            RM->>R: EXISTS task:alive:{id}
            alt Key 存在
                Note over RM: Worker 仍活跃，跳过
            else Key 不存在
                RM->>R: SCAN + SREM dedup 标记
                RM->>DB: 重置为 INIT (乐观锁)
                RM->>MQ: 重发 MQ
            end
        end
    end

    DC->>W: 启动 Workers
    W->>MQ: 消费任务
    W->>R: DedupChecker 跳过已完成的
    Note over W: 从断点继续采集
```

---

## 11. 可观测性

### 11.1 Prometheus 指标

**各服务指标端口**：

| 服务 | 端口 | 实现方式 |
|------|------|---------|
| Scheduler | :8002/metrics | FastAPI + prometheus_client |
| AccountManager | :8001/metrics | FastAPI + prometheus_client |
| MockAPI | :8000/metrics | FastAPI + prometheus_client |
| Worker-1 | :9090/metrics | `prometheus_client.start_http_server()` |
| Worker-2 | :9091/metrics | `prometheus_client.start_http_server()` |

**Worker 核心指标**：

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `task_execution_total` | Counter | service, task_type, status | 任务执行计数 |
| `task_execution_duration_seconds` | Histogram | service, task_type | 任务执行耗时分布 |
| `task_running_count` | Gauge | service | 当前并行任务数 |
| `task_retry_total` | Counter | service, task_type, retry_reason | 重试计数 |
| `task_dedup_hits_total` | Counter | service, task_type | 去重命中计数 |
| `account_switch_total` | Counter | service, reason | 账号切换次数 |
| `mq_consumer_process_duration_seconds` | Histogram | service, topic, task_type, status | MQ 消费处理耗时 |
| `mq_consumer_messages_total` | Counter | service, topic, task_type, status | MQ 消息消费计数 |
| `mq_consumer_lag_seconds` | Gauge | service | MQ 消费延迟 |
| `http_client_request_duration_seconds` | Histogram | service, target_service, method, path, status_code | HTTP 请求延迟 |
| `http_client_requests_total` | Counter | service, target_service, method, path, status_code | HTTP 请求计数 |

**AccountManager 指标**：

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `account_pool_total` | Gauge | service, status | 各状态账号数 |
| `account_acquire_total` | Counter | service, result | 账号获取次数（result: success/no_available） |
| `account_acquire_duration_seconds` | Histogram | service | 账号获取耗时 |
| `account_release_total` | Counter | service | 账号释放次数 |
| `account_cooling_events_total` | Counter | service | 冷却事件计数 |
| `account_invalid_events_total` | Counter | service | 失效事件计数 |

**Scheduler 指标**：

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `scheduler_tasks_generated_total` | Counter | service, task_type, rule_id | 任务生成计数 |
| `scheduler_tasks_published_total` | Counter | service, task_type, topic | 成功发布 MQ 计数 |
| `scheduler_tasks_publish_errors_total` | Counter | service, task_type, error_type | 发布失败计数 |
| `scheduler_recovery_tasks_total` | Counter | service | 断点恢复任务数 |
| `scheduler_active_rules_gauge` | Gauge | service | 当前活跃规则数 |

### 11.2 结构化日志

使用 **Loguru** 输出 **JSON 格式**日志：

```json
{
  "time": {"repr": "2026-05-17T10:30:00+00:00", "timestamp": 1778994600.0},
  "level": {"name": "INFO", "no": 20},
  "message": "任务执行成功",
  "record": {
    "extra": {
      "service": "worker",
      "worker_id": "worker-1",
      "task_id": 42,
      "request_id": "abc-123"
    }
  }
}
```

**必含字段**：`service`, `worker_id`(Worker), `task_id`(执行时), `request_id`

### 11.3 OpenTelemetry 链路追踪

- 自动注入 `trace_id` 到所有日志
- FastAPI 自动 instrument（HTTP 入站）
- httpx 自动 instrument（HTTP 出站）
- 支持 OTLP exporter 发送到 Jaeger/Zipkin

### 11.4 监控告警（日志级）

| 告警条件 | 检测方式 | 触发动作 |
|---------|---------|---------|
| 连续 3min 成功率 < 50% | Worker 滑动窗口计数器 | CRITICAL 日志 |
| 所有账号不可用 | AccountManager acquire 检查 | CRITICAL 日志，Worker 暂停消费 |
| MQ 消费延迟 > 60s | 消息时间戳 vs 当前时间 | WARNING 日志 |
| 单任务执行 > 120s | asyncio.wait_for | FAILED + WARNING |
| Worker 连续 5 任务失败 | 连续失败计数器 | CRITICAL，暂停 30s 后恢复 |

---

## 12. API 契约

### 12.1 AccountManager (:8001)

| 方法 | 路径 | 说明 | Body |
|------|------|------|------|
| GET | `/api/v1/accounts` | 查询所有账号 | - |
| POST | `/api/v1/accounts` | 创建账号 → 201 | `{username, token}` |
| PUT | `/api/v1/accounts/{id}` | 更新账号 | `{username?, token?}` |
| DELETE | `/api/v1/accounts/{id}` | 删除账号（有关联 crawl_rules 或 tasks 时 409） | - |
| POST | `/api/v1/accounts/acquire` | Worker 绑定可用账号 | `{worker_id}` |
| POST | `/api/v1/accounts/{id}/release` | Worker 释放账号 | `{worker_id}` |
| POST | `/api/v1/accounts/{id}/report` | 上报 invalid/rate_limited → 自动分配新账号 | `{worker_id, event, reason?}` |
| GET | `/api/v1/accounts/stats` | 账号池统计 | - |
| GET | `/health` | 健康检查 | - |
| GET | `/metrics` | Prometheus 指标 | - |

### 12.2 Scheduler (:8002)

| 方法 | 路径 | 说明 | 参数 |
|------|------|------|------|
| GET | `/api/v1/rules` | 查询所有采集规则 | - |
| POST | `/api/v1/rules` | 创建规则 → 201 | body: `{name, account_id, root_path, max_depth, schedule_interval}` |
| PUT | `/api/v1/rules/{id}` | 更新规则 | body: 部分字段 |
| DELETE | `/api/v1/rules/{id}` | 删除规则（有进行中任务时 409） | - |
| GET | `/api/v1/tasks` | 任务列表（分页 + 过滤） | query: `status, task_type, rule_id, page, page_size` |
| GET | `/api/v1/tasks/stats` | 任务统计概览 | - |
| POST | `/api/v1/tasks/trigger` | 手动触发采集 | query: `rule_id`（可选，不传则触发所有活跃规则） |
| GET | `/dashboard` | Web 看板 HTML | - |
| GET | `/health` | 健康检查 | - |
| GET | `/metrics` | Prometheus 指标 | - |

### 12.3 MockAPI (:8000)

| 方法 | 路径 | 说明 | 参数 |
|------|------|------|------|
| POST | `/api/v1/auth/login` | 登录 → 响应 `{code:0, data:{token:"mock-token-{username}", expires_in:3600}}` | body: `{username, password}` |
| GET | `/api/v1/drive/list` | 目录列表（需 Bearer Token） | query: `path`(必填), `page`(默认1), `page_size`(默认20) |
| GET | `/api/v1/drive/download/{file_id}` | 文件元数据下载 | - |
| POST | `/api/v1/admin/config` | 异常模拟配置 | body: `{fail_after_n_requests?, rate_limit_probability?, error_probability?}` |
| GET | `/health` | 健康检查 | - |
| GET | `/metrics` | Prometheus 指标 | - |

---

## 13. 配置管理

### 13.1 环境变量

所有配置通过环境变量注入，`shared/config.py` 统一读取：

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `MYSQL_URL` | `mysql+aiomysql://root:root@mysql:3306/ali_spyder` | MySQL 连接串 |
| `REDIS_URL` | `redis://redis:6379/0` | Redis 连接串 |
| `ROCKETMQ_ENDPOINTS` | `rocketmq-proxy:8081` | MQ gRPC 端点 |
| `MOCK_API_URL` | `http://mock-api:8000` | MockAPI 地址 |
| `ACCOUNT_MANAGER_URL` | `http://account-manager:8001` | AccountManager 地址 |
| `WORKER_ID` | `worker-1` | Worker 唯一标识 |
| `METRICS_PORT` | `9090` | Worker Prometheus 端口 |
| `MAX_CONCURRENCY` | `10` | 单 Worker 最大并发 |
| `MAX_LOCAL_RETRIES` | `3` | 本地最大重试 |
| `ACCOUNT_BIND_TTL` | `60` | 账号绑定锁 TTL（秒） |
| `SCHEDULE_INTERVAL` | `300` | 调度触发间隔（秒） |
| `POOL_SIZE` | `12` | DB 连接池大小 |
| `POOL_RECYCLE` | `1800` | 连接回收周期 |

### 13.2 基础设施配置约束

| 项目 | 配置 | 原因 |
|------|------|------|
| DB 连接池 | `pool_size = max_concurrency + 2` | 余量给管理查询和后台任务 |
| APScheduler | `max_instances=1, coalesce=True` | 防止同一规则重叠触发 |
| Docker | `stop_grace_period: 30s` | 与 Worker 优雅停机超时匹配 |
| Worker restart | `restart: on-failure:5` | 启动失败自动重试 |

---

## 14. 技术决策记录

### RD-01: RocketMQ Python 客户端

**决策**：`rocketmq-python-client>=5.1.0`（gRPC 客户端）
**理由**：与 5.x gRPC Proxy 原生集成，纯 Python 无需编译
**风险**：`receive()`/`ack()` 是同步阻塞，需 `asyncio.to_thread()` 桥接

### RD-02: SimpleConsumer 主动拉取

**决策**：SimpleConsumer `receive()` + 显式 ACK
**理由**：支持 Topic 优先消费（PushConsumer 无法控制）、失败不 ACK 自动重投递
**替代被拒**：PushConsumer 回调 — 无法实现优先级、始终返回 SUCCESS

### RD-03: Redis 去重 Key 设计

**决策**：Redis Set，`dedup:{rule_id}:{batch_id}` + `{path_hash}` 成员
**理由**：SADD 原子操作支持并发去重；batch_id 分组 + TTL 防内存泄漏
**替代被拒**：Bloom Filter（假阳性）、DB 唯一索引（性能差）

### RD-04: Scheduler Web 看板

**决策**：FastAPI 内嵌 `static/index.html`，原生 JS + fetch 轮询
**理由**：MVP 零构建成本，FastAPI 原生支持静态文件
**替代被拒**：独立前端服务（多一个容器）、Jinja2（不支持实时刷新）

### RD-05: 数据库 Schema 共享

**决策**：所有服务共用一个 MySQL + `shared/models/` 共享 ORM
**理由**：Worker 需直连 DB 写状态，避免 API 中间层开销
**替代被拒**：每服务独立 DB（太重）、通过 API 隔离（延迟高）

### RD-06: 账号冷却双重保障

**决策**：Redis TTL + AccountManager DB 定时扫描
**理由**：Redis TTL 到期不会主动回调，需后台扫描兜底
**替代被拒**：Keyspace Notification（配置复杂、消息可能丢失）

### RD-07: Worker Prometheus 暴露

**决策**：`prometheus_client.start_http_server(port)` 独立端口
**理由**：零依赖，不影响 MQ Consumer 逻辑
**替代被拒**：Pushgateway（多一个组件）、内嵌 FastAPI（过度设计）

### RD-08: asyncio 并发模型

**决策**：基于 asyncio 协程的并发执行
**理由**：I/O 密集型采集任务适合协程，资源开销远小于线程池
**替代被拒**：线程池（资源开销大，扩展性差）

---

## 15. 竞态场景覆盖矩阵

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

---

## 16. 关键流程时序图

> 以下图表使用 Mermaid 语法，GitHub / GitLab / VSCode 等平台原生渲染。

### 16.1 核心采集流水线（端到端）

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant MQ as RocketMQ
    participant W as Worker
    participant API as MockAPI
    participant DB as MySQL
    participant R as Redis

    S->>DB: SELECT crawl_rules WHERE is_active
    DB-->>S: [规则列表]
    S->>DB: INSERT task (type=scan, path="/")
    S->>MQ: publish(task-scan-high)

    W->>MQ: receive(task-scan-high)
    MQ-->>W: TaskMessage (scan, "/")
    W->>DB: UPDATE task SET status='running'
    W->>API: GET /drive/list?path=/
    API-->>W: {items: [folder:/docs, file:f001]}

    W->>R: SADD dedup (检查/标记)
    W->>DB: INSERT task (scan, /docs)
    W->>MQ: publish(task-scan-high, path="/docs")
    W->>DB: INSERT task (download, f001)
    W->>MQ: publish(task-download-low, file_id="f001")
    W->>DB: UPDATE task SET status='success'
    W->>MQ: ack(msg)
```

### 16.2 文件下载执行流程

```mermaid
sequenceDiagram
    participant W as Worker
    participant MQ as RocketMQ
    participant API as MockAPI
    participant DB as MySQL
    participant R as Redis

    W->>MQ: receive(task-download-low)
    MQ-->>W: TaskMessage (download, f001)

    W->>R: SISMEMBER dedup:task:{rule_id}
    R-->>W: 0 (未去重)

    W->>DB: UPDATE task status='running' WHERE status='init'
    Note over W,DB: affected_rows=1 → claim 成功

    W->>R: SET task:alive:{id} EX 300

    W->>API: GET /drive/download/f001 (Bearer token)
    API-->>W: {file_id, file_name, file_size, mime_type}

    rect rgb(230, 245, 255)
        Note over W,DB: BEGIN TRANSACTION
        W->>DB: INSERT file_records ON DUPLICATE KEY UPDATE
        W->>DB: UPDATE task status='success'
        Note over W,DB: COMMIT
    end

    W->>R: SADD dedup:task:{rule_id} "download:f001"
    W->>R: DEL task:alive:{id}
    W->>MQ: ack(msg)
```

### 16.3 账号获取与绑定流程（FOR UPDATE SKIP LOCKED）

```mermaid
sequenceDiagram
    participant W1 as Worker-1
    participant W2 as Worker-2
    participant AM as AccountManager
    participant DB as MySQL
    participant R as Redis

    par 并发请求
        W1->>AM: POST /acquire {worker_id: "worker-1"}
    and
        W2->>AM: POST /acquire {worker_id: "worker-2"}
    end

    AM->>DB: BEGIN TX-1<br/>SELECT ... FROM accounts<br/>WHERE status='available'<br/>FOR UPDATE SKIP LOCKED<br/>→ 锁定 user1
    AM->>DB: BEGIN TX-2<br/>SELECT ... FOR UPDATE SKIP LOCKED<br/>→ 跳过 user1（已锁定）<br/>→ 锁定 user2

    AM->>DB: UPDATE user1 status='in_use', bound='worker-1'<br/>COMMIT TX-1
    AM-->>W1: 200 {id:1, username:"user1"}
    W1->>R: SET account:bound:1 worker-1 EX 60

    AM->>DB: UPDATE user2 status='in_use', bound='worker-2'<br/>COMMIT TX-2
    AM-->>W2: 200 {id:2, username:"user2"}
    W2->>R: SET account:bound:2 worker-2 EX 60
```

### 16.4 账号失效与自动切换 (401)

```mermaid
sequenceDiagram
    participant W as Worker
    participant API as MockAPI
    participant AM as AccountManager
    participant DB as MySQL
    participant R as Redis

    W->>API: GET /drive/list (Bearer token-A)
    API-->>W: 401 Token 过期

    Note over W: SessionManager.handle_401()<br/>asyncio.Lock 保护

    W->>AM: POST /accounts/{id}/report<br/>{event:"invalid", reason:"401"}

    AM->>DB: UPDATE account-A status='invalid'
    AM->>DB: SELECT available account<br/>FOR UPDATE SKIP LOCKED<br/>→ 分配 account-B
    AM-->>W: 200 {new_account: account-B}

    W->>R: DEL account:bound:{old_id}
    W->>R: SET account:bound:{new_id} EX 60

    Note over W: 使用 account-B 的 token 重试
    W->>API: GET /drive/list (Bearer token-B)
    API-->>W: 200 OK
```

### 16.5 Worker 崩溃恢复流程

```mermaid
sequenceDiagram
    participant W as Worker-1 (崩溃)
    participant AM as AccountManager
    participant S as Scheduler
    participant DB as MySQL
    participant R as Redis

    Note over W: ╳ 进程崩溃<br/>续期协程停止

    Note over R: ⏰ 60s 后 account:bound:{id} Key 过期

    loop 后台扫描 (每10s)
        AM->>DB: SELECT accounts WHERE status='in_use'
        AM->>R: EXISTS account:bound:{id}
        R-->>AM: 0 (Key 已过期)
        AM->>DB: UPDATE account status='available',<br/>bound_worker=NULL
        Note over AM: LOG CRITICAL<br/>"账号绑定超时, Worker 可能崩溃"
    end

    Note over S: Scheduler 启动 RecoveryManager

    S->>DB: SELECT tasks WHERE status='running'
    DB-->>S: [task-42 (running)]

    S->>R: EXISTS task:alive:42
    R-->>S: 0 (Worker 已死)

    S->>R: SCAN dedup:{rule_id}:* → SREM task-42 去重标记
    S->>DB: UPDATE task-42 status='init', worker_id=NULL (乐观锁)
    S->>MQ: publish(TaskMessage) → 其他 Worker 接收
```

### 16.6 限流冷却与自动恢复 (429)

```mermaid
sequenceDiagram
    participant W as Worker
    participant API as MockAPI
    participant AM as AccountManager
    participant DB as MySQL
    participant R as Redis

    W->>API: GET /drive/list
    API-->>W: 429 请求频率过高

    W->>AM: POST /accounts/{id}/report<br/>{event: "rate_limited"}

    AM->>DB: UPDATE account status='cooling',<br/>cooling_until=NOW()+60s
    AM->>R: SET account:cooling:{id} EX 60
    AM->>DB: 尝试分配新账号 (如有可用)
    AM-->>W: 200 {new_account: ...}

    Note over R: ⏰ 300s 后 Key 过期

    loop AccountManager 后台恢复 (每10s)
        AM->>DB: SELECT WHERE status='cooling'<br/>AND cooling_until < NOW()
        AM->>DB: UPDATE status='available'<br/>WHERE status='cooling' (乐观锁)
    end
```

### 16.7 优先级消费决策流程

```mermaid
flowchart TD
    Start([Worker 消费循环开始]) --> PullScan

    PullScan[receive task-scan-high<br/>max_num=1, invisible=120s]
    PullScan --> HasScan{有 scan 消息?}

    HasScan -->|Yes| ProcessScan[处理 scan 消息<br/>成功则 ack]
    ProcessScan --> PullScan

    HasScan -->|No| PullDownload[receive task-download-low<br/>max_num=1, invisible=120s]
    PullDownload --> HasDownload{有 download 消息?}

    HasDownload -->|Yes| ProcessDownload[处理 download 消息<br/>成功则 ack]
    ProcessDownload --> PullScan

    HasDownload -->|No| Sleep[sleep 0.1s 防空转]
    Sleep --> PullScan

    style PullScan fill:#e1f5fe
    style ProcessScan fill:#c8e6c9
    style ProcessDownload fill:#fff9c4
    style Sleep fill:#ffecb3
```

### 16.8 Worker 优雅停机时序

```mermaid
sequenceDiagram
    participant OS as Docker/OS
    participant W as Worker
    participant MQ as RocketMQ
    participant DB as MySQL
    participant R as Redis

    OS->>W: SIGTERM

    rect rgb(255, 243, 224)
        Note over W: ① 停止消费新消息
        W->>MQ: consumer.shutdown()
    end

    rect rgb(232, 245, 233)
        Note over W: ② 等待进行中任务完成
        Note over W: asyncio.wait_for(pending_tasks, timeout=25s)
        W-->>W: 任务 1 完成
        W-->>W: 任务 2 完成
    end

    rect rgb(227, 242, 253)
        Note over W: ③ 停止看门狗续期
        W->>R: DEL account:bound:{id}
    end

    rect rgb(243, 229, 245)
        Note over W: ④ 释放账号
        W->>AM: POST /accounts/{id}/release
    end

    rect rgb(255, 235, 238)
        Note over W: ⑤ 关闭连接
        W->>DB: engine.dispose()
        W->>R: redis.close()
    end

    W-->>OS: exit(0) "Worker 已停机"

    alt 25s 内未完成
        Note over OS: 30s stop_grace_period 到期
        OS->>W: SIGKILL ╳ 强制终止
        Note over W: 未完成任务由<br/>Scheduler 恢复机制处理
    end
```

---

## 附录：Worker 优雅停机流程

```python
class WorkerLifecycle:
    async def graceful_shutdown(self, sig):
        # 1. 停止消费新消息
        self.consumer.shutdown()

        # 2. 等待进行中任务完成（最多 25s，Docker stop_grace_period=30s 留 5s buffer）
        try:
            await asyncio.wait_for(
                asyncio.gather(*self.pending_tasks, return_exceptions=True),
                timeout=25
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
