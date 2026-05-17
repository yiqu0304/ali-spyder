# 阿里云网盘多账号分布式数据采集系统 (MVP)

> 本机可运行的多账号分布式采集系统，支持目录递归扫描 + 文件元数据采集。  
> 技术栈：Python 3.11 / FastAPI / RocketMQ 5.x / MySQL 8.0 / Redis 7 / Docker Compose

---

## 目录

- [一、系统架构](#一系统架构)
  - [1.1 服务拓扑](#11-服务拓扑)
  - [1.2 数据流](#12-数据流)
  - [1.3 关键实体 ER 图](#13-关键实体-er-图)
- [二、核心技术设计](#二核心技术设计)
  - [2.1 任务状态机](#21-任务状态机)
  - [2.2 账号状态机](#22-账号状态机)
  - [2.3 锁与并发控制](#23-锁与并发控制)
  - [2.4 去重策略](#24-去重策略)
  - [2.5 重试机制](#25-重试机制)
  - [2.6 优先级队列](#26-优先级队列)
  - [2.7 Worker 自保护机制](#27-worker-自保护机制)
  - [2.8 断点续跑](#28-断点续跑)
  - [2.9 可观测性](#29-可观测性)
- [三、快速启动](#三快速启动)
- [四、多账号管理](#四多账号管理)
- [五、多 Worker 并发](#五多-worker-并发)
- [六、查看运行结果](#六查看运行结果)
- [七、项目结构](#七项目结构)
- [八、样例采集结果](#八样例采集结果)
- [九、已完成与简化说明](#九已完成与简化说明)
- [十、测试](#十测试)
- [十一、技术栈](#十一技术栈)

---

## 一、系统架构

### 1.1 服务拓扑

```mermaid
graph TB
    subgraph Infra["基础设施层"]
        DB[(MySQL 8.0 :3306<br/>tasks · accounts<br/>file_records · crawl_rules)]
        RD[(Redis 7 :6379<br/>dedup:* · account:bound:*<br/>task:alive:* · task:done:*)]
        subgraph MQ["RocketMQ 5.x (gRPC Proxy :8081)"]
            T1["📥 task-scan-high (P1)"]
            T2["📥 task-download-low (P0)"]
        end
    end

    subgraph Services["应用服务层"]
        MOCK["MockAPI :8000<br/>模拟阿里云网盘 API"]
        AM["AccountManager :8001<br/>AccountPool (FOR UPDATE SKIP LOCKED)<br/>冷却恢复 · 崩溃检测"]
        subgraph SCH["Scheduler :8002"]
            S1["TaskScheduler (APScheduler 定时)"]
            S2["TaskGenerator (任务生成)"]
            S3["RecoveryManager (断点恢复)"]
            S4["Web Dashboard + REST API"]
        end
        subgraph WK["Worker ×N (:9090/:9091)"]
            W1["TaskConsumer (SimpleConsumer 优先消费)"]
            W2["ScanExecutor · DownloadExecutor"]
            W3["DedupChecker (Redis+DB 双层去重)"]
            W4["SessionManager (账号会话)"]
            W5["AccountWatchdog · TaskWatchdog"]
        end
    end

    SCH -- "publish TaskMessage" --> MQ
    MQ -- "consume (scan 优先)" --> WK
    WK -- "子任务直发 MQ" --> MQ

    WK -- "acquire/release/report" --> AM
    SCH -- "proxy API" --> AM

    SCH --> DB
    WK --> DB
    AM --> DB
    WK --> RD
    AM --> RD
    WK -- "GET /drive/list\nGET /drive/download" --> MOCK

    style Infra fill:#f5f5f5,stroke:#9e9e9e
    style Services fill:#e3f2fd,stroke:#1565c0
    style MQ fill:#fff3e0,stroke:#e65100
    style SCH fill:#e8f5e9,stroke:#2e7d32
    style WK fill:#fce4ec,stroke:#c62828
```

| 服务 | 端口 | 职责 |
|------|------|------|
| **MockAPI** | 8000 | 模拟阿里云网盘 API（登录/目录列表/文件下载/异常模拟） |
| **AccountManager** | 8001 | 账号 CRUD、分配、释放、冷却恢复、崩溃检测 |
| **Scheduler** | 8002 | 定时调度、任务生成、断点恢复、Web 看板、API 代理 |
| **Worker-1** | 9090 | 任务消费与执行（Prometheus 指标端口） |
| **Worker-2** | 9091 | 任务消费与执行（Prometheus 指标端口） |
| **MySQL** | 3306 | 持久化存储（tasks, accounts, file_records, crawl_rules） |
| **Redis** | 6379 | 去重 Set、账号绑定锁 Key、任务存活探测 Key |
| **RocketMQ** | 8081 | 消息队列（gRPC Proxy + NameServer + Broker） |

### 1.2 数据流

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant MQ as RocketMQ
    participant W as Worker
    participant API as MockAPI
    participant DB as MySQL
    participant R as Redis

    Note over S: APScheduler 定时触发
    S->>DB: SELECT active CrawlRules
    S->>DB: INSERT task (scan, status=init)
    S->>MQ: publish → task-scan-high
    S->>DB: UPDATE mq_msg_id (发布凭证)

    MQ->>W: consume scan 任务
    W->>DB: UPDATE status=running (乐观锁 claim)
    W->>API: GET /drive/list
    API-->>W: items: [子目录, 文件]

    loop 子目录
        W->>DB: INSERT task (scan, 去重)
        W->>R: SADD dedup:{rule}:{batch}
        W->>MQ: 直发 → task-scan-high
    end

    loop 文件
        W->>DB: INSERT task (download, 去重)
        W->>R: SADD dedup:{rule}:{batch}
        W->>MQ: 直发 → task-download-low
    end

    W->>DB: UPDATE status=success

    MQ->>W: consume download 任务
    W->>DB: UPDATE status=running
    W->>API: GET /drive/download/{file_id}
    W->>DB: INSERT file_records (ON DUPLICATE KEY UPDATE)
    W->>DB: UPDATE status=success
```

**关键设计决策**：Worker 发现子任务后**直接发布到 MQ**（Worker 具备 Producer 能力），不回传 Scheduler，减少一次网络往返。

### 1.3 关键实体 ER 图

```mermaid
erDiagram
    accounts {
        bigint id PK
        varchar username UK "UNIQUE"
        varchar token
        varchar status "available/in_use/cooling/invalid"
        varchar bound_worker_id
        datetime cooling_until
        int failure_count
        datetime last_used_at
    }

    crawl_rules {
        bigint id PK
        varchar name
        bigint account_id FK
        varchar root_path
        int max_depth
        int schedule_interval
        boolean is_active
    }

    tasks {
        bigint id PK
        varchar task_type "scan/download"
        varchar target_path
        varchar status "init/running/success/failed"
        int priority
        bigint account_id FK
        bigint rule_id FK
        varchar worker_id
        int retry_count
        int max_retries
        text error_msg
        varchar mq_msg_id "MQ 发布凭证"
        bigint parent_task_id FK "自引用"
        datetime start_time
        datetime end_time
    }

    file_records {
        bigint id PK
        varchar file_id
        varchar file_name
        varchar file_path
        bigint file_size
        varchar mime_type
        varchar download_status
        bigint account_id FK
        bigint task_id FK
        datetime crawled_at
    }

    accounts ||--o{ crawl_rules : "account_id"
    crawl_rules ||--o{ tasks : "rule_id"
    accounts ||--o{ tasks : "account_id"
    tasks ||--o| file_records : "task_id"
    tasks ||--o{ tasks : "parent_task_id"
    accounts ||--o{ file_records : "account_id"
```

---

## 二、核心技术设计

### 2.1 任务状态机

```mermaid
stateDiagram-v2
    [*] --> INIT : Scheduler/Worker 创建
    INIT --> RUNNING : Worker claim (乐观锁)
    RUNNING --> SUCCESS : 执行完成
    RUNNING --> FAILED : 执行失败

    FAILED --> RUNNING : MQ 重投递 → Worker re-claim<br/>(retry_count < max_retries)
    FAILED --> [*] : retry_count >= max_retries → 永久失败
```

**Claim 机制**：Worker 使用乐观锁 `UPDATE ... WHERE status IN ('init','failed') AND retry_count < max_retries` 抢占任务。FAILED 任务无需回退到 INIT，MQ 重投递后直接从 FAILED 状态被新 Worker re-claim 为 RUNNING。

### 2.2 账号状态机

```mermaid
stateDiagram-v2
    [*] --> AVAILABLE : 创建账号

    AVAILABLE --> IN_USE : acquire(worker_id)<br/>FOR UPDATE SKIP LOCKED
    IN_USE --> AVAILABLE : release / Watchdog 超时释放
    IN_USE --> COOLING : report(rate_limited) → 429 限流
    IN_USE --> INVALID : report(invalid) → 401 失效<br/>自动分配新账号给 Worker

    COOLING --> AVAILABLE : cooling_until 到期<br/>AccountManager 定时恢复
    INVALID --> AVAILABLE : 人工介入恢复
```

**账号轮换流程**：
1. Worker 启动 → `POST /acquire` 获取可用账号 → 绑定持续使用
2. 收到 401 → `POST /report(invalid)` → AccountManager 标记失效 + 自动分配新账号
3. 收到 429 → `POST /report(rate_limited)` → 账号进入冷却 → 到期自动恢复
4. Worker 退出 → `POST /release` 释放账号

### 2.3 锁与并发控制

系统使用**三层锁**确保分布式安全：

| 层级 | 机制 | 作用域 | 说明 |
|------|------|--------|------|
| **MQ 消费锁** | RocketMQ ConsumerGroup | 跨 Worker | 同一 ConsumerGroup 内消息只被一个 Worker 消费 |
| **DB 行锁** | `SELECT ... FOR UPDATE SKIP LOCKED` | 跨 Worker | AccountPool 分配账号时，跳过已被锁定的行，避免阻塞 |
| **Redis 分布式锁** | `SET key EX ttl` | 跨 Worker | 账号绑定 Key（account:bound:{account_id}）和任务存活探测 Key（task:alive:{task_id}） |

**FOR UPDATE SKIP LOCKED 详解**：

```sql
-- AccountPool.acquire 核心 SQL
SELECT id, username, token
FROM accounts
WHERE status = 'available'
ORDER BY last_used_at ASC
LIMIT 1
FOR UPDATE SKIP LOCKED;
-- 效果: 多个 Worker 同时请求时，每个 Worker 获取不同的行，无阻塞
```

**AccountWatchdog 续期机制**：

| 阶段 | 操作 | 说明 |
|------|------|------|
| Worker 启动 | `SET account:bound:{id} worker_id EX 60` | 初始绑定，TTL 60s |
| 正常运行 | 后台协程每 20s `EXPIRE account:bound:{id} 60` | 自动续期 |
| Worker 崩溃 | Key 60s 后自动过期 | 续期停止 |
| AM 恢复 | AccountManager 每 10s 检测过期 Key → 释放账号 | 自动释放 |

**asyncio.Lock**（进程内锁）：
- `SessionManager` 内部使用 `asyncio.Lock()` 保护账号切换操作
- 防止多个协程同时触发 401 → 重复请求新账号

### 2.4 去重策略

**双保险去重**：

```mermaid
flowchart TD
    subgraph Task["任务去重"]
        A["Redis SISMEMBER<br/>dedup:task:{rule_id}"] -->|命中| SKIP1[跳过]
        A -->|未命中| B["MySQL UNIQUE INDEX<br/>(task_type, target_path, rule_id)"]
        B -->|INSERT ON DUPLICATE KEY| C[幂等写入]
    end

    subgraph File["文件记录去重"]
        D["MySQL UNIQUE INDEX<br/>(file_id, file_path)"] -->|INSERT ON DUPLICATE KEY UPDATE| E[同一文件不重复]
    end

    style Task fill:#e3f2fd,stroke:#1565c0
    style File fill:#e8f5e9,stroke:#2e7d32
```

### 2.5 重试机制

**混合重试策略**：

| 错误类型 | 策略 | 说明 |
|----------|------|------|
| 网络超时 / 500 | Worker 本地指数退避重试 | `delay = base * 2^attempt`，最多 3 次 |
| 401 账号失效 | 本地切换账号 + 重试 | `SessionManager.handle_401()` 标记失效 → AccountManager 自动分配新账号 → 重试请求。切换失败则抛 `FatalError`，由 MQ 重投递 |
| 429 限流 | 本地切换账号 + 重试 | `SessionManager.handle_429()` 触发冷却 → 获取新账号 → 重试。无可用账号则抛 `FatalError` |
| Worker 崩溃 | MQ 自动重投递 | 消息未 ACK → invisible_duration (120s) 到期后 RocketMQ 重新投递给其他 Worker |
| 永久失败 | 标记 FAILED | retry_count >= max_retries → 写入 error_msg，不再重试 |

```python
# 指数退避计算
delay = RETRY_BASE_DELAY * (2 ** attempt)  # 1s, 2s, 4s
```

### 2.6 优先级队列

通过 **RocketMQ 多 Topic** 实现优先级：

| Topic | 优先级 | 用途 |
|-------|--------|------|
| `task-scan-high` | priority=1 | 目录扫描任务优先 |
| `task-download-low` | priority=0 | 文件下载任务其次 |

Worker 消费策略：轮询两个 Topic，`task-scan-high` 先被检查，有消息则优先处理。

### 2.7 Worker 自保护机制

当 Worker 连续失败达到阈值（默认 5 次）时，触发自保护：

1. **暂停消费** 30 秒（停止从 MQ 拉取新消息）
2. **尝试切换账号**（调用 `SessionManager.handle_401()` 获取新账号）
3. **自动恢复**（30 秒后重新开始消费）

这可以防止 Worker 在账号失效或 API 异常时持续消耗资源并产生大量失败任务。

### 2.8 断点续跑

Scheduler 启动时执行 `RecoveryManager.recover()`，分**两阶段**精确恢复：

**阶段 1：恢复未投递的 INIT 任务**

```sql
-- 只恢复从未成功发布到 MQ 的任务
SELECT * FROM tasks WHERE status = 'init' AND mq_msg_id IS NULL;
```

> 任务创建流程是 `INSERT task → publish MQ → UPDATE mq_msg_id`。如果在 DB INSERT 和 MQ publish 之间发生崩溃，任务会留在 INIT 状态且 `mq_msg_id` 为 NULL。已成功发布的 INIT 任务（`mq_msg_id IS NOT NULL`）说明消息已在 MQ 中等待消费，无需重发。

**阶段 2：恢复 Worker 已死的 RUNNING 任务**

```sql
-- 找出所有 RUNNING 任务
SELECT * FROM tasks WHERE status = 'running';
-- 对每个任务检查 Redis 存活 Key
EXISTS task:alive:{task_id}
```

| Redis Key 状态 | 含义 | 处理 |
|----------------|------|------|
| 存在 | Worker 仍在执行（Watchdog 续期中） | **跳过** |
| 不存在 | Worker 已崩溃（Key TTL 过期）或系统重启 | 重置为 INIT + 清除 Redis 去重标记 + 重发 MQ |

**Worker 侧幂等保护**：

```python
# TaskRouter 消费前检查 task:done:{id}
is_done = await redis.exists(f"task:done:{task_id}")
if is_done:
    return True  # 跳过已完成的任务（ACK 即可）

# 乐观锁 claim 防止多 Worker 重复执行
UPDATE tasks SET status='running', worker_id=:wid
WHERE id=:tid AND status IN ('init','failed') AND retry_count < max_retries;
```

### 2.9 可观测性

**结构化日志**（Loguru JSON 格式）：
```json
{"time": "2026-05-17T12:00:00", "level": "INFO", "message": "任务执行成功",
 "service": "worker", "task_id": 42, "task_type": "download", "worker_id": "worker-1",
 "duration_ms": 150, "trace_id": "abc123"}
```

**Prometheus 指标**（所有指标均含 `service` 标签）：

| 指标名 | 类型 | 标签 | 说明 |
|--------|------|------|------|
| `task_execution_total` | Counter | task_type, status | 任务执行计数 |
| `task_execution_duration_seconds` | Histogram | task_type | 任务执行耗时 |
| `task_running_count` | Gauge | - | 当前并行任务数 |
| `account_switch_total` | Counter | reason | 账号切换次数 |
| `mq_consumer_process_duration_seconds` | Histogram | topic, task_type, status | MQ 消费耗时 |
| `account_pool_total` | Gauge | status | 账号池状态分布 |
| `scheduler_recovery_tasks_total` | Counter | - | 断点恢复任务数 |
| `scheduler_tasks_generated_total` | Counter | task_type, rule_id | 任务生成计数 |
| `http_client_request_duration_seconds` | Histogram | target_service, method, path, status_code | HTTP 请求延迟 |

**OpenTelemetry Tracing**：
- 自动注入 `trace_id` 到所有日志
- FastAPI 和 httpx 自动 instrument
- 支持 OTLP exporter 发送到 Jaeger/Zipkin

---

## 三、快速启动

### 前置条件

- Docker 和 Docker Compose（无需安装 Python 或其他依赖）

### 一键启动（3 步完成）

```bash
# 1. 复制环境变量模板
cp .env.example .env

# 2. 启动所有服务（9 个容器，约 90s 全部 healthy）
docker-compose up -d

# 3. 初始化账号 + 规则 + 触发首次采集（仅需 curl）
bash scripts/init.sh
```

完成后打开 http://localhost:8002/dashboard 查看看板。

### 验证服务状态

```bash
# 查看所有容器状态（应全部 healthy）
docker-compose ps

# 查看 Worker 实时日志
docker-compose logs -f worker-1 worker-2
```

### 手动初始化（可选）

如果不使用 `init.sh`，也可以手动操作：

```bash
# 创建 3 个账号
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user1","token":"mock-token-user1"}'
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user2","token":"mock-token-user2"}'
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user3","token":"mock-token-user3"}'

# 创建采集规则
curl -X POST http://localhost:8002/api/v1/rules -H "Content-Type: application/json" \
  -d '{"name":"全量扫描","account_id":1,"root_path":"/","max_depth":10,"schedule_interval":300}'

# 触发采集
curl -X POST http://localhost:8002/api/v1/tasks/trigger
```

或者也可以通过 Web 看板完成所有操作：打开 http://localhost:8002/dashboard → 账号管理 → 添加账号。

---

## 四、多账号管理

### 预置 3 个模拟账号

```bash
# 方式一：运行初始化脚本（推荐，仅需 curl）
bash scripts/init.sh

# 方式二：通过 API 手动创建
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user1","token":"mock-token-user1"}'
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user2","token":"mock-token-user2"}'
curl -X POST http://localhost:8001/api/v1/accounts -H "Content-Type: application/json" -d '{"username":"user3","token":"mock-token-user3"}'

# 方式三：通过 Web 看板
# 打开 http://localhost:8002/dashboard → 账号管理 → 添加账号

# 方式四：Python 脚本（需本地 Python 环境）
python scripts/init_accounts.py
```

### AccountManager API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/v1/accounts` | 查看所有账号 |
| POST | `/api/v1/accounts` | 创建账号 |
| PUT | `/api/v1/accounts/{id}` | 更新账号 |
| DELETE | `/api/v1/accounts/{id}` | 删除账号 |
| POST | `/api/v1/accounts/acquire` | Worker 获取可用账号 |
| POST | `/api/v1/accounts/{id}/release` | Worker 释放账号 |
| POST | `/api/v1/accounts/{id}/report` | 上报账号事件（invalid/rate_limited） |
| GET | `/api/v1/accounts/stats` | 账号池统计 |

### 模拟账号失效

```bash
# 通过 MockAPI 管理接口，设置下一次请求返回 401
curl -X POST http://localhost:8000/api/v1/admin/config \
  -H "Content-Type: application/json" \
  -d '{"token_expire_after_n": 2}'
```

### Web 看板账号管理

打开 http://localhost:8002/dashboard → 点击「账号管理」Tab → 支持添加/编辑/删除。

---

## 五、多 Worker 并发

### 默认配置（2 个 Worker）

`docker-compose.yml` 已配置 `worker-1` (端口 9090) 和 `worker-2` (端口 9091)。

### 扩展更多 Worker

在 `docker-compose.yml` 中复制 worker 配置块：

```yaml
worker-3:
  build:
    context: .
    dockerfile: worker/Dockerfile
  environment:
    WORKER_ID: worker-3
    METRICS_PORT: "9092"
    # ... 其他环境变量同 worker-1
  ports:
    - "9092:9092"
```

### 任务消费防重复

1. **RocketMQ ConsumerGroup**：同一 Group 内消息只被一个 Worker 消费
2. **DB UNIQUE INDEX**：`(task_type, target_path, rule_id)` 阻止重复任务写入
3. **Redis Set**：消费前检查去重，已处理的跳过

---

## 六、查看运行结果

### Web 看板

```bash
open http://localhost:8002/dashboard
```

看板功能：
- **概览** — 任务统计（总数/成功率/各状态分布） + 账号概况
- **账号管理** — 增删改查 + 状态查看
- **采集规则** — 增删改查 + 手动触发
- **任务列表** — 按状态/类型筛选 + 分页浏览

### API 查询

```bash
# 任务统计
curl http://localhost:8002/api/v1/tasks/stats

# 任务列表（支持筛选）
curl "http://localhost:8002/api/v1/tasks?status=success&task_type=download&page_size=10"

# 账号状态
curl http://localhost:8001/api/v1/accounts/stats

# 查看 MySQL 中的文件记录
docker-compose exec mysql mysql -u root -proot -e \
  "SELECT file_name, file_path, file_size, download_status, crawled_at FROM ali_spyder.file_records LIMIT 20;"
```

### Worker 日志

```bash
# 实时查看
docker-compose logs -f worker-1 worker-2

# 查看特定任务
docker-compose logs worker-1 | grep "task_id"
```

### Prometheus 指标

| 服务 | 地址 |
|------|------|
| Scheduler | http://localhost:8002/metrics |
| AccountManager | http://localhost:8001/metrics |
| MockAPI | http://localhost:8000/metrics |
| Worker-1 | http://localhost:9090/metrics |
| Worker-2 | http://localhost:9091/metrics |

---

## 七、项目结构

```
ali-spyder/
├── shared/                     # 共享模块（所有服务引用）
│   ├── config.py               # 统一配置（环境变量 → dataclass）
│   ├── logging_config.py       # Loguru JSON 日志配置
│   ├── tracing.py              # OpenTelemetry 初始化
│   ├── http_client.py          # httpx 客户端（带 Prometheus 指标）
│   ├── models/                 # SQLAlchemy 2.x ORM
│   │   ├── base.py             # Engine / Session 管理
│   │   ├── task.py             # tasks 表
│   │   ├── account.py          # accounts 表
│   │   ├── file_record.py      # file_records 表
│   │   └── crawl_rule.py       # crawl_rules 表
│   ├── enums/                  # 状态枚举
│   │   ├── task_status.py      # init / running / success / failed
│   │   └── account_status.py   # available / in_use / cooling / invalid
│   └── messages/               # MQ 消息协议
│       └── task_message.py     # TaskMessage V1 (dataclass → JSON)
│
├── scheduler/                  # 调度服务 (:8002)
│   ├── main.py                 # FastAPI app + lifespan + 代理 API
│   ├── api/
│   │   ├── dashboard.py        # Web 看板路由
│   │   ├── tasks.py            # 任务列表/统计/触发 API
│   │   └── rules.py            # 采集规则 CRUD API
│   ├── core/
│   │   ├── scheduler.py        # APScheduler 定时触发
│   │   ├── task_generator.py   # 规则 → 任务生成 + MQ 发布
│   │   ├── recovery.py         # 断点恢复（INIT/RUNNING → MQ 重发）
│   │   └── mq_producer.py      # RocketMQ Producer
│   ├── static/
│   │   └── index.html          # 单页看板（原生 JS，无框架）
│   └── Dockerfile
│
├── worker/                     # 采集 Worker (:9090/:9091)
│   ├── main.py                 # 入口（信号处理 + 优雅停机）
│   ├── core/
│   │   ├── consumer.py         # RocketMQ Consumer + 消息路由
│   │   ├── dedup.py            # Redis Set + DB UNIQUE 去重
│   │   ├── retry.py            # 指数退避重试
│   │   ├── task_router.py      # 任务 claim + 路由 + 状态更新
│   │   ├── session_manager.py  # 账号会话管理（401 自动切换）
│   │   ├── watchdog.py         # 账号续期 + 任务存活探测
│   │   ├── lifecycle.py        # Worker 生命周期管理
│   │   └── mq_producer.py      # Worker MQ Producer（发子任务）
│   ├── executors/
│   │   ├── scan_executor.py    # 目录扫描（递归发子任务）
│   │   └── download_executor.py# 文件下载（元数据写入）
│   └── Dockerfile
│
├── account_manager/            # 账号管理服务 (:8001)
│   ├── main.py                 # FastAPI app + 冷却恢复定时任务
│   ├── api/
│   │   └── accounts.py         # 完整 CRUD + acquire/release/report
│   ├── core/
│   │   └── account_pool.py     # FOR UPDATE SKIP LOCKED 分配
│   └── Dockerfile
│
├── mock_api/                   # 模拟阿里云网盘 (:8000)
│   ├── main.py                 # FastAPI app
│   ├── api/
│   │   ├── auth.py             # 登录（固定 Token）
│   │   ├── files.py            # 目录列表 + 文件下载
│   │   └── admin.py            # 异常模拟配置（401/429/500）
│   ├── core/
│   │   ├── mock_drive.py       # 虚拟文件系统驱动
│   │   └── token_manager.py    # Token 生命周期管理
│   ├── data/
│   │   └── filesystem.json     # 3 层目录 + 11 个文件
│   └── Dockerfile
│
├── scripts/
│   ├── init_accounts.py        # 预置 3 个模拟账号
│   ├── init_rules.py           # 预置采集规则
│   └── init_db.py              # 数据库初始化
│
├── config/
│   └── rocketmq/broker.conf    # RocketMQ Broker 配置
│
├── tests/
│   ├── integration/            # 集成测试（87 个，Docker Compose 环境）
│   ├── test_scheduler/         # Scheduler 单元测试
│   ├── test_worker/            # Worker 单元测试
│   ├── test_account_manager/   # AccountManager 单元测试
│   ├── test_shared/            # 共享模块单元测试
│   └── test_mock_api/          # MockAPI 单元测试
│
├── docker-compose.yml          # 一键启动（9 个服务）
├── .env.example                # 环境变量模板
├── requirements.txt            # Python 依赖
└── pyproject.toml              # 项目配置
```

---

## 八、样例采集结果

启动后约 1-2 分钟，系统完成对 mock 文件系统的全量扫描：

**tasks 表**（示例）：

```
+----+-----------+-------------------------+---------+----------+------+
| id | task_type | target_path             | status  | worker_id|retry |
+----+-----------+-------------------------+---------+----------+------+
|  1 | scan      | /                       | success | worker-1 |    0 |
|  2 | scan      | /docs                   | success | worker-2 |    0 |
|  3 | scan      | /media                  | success | worker-1 |    0 |
|  4 | scan      | /docs/archive           | success | worker-2 |    0 |
|  5 | scan      | /media/thumbnails       | success | worker-1 |    0 |
|  6 | download  | /docs/readme.txt        | success | worker-2 |    0 |
|  7 | download  | /docs/data.csv          | success | worker-1 |    0 |
|  8 | download  | /media/photo.jpg        | success | worker-2 |    0 |
| .. | ...       | ...                     | ...     | ...      |  ... |
+----+-----------+-------------------------+---------+----------+------+
```

**file_records 表**（示例）：

```
+----+------------------+-------------------------+----------+-----------------+--------+---------------------+
| id | file_name        | file_path               | file_size| download_status | acct_id| crawled_at          |
+----+------------------+-------------------------+----------+-----------------+--------+---------------------+
|  1 | readme.txt       | /docs/readme.txt        |     1024 | downloaded      |      1 | 2026-05-17 10:00:00 |
|  2 | data.csv         | /docs/data.csv          |     5120 | downloaded      |      1 | 2026-05-17 10:00:01 |
|  3 | photo.jpg        | /media/photo.jpg        |  2048576 | downloaded      |      2 | 2026-05-17 10:00:01 |
|  4 | video.mp4        | /media/video.mp4        | 10485760 | downloaded      |      2 | 2026-05-17 10:00:02 |
| .. | ...              | ...                     |      ... | ...             |    ... | ...                 |
+----+------------------+-------------------------+----------+-----------------+--------+---------------------+
```

---

## 九、已完成与简化说明

### 已完成

- [x] **核心功能**：目录扫描 + 文件元数据采集
- [x] **多账号管理**：≥3 账号 CRUD + 自动轮换 + 冷却恢复
- [x] **分布式调度**：Scheduler/Worker 分离 + RocketMQ 消息分发
- [x] **任务去重**：Redis Set + MySQL UNIQUE INDEX 双保险
- [x] **失败重试**：本地指数退避 + MQ 重投递
- [x] **结构化日志**：Loguru JSON + trace_id
- [x] **Docker Compose 一键启动**：9 个服务全自动部署
- [x] **Web 管理看板**：任务/账号/规则的查看与管理
- [x] **Prometheus 指标**：4 个服务全部暴露
- [x] **断点续跑**：Scheduler 启动恢复中断任务
- [x] **任务优先级**：多 Topic（scan-high / download-low）
- [x] **账号冷却机制**：429→冷却→定时恢复
- [x] **AccountWatchdog**：Redis Key 续期防锁死
- [x] **TaskWatchdog**：任务存活探测防误超时
- [x] **优雅停机**：SIGTERM 等待任务完成

### 简化说明

| 简化点 | 说明 |
|--------|------|
| 文件下载 | 仅采集元数据（文件名/大小/路径），不下载实际文件内容 |
| MockAPI | 模拟 3 层目录 + 11 个文件，非真实阿里云盘 API |
| RocketMQ | 使用 mock 模式作为备选，真实环境需 rocketmq-python-client 5.x |
| 认证 | Mock Token 机制，非 OAuth2 流程 |
| 文件系统 | 预定义 JSON 数据，非真实文件系统 |

### 下一步计划

- [ ] 增加限速和反爬策略
- [ ] 支持自定义采集深度和文件类型过滤
- [ ] 配置代理池功能，自动切换代理

---

## 十、测试

### 单元测试（317 个）

```bash
# 运行全部单测
python -m pytest tests/ --ignore=tests/integration -v

# 带覆盖率
python -m pytest tests/ --ignore=tests/integration --cov=shared --cov=scheduler --cov=worker --cov=account_manager --cov=mock_api
```

### 集成测试（87 个）

```bash
# 需要 Docker Compose 环境运行
docker-compose up -d
python -m pytest tests/integration/ -v -m integration
```

### 测试覆盖

| 类别 | 数量 | 覆盖率 |
|------|------|--------|
| 单元测试 | 317 | 87% |
| 集成测试 | 87 | FR-001~FR-029, SC-001~SC-011 全覆盖 |
| **合计** | **404** | - |

---

## 十一、技术栈

| 组件 | 技术 | 版本 |
|------|------|------|
| Web 框架 | FastAPI | 0.110+ |
| ORM | SQLAlchemy | 2.x (async) |
| 数据库 | MySQL | 8.0 |
| 缓存/去重 | Redis | 7.x |
| 消息队列 | RocketMQ | 5.x (gRPC Proxy) |
| HTTP 客户端 | httpx | 0.27+ (async) |
| 指标 | prometheus-client | 0.20+ |
| 追踪 | OpenTelemetry | 1.x |
| 日志 | loguru | 0.7+ (JSON) |
| 容器 | Docker Compose | 3.8 |
| 调度 | APScheduler | 3.x |
| 数据库驱动 | aiomysql + cryptography | - |

---

## 环境变量说明

详见 `.env.example`，关键配置：

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `MYSQL_URL` | `mysql+aiomysql://root:root@mysql:3306/ali_spyder` | MySQL 连接串 |
| `REDIS_URL` | `redis://redis:6379/0` | Redis 连接串 |
| `ROCKETMQ_ENDPOINTS` | `rocketmq-proxy:8081` | RocketMQ gRPC 端点 |
| `WORKER_ID` | `worker-1` | Worker 唯一标识 |
| `MAX_CONCURRENCY` | `10` | 单 Worker 最大并发任务数 |
| `MAX_LOCAL_RETRIES` | `3` | 本地最大重试次数 |
| `ACCOUNT_BIND_TTL` | `60` | 账号绑定锁 TTL（秒） |
| `SCHEDULE_INTERVAL` | `300` | 调度触发间隔（秒） |
