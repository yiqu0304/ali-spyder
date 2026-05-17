# 任务：阿里云网盘多账号分布式数据采集系统 MVP

**输入**：来自 `/specs/001-mvp/` 的设计文档（spec.md、plan.md、data-model.md、contracts/、research.md、quickstart.md）
**先决条件**：plan.md ✅、spec.md ✅、data-model.md ✅、contracts/ ✅、research.md ✅

## 格式：`[ID] [P?] [Story] 描述`
- **[P]**：可以并行运行（不同文件、无依赖关系）
- **[Story]**：此任务属于哪个用户故事（US1~US5）
- 描述中包含确切的文件路径

---

## 阶段 1：设置（项目初始化）

**目的**：创建项目骨架和基本配置

- [ ] T001 根据 plan.md 创建完整目录结构（shared/、scheduler/、worker/、account_manager/、mock_api/、scripts/、config/、tests/）
- [ ] T002 [P] 创建 `shared/requirements.txt`、`scheduler/requirements.txt`、`worker/requirements.txt`、`account_manager/requirements.txt`、`mock_api/requirements.txt`，按 plan.md 技术上下文填写依赖（FastAPI、SQLAlchemy 2.x、redis-py、httpx、uvicorn、loguru、prometheus-client、APScheduler、rocketmq-python-client 5.x 等）
- [ ] T003 [P] 创建 `.env.example` 环境变量模板（MYSQL_URL、REDIS_URL、ROCKETMQ_ENDPOINTS、ROCKETMQ_ACCESS_KEY、ROCKETMQ_SECRET_KEY、MOCK_API_URL、ACCOUNT_MANAGER_URL、METRICS_PORT、MAX_CONCURRENCY、WORKER_ID 等）
- [ ] T004 [P] 创建 `shared/config.py` 共享配置模块，通过 `pydantic-settings` 或 `os.environ` 读取环境变量，提供类型安全的配置访问

**检查点**：项目骨架就绪，所有目录和依赖文件已创建

---

## 阶段 2：基础（阻塞先决条件）

**目的**：在任何用户故事实现之前必须完成的核心基础设施

**⚠️ 关键**：在此阶段完成之前，不能开始用户故事工作

### 数据模型层

- [ ] T005 在 `shared/models/base.py` 中创建 SQLAlchemy Base、async engine、async SessionLocal 工厂（参考 data-model.md）
- [ ] T006 [P] 在 `shared/models/task.py` 中创建 Task ORM 模型（字段、索引、状态枚举，参考 data-model.md Task 实体）
- [ ] T007 [P] 在 `shared/models/account.py` 中创建 Account ORM 模型（字段、索引、状态枚举，参考 data-model.md Account 实体）
- [ ] T008 [P] 在 `shared/models/file_record.py` 中创建 FileRecord ORM 模型（字段、UNIQUE INDEX、download_status 枚举）
- [ ] T009 [P] 在 `shared/models/crawl_rule.py` 中创建 CrawlRule ORM 模型（字段、索引）
- [ ] T010 在 `shared/models/__init__.py` 中导出所有模型，确保 `Base.metadata` 包含全部 4 张表

### 枚举与消息协议

- [ ] T011 [P] 在 `shared/enums/task_status.py` 中定义 TaskStatus 枚举（INIT/RUNNING/SUCCESS/FAILED）
- [ ] T012 [P] 在 `shared/enums/account_status.py` 中定义 AccountStatus 枚举（AVAILABLE/IN_USE/COOLING/INVALID）
- [ ] T013 [P] 在 `shared/messages/task_message.py` 中实现 TaskMessage 和 RuleSnapshot dataclass（参考 contracts/task-message.yaml），包含 to_json()/from_json() 序列化方法

### 基础设施脚本

- [ ] T014 在 `scripts/init_db.py` 中实现数据库初始化脚本（SQLAlchemy `create_all()` 创建所有表）
- [ ] T015 [P] 在 `config/rocketmq/broker.conf` 中创建 RocketMQ Broker 配置（autoCreateTopicEnable=true、autoCreateSubscriptionGroup=true）

### 基础测试

- [ ] T015A [P] 在 `tests/conftest.py` 中创建测试基础设施（async pytest fixture：内存 SQLite 或 test MySQL、mock Redis、共享 session 工厂）
- [ ] T015B [P] 在 `tests/test_shared/test_models.py` 中测试 4 个 ORM 模型的 CRUD 和约束（Task UNIQUE INDEX 去重、Account 状态转换、FileRecord UNIQUE、CrawlRule FK）
- [ ] T015C [P] 在 `tests/test_shared/test_task_message.py` 中测试 TaskMessage/RuleSnapshot 的 to_json()/from_json() 序列化往返

**检查点**：数据模型 + 枚举 + 消息协议 + DB 初始化就绪 + 基础测试通过，所有用户故事可以开始

---

## 阶段 3：用户故事 1 — 核心采集流水线 (P1) 🎯 MVP

**目标**：Scheduler 生成任务 → MQ 分发 → Worker 执行（扫描/下载）→ 元数据入库

**独立测试**：启动 MockAPI + Scheduler + 1 个 Worker + MySQL + Redis + RocketMQ，配置 1 个账号和 1 条规则，验证 DB 中出现完整文件元数据

### MockAPI 服务

- [ ] T016 [P] [US1] 在 `mock_api/core/fake_drive.py` 中实现模拟网盘数据结构（3 层目录 + 10+ 文件），加载 `mock_api/data/drive_structure.json` 预置数据
- [ ] T017 [P] [US1] 在 `mock_api/data/drive_structure.json` 中创建预置目录结构 JSON（根目录含 2 个子目录，每个子目录含 3~4 个文件）
- [ ] T018 [US1] 在 `mock_api/api/auth.py` 中实现 `POST /api/v1/auth/login` 登录接口（固定 Token 格式 `mock-token-{username}`，密码格式 `mock-password-{username}`）
- [ ] T019 [US1] 在 `mock_api/api/files.py` 中实现 `GET /api/v1/drive/list` 目录列表接口（支持分页 page/page_size/has_more，从 fake_drive 读取数据）
- [ ] T020 [US1] 在 `mock_api/api/files.py` 中实现 `GET /api/v1/drive/download/{file_id}` 文件下载接口（返回文件元数据，不下载实际内容）
- [ ] T021 [US1] 在 `mock_api/main.py` 中创建 FastAPI 应用，注册路由，配置 CORS 和 JSON 响应格式

### Scheduler 服务（任务生成 + MQ 发布）

- [ ] T022 [US1] 在 `scheduler/core/mq_producer.py` 中实现 RocketMQ 5.x Producer（通过 gRPC Proxy 连接、发送 TaskMessage 到 task-scan-high / task-download-low Topic）
- [ ] T023 [US1] 在 `scheduler/core/task_generator.py` 中实现任务生成逻辑（读取活跃 CrawlRule → 创建根目录 scan 任务 → DB INSERT ON DUPLICATE KEY IGNORE → SADD Redis → 发布 MQ）
- [ ] T024 [US1] 在 `scheduler/core/scheduler.py` 中实现 APScheduler 定时调度（按 rule.schedule_interval 触发 task_generator，max_instances=1，coalesce=True）
- [ ] T025 [US1] 在 `scheduler/api/rules.py` 中实现采集规则 CRUD API（GET/POST/PUT/DELETE /api/v1/rules，参考 contracts/scheduler.yaml）
- [ ] T026 [US1] 在 `scheduler/api/tasks.py` 中实现任务查询 API（GET /api/v1/tasks 分页 + 过滤，GET /api/v1/tasks/stats 统计，POST /api/v1/tasks/trigger 手动触发）
- [ ] T027 [US1] 在 `scheduler/main.py` 中创建 FastAPI 应用，注册路由，启动 APScheduler

### Worker 服务（任务消费 + 执行）

- [ ] T028 [US1] 在 `worker/core/consumer.py` 中实现 RocketMQ 5.x SimpleConsumer（asyncio.to_thread 桥接同步 receive()，优先拉取 scan Topic，成功 ACK / 失败不 ACK 等待 MQ 重投递）
- [ ] T029 [US1] 在 `worker/core/task_router.py` 中实现任务路由（按 task_type 分发到 ScanExecutor 或 DownloadExecutor）
- [ ] T030 [US1] 在 `worker/core/dedup.py` 中实现 Redis 去重模块（DB INSERT 优先 → SADD Redis，Redis 宕机降级到 DB UNIQUE INDEX）
- [ ] T031 [US1] 在 `worker/core/mq_producer.py` 中实现 Worker 端 MQ Producer（发布子任务：子目录 scan + 文件 download）
- [ ] T032 [US1] 在 `worker/executors/base.py` 中定义 BaseExecutor ABC（execute 抽象方法，包含 httpx 客户端和 DB session 注入）
- [ ] T033 [US1] 在 `worker/executors/scan_executor.py` 中实现目录扫描执行器（调用 MockAPI /drive/list → 解析子目录和文件 → 检查当前目录深度是否超过 rule_snapshot.max_depth，超过则跳过递归并记录 WARNING 日志 → 为每个子目录/文件创建新任务并发布到 MQ）
- [ ] T034 [US1] 在 `worker/executors/download_executor.py` 中实现文件下载执行器（调用 MockAPI /drive/download/{file_id} → 单事务写入 FileRecord + 更新 Task 状态，INSERT ON DUPLICATE KEY UPDATE 幂等；DB 写入失败归类为可重试异常，由 retry.py 本地重试机制处理）
- [ ] T035 [US1] 在 `worker/main.py` 中创建 Worker 入口（初始化 Consumer + Executors + DB + Redis，启动消费循环）

### 初始化脚本

- [ ] T036 [US1] 在 `scripts/init_accounts.py` 中实现通过 AccountManager API 预置 3 个模拟账号的脚本
- [ ] T037 [US1] 在 `scripts/init_rules.py` 中实现通过 Scheduler API 预置采集规则的脚本

### US1 测试

- [ ] T037A [P] [US1] 在 `tests/test_mock_api/test_auth.py` 中测试登录接口（正确凭证返回 token、错误凭证返回 401、token 格式校验）
- [ ] T037B [P] [US1] 在 `tests/test_mock_api/test_files.py` 中测试目录列表接口（分页参数、has_more 标记、目录/文件类型区分）和下载接口（合法 file_id、不存在 file_id 返回 404）
- [ ] T037C [P] [US1] 在 `tests/test_scheduler/test_task_generator.py` 中测试任务生成逻辑（读取规则 → 创建任务 → DB 插入幂等 → Redis SADD → MQ 发布，使用 mock MQ Producer）
- [ ] T037D [P] [US1] 在 `tests/test_worker/test_scan_executor.py` 中测试目录扫描执行器（mock MockAPI 响应 → 解析子目录和文件 → 验证子任务创建数量和类型）
- [ ] T037E [P] [US1] 在 `tests/test_worker/test_download_executor.py` 中测试下载执行器（mock MockAPI 响应 → 验证 FileRecord 写入 → 验证 Task 状态更新 → 验证幂等性）
- [ ] T037F [US1] 在 `tests/test_worker/test_dedup.py` 中测试去重模块（首次通过、重复跳过、Redis 宕机降级到 DB UNIQUE INDEX）
- [ ] T037G [US1] 在 `tests/integration/test_us1_pipeline.py` 中编写 US1 端到端集成测试（MockAPI + Scheduler + Worker + DB，验证完整扫描链路，至少 10 个 FileRecord 入库）

**检查点**：单 Worker + 单账号 + MockAPI，完整扫描 3 层目录并将文件元数据写入 MySQL，所有 US1 测试通过

---

## 阶段 4：用户故事 2 — 多账号管理与轮换 (P2)

**目标**：3 个账号分配给不同 Worker，账号失效后自动切换

**独立测试**：配置 3 个账号，MockAPI 设置第 5 次请求返回 401，验证系统自动切换账号

### AccountManager 服务

- [ ] T038 [US2] 在 `account_manager/core/account_pool.py` 中实现账号池管理（acquire 使用 SELECT FOR UPDATE SKIP LOCKED、release、report invalid/rate_limited、冷却恢复后台扫描）
- [ ] T039 [US2] 在 `account_manager/api/accounts.py` 中实现全部 AccountManager API（GET/POST/PUT/DELETE 账号 CRUD + POST /acquire + POST /{id}/release + POST /{id}/report + GET /stats，参考 contracts/account-manager.yaml，DELETE 时检查 FK 返回 409）
- [ ] T040 [US2] 在 `account_manager/main.py` 中创建 FastAPI 应用，注册路由，启动冷却恢复后台任务

### Worker 账号会话管理

- [ ] T041 [US2] 在 `worker/core/session_manager.py` 中实现 per-Worker 账号绑定（启动时 acquire → 持续使用 → 401 时 handle_401 带 asyncio.Lock double-checked locking → 429 时 report rate_limited）
- [ ] T042 [US2] 在 `worker/core/watchdog.py` 中实现 AccountWatchdog（Redis SET account:bound:{id} EX 60，后台每 20s EXPIRE 续期，stop 时 DEL）

### MockAPI 异常模拟

- [ ] T043 [US2] 在 `mock_api/core/token_manager.py` 中实现 Token 管理（per-token 请求计数器，第 N 次返回 401，支持 admin 配置）
- [ ] T044 [US2] 在 `mock_api/api/admin.py` 中实现管理接口 `POST /api/v1/admin/config`（配置 fail_after_n_requests、rate_limit_probability、error_probability）
- [ ] T045 [US2] 更新 `mock_api/api/files.py`，集成 token_manager 检查 Token 有效性，按概率返回 429/500

### US2 测试

- [ ] T045A [P] [US2] 在 `tests/test_account_manager/test_account_pool.py` 中测试账号池（acquire 排他锁、release 状态恢复、report invalid 状态转换、冷却恢复时间窗口）
- [ ] T045B [P] [US2] 在 `tests/test_account_manager/test_accounts_api.py` 中测试 AccountManager REST API（CRUD 全路径、acquire/release/report、DELETE 时 FK 返回 409、stats 统计）
- [ ] T045C [P] [US2] 在 `tests/test_worker/test_session_manager.py` 中测试账号会话管理（acquire 绑定、401 触发 handle_401 含 double-checked locking、429 触发 report）
- [ ] T045D [P] [US2] 在 `tests/test_worker/test_watchdog.py` 中测试 AccountWatchdog（Redis key 设置 + TTL、续期机制、stop 时 DEL、模拟 Worker 崩溃后 key 自动过期）
- [ ] T045E [US2] 在 `tests/integration/test_us2_account_rotation.py` 中编写 US2 集成测试（3 个账号 + MockAPI 模拟 401 → 验证自动切换 + 冷却恢复）

**检查点**：3 个账号轮换运行，1 个失效后自动切换到下一个，采集不中断，所有 US2 测试通过

---

## 阶段 5：用户故事 3 — 分布式多 Worker 并发 (P3)

**目标**：2 个 Worker 并发消费，同一任务不被重复执行，无重复文件记录

**独立测试**：启动 2 个 Worker，10 个任务全部完成且无重复

### Worker 并发安全

- [ ] T046 [US3] 在 `worker/core/consumer.py` 中实现任务抢占乐观锁（UPDATE tasks SET status='running' WHERE id=:id AND status IN ('init','failed')，affected_rows=0 则跳过并 ACK）
- [ ] T047 [US3] 在 `worker/core/watchdog.py` 中实现 TaskWatchdog（SET task:alive:{task_id} EX 300，每个分页/分片后 renew，完成后 DEL）
- [ ] T048 [US3] 在 `worker/core/retry.py` 中实现混合重试策略（本地重试：最多 3 次 + 指数退避；不可恢复错误：NACK 让 MQ 重投递）

### US3 测试

- [ ] T048A [P] [US3] 在 `tests/test_worker/test_task_preemption.py` 中测试任务抢占乐观锁（模拟 2 个 Worker 竞争同一任务 → 仅 1 个成功、另一个 affected_rows=0 跳过）
- [ ] T048B [P] [US3] 在 `tests/test_worker/test_task_watchdog.py` 中测试 TaskWatchdog（设置 + 续期 + 完成 DEL + 超时过期检测）
- [ ] T048C [P] [US3] 在 `tests/test_worker/test_retry.py` 中测试混合重试（本地 3 次指数退避 + 不可恢复错误 NACK）
- [ ] T048D [US3] 在 `tests/integration/test_us3_concurrent.py` 中编写 US3 集成测试（2 Worker 并发消费 20 个任务 → DB 无重复 FileRecord → 所有任务 SUCCESS）

**检查点**：2 个 Worker 并发采集，DB 中无重复 FileRecord，所有任务完成，所有 US3 测试通过

---

## 阶段 6：用户故事 4 — Docker Compose 一键部署 (P4)

**目标**：`docker-compose up -d` 所有服务 2 分钟内就绪

**独立测试**：全新机器执行 docker-compose up，所有容器 healthy

### Docker 配置

- [ ] T049 [P] [US4] 为 4 个服务创建 Dockerfile（scheduler/Dockerfile、worker/Dockerfile、account_manager/Dockerfile、mock_api/Dockerfile），基于 python:3.11-slim，COPY shared/ 和服务代码
- [ ] T050 [US4] 创建 `docker-compose.yml`（7 个基础设施 + 4 个应用服务 + 2 个 Worker 实例），配置 depends_on + healthcheck + 环境变量 + 网络 + 端口映射（MockAPI:8000、AccountMgr:8001、Scheduler:8002、Worker1 metrics:9090、Worker2 metrics:9091）

### Worker 生命周期

- [ ] T051 [US4] 在 `worker/core/lifecycle.py` 中实现 Worker 优雅停机（SIGTERM → 停止消费 → 等待任务完成 timeout=25s → 停止看门狗 → 释放账号 → 关闭连接）
- [ ] T052 [US4] 在 `worker/main.py` 中注册 SIGTERM signal handler，集成 lifecycle.graceful_shutdown

### 日志配置

- [ ] T053 [US4] 在 `shared/config.py` 或各服务 main.py 中配置 loguru 结构化 JSON 日志格式（包含 timestamp、level、service、worker_id、task_id 等字段，参考 plan.md 任务追踪设计）

### US4 测试

- [ ] T053A [P] [US4] 在 `tests/test_worker/test_lifecycle.py` 中测试优雅停机流程（SIGTERM → 停止消费 → 等待任务完成 → 释放资源，验证超时兜底 25s）
- [ ] T053B [P] [US4] 在 `tests/test_shared/test_logging.py` 中测试 loguru 结构化日志输出（JSON 格式、必需字段 timestamp/level/service/worker_id/task_id、日志级别过滤）

**检查点**：docker-compose up -d 后所有服务 2 分钟内 healthy，日志可查，所有 US4 测试通过

---

## 阶段 7：用户故事 5 — 增强能力 (P5)

**目标**：断点续跑 + 任务优先级 + Web 看板 + Prometheus 指标

**独立测试**：中断后重启继续采集；高优先级优先消费；Web 可看；/metrics 可抓取

### 断点续跑

- [ ] T054 [US5] 在 `scheduler/core/recovery.py` 中实现断点恢复（启动时扫描 DB status='running' 且 Redis task:alive 过期的任务 → 重置 INIT + SREM 去重标记 → 重发 MQ）

### 任务优先级

- [ ] T055 [US5] 在 `worker/core/consumer.py` 中实现优先消费策略（SimpleConsumer 双实例：先 receive scan Topic → 无消息再 receive download Topic）

### Web 看板

- [ ] T056 [P] [US5] 在 `scheduler/static/index.html` 中创建 Web 看板页面（vanilla HTML + JS，fetch API 轮询 /api/v1/tasks/stats 和 /api/v1/tasks，展示任务列表 + 状态 + 进度 + 账号统计）
- [ ] T057 [US5] 在 `scheduler/api/dashboard.py` 中实现看板路由（FastAPI StaticFiles mount + GET /dashboard 返回 index.html）

### Prometheus 指标

- [ ] T058 [P] [US5] 在 `scheduler/core/metrics.py` 中实现 Scheduler 指标（scheduler_tasks_generated_total、scheduler_tasks_published_total、scheduler_tasks_publish_errors_total、scheduler_recovery_tasks_total、scheduler_active_rules_gauge）
- [ ] T059 [P] [US5] 在 `worker/core/metrics.py` 中实现 Worker 指标（worker_tasks_consumed_total、worker_tasks_success_total、worker_tasks_failed_total、worker_task_duration_seconds Histogram、worker_retries_total、worker_dedup_hits_total、worker_account_switches_total、worker_active_tasks_gauge、worker_mq_lag_seconds），在 main.py 中调用 `prometheus_client.start_http_server(METRICS_PORT)`
- [ ] T060 [P] [US5] 在 `account_manager/core/metrics.py` 中实现 AccountManager 指标（account_pool_total Gauge、account_acquire_total、account_release_total、account_cooling_events_total、account_invalid_events_total、account_acquire_duration_seconds Histogram）
- [ ] T061 [P] [US5] 在 `mock_api/core/metrics.py` 中实现 MockAPI 指标（mockapi_requests_total、mockapi_request_duration_seconds Histogram、mockapi_simulated_errors_total）

### 告警日志

- [ ] T062 [US5] 在 Worker 中集成告警逻辑（滑动窗口成功率检测、连续失败计数器 → CRITICAL 日志 + Worker 暂停 30s + 切换账号）

### US5 测试

- [ ] T062A [P] [US5] 在 `tests/test_scheduler/test_recovery.py` 中测试断点恢复（模拟 RUNNING 任务 + Redis task:alive 过期 → 验证重置 INIT + SREM + 重发 MQ）
- [ ] T062B [P] [US5] 在 `tests/test_worker/test_priority_consumer.py` 中测试优先消费策略（task-scan-high 有消息时优先消费 → 无消息时拉取 task-download-low）
- [ ] T062C [P] [US5] 在 `tests/test_scheduler/test_metrics.py` 中测试 Scheduler Prometheus 指标（验证 Counter/Gauge 注册和增量）
- [ ] T062D [P] [US5] 在 `tests/test_worker/test_metrics.py` 中测试 Worker Prometheus 指标（验证 Histogram/Counter/Gauge 注册和增量）
- [ ] T062E [P] [US5] 在 `tests/test_worker/test_alert.py` 中测试告警逻辑（滑动窗口成功率 < 阈值 → 触发 CRITICAL 日志 + 暂停 + 切换账号）
- [ ] T062F [US5] 在 `tests/integration/test_us5_recovery.py` 中编写断点续跑集成测试（中断后重启 → 验证未完成任务继续执行 → 最终全部 SUCCESS）

**检查点**：中断重启后继续采集；高优先级先消费；Web 可查看；/metrics 返回正确指标，所有 US5 测试通过

---

## 阶段 8：完善和交付

**目的**：文档、健康检查、端到端验证

- [ ] T063 创建 `README.md`（项目结构、启动步骤、如何模拟多账号、如何启动多 Worker、如何查看运行结果、预期输出示例、已完成/未完成/简化说明/下一步计划）
- [ ] T064 [P] 为 4 个 HTTP 服务实现 `GET /health` 健康检查端点（Scheduler：DB + MQ 连通性；AccountManager：DB + Redis 连通性；MockAPI：200 OK；Worker：/metrics 端口可达）
- [ ] T065 [P] 在各服务 main.py 中挂载 Prometheus `/metrics` 端点（Scheduler/AccountMgr/MockAPI 通过 FastAPI middleware；Worker 通过 prometheus_client.start_http_server）
- [ ] T066 按 quickstart.md 执行 6 个验证场景，确认 SC-001 ~ SC-011 全部达标
- [ ] T067 代码清理：确保所有函数有类型标注和 Google 风格 Docstring，运行 Ruff lint/format

---

## 依赖关系和执行顺序

### 阶段依赖关系

```
阶段 1（设置）→ 阶段 2（基础）→ ┬→ 阶段 3（US1 核心流水线）
                                  │   ↓
                                  ├→ 阶段 4（US2 多账号）  ← 依赖 US1 的 Worker/MockAPI
                                  │   ↓
                                  ├→ 阶段 5（US3 并发）    ← 依赖 US1 + US2
                                  │   ↓
                                  ├→ 阶段 6（US4 部署）    ← 依赖 US1~US3 的代码
                                  │   ↓
                                  ├→ 阶段 7（US5 增强）    ← 依赖 US1~US4
                                  ↓
                              阶段 8（交付）
```

### 用户故事依赖关系

- **US1 (P1)**：依赖阶段 2 → 核心流水线，可独立运行
- **US2 (P2)**：依赖 US1（Worker + MockAPI 已就绪）→ 增加账号管理
- **US3 (P3)**：依赖 US1 + US2 → 增加并发安全和去重
- **US4 (P4)**：依赖 US1~US3 代码 → 容器化部署
- **US5 (P5)**：依赖 US1~US4 → 增加增强能力

### 并行机会

- 阶段 1：T002/T003/T004 可并行
- 阶段 2：T006/T007/T008/T009 可并行，T011/T012/T013 可并行
- 阶段 3：T016/T017 可并行，MockAPI 和 Scheduler 的初始开发可交叉
- 阶段 6：T049 的 4 个 Dockerfile 可并行
- 阶段 7：T058/T059/T060/T061 可并行（4 个服务的 metrics 独立）

---

## 并行示例

```bash
# 阶段 2 数据模型并行（4 个实体独立文件）：
T006: shared/models/task.py
T007: shared/models/account.py
T008: shared/models/file_record.py
T009: shared/models/crawl_rule.py

# 阶段 7 指标并行（4 个服务独立）：
T058: scheduler/core/metrics.py
T059: worker/core/metrics.py
T060: account_manager/core/metrics.py
T061: mock_api/core/metrics.py
```

---

## 实现策略

### MVP 优先（US1 核心流水线）

1. 完成阶段 1 + 阶段 2 → 基础就绪
2. 完成阶段 3（US1）→ 单 Worker + 单账号验证核心采集
3. **停止并验证**：DB 中出现完整文件元数据
4. 继续 US2 → US3 → US4 → US5

### 任务统计

| 阶段 | 用户故事 | 实现任务 | 测试任务 | 合计 |
|------|---------|---------|---------|------|
| 阶段 1 | 设置 | 4 | 0 | 4 |
| 阶段 2 | 基础 | 11 | 3 | 14 |
| 阶段 3 | US1 核心流水线 | 22 | 7 | 29 |
| 阶段 4 | US2 多账号 | 8 | 5 | 13 |
| 阶段 5 | US3 并发 | 3 | 4 | 7 |
| 阶段 6 | US4 部署 | 5 | 2 | 7 |
| 阶段 7 | US5 增强 | 9 | 6 | 15 |
| 阶段 8 | 交付 | 5 | 0 | 5 |
| **总计** | | **67** | **27** | **94** |
