<!--
Sync Impact Report:
- Version change: 2.0.0 → 2.1.0 (MINOR: 增加 MVP 范围适配条款，细化可观测性要求)
- Added sections: MVP 范围适配, 可观测性细化（指标目录、告警规则、追踪策略）
- Modified principles: IV. 分布式设计（去重/管道/politeness 允许 MVP 适配）, V. 可观测性（新增指标目录和告警规则）
- Templates requiring updates:
  ✅ .specify/memory/constitution.md (updated)
  ⚠ .specify/templates/plan-template.md (pending review)
  ⚠ .specify/templates/spec-template.md (pending review)
  ⚠ .specify/templates/tasks-template.md (pending review)
- Follow-up TODOs: None
-->

# 分布式爬虫框架项目宪章

## 核心原则

### I. 高性能优先（强制）

系统设计和实现 MUST 以吞吐量和延迟为第一优化目标：
- 所有 I/O 操作 MUST 采用异步非阻塞模式
- 网络请求、磁盘读写、消息队列操作禁止同步阻塞主事件循环
- 数据结构选择 MUST 优先考虑时间复杂度和内存占用
- 关键路径禁止引入不必要的序列化/反序列化开销
- 并发模型 MUST 支持水平扩展，单节点性能不设上限

**理由**：爬虫系统的核心价值在于数据采集效率，吞吐量直接决定业务价值。

### II. 可维护性（强制）

在不牺牲性能的前提下，代码 MUST 保持清晰和可维护：
- 模块划分 MUST 遵循单一职责原则（SRP）
- 组件间 MUST 通过接口（Protocol / ABC）解耦，支持可替换实现
- 公共 API MUST 包含完整的类型标注和 Docstring
- 配置 MUST 与代码分离，通过环境变量或配置文件管理
- 禁止为了微小的性能提升而牺牲代码可读性（需提供基准测试数据证明）

**理由**：长期维护成本远高于一次性开发成本，可维护性保障系统持续演进能力。

### III. 安全基线（强制）

安全是不可协商的底线，零容忍以下行为：
- 禁止硬编码任何凭据、密钥、Token 到代码中
- 所有外部输入 MUST 经过验证和清洗后再使用
- 禁止使用 `eval()`、`exec()`、`pickle.loads()` 处理不可信数据
- 代理 IP、Cookie、请求头等敏感信息 MUST 通过安全存储管理
- 日志输出禁止包含完整的凭据或敏感用户数据

**理由**：爬虫系统涉及大量外部交互和凭据管理，安全漏洞可能导致代理池泄露或法律风险。

### IV. 分布式设计（强制）

系统架构 MUST 从设计之初支持分布式部署：
- 所有 Worker 节点 MUST 无状态，可随时添加或移除
- 任务调度 MUST 支持故障自动恢复，无任务丢失
- 去重机制 MUST 在分布式环境下保证一致性（具体策略可按数据规模选型，见 MVP 适配条款）
- 节点间通信 MUST 通过消息队列解耦，不依赖直接 RPC
- 多 Host 场景 MUST 支持按 Host 分片实现 politeness 控制；单数据源场景可豁免

**理由**：分布式是爬虫系统扩展性的根基，单机架构无法满足大规模采集需求。

### V. 可观测性（强制）

生产环境 MUST 具备完整的可观测性：
- 关键操作 MUST 记录结构化日志（JSON 格式）
- MUST 暴露核心指标：吞吐量、成功率、队列深度、延迟分布（见下方指标目录）
- 异常率超过阈值 MUST 触发告警（见下方告警规则）
- MUST 支持任务级追踪（通过 task_id + worker_id 关联日志和指标）；完整分布式链路追踪（OpenTelemetry）为进阶要求，MVP 阶段可延后

**理由**：爬虫系统运行时间长、组件多，无可观测性等于盲飞。

#### 指标目录（强制最小集）

所有暴露 /metrics 端点的服务 MUST 包含以下指标：

**Scheduler 指标**：
- `scheduler_tasks_generated_total{task_type, rule_id}` — Counter，任务生成总数
- `scheduler_tasks_published_total{task_type, topic}` — Counter，MQ 发布成功总数
- `scheduler_tasks_publish_errors_total{task_type, error_type}` — Counter，MQ 发布失败总数
- `scheduler_recovery_tasks_total` — Counter，断点续跑恢复任务数
- `scheduler_active_rules_gauge` — Gauge，当前活跃规则数

**Worker 指标**：
- `worker_tasks_consumed_total{task_type}` — Counter，消费任务总数
- `worker_tasks_success_total{task_type}` — Counter，任务成功总数
- `worker_tasks_failed_total{task_type, error_type}` — Counter，任务失败总数
- `worker_task_duration_seconds{task_type}` — Histogram，任务执行耗时（buckets: 0.1, 0.5, 1, 2, 5, 10, 30, 60）
- `worker_retries_total{task_type, retry_reason}` — Counter，重试总数
- `worker_dedup_hits_total{task_type}` — Counter，去重命中次数
- `worker_account_switches_total{reason}` — Counter，账号切换次数
- `worker_active_tasks_gauge` — Gauge，当前正在执行的任务数
- `worker_mq_lag_seconds` — Gauge，消费延迟（最新消息时间戳 - 消费时间戳）

**AccountManager 指标**：
- `account_pool_total{status}` — Gauge，各状态账号数量
- `account_acquire_total{result}` — Counter，账号获取请求（success/no_available）
- `account_release_total` — Counter，账号释放总数
- `account_cooling_events_total` — Counter，冷却事件总数
- `account_invalid_events_total` — Counter，失效事件总数
- `account_acquire_duration_seconds` — Histogram，账号获取耗时

**MockAPI 指标**：
- `mockapi_requests_total{endpoint, status_code}` — Counter，请求总数
- `mockapi_request_duration_seconds{endpoint}` — Histogram，请求耗时
- `mockapi_simulated_errors_total{error_type}` — Counter，模拟错误触发次数

#### 告警规则（建议）

以下条件 SHOULD 触发告警日志（MVP 阶段通过日志 CRITICAL 级别实现）：
- 连续 3 分钟 Worker 任务成功率 < 50%
- 所有账号同时处于 invalid/cooling 状态
- MQ 消费延迟 > 60 秒
- 单个任务执行时间 > 120 秒
- Worker 连续 5 个任务失败

## 架构约束

### 组件设计

1. **任务驱动管道**：系统 MUST 设计为闭环管道——Task Queue → Executor → Dedup → Storage → Task Queue（新任务回流）。具体管道形式可按场景适配（URL Frontier 模式或 MQ Task 模式均可）
2. **可插拔组件**：HTTP 客户端、执行器、存储后端、去重策略 MUST 通过接口抽象（Protocol / ABC），支持替换
3. **中间件模式**：请求/响应处理链 MUST 支持中间件插入（限流、重试、账号轮换等）

### 数据流约束

1. **分布式去重**：MUST 采用分布式去重（如 Redis Set）确保多 Worker 一致性 + 持久化存储兜底（DB UNIQUE INDEX）。数据规模超百万级时应引入 Bloom Filter 前置过滤
2. **任务不丢失**：MUST 通过持久化队列保障任务不丢失（节点故障时自动重新分配）
3. **反压控制**：MUST 支持可配置的并发限制（如 Worker max_concurrency）。数据规模超大时 SHOULD 建立基于队列深度的动态反压机制

### 并发安全约束

1. **账号池操作**：所有账号状态变更 MUST 使用数据库行级锁（SELECT ... FOR UPDATE）或 Redis 原子操作，防止并发分配同一账号
2. **去重操作**：Redis SADD 为原子操作，天然保证并发安全；DB 去重通过 UNIQUE INDEX + INSERT IGNORE 兜底
3. **任务状态变更**：Worker 更新任务状态时 MUST 使用乐观锁（WHERE status = 'expected_status'）或行级锁，防止重复更新
4. **冷却状态恢复**：MUST 使用 Redis TTL 或数据库定时扫描实现自动恢复，避免内存定时器在重启时丢失

## 编码标准

### Python 规范

- 遵循 PEP 8，使用 Ruff 做 Lint/Format
- 所有函数 MUST 包含类型标注
- Docstring 采用 Google 格式
- 使用 `from __future__ import annotations`
- 异步函数使用 `async def`，I/O 密集操作禁止同步阻塞

### 异常处理

- 禁止裸 `except:` 和吞异常
- MUST 捕获特定异常类型
- 高风险异常处理不确定时，生成阻断代码强制人工介入
- 系统最外层 MUST 捕获所有未识别异常，记录 ERROR 日志并告警

### 测试

- 使用 pytest 作为测试框架
- 核心组件覆盖率 MUST ≥ 80%
- 分布式逻辑 MUST 包含集成测试

### 提交规范

- 遵循 Conventional Commits 格式
- 每个 commit MUST 只包含一个逻辑变更

## 质量保证

### 代码审查

- 所有变更 MUST 通过代码审查后合并
- 审查 MUST 检查：类型标注、异常处理、性能影响、安全风险

### 持续集成

- MUST 运行：Lint（Ruff）、Type Check（mypy）、Unit Tests（pytest）
- 上述任一失败 MUST 阻止合并

### 性能验证

- 关键路径变更 MUST 附带基准测试结果
- 性能回归 MUST 阻止合并

## 治理

### 修订流程

1. 所有宪章修订 MUST 记录版本变更
2. 原则的添加/删除为 MAJOR 版本变更
3. 原则的实质性扩展为 MINOR 版本变更
4. 措辞/格式修正为 PATCH 版本变更

### 合规审查

- 每次 `/speckit.plan` 执行时 MUST 检查宪章合规性
- 宪章违规自动标记为关键问题

## MVP 范围适配

以下条款仅适用于 MVP 阶段（数据规模 < 1000 文件，单数据源），不影响宪章原则的长期约束力：

1. **去重策略**：MVP 使用 Redis Set + DB UNIQUE INDEX 双层去重，不要求 Bloom Filter（数据量 < 1000，假阳性收益为零）
2. **管道架构**：MVP 使用 MQ Task 驱动模式（Scheduler → MQ → Worker → MQ），等价于传统 URL Frontier 闭环
3. **Politeness**：MVP 目标为单一 MockAPI 服务，豁免 Host 分片要求
4. **反压**：MVP 通过 Worker `max_concurrency` 配置实现静态反压，不要求动态队列深度感知
5. **链路追踪**：MVP 通过 task_id + worker_id 字段关联日志实现追踪，不要求 OpenTelemetry 集成
6. **告警**：MVP 通过日志 CRITICAL 级别替代独立告警系统（如 Hubble），异常条件在日志中明确标记

**版本**: 2.1.0 | **批准日期**: 2026-05-15 | **最后修订**: 2026-05-15
