# 研究决策记录

## 1. RocketMQ Python 客户端选型

**决策**：使用 `rocketmq-python-client>=5.1.0`（RocketMQ 5.x gRPC 客户端）
**理由**：与 RocketMQ 5.x gRPC Proxy 原生集成，纯 Python 实现无需 C++ 编译，pip 安装即用
**替代方案**：
- `rocketmq-client-python`（旧版 C++ 绑定）：性能好但安装复杂，需要编译工具链
- 自封装 gRPC 客户端：灵活但工作量大
**风险**：RocketMQ Python 客户端的 SimpleConsumer `receive()`/`ack()` 是同步阻塞调用，需要用 `asyncio.to_thread()` 桥接到异步事件循环

## 2. asyncio + RocketMQ Consumer 集成

**决策**：使用 SimpleConsumer 的 `receive()` 主动拉取模式，通过 `asyncio.to_thread()` 桥接同步 SDK 调用，任务执行逻辑用纯 asyncio
**理由**：SimpleConsumer 支持显式 ACK/不 ACK（失败时由 MQ 在 invisible_duration 后自动重投递），且允许实现真正的 Topic 优先消费（先拉 scan_topic，无消息再拉 download_topic）。PushConsumer 的回调模式无法实现优先级控制
**替代方案**：PushConsumer 回调模式——简单但无法实现真正的 Topic 优先消费，且始终返回 SUCCESS 导致失败消息无法重投递

## 3. 多 Topic 优先级实现

**决策**：创建两个 Topic：`task-scan-high`（目录扫描）和 `task-download-low`（文件下载），Worker 同时订阅两个 Topic，优先消费 `task-scan-high`
**理由**：RocketMQ 5.x 原生不支持消息级优先级，多 Topic 是最简洁的实现方式
**替代方案**：
- 单 Topic + Tag 过滤：无法保证严格优先级
- 延迟队列：增加复杂度，不适合 MVP

## 4. Redis 去重 Key 设计

**决策**：使用 Redis Set，Key 为 `dedup:scan:{account_id}:{dir_path_hash}` 和 `dedup:download:{file_id}`
**理由**：Set 的 SADD 是原子操作，天然支持分布式并发去重；Key 中包含 account_id 是因为不同账号可能扫描不同权限范围
**替代方案**：
- Bloom Filter：内存效率高但有假阳性，MVP 数据量小不需要
- DB 唯一索引：可靠但性能差，每次去重都是 DB 查询

## 5. Scheduler Web 看板技术

**决策**：Scheduler 的 FastAPI 服务中内嵌静态 HTML + JS 页面（使用 `FastAPI.mount` 挂载 `static/`），前端用 vanilla JS + fetch API 轮询后端 REST API
**理由**：MVP 阶段不需要 React/Vue 等重框架，纯 HTML/JS 零构建成本，FastAPI 原生支持静态文件
**替代方案**：
- 独立前端服务：增加一个容器，MVP 过重
- Jinja2 模板：服务端渲染不支持实时刷新

## 6. 数据库 Schema 共享策略

**决策**：所有服务共用一个 MySQL 数据库和 Schema（通过 `shared/models/` 共享 SQLAlchemy 模型）
**理由**：MVP 阶段简化部署，Worker 需要直连 DB 写任务状态和文件元数据；Scheduler 需要读/写任务和规则
**替代方案**：
- 每服务独立 DB：增加 3 个 MySQL 实例，MVP 过重
- 通过 API 隔离：增加 HTTP 调用开销和延迟

## 7. 账号冷却机制实现

**决策**：双重保障——Redis TTL 作为主触发器 + AccountManager 后台定时扫描 DB 作为兜底
**理由**：Redis TTL 到期只是 Key 消失，不会主动回调更新 DB。需要 AccountManager 后台 asyncio Task 每 10 秒扫描 DB 中 `status='cooling' AND cooling_until < NOW()` 的账号恢复为 available
**替代方案**：
- 纯 Redis TTL + Keyspace Notification：Redis 需开启 notify-keyspace-events，配置复杂且不可靠（消息可能丢失）
- 纯 DB 扫描：可行但实时性差（最多延迟一个扫描周期）
**并发安全**：恢复操作使用 `UPDATE accounts SET status='available' WHERE id=:id AND status='cooling'` 乐观锁

## 8. Worker Prometheus 指标暴露

**决策**：Worker 进程内使用 `prometheus_client.start_http_server(port)` 启动独立 HTTP 端口
**理由**：prometheus_client 库内置此功能，零额外依赖，单独端口不影响 MQ Consumer 逻辑
**替代方案**：
- Pushgateway：增加一个基础设施组件，MVP 过重
- 内嵌 FastAPI：Worker 引入 Web 框架只为一个 /metrics 端点，过度设计
**端口分配**：Worker-1 使用 9090，Worker-2 使用 9091，通过 `METRICS_PORT` 环境变量配置

## 9. MockAPI 密码策略

**决策**：MockAPI 使用固定密码格式 `mock-password-{username}`，无需在 Account 数据模型中存储 password
**理由**：MVP 不涉及真实认证，Account 表只需管理 token 和状态。Worker 调用 MockAPI login 时用固定格式构造密码
**替代方案**：
- Account 表增加 password 字段：增加 CRUD 复杂度，且密码明文存储违反安全基线
- 环境变量存储密码：3 个账号就需要 3 个变量，不够灵活

## 10. 并发安全关键决策

**账号池锁策略**：`SELECT ... FOR UPDATE SKIP LOCKED`
**理由**：相比普通 `FOR UPDATE`，SKIP LOCKED 在多 Worker 并发获取账号时不会阻塞等待，直接跳过已锁定行选择下一个可用账号。MySQL 8.0 原生支持
**替代方案**：
- Redis 分布式锁：增加复杂度，且 DB 事务已能满足需求
- 应用层 CAS：多次重试开销大

**任务状态乐观锁**：`UPDATE ... WHERE status = 'expected_status'`
**理由**：比悲观锁（FOR UPDATE）开销低，冲突概率低（MQ 重新投递是低频事件）。通过 affected_rows 判断是否获得执行权

## 11. 账号绑定看门狗（Redisson Watchdog 模式）

**决策**：Worker 绑定账号后在 Redis 设置带 TTL 的 Key（`account:bound:{id}`），后台 asyncio Task 定期续期（1/3 TTL 间隔）。Worker 崩溃 → 续期停止 → Key 过期 → AccountManager 检测并释放
**理由**：与 Redisson 的 Watchdog 机制一致，经过大规模生产验证。相比心跳方案，无需额外 HTTP 端点；相比纯超时方案，通过 Redis 的秒级精度保证快速回收
**参数**：`bind_ttl=60s`，`renewal_interval=20s`
**替代方案**：
- 定期心跳 API：增加 HTTP 调用，Worker 需额外管理心跳线程
- DB updated_at 超时：依赖 DB 扫描周期（10s），回收延迟 > 10 分钟

## 12. 任务执行看门狗

**决策**：Worker 为每个 RUNNING 任务设置 Redis Key（`task:alive:{task_id}`，TTL=5min），执行过程中按分页/分片粒度调用 renew() 续期。Scheduler 恢复时只恢复 Redis Key 已过期的 RUNNING 任务
**理由**：防止长任务被误判为超时。目录扫描可能有多页分页，文件下载可能耗时较长（虽然 MVP 仅采集元数据）。每个分页/分片续期一次，粒度足够细
**替代方案**：
- 纯时间超时：无法区分"正常长任务"和"Worker 已死"
- Worker 主动上报进度：增加 HTTP 调用开销

## 13. 去重操作顺序

**决策**：DB INSERT 优先（ON DUPLICATE KEY IGNORE），成功后再 SADD Redis
**理由**：DB 持久化保证崩溃后任务不丢失。Redis SADD 作为性能优化层——后续 Worker 直接查 Redis 跳过重复任务，避免打 DB
**崩溃安全**：任何步骤崩溃后，DB 中都有 INIT 状态的任务记录，Scheduler 恢复机制可捕获并重发

## 14. 去重 Key TTL 管理

**决策**：按调度批次（`batch_id` = Unix 时间戳）分组，每个 Set 的 TTL = 2 × schedule_interval
**理由**：避免 Key 永久驻留 Redis 造成内存泄漏。batch_id 分组让每轮调度的去重互不干扰，旧数据自动过期
**Key 格式**：`dedup:{rule_id}:{batch_id}` → Redis Set，成员为 `{path_hash}`
**替代方案**：
- 全局 Key + 定期 DEL：可能误删正在使用的去重标记
- 每 Key 独立 TTL：使用 SET NX 代替 SADD，丢失 Set 的批量操作优势
