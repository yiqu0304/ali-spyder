# 数据模型

## 实体关系图

```
CrawlRule ──1:N──> Task
Account  ──1:N──> Task
Task     ──1:1──> FileRecord (仅文件下载任务)
```

## 实体定义

### Task（采集任务）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 任务 ID |
| task_type | VARCHAR(20) | NOT NULL | 任务类型：`scan` / `download` |
| target_path | VARCHAR(500) | NOT NULL | 目标路径（目录路径或文件路径） |
| file_id | VARCHAR(100) | NULLABLE | 文件 ID（仅 download 类型） |
| status | VARCHAR(20) | NOT NULL, DEFAULT 'init' | 状态：init/running/success/failed |
| priority | INT | NOT NULL, DEFAULT 0 | 优先级（0=低，1=高） |
| account_id | BIGINT | FK → Account.id, NULLABLE | 执行此任务的账号 |
| rule_id | BIGINT | FK → CrawlRule.id | 关联的采集规则 |
| worker_id | VARCHAR(50) | NULLABLE | 执行此任务的 Worker ID |
| retry_count | INT | NOT NULL, DEFAULT 0 | 已重试次数 |
| max_retries | INT | NOT NULL, DEFAULT 3 | 最大重试次数 |
| error_msg | TEXT | NULLABLE | 最后一次错误信息 |
| mq_msg_id | VARCHAR(100) | NULLABLE | MQ 消息 ID |
| parent_task_id | BIGINT | FK → Task.id, NULLABLE | 父任务 ID（子目录/文件任务的来源） |
| start_time | DATETIME | NULLABLE | 执行开始时间 |
| end_time | DATETIME | NULLABLE | 执行结束时间 |
| created_at | DATETIME | NOT NULL, DEFAULT NOW() | 创建时间 |
| updated_at | DATETIME | NOT NULL, ON UPDATE NOW() | 更新时间 |

**索引**：
- `idx_status` (status) — 断点续跑查询
- `idx_rule_status` (rule_id, status) — 规则维度任务查询
- `idx_account` (account_id) — 账号维度查询
- `UNIQUE idx_dedup` (task_type, target_path, rule_id) — DB 级去重兜底

**状态转换**：
```
INIT → RUNNING → SUCCESS
                → FAILED → RUNNING（重试）
                         → FAILED（达到 max_retries）
```

### Account（账号）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 账号 ID |
| username | VARCHAR(100) | NOT NULL, UNIQUE | 账号用户名 |
| token | VARCHAR(500) | NULLABLE | 当前有效 Token |
| status | VARCHAR(20) | NOT NULL, DEFAULT 'available' | 状态：available/in_use/cooling/invalid |
| bound_worker_id | VARCHAR(50) | NULLABLE | 绑定的 Worker ID |
| cooling_until | DATETIME | NULLABLE | 冷却截止时间 |
| last_used_at | DATETIME | NULLABLE | 最后使用时间 |
| failure_count | INT | NOT NULL, DEFAULT 0 | 连续失败次数 |
| created_at | DATETIME | NOT NULL, DEFAULT NOW() | 创建时间 |
| updated_at | DATETIME | NOT NULL, ON UPDATE NOW() | 更新时间 |

**状态转换**：
```
AVAILABLE → IN_USE（被 Worker 绑定）
IN_USE → AVAILABLE（Worker 释放）
IN_USE → COOLING（收到 429 限流）
IN_USE → INVALID（收到 401 且无法恢复）
COOLING → AVAILABLE（冷却到期）
INVALID → AVAILABLE（人工介入恢复）
```

### FileRecord（文件记录）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 记录 ID |
| file_id | VARCHAR(100) | NOT NULL | 网盘文件 ID |
| file_name | VARCHAR(255) | NOT NULL | 文件名 |
| file_path | VARCHAR(500) | NOT NULL | 完整路径 |
| file_size | BIGINT | NOT NULL, DEFAULT 0 | 文件大小（字节） |
| mime_type | VARCHAR(100) | NULLABLE | MIME 类型 |
| download_status | VARCHAR(20) | NOT NULL, DEFAULT 'pending' | 下载状态：pending/downloaded/failed |
| account_id | BIGINT | FK → Account.id | 使用的账号 |
| task_id | BIGINT | FK → Task.id | 关联的下载任务 |
| crawled_at | DATETIME | NOT NULL, DEFAULT NOW() | 抓取时间 |
| created_at | DATETIME | NOT NULL, DEFAULT NOW() | 创建时间 |

**下载状态枚举**：
```
pending → downloaded（元数据采集成功）
pending → failed（采集失败）
```

**索引**：
- `UNIQUE idx_file_dedup` (file_id, file_path) — 文件级去重

### CrawlRule（采集规则）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| id | BIGINT | PK, AUTO_INCREMENT | 规则 ID |
| name | VARCHAR(100) | NOT NULL | 规则名称 |
| account_id | BIGINT | FK → Account.id | 关联的账号 |
| root_path | VARCHAR(500) | NOT NULL, DEFAULT '/' | 采集根目录 |
| max_depth | INT | NOT NULL, DEFAULT 10 | 最大目录递归深度 |
| schedule_interval | INT | NOT NULL, DEFAULT 300 | 调度间隔（秒） |
| is_active | BOOLEAN | NOT NULL, DEFAULT TRUE | 是否启用 |
| last_run_at | DATETIME | NULLABLE | 上次执行时间 |
| created_at | DATETIME | NOT NULL, DEFAULT NOW() | 创建时间 |
| updated_at | DATETIME | NOT NULL, ON UPDATE NOW() | 更新时间 |

**索引**：
- `idx_account_active` (account_id, is_active) — 按账号查活跃规则
