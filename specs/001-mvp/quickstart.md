# 快速验证指南

## 前置条件

- Docker Desktop 已安装
- Docker Compose V2 已就绪
- 至少 8GB 可用内存（RocketMQ 需要较多内存）

## 启动步骤

```bash
# 1. 克隆项目
git clone <repo> && cd ali-spyder

# 2. 复制环境变量
cp .env.example .env

# 3. 一键启动
docker-compose up -d

# 4. 等待所有服务就绪（约 1-2 分钟）
docker-compose ps  # 确认所有服务 healthy

# 5. 初始化数据（账号 + 采集规则）
python scripts/init_accounts.py
python scripts/init_rules.py
```

## 预期采集结果示例

系统运行 5 分钟后，MySQL 中的 `file_records` 表应包含类似以下数据：

```
+----+---------+------------------+-------------------------------+-----------+------------------+-----------------+------------+---------------------+
| id | file_id | file_name        | file_path                     | file_size | mime_type        | download_status | account_id | crawled_at          |
+----+---------+------------------+-------------------------------+-----------+------------------+-----------------+------------+---------------------+
|  1 | f001    | readme.txt       | /docs/readme.txt              |      1024 | text/plain       | downloaded      |          1 | 2026-05-15 10:30:01 |
|  2 | f002    | data.csv         | /docs/data.csv                |      5120 | text/csv         | downloaded      |          1 | 2026-05-15 10:30:03 |
|  3 | f003    | notes.md         | /docs/notes.md                |       512 | text/markdown    | downloaded      |          1 | 2026-05-15 10:30:05 |
|  4 | f004    | photo.jpg        | /media/photo.jpg              |   2048576 | image/jpeg       | downloaded      |          2 | 2026-05-15 10:30:08 |
|  5 | f005    | video.mp4        | /media/video.mp4              | 104857600 | video/mp4        | downloaded      |          3 | 2026-05-15 10:30:10 |
|  6 | f006    | music.mp3        | /media/music.mp3              |   4194304 | audio/mpeg       | downloaded      |          2 | 2026-05-15 10:30:12 |
+----+---------+------------------+-------------------------------+-----------+------------------+-----------------+------------+---------------------+
```

`tasks` 表的任务统计：
```
+--------+-------+
| status | count |
+--------+-------+
| success|    15 |
| failed |     1 |
| init   |     0 |
+--------+-------+
```

## 验证场景

### 场景 1：核心采集流水线（对应 US1）

```bash
# 手动触发一次采集
curl -X POST http://localhost:8002/api/v1/tasks/trigger

# 等待 30 秒，查看任务统计
curl http://localhost:8002/api/v1/tasks/stats

# 预期结果：
# - scan 任务: 5（根目录 + docs + media + docs/archive + media/thumbnails）
# - download 任务: 11（mock 文件系统中的 11 个文件）
# - success_rate: > 0.9

# 查看文件记录
docker-compose exec mysql mysql -u root -proot -e \
  "SELECT file_id, file_name, file_path, file_size, download_status, crawled_at FROM file_records LIMIT 20;" ali_spyder
```

### 场景 2：多账号切换（对应 US2）

```bash
# 配置 MockAPI 在第 5 次请求后让 account-A 的 Token 过期
curl -X POST http://localhost:8000/api/v1/admin/config \
  -H "Content-Type: application/json" \
  -d '{"fail_after_n_requests": 5}'

# 手动触发采集
curl -X POST http://localhost:8002/api/v1/tasks/trigger

# 查看账号状态
curl http://localhost:8001/api/v1/accounts/stats

# 预期：至少 1 个账号变为 invalid，采集继续完成
```

### 场景 3：多 Worker 并发（对应 US3）

```bash
# 确认 2 个 Worker 都在运行
docker-compose ps | grep worker

# 查看文件记录是否有重复
docker-compose exec mysql mysql -u root -proot -e \
  "SELECT file_id, file_path, COUNT(*) as cnt FROM file_records GROUP BY file_id, file_path HAVING cnt > 1;" ali_spyder

# 预期：查询结果为空（无重复）
```

### 场景 4：断点续跑（对应 US5 场景 2）

```bash
# 触发采集后立即停止
curl -X POST http://localhost:8002/api/v1/tasks/trigger
sleep 5
docker-compose down

# 重新启动
docker-compose up -d
# 等待恢复，查看未完成的任务是否继续执行
curl http://localhost:8002/api/v1/tasks/stats
```

### 场景 5：Web 看板（对应 US5 场景 4）

```bash
# 打开浏览器访问
open http://localhost:8002/dashboard
```

### 场景 6：Prometheus 指标（对应 US5 场景 5）

```bash
# 各服务指标
curl http://localhost:8000/metrics  # MockAPI
curl http://localhost:8001/metrics  # AccountManager
curl http://localhost:8002/metrics  # Scheduler
curl http://localhost:9090/metrics  # Worker-1
curl http://localhost:9091/metrics  # Worker-2

# 关键指标验证
# 预期：mq_consumer_messages_total > 0
# 预期：task_execution_total{status="success"} > 0
# 预期：account_pool_total{status="available"} + ... = 3
```
