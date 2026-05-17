"""Worker Prometheus 指标。"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

SERVICE = "worker"

# MQ Consumer 指标
MQ_CONSUMER_DURATION = Histogram(
    "mq_consumer_process_duration_seconds",
    "MQ consumer process duration in seconds",
    ["service", "topic", "task_type", "status"],
)

MQ_CONSUMER_MESSAGES_TOTAL = Counter(
    "mq_consumer_messages_total",
    "Total MQ messages consumed",
    ["service", "topic", "task_type", "status"],
)

# 任务执行指标
TASK_EXECUTION_TOTAL = Counter(
    "task_execution_total",
    "Total task executions",
    ["service", "task_type", "status"],
)

TASK_RUNNING_GAUGE = Gauge(
    "task_running_count",
    "Current running task count",
    ["service"],
)

# 任务耗时 — Histogram
TASK_DURATION = Histogram(
    "task_execution_duration_seconds",
    "Task execution duration in seconds",
    ["service", "task_type"],
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60),
)

# 重试指标
RETRY_TOTAL = Counter(
    "task_retry_total",
    "Total task retries",
    ["service", "task_type", "retry_reason"],
)

# 去重命中
DEDUP_HITS_TOTAL = Counter(
    "task_dedup_hits_total",
    "Total dedup hits",
    ["service", "task_type"],
)

# 账号切换
ACCOUNT_SWITCH_TOTAL = Counter(
    "account_switch_total",
    "Total account switches",
    ["service", "reason"],
)

# MQ 消费延迟
MQ_LAG_SECONDS = Gauge(
    "mq_consumer_lag_seconds",
    "MQ consume lag in seconds",
    ["service"],
)


# --- 以下为兼容旧引用的别名（逐步迁移后可移除） ---
worker_tasks_consumed_total = MQ_CONSUMER_MESSAGES_TOTAL
worker_tasks_success_total = TASK_EXECUTION_TOTAL
worker_tasks_failed_total = TASK_EXECUTION_TOTAL
worker_task_duration_seconds = TASK_DURATION
worker_retries_total = RETRY_TOTAL
worker_dedup_hits_total = DEDUP_HITS_TOTAL
worker_account_switches_total = ACCOUNT_SWITCH_TOTAL
worker_active_tasks_gauge = TASK_RUNNING_GAUGE
worker_mq_lag_seconds = MQ_LAG_SECONDS
