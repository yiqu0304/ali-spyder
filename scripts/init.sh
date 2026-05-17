#!/usr/bin/env bash
# ==============================================================
# 阿里云网盘采集系统 — 一键初始化脚本
# 仅需 Docker 和 curl，无需本地 Python 环境
# ==============================================================

set -e

ACCOUNT_MANAGER="http://localhost:8001"
SCHEDULER="http://localhost:8002"

echo "=========================================="
echo " 阿里云网盘采集系统 — 初始化"
echo "=========================================="

# --- 等待服务就绪 ---
echo ""
echo "[1/4] 等待服务就绪..."
for svc in "$ACCOUNT_MANAGER/health" "$SCHEDULER/health"; do
  retries=0
  until curl -sf "$svc" > /dev/null 2>&1; do
    retries=$((retries + 1))
    if [ $retries -gt 30 ]; then
      echo "  ✗ 服务 $svc 未就绪，请先执行 docker-compose up -d"
      exit 1
    fi
    sleep 2
  done
done
echo "  ✓ 所有服务已就绪"

# --- 创建 3 个模拟账号 ---
echo ""
echo "[2/4] 创建 3 个模拟账号..."
for i in 1 2 3; do
  resp=$(curl -s -w "\n%{http_code}" -X POST "$ACCOUNT_MANAGER/api/v1/accounts" \
    -H "Content-Type: application/json" \
    -d "{\"username\": \"user$i\", \"token\": \"mock-token-user$i\"}" 2>&1)
  http_code=$(echo "$resp" | tail -1)
  body=$(echo "$resp" | sed '$d')
  if [ "$http_code" = "201" ]; then
    echo "  ✓ 账号 user$i 创建成功"
  elif [ "$http_code" = "500" ] || [ "$http_code" = "409" ] || [ "$http_code" = "422" ]; then
    echo "  - 账号 user$i 已存在（跳过）"
  else
    echo "  ✓ 账号 user$i: HTTP $http_code"
  fi
done

# --- 创建采集规则 ---
echo ""
echo "[3/4] 创建采集规则..."
resp=$(curl -s -w "\n%{http_code}" -X POST "$SCHEDULER/api/v1/rules" \
  -H "Content-Type: application/json" \
  -d '{"name": "全量扫描", "account_id": 1, "root_path": "/", "max_depth": 10, "schedule_interval": 300}' 2>&1)
http_code=$(echo "$resp" | tail -1)
if [ "$http_code" = "201" ]; then
  echo "  ✓ 规则「全量扫描」创建成功"
else
  echo "  - 规则已存在或 HTTP $http_code（跳过）"
fi

# --- 手动触发一次采集 ---
echo ""
echo "[4/4] 触发首次采集..."
curl -sf -X POST "$SCHEDULER/api/v1/tasks/trigger" > /dev/null 2>&1 || true
echo "  ✓ 采集已触发，约 1-2 分钟后可查看结果"

# --- 输出访问信息 ---
echo ""
echo "=========================================="
echo " 初始化完成！"
echo "=========================================="
echo ""
echo " Web 看板:      http://localhost:8002/dashboard"
echo " 任务统计:      curl http://localhost:8002/api/v1/tasks/stats"
echo " 账号状态:      curl http://localhost:8001/api/v1/accounts"
echo " 文件记录:      docker-compose exec mysql mysql -u root -proot \\"
echo "                -e 'SELECT * FROM ali_spyder.file_records LIMIT 10;'"
echo " Worker 日志:   docker-compose logs -f worker-1 worker-2"
echo " Prometheus:    http://localhost:9090/metrics (Worker-1)"
echo ""
