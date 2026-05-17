#!/usr/bin/env bash
# 集成测试运行脚本 — 启动 Docker Compose → 等待就绪 → 运行测试 → 清理
set -euo pipefail

cd "$(dirname "$0")/.."

echo "=== [1/4] 启动 Docker Compose ==="
docker-compose up -d --build

echo "=== [2/4] 等待服务就绪（最多 120s） ==="
for svc in "http://localhost:8000/health" "http://localhost:8001/health" "http://localhost:8002/health"; do
  for i in $(seq 1 60); do
    if curl -sf "$svc" > /dev/null 2>&1; then
      echo "  ✓ $svc ready"
      break
    fi
    [ "$i" -eq 60 ] && { echo "  ✗ $svc timeout"; exit 1; }
    sleep 2
  done
done

echo "=== [3/4] 运行集成测试 ==="
source .venv/bin/activate 2>/dev/null || true
python -m pytest tests/integration/ -v -m integration --tb=long
EXIT_CODE=$?

echo "=== [4/4] 清理（可选） ==="
echo "  运行 'docker-compose down -v' 以清理容器和数据"

exit $EXIT_CODE
