"""通过 Scheduler API 预置采集规则。"""

from __future__ import annotations

import os

import httpx

SCHEDULER_URL = os.environ.get("SCHEDULER_URL", "http://localhost:8002")

RULES = [
    {
        "name": "全量扫描",
        "account_id": 1,
        "root_path": "/",
        "max_depth": 10,
        "schedule_interval": 300,
    },
]


def main() -> None:
    with httpx.Client(timeout=10) as client:
        for rule in RULES:
            resp = client.post(f"{SCHEDULER_URL}/api/v1/rules", json=rule)
            if resp.status_code == 201:
                data = resp.json()["data"]
                print(f"✓ 规则创建成功: {data['name']} (id={data['id']})")
            else:
                print(f"✗ 规则创建失败: {rule['name']} - {resp.text}")


if __name__ == "__main__":
    main()
