"""通过 AccountManager API 预置 3 个模拟账号。"""

from __future__ import annotations

import os

import httpx

ACCOUNT_MANAGER_URL = os.environ.get("ACCOUNT_MANAGER_URL", "http://localhost:8001")

ACCOUNTS = [
    {"username": "user1"},
    {"username": "user2"},
    {"username": "user3"},
]


def main() -> None:
    with httpx.Client(timeout=10) as client:
        for account in ACCOUNTS:
            resp = client.post(f"{ACCOUNT_MANAGER_URL}/api/v1/accounts", json=account)
            if resp.status_code == 201:
                data = resp.json()["data"]
                print(f"✓ 账号创建成功: {data['username']} (id={data['id']})")
            else:
                print(f"✗ 账号创建失败: {account['username']} - {resp.text}")


if __name__ == "__main__":
    main()
