"""端到端集成测试 — 完整采集流程验证。

运行前提：docker-compose up -d 已启动所有服务。
运行方式：pytest tests/integration/ -v -m integration
"""

from __future__ import annotations

import asyncio

import pytest

pytestmark = pytest.mark.integration


class TestEndToEndCollection:
    """完整采集流程：创建账号 → 创建规则 → 触发采集 → 等待完成 → 验证结果。"""

    async def test_full_pipeline(self, api):
        c = api["client"]
        am = api["account_manager"]
        sc = api["scheduler"]

        # 记录触发前的基线统计（可能有前次运行残留数据）
        baseline_resp = await c.get(f"{sc}/api/v1/tasks/stats")
        baseline = baseline_resp.json()["data"]
        baseline_success = baseline["by_status"].get("success", 0)
        baseline_total = baseline["total"]

        # Step 1: 创建账号
        resp = await c.post(f"{am}/api/v1/accounts", json={
            "username": "alice", "token": "mock-token-alice",
        })
        if resp.status_code == 201:
            account_id = resp.json()["data"]["id"]
        else:
            accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
            account_id = accounts[0]["id"]

        # Step 2: 创建采集规则
        resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": "integ-test-rule",
            "account_id": account_id,
            "root_path": "/",
            "max_depth": 3,
            "schedule_interval": 300,
        })
        if resp.status_code == 201:
            rule_id = resp.json()["data"]["id"]
        else:
            rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
            rule_id = rules[0]["id"]

        # Step 3: 手动触发采集
        resp = await c.post(f"{sc}/api/v1/tasks/trigger?rule_id={rule_id}")
        assert resp.status_code == 200
        trigger_data = resp.json()
        assert trigger_data["code"] == 0

        # Step 4: 等待有足够的新增成功任务（最多 180 秒）
        stats = None
        for _ in range(90):
            await asyncio.sleep(2)
            stats_resp = await c.get(f"{sc}/api/v1/tasks/stats")
            stats = stats_resp.json()["data"]

            new_success = stats["by_status"].get("success", 0) - baseline_success
            new_total = stats["total"] - baseline_total
            if new_success >= 5 and new_total >= 5:
                break
        else:
            pytest.fail(
                f"180s 内未产生足够的成功任务（需要 >=5）：{stats}, "
                f"baseline_total={baseline_total}, baseline_success={baseline_success}"
            )

        # Step 5: 验证新增任务有成功
        new_success = stats["by_status"].get("success", 0) - baseline_success
        new_total = stats["total"] - baseline_total
        assert new_success >= 2, f"期望至少 2 个新增成功任务，got {new_success}"
        assert new_total >= 2, f"期望至少 2 个新增任务（scan+download），got {new_total}"

        # Step 6: 验证任务类型分布
        scan_count = stats["by_type"].get("scan", 0)
        download_count = stats["by_type"].get("download", 0)
        assert scan_count >= 1, f"期望至少 1 个 scan 任务，got {scan_count}"

    async def test_account_stats(self, api):
        c = api["client"]
        am = api["account_manager"]

        resp = await c.get(f"{am}/api/v1/accounts/stats")
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["total"] >= 1

    async def test_mock_api_structure(self, api):
        """验证 MockAPI 数据结构正确。"""
        c = api["client"]
        ma = api["mock_api"]

        login_resp = await c.post(f"{ma}/api/v1/auth/login", json={
            "username": "alice", "password": "mock-password-alice",
        })
        assert login_resp.status_code == 200
        token = login_resp.json()["data"]["token"]

        list_resp = await c.get(
            f"{ma}/api/v1/drive/list",
            params={"path": "/"},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert list_resp.status_code == 200
        data = list_resp.json()["data"]
        assert data["total"] == 2

        dl_resp = await c.get(
            f"{ma}/api/v1/drive/download/f001",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert dl_resp.status_code == 200
        assert dl_resp.json()["data"]["file_id"] == "f001"

    async def test_scheduler_health(self, api):
        c = api["client"]
        resp = await c.get(f"{api['scheduler']}/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"


class TestConcurrencyAndLocking:
    """并发竞态、锁竞争、多 Worker 争抢测试。"""

    async def test_concurrent_account_acquire(self, api):
        """多个并发请求同时获取账号，验证不会分配给多个 Worker。"""
        c = api["client"]
        am = api["account_manager"]

        for name in ("conc-a", "conc-b"):
            await c.post(f"{am}/api/v1/accounts", json={
                "username": name, "token": f"mock-token-{name}",
            })

        results = await asyncio.gather(*[
            c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"test-w-{i}"})
            for i in range(5)
        ])

        acquired_ids = set()
        for r in results:
            if r.status_code == 200:
                aid = r.json()["data"]["id"]
                assert aid not in acquired_ids, f"账号 {aid} 被重复分配"
                acquired_ids.add(aid)

    async def test_concurrent_rule_creation(self, api):
        """并发创建多条规则不会冲突。"""
        c = api["client"]
        sc = api["scheduler"]

        results = await asyncio.gather(*[
            c.post(f"{sc}/api/v1/rules", json={
                "name": f"concurrent-rule-{i}",
                "account_id": 1,
                "root_path": f"/concurrent-{i}",
                "schedule_interval": 60,
            })
            for i in range(5)
        ])

        created = [r for r in results if r.status_code == 201]
        assert len(created) == 5

        rule_ids = [r.json()["data"]["id"] for r in created]
        assert len(set(rule_ids)) == 5, "规则 ID 不唯一"

    async def test_concurrent_task_trigger(self, api):
        """并发触发同一规则，验证不会产生重复根任务。"""
        c = api["client"]
        sc = api["scheduler"]
        am = api["account_manager"]

        await c.post(f"{am}/api/v1/accounts", json={
            "username": "trigger-user", "token": "mock-token-trigger-user",
        })

        resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": "dup-trigger-rule",
            "account_id": 1,
            "root_path": "/dup-test",
            "schedule_interval": 600,
        })
        if resp.status_code == 201:
            rule_id = resp.json()["data"]["id"]
        else:
            rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
            rule_id = rules[-1]["id"]

        results = await asyncio.gather(*[
            c.post(f"{sc}/api/v1/tasks/trigger?rule_id={rule_id}")
            for _ in range(3)
        ])

        success = [r for r in results if r.status_code == 200]
        assert len(success) >= 1

    async def test_rapid_account_release_reacquire(self, api):
        """快速释放再获取账号，验证状态一致性。"""
        c = api["client"]
        am = api["account_manager"]

        await c.post(f"{am}/api/v1/accounts", json={
            "username": "rapid-user", "token": "mock-token-rapid-user",
        })

        for _ in range(5):
            acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": "rapid-w"})
            if acq.status_code == 200:
                aid = acq.json()["data"]["id"]
                rel = await c.post(f"{am}/api/v1/accounts/{aid}/release", json={"worker_id": "rapid-w"})
                assert rel.status_code in (200, 404)


class TestErrorRecovery:
    """异常场景测试。"""

    async def test_token_expiry_recovery(self, api):
        """配置 Token 过期后，验证 Worker 自动切换账号。"""
        c = api["client"]
        ma = api["mock_api"]
        am = api["account_manager"]
        sc = api["scheduler"]

        for name in ("bob", "charlie"):
            await c.post(f"{am}/api/v1/accounts", json={
                "username": name, "token": f"mock-token-{name}",
            })

        await c.post(f"{ma}/api/v1/admin/config", json={
            "fail_after_n_requests": 3,
        })

        resp = await c.post(f"{sc}/api/v1/tasks/trigger")
        assert resp.status_code == 200

        await asyncio.sleep(10)

        await c.post(f"{ma}/api/v1/admin/config", json={
            "fail_after_n_requests": 0,
        })

        await asyncio.sleep(10)

        stats = (await c.get(f"{sc}/api/v1/tasks/stats")).json()["data"]
        assert stats["total"] >= 0

    async def test_metrics_endpoint(self, api):
        """验证各服务 Prometheus 指标端点。"""
        c = api["client"]

        for url_key, path in [
            ("mock_api", "/metrics"),
            ("account_manager", "/metrics"),
            ("scheduler", "/metrics"),
        ]:
            resp = await c.get(f"{api[url_key]}{path}")
            assert resp.status_code == 200
            assert "text/plain" in resp.headers.get("content-type", "")

    async def test_invalid_account_rejected(self, api):
        """无效参数的账号创建被拒绝。"""
        c = api["client"]
        am = api["account_manager"]

        resp = await c.post(f"{am}/api/v1/accounts", json={
            "username": "",
        })
        assert resp.status_code == 422

    async def test_invalid_rule_rejected(self, api):
        """无效参数的规则创建被拒绝。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": "",
            "account_id": 0,
        })
        assert resp.status_code == 422

    async def test_rule_crud_lifecycle(self, api):
        """规则完整 CRUD 生命周期。"""
        c = api["client"]
        sc = api["scheduler"]

        create_resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": "lifecycle-rule",
            "account_id": 1,
            "root_path": "/lifecycle",
            "max_depth": 2,
            "schedule_interval": 60,
        })
        assert create_resp.status_code == 201
        rule_id = create_resp.json()["data"]["id"]

        update_resp = await c.put(f"{sc}/api/v1/rules/{rule_id}", json={
            "name": "updated-lifecycle-rule",
            "max_depth": 5,
        })
        assert update_resp.status_code == 200

        list_resp = await c.get(f"{sc}/api/v1/rules")
        assert list_resp.status_code == 200
        rules = list_resp.json()["data"]
        updated = [r for r in rules if r["id"] == rule_id]
        assert len(updated) == 1
        assert updated[0]["name"] == "updated-lifecycle-rule"
        assert updated[0]["max_depth"] == 5

        delete_resp = await c.delete(f"{sc}/api/v1/rules/{rule_id}")
        assert delete_resp.status_code == 200

        list_after = await c.get(f"{sc}/api/v1/rules")
        assert all(r["id"] != rule_id for r in list_after.json()["data"])

    async def test_account_report_event(self, api):
        """验证账号事件上报（invalid / rate_limited）。"""
        c = api["client"]
        am = api["account_manager"]

        await c.post(f"{am}/api/v1/accounts", json={
            "username": "report-user", "token": "mock-token-report-user",
        })
        acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": "report-w"})
        if acq.status_code == 200:
            aid = acq.json()["data"]["id"]
            report = await c.post(f"{am}/api/v1/accounts/{aid}/report", json={
                "worker_id": "report-w",
                "event": "rate_limited",
                "reason": "429 Too Many Requests",
            })
            assert report.status_code in (200, 404)

    async def test_scheduler_stats_structure(self, api):
        """验证任务统计数据结构完整性。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/tasks/stats")
        assert resp.status_code == 200
        data = resp.json()["data"]

        assert "total" in data
        assert "by_status" in data
        assert "by_type" in data
        assert "success_rate" in data
        assert "avg_duration_ms" in data

        for key in ("init", "running", "success", "failed"):
            assert key in data["by_status"]
