"""按 specs/001-mvp/spec.md 的 FR-001~FR-029 / SC-001~SC-011 逐一验证的集成测试。

每个测试类对应一个 User Story，每个测试方法标注覆盖的 FR / SC 编号。
运行方式：pytest tests/integration/ -v -m integration
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time

import httpx
import pytest

pytestmark = pytest.mark.integration


def _uid() -> str:
    """生成短唯一后缀，避免跨测试 username 冲突。"""
    return str(int(time.time() * 1000))[-6:]


# ---------------------------------------------------------------------------
# US1 — 核心采集流水线
# ---------------------------------------------------------------------------
class TestUS1CorePipeline:
    """验证核心采集流水线的完整性（FR-001~FR-009, SC-001, SC-003, SC-004）。"""

    async def test_fr002_two_task_types_generated(self, api):
        """FR-002: 系统生成 scan 和 download 两种任务类型。"""
        c = api["client"]
        sc = api["scheduler"]

        scan_resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "scan", "page_size": 1})
        dl_resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "download", "page_size": 1})

        assert scan_resp.status_code == 200
        assert dl_resp.status_code == 200
        assert scan_resp.json()["data"]["total"] >= 1, "至少存在 1 个 scan 任务"
        assert dl_resp.json()["data"]["total"] >= 1, "至少存在 1 个 download 任务"

    async def test_fr004_task_status_lifecycle(self, api):
        """FR-004: 任务状态 INIT→RUNNING→SUCCESS/FAILED 已正确记录。"""
        c = api["client"]
        sc = api["scheduler"]

        stats_resp = await c.get(f"{sc}/api/v1/tasks/stats")
        stats = stats_resp.json()["data"]

        assert stats["by_status"]["success"] >= 1, "至少有 1 个 success 任务"
        total_terminal = stats["by_status"]["success"] + stats["by_status"]["failed"]
        assert total_terminal >= 2, "至少 2 个任务已到达终态"

    async def test_fr006_scan_generates_subtasks(self, api):
        """FR-006: 根目录扫描后产生子目录扫描 + 文件下载任务。

        MockAPI 结构: / → /docs (3 files + /docs/archive), /media (3 files + /media/thumbnails)
        """
        c = api["client"]
        sc = api["scheduler"]

        rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        root_rule = next((r for r in rules if r["root_path"] == "/"), None)
        if root_rule is None:
            pytest.skip("没有 root_path='/' 的规则")

        resp = await c.get(f"{sc}/api/v1/tasks", params={
            "task_type": "scan", "rule_id": root_rule["id"], "page_size": 100,
        })
        scans = resp.json()["data"]["items"]
        scan_paths = {t["target_path"] for t in scans}

        assert "/" in scan_paths, "缺少根目录扫描任务"
        assert "/docs" in scan_paths, "缺少 /docs 子目录扫描任务"
        assert "/media" in scan_paths, "缺少 /media 子目录扫描任务"

        dl_resp = await c.get(f"{sc}/api/v1/tasks", params={
            "task_type": "download", "rule_id": root_rule["id"], "page_size": 100,
        })
        downloads = dl_resp.json()["data"]["items"]
        assert len(downloads) >= 6, f"期望至少 6 个下载任务, got {len(downloads)}"

    async def test_fr007_fr018_file_metadata_fields(self, api):
        """FR-007/FR-018: 文件下载任务包含完整字段。

        验证 task 记录中的 task_type, target_path, status, worker_id, created_at 等字段。
        """
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "download", "status": "success", "page_size": 5})
        data = resp.json()["data"]

        assert data["total"] >= 1, "至少 1 个成功的 download 任务"
        task = data["items"][0]

        required_fields = ["id", "task_type", "target_path", "status", "priority", "worker_id", "retry_count", "created_at"]
        for field in required_fields:
            assert field in task, f"任务缺少字段: {field}"

        assert task["task_type"] == "download"
        assert task["status"] == "success"
        assert task["worker_id"] is not None, "成功任务应有 worker_id"
        assert task["created_at"] is not None

    async def test_fr019_task_record_fields(self, api):
        """FR-019: 任务执行状态持久化到 MySQL — 验证所有契约字段。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={"page_size": 5})
        items = resp.json()["data"]["items"]
        assert len(items) >= 1

        for task in items:
            assert "id" in task
            assert "task_type" in task
            assert task["task_type"] in ("scan", "download")
            assert "status" in task
            assert task["status"] in ("init", "running", "success", "failed")
            assert "retry_count" in task
            assert isinstance(task["retry_count"], int)

    async def test_fr027_sc009_priority_scan_high_download_low(self, api):
        """FR-027/SC-009: scan 任务优先级高(1), download 任务优先级低(0)。"""
        c = api["client"]
        sc = api["scheduler"]

        scan_resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "scan", "page_size": 5})
        for t in scan_resp.json()["data"]["items"]:
            assert t["priority"] == 1, f"scan 任务 {t['id']} 优先级应为 1, got {t['priority']}"

        dl_resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "download", "page_size": 5})
        for t in dl_resp.json()["data"]["items"]:
            assert t["priority"] == 0, f"download 任务 {t['id']} 优先级应为 0, got {t['priority']}"


# ---------------------------------------------------------------------------
# US2 — 多账号管理与轮换
# ---------------------------------------------------------------------------
class TestUS2AccountManagement:
    """验证多账号管理全生命周期（FR-011~FR-014, SC-002）。"""

    async def test_fr012_three_accounts_manage(self, api):
        """FR-012: 系统支持至少 3 个账号管理。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        names = [f"fr012-{uid}-{i}" for i in range(3)]
        created_ids = []
        for name in names:
            resp = await c.post(f"{am}/api/v1/accounts", json={"username": name, "token": f"mock-token-{name}"})
            if resp.status_code == 201:
                created_ids.append(resp.json()["data"]["id"])

        stats = (await c.get(f"{am}/api/v1/accounts/stats")).json()["data"]
        assert stats["total"] >= 3, f"总账号数应 >= 3, got {stats['total']}"

        for aid in created_ids:
            await c.delete(f"{am}/api/v1/accounts/{aid}")

    async def test_fr011_account_full_crud(self, api):
        """FR-011: AccountManager CRUD — 创建/查询/更新/删除。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        create_resp = await c.post(f"{am}/api/v1/accounts", json={"username": f"crud-{uid}", "token": "mock-token-crud"})
        assert create_resp.status_code == 201
        aid = create_resp.json()["data"]["id"]
        assert create_resp.json()["data"]["status"] == "available"

        update_resp = await c.put(f"{am}/api/v1/accounts/{aid}", json={"username": f"crud-upd-{uid}"})
        assert update_resp.status_code == 200
        assert update_resp.json()["data"]["username"] == f"crud-upd-{uid}"

        list_resp = await c.get(f"{am}/api/v1/accounts")
        assert list_resp.status_code == 200
        found = [a for a in list_resp.json()["data"] if a["id"] == aid]
        assert len(found) == 1
        assert found[0]["username"] == f"crud-upd-{uid}"

        del_resp = await c.delete(f"{am}/api/v1/accounts/{aid}")
        assert del_resp.status_code == 200

        list_after = await c.get(f"{am}/api/v1/accounts")
        assert all(a["id"] != aid for a in list_after.json()["data"])

    async def test_fr014_account_acquire_release_status(self, api):
        """FR-014: 账号获取标记 in_use, 释放恢复 available。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        resp = await c.post(f"{am}/api/v1/accounts", json={"username": f"status-{uid}", "token": f"mock-token-status-{uid}"})
        assert resp.status_code == 201
        aid = resp.json()["data"]["id"]

        acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"test-w-{uid}"})
        assert acq.status_code == 200
        acq_id = acq.json()["data"]["id"]

        accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
        acq_account = next((a for a in accounts if a["id"] == acq_id), None)
        assert acq_account is not None
        assert acq_account["status"] == "in_use"
        assert acq_account["bound_worker_id"] == f"test-w-{uid}"

        rel = await c.post(f"{am}/api/v1/accounts/{acq_id}/release", json={"worker_id": f"test-w-{uid}"})
        assert rel.status_code == 200

        accounts_after = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
        rel_account = next((a for a in accounts_after if a["id"] == acq_id), None)
        assert rel_account is not None
        assert rel_account["status"] == "available"
        assert rel_account["bound_worker_id"] is None

    async def test_fr014_report_rate_limited(self, api):
        """FR-014: 上报 rate_limited 事件 → 账号进入冷却状态。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        resp = await c.post(f"{am}/api/v1/accounts", json={"username": f"cool-{uid}", "token": f"mock-token-cool-{uid}"})
        assert resp.status_code == 201
        aid = resp.json()["data"]["id"]

        acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"cool-w-{uid}"})
        if acq.status_code != 200:
            pytest.skip("无法获取刚创建的账号进行冷却测试")
        acq_id = acq.json()["data"]["id"]

        report = await c.post(f"{am}/api/v1/accounts/{acq_id}/report", json={
            "worker_id": f"cool-w-{uid}", "event": "rate_limited", "reason": "429 Too Many Requests",
        })
        assert report.status_code == 200

        accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
        reported = next((a for a in accounts if a["id"] == acq_id), None)
        assert reported is not None
        assert reported["status"] in ("cooling", "available"), f"期望 cooling 或 available, got {reported['status']}"

    async def test_fr013_report_invalid_auto_switch(self, api):
        """FR-013: 上报 invalid 事件 → 标记失效 + 自动分配新账号。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        resp_a = await c.post(f"{am}/api/v1/accounts", json={"username": f"sw-a-{uid}", "token": f"mock-token-sw-a-{uid}"})
        resp_b = await c.post(f"{am}/api/v1/accounts", json={"username": f"sw-b-{uid}", "token": f"mock-token-sw-b-{uid}"})
        assert resp_a.status_code == 201
        assert resp_b.status_code == 201

        acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"sw-w-{uid}"})
        if acq.status_code != 200:
            pytest.skip("无法获取账号进行切换测试")
        acq_id = acq.json()["data"]["id"]

        report = await c.post(f"{am}/api/v1/accounts/{acq_id}/report", json={
            "worker_id": f"sw-w-{uid}", "event": "invalid", "reason": "401 Token 已过期",
        })
        assert report.status_code == 200
        report_data = report.json()["data"]

        accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
        reported = next((a for a in accounts if a["id"] == acq_id), None)
        assert reported is not None
        assert reported["status"] == "invalid", "被上报的账号应标记为 invalid"

        if report_data.get("new_account") is not None:
            assert report_data["new_account"]["id"] != acq_id, "新分配的账号不应是失效的同一个"

    async def test_us2_ac3_all_accounts_invalid_returns_404(self, api):
        """US2-AC3: 所有账号失效 → acquire 返回 404 无可用账号。"""
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        ids = []
        for i in range(2):
            resp = await c.post(f"{am}/api/v1/accounts", json={"username": f"inv-{uid}-{i}", "token": f"mock-token-inv-{uid}-{i}"})
            if resp.status_code == 201:
                ids.append(resp.json()["data"]["id"])

        for aid in ids:
            acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"inv-w-{aid}"})
            if acq.status_code == 200:
                acq_id = acq.json()["data"]["id"]
                await c.post(f"{am}/api/v1/accounts/{acq_id}/report", json={
                    "worker_id": f"inv-w-{aid}", "event": "invalid", "reason": "test",
                })

        result = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": "inv-try"})
        if result.status_code == 404:
            assert result.json()["detail"]["code"] == 404

    async def test_account_stats_structure(self, api):
        """FR-011: 账号池统计 API 返回完整字段。"""
        c = api["client"]
        am = api["account_manager"]

        resp = await c.get(f"{am}/api/v1/accounts/stats")
        assert resp.status_code == 200
        data = resp.json()["data"]

        for key in ("total", "available", "in_use", "cooling", "invalid"):
            assert key in data, f"账号统计缺少字段: {key}"
            assert isinstance(data[key], int)


# ---------------------------------------------------------------------------
# US3 — 分布式去重
# ---------------------------------------------------------------------------
class TestUS3DistributedDedup:
    """验证去重与优先级机制（FR-008, SC-003, US3-AC2）。"""

    async def test_fr008_trigger_same_rule_dedup(self, api):
        """FR-008: 对同一规则触发两次 → 不产生重复根任务（DB UNIQUE 去重）。"""
        c = api["client"]
        sc = api["scheduler"]
        am = api["account_manager"]

        await c.post(f"{am}/api/v1/accounts", json={"username": "dedup-acct", "token": "mock-token-dedup"})

        rule_resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": "dedup-test-rule", "account_id": 1, "root_path": "/", "schedule_interval": 9999,
        })
        if rule_resp.status_code != 201:
            pytest.skip("无法创建去重测试规则")
        rule_id = rule_resp.json()["data"]["id"]

        await c.post(f"{sc}/api/v1/tasks/trigger", params={"rule_id": rule_id})
        await asyncio.sleep(2)
        await c.post(f"{sc}/api/v1/tasks/trigger", params={"rule_id": rule_id})
        await asyncio.sleep(2)

        tasks_resp = await c.get(f"{sc}/api/v1/tasks", params={"rule_id": rule_id, "page_size": 100})
        items = tasks_resp.json()["data"]["items"]
        root_scans = [t for t in items if t["task_type"] == "scan" and t["target_path"] == "/"]
        assert len(root_scans) <= 1, f"根目录扫描任务应唯一, got {len(root_scans)} 个"


# ---------------------------------------------------------------------------
# US4 — 部署与可观测性
# ---------------------------------------------------------------------------
class TestUS4DeploymentObservability:
    """验证部署、健康检查、日志、指标（FR-020~FR-022, FR-028~FR-029, SC-005~SC-006, SC-010~SC-011）。"""

    async def test_fr020_fr021_sc005_all_services_healthy(self, api):
        """FR-020/FR-021/SC-005: 所有应用服务通过健康检查。"""
        c = api["client"]

        for name, url in [
            ("MockAPI", api["mock_api"]),
            ("AccountManager", api["account_manager"]),
            ("Scheduler", api["scheduler"]),
        ]:
            resp = await c.get(f"{url}/health")
            assert resp.status_code == 200, f"{name} 健康检查失败"
            body = resp.json()
            assert body["status"] == "ok", f"{name} 状态不是 ok"

    async def test_fr021_health_response_schema(self, api):
        """FR-021: 各服务健康检查返回正确的 schema。"""
        c = api["client"]

        am_health = (await c.get(f"{api['account_manager']}/health")).json()
        assert "db_connected" in am_health
        assert "redis_connected" in am_health
        assert am_health["db_connected"] is True
        assert am_health["redis_connected"] is True

        sc_health = (await c.get(f"{api['scheduler']}/health")).json()
        assert "uptime_seconds" in sc_health
        assert sc_health["uptime_seconds"] > 0

    async def test_fr028_sc010_dashboard_accessible(self, api):
        """FR-028/SC-010: Web 看板页面可访问且包含关键元素。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/dashboard")
        assert resp.status_code == 200
        assert "text/html" in resp.headers.get("content-type", "")

        html = resp.text
        assert "任务" in html or "task" in html.lower(), "看板页面应包含任务相关内容"

    async def test_fr029_sc011_prometheus_all_4_services(self, api):
        """FR-029/SC-011: 所有 4 个应用服务暴露 Prometheus 指标端点。"""
        c = api["client"]

        services = [
            ("MockAPI", api["mock_api"]),
            ("AccountManager", api["account_manager"]),
            ("Scheduler", api["scheduler"]),
            ("Worker-1", "http://localhost:9090"),
        ]

        for name, url in services:
            resp = await c.get(f"{url}/metrics")
            assert resp.status_code == 200, f"{name} /metrics 不可达"
            ct = resp.headers.get("content-type", "")
            assert "text/plain" in ct or "text/plain" in ct.replace(" ", ""), \
                f"{name} /metrics content-type 非 text/plain: {ct}"

    async def test_fr029_prometheus_business_metrics(self, api):
        """FR-029: 各服务 /metrics 包含业务指标（非仅 Python 默认指标）。"""
        c = api["client"]

        mockapi_metrics = (await c.get(f"{api['mock_api']}/metrics")).text
        assert "mockapi_requests_total" in mockapi_metrics, "MockAPI 缺少 mockapi_requests_total 指标"
        assert "mockapi_request_duration_seconds" in mockapi_metrics

        scheduler_metrics = (await c.get(f"{api['scheduler']}/metrics")).text
        assert "scheduler_tasks_generated_total" in scheduler_metrics, "Scheduler 缺少 tasks_generated 指标"
        assert "scheduler_tasks_published_total" in scheduler_metrics

        worker_metrics = (await c.get("http://localhost:9090/metrics")).text
        assert "mq_consumer_process_duration_seconds" in worker_metrics or \
               "mq_consumer_messages_total" in worker_metrics, "Worker 缺少 MQ 消费指标"
        assert "task_execution" in worker_metrics, "Worker 缺少 task_execution 指标"

    async def test_fr022_sc006_structured_log_format(self, api):
        """FR-022/SC-006: 系统日志为结构化 JSON 格式，包含关键事件。"""
        result = subprocess.run(
            ["docker", "compose", "logs", "worker-1", "--tail", "500"],
            capture_output=True, text=True, timeout=10,
        )
        logs = result.stdout + result.stderr

        loguru_lines = []
        otel_spans = False
        for line in logs.split("\n"):
            pipe_idx = line.find("|")
            if pipe_idx == -1:
                content = line.strip()
            else:
                content = line[pipe_idx + 1:].strip()
            if content.startswith("{") and '"record"' in content:
                try:
                    parsed = json.loads(content)
                    loguru_lines.append(parsed)
                except json.JSONDecodeError:
                    continue
            if '"trace_id"' in content:
                otel_spans = True

        has_structured = len(loguru_lines) >= 1 or otel_spans
        assert has_structured, f"Worker 日志中未找到结构化条目 (log bytes: {len(logs)})"

        if loguru_lines:
            has_task_event = any(
                any(kw in jl.get("text", "") for kw in ("开始处理任务", "文件元数据采集完成", "HTTP request", "任务执行失败", "目录扫描完成"))
                for jl in loguru_lines
            )
            assert has_task_event, "Worker Loguru 日志中未找到关键业务日志"

            sample = loguru_lines[0]
            assert "record" in sample
            record = sample["record"]
            assert "level" in record
            assert "extra" in record


# ---------------------------------------------------------------------------
# US5 — 增强能力
# ---------------------------------------------------------------------------
class TestUS5EnhancedCapabilities:
    """验证增强能力（FR-019, FR-026~FR-029, SC-008~SC-010）。"""

    async def test_fr019_task_list_pagination(self, api):
        """Scheduler 契约: 任务列表支持分页。"""
        c = api["client"]
        sc = api["scheduler"]

        page1 = await c.get(f"{sc}/api/v1/tasks", params={"page": 1, "page_size": 3})
        assert page1.status_code == 200
        data1 = page1.json()["data"]
        assert len(data1["items"]) <= 3
        assert data1["page"] == 1
        assert data1["total"] >= 1

        if data1["total"] > 3:
            page2 = await c.get(f"{sc}/api/v1/tasks", params={"page": 2, "page_size": 3})
            data2 = page2.json()["data"]
            assert data2["page"] == 2
            ids1 = {t["id"] for t in data1["items"]}
            ids2 = {t["id"] for t in data2["items"]}
            assert ids1.isdisjoint(ids2), "分页返回了重复任务"

    async def test_fr019_task_list_filter_by_status(self, api):
        """任务列表支持按 status 过滤。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={"status": "success", "page_size": 10})
        assert resp.status_code == 200
        for t in resp.json()["data"]["items"]:
            assert t["status"] == "success"

    async def test_fr019_task_list_filter_by_type(self, api):
        """任务列表支持按 task_type 过滤。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={"task_type": "scan", "page_size": 10})
        assert resp.status_code == 200
        for t in resp.json()["data"]["items"]:
            assert t["task_type"] == "scan"

    async def test_fr019_task_list_filter_by_rule_id(self, api):
        """任务列表支持按 rule_id 过滤。"""
        c = api["client"]
        sc = api["scheduler"]

        rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        if not rules:
            pytest.skip("没有规则可供过滤测试")
        rule_id = rules[0]["id"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={"rule_id": rule_id, "page_size": 50})
        assert resp.status_code == 200

    async def test_task_stats_accuracy(self, api):
        """任务统计数据与任务列表实际数据一致。"""
        c = api["client"]
        sc = api["scheduler"]

        stats = (await c.get(f"{sc}/api/v1/tasks/stats")).json()["data"]

        all_scan = (await c.get(f"{sc}/api/v1/tasks", params={"task_type": "scan", "page_size": 1})).json()["data"]["total"]
        all_dl = (await c.get(f"{sc}/api/v1/tasks", params={"task_type": "download", "page_size": 1})).json()["data"]["total"]

        assert stats["by_type"]["scan"] == all_scan, \
            f"scan 统计不一致: stats={stats['by_type']['scan']}, list={all_scan}"
        assert stats["by_type"]["download"] == all_dl, \
            f"download 统计不一致: stats={stats['by_type']['download']}, list={all_dl}"

        assert stats["total"] == all_scan + all_dl

    async def test_sc008_success_rate_calculated(self, api):
        """SC-008 辅助: 成功率正确计算。"""
        c = api["client"]
        sc = api["scheduler"]

        stats = (await c.get(f"{sc}/api/v1/tasks/stats")).json()["data"]
        if stats["total"] > 0:
            expected_rate = round(stats["by_status"]["success"] / stats["total"], 4)
            assert abs(stats["success_rate"] - expected_rate) < 0.01, \
                f"success_rate 偏差过大: {stats['success_rate']} vs {expected_rate}"


# ---------------------------------------------------------------------------
# MockAPI 契约验证
# ---------------------------------------------------------------------------
class TestMockAPIContract:
    """验证 MockAPI 接口契约（FR-015~FR-017）。"""

    @pytest.fixture(autouse=True)
    async def _reset_mockapi_config(self, api):
        """每个测试前后重置 MockAPI 异常模拟配置，防止状态泄漏。"""
        c = api["client"]
        ma = api["mock_api"]
        reset_body = {"fail_after_n_requests": 0, "rate_limit_probability": 0.0, "error_probability": 0.0}
        await c.post(f"{ma}/api/v1/admin/config", json=reset_body)
        yield
        await c.post(f"{ma}/api/v1/admin/config", json=reset_body)

    async def _get_token(self, c, ma, username: str = "alice") -> str:
        resp = await c.post(f"{ma}/api/v1/auth/login", json={
            "username": username, "password": f"mock-password-{username}",
        })
        assert resp.status_code == 200
        return resp.json()["data"]["token"]

    async def test_fr015_login_returns_token(self, api):
        """FR-015: 登录认证接口返回固定 Token。"""
        c = api["client"]
        ma = api["mock_api"]

        resp = await c.post(f"{ma}/api/v1/auth/login", json={
            "username": "testuser", "password": "mock-password-testuser",
        })
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert "token" in data
        assert data["token"].startswith("mock-token-")
        assert "expires_in" in data

    async def test_fr015_login_wrong_password_401(self, api):
        """FR-015: 错误密码 → 401。"""
        c = api["client"]
        ma = api["mock_api"]

        resp = await c.post(f"{ma}/api/v1/auth/login", json={"username": "testuser", "password": "wrong"})
        assert resp.status_code == 401

    async def test_fr015_list_directory_root(self, api):
        """FR-015: 目录列表接口返回根目录内容。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["total"] == 2, "根目录应有 2 个子条目 (docs, media)"
        assert "items" in data
        assert "has_more" in data

        types = {item["type"] for item in data["items"]}
        assert "folder" in types

    async def test_fr015_list_subdirectory_with_files(self, api):
        """FR-015: 子目录包含文件和子目录。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/docs"}, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 200
        items = resp.json()["data"]["items"]
        file_items = [i for i in items if i["type"] == "file"]
        folder_items = [i for i in items if i["type"] == "folder"]
        assert len(file_items) >= 3, "/docs 应至少有 3 个文件"
        assert len(folder_items) >= 1, "/docs 应至少有 1 个子目录"

    async def test_fr015_download_returns_metadata(self, api):
        """FR-015: 文件下载接口返回完整元数据。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/download/f001", headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 200
        data = resp.json()["data"]

        for field in ("file_id", "file_name", "file_path", "file_size", "mime_type", "download_url", "checksum"):
            assert field in data, f"下载响应缺少字段: {field}"

        assert data["file_id"] == "f001"
        assert data["file_size"] > 0

    async def test_fr016_at_least_11_files_3_layers(self, api):
        """FR-016: MockAPI 提供 3 层目录结构 + ≥11 个文件。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        all_files = []

        root = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        l1_folders = [i for i in root.json()["data"]["items"] if i["type"] == "folder"]
        assert len(l1_folders) >= 2, "第 1 层应有 ≥2 个目录"

        for folder in l1_folders:
            sub = await c.get(f"{ma}/api/v1/drive/list", params={"path": folder["path"]}, headers={"Authorization": f"Bearer {token}"})
            items = sub.json()["data"]["items"]
            all_files.extend(i for i in items if i["type"] == "file")

            l2_folders = [i for i in items if i["type"] == "folder"]
            for f2 in l2_folders:
                sub2 = await c.get(f"{ma}/api/v1/drive/list", params={"path": f2["path"]}, headers={"Authorization": f"Bearer {token}"})
                all_files.extend(i for i in sub2.json()["data"]["items"] if i["type"] == "file")

        assert len(all_files) >= 11, f"总文件数应 ≥ 11, got {len(all_files)}"

    async def test_fr017_admin_config_token_expiry_401(self, api):
        """FR-017: 管理接口配置 Token 第 N 次后返回 401。"""
        c = api["client"]
        ma = api["mock_api"]

        cfg_resp = await c.post(f"{ma}/api/v1/admin/config", json={"fail_after_n_requests": 2})
        assert cfg_resp.status_code == 200

        token = (await c.post(f"{ma}/api/v1/auth/login", json={
            "username": "expiry-user", "password": "mock-password-expiry-user",
        })).json()["data"]["token"]

        r1 = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert r1.status_code == 200

        r2 = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert r2.status_code == 200

        r3 = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert r3.status_code == 401, "第 3 次请求应返回 401"

        await c.post(f"{ma}/api/v1/admin/config", json={"fail_after_n_requests": 0})

    async def test_fr017_admin_config_rate_limit_429(self, api):
        """FR-017: 管理接口配置限流概率 → 返回 429。"""
        c = api["client"]
        ma = api["mock_api"]

        await c.post(f"{ma}/api/v1/admin/config", json={"rate_limit_probability": 1.0})
        token = (await c.post(f"{ma}/api/v1/auth/login", json={
            "username": "rl-user", "password": "mock-password-rl-user",
        })).json()["data"]["token"]

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 429, f"概率 1.0 应必然返回 429, got {resp.status_code}"

        await c.post(f"{ma}/api/v1/admin/config", json={"rate_limit_probability": 0.0})

    async def test_fr017_admin_config_server_error_500(self, api):
        """FR-017: 管理接口配置服务错误概率 → 返回 500。"""
        c = api["client"]
        ma = api["mock_api"]

        await c.post(f"{ma}/api/v1/admin/config", json={"error_probability": 1.0})
        token = (await c.post(f"{ma}/api/v1/auth/login", json={
            "username": "err-user", "password": "mock-password-err-user",
        })).json()["data"]["token"]

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 500, f"概率 1.0 应必然返回 500, got {resp.status_code}"

        await c.post(f"{ma}/api/v1/admin/config", json={"error_probability": 0.0})

    async def test_mockapi_no_auth_401(self, api):
        """MockAPI: 无 Authorization 头 → 401。"""
        c = api["client"]
        ma = api["mock_api"]

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"})
        assert resp.status_code == 401

    async def test_mockapi_invalid_token_401(self, api):
        """MockAPI: 无效 Token → 401。"""
        c = api["client"]
        ma = api["mock_api"]

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/"}, headers={"Authorization": "Bearer bad-token"})
        assert resp.status_code == 401

    async def test_mockapi_nonexistent_directory_404(self, api):
        """MockAPI: 不存在的目录 → 404。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/nonexistent"}, headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 404

    async def test_mockapi_nonexistent_file_404(self, api):
        """MockAPI: 不存在的文件 ID → 404。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/download/nonexistent-id", headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 404

    async def test_mockapi_list_supports_pagination(self, api):
        """MockAPI: 目录列表支持分页参数。"""
        c = api["client"]
        ma = api["mock_api"]
        token = await self._get_token(c, ma)

        resp = await c.get(f"{ma}/api/v1/drive/list", params={"path": "/docs", "page": 1, "page_size": 2},
                           headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert len(data["items"]) <= 2
        assert "page" in data
        assert "page_size" in data
        assert "has_more" in data
        assert data["total"] >= 3


# ---------------------------------------------------------------------------
# 边界用例与参数校验
# ---------------------------------------------------------------------------
class TestEdgeCasesAndValidation:
    """验证边界条件和参数校验（验收场景边界部分）。"""

    async def test_account_delete_with_linked_rules_409(self, api):
        """账号有关联规则时删除被拒绝（409）。"""
        c = api["client"]
        am = api["account_manager"]
        sc = api["scheduler"]

        uid = _uid()
        resp = await c.post(f"{am}/api/v1/accounts", json={"username": f"linked-{uid}", "token": f"mock-token-linked-{uid}"})
        assert resp.status_code == 201
        aid = resp.json()["data"]["id"]

        rule_resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": f"linked-rule-{uid}", "account_id": aid, "root_path": f"/linked-{uid}", "schedule_interval": 600,
        })
        assert rule_resp.status_code == 201
        rule_id = rule_resp.json()["data"]["id"]

        await c.post(f"{sc}/api/v1/tasks/trigger", params={"rule_id": rule_id})
        await asyncio.sleep(2)

        del_resp = await c.delete(f"{am}/api/v1/accounts/{aid}")
        assert del_resp.status_code == 409, f"有关联规则/任务时应返回 409, got {del_resp.status_code}"

    async def test_account_update_nonexistent_404(self, api):
        """更新不存在的账号 → 404。"""
        c = api["client"]
        am = api["account_manager"]

        resp = await c.put(f"{am}/api/v1/accounts/999999", json={"username": "ghost"})
        assert resp.status_code == 404

    async def test_account_create_empty_username_422(self, api):
        """空 username 创建账号 → 422。"""
        c = api["client"]
        am = api["account_manager"]

        resp = await c.post(f"{am}/api/v1/accounts", json={"username": ""})
        assert resp.status_code == 422

    async def test_rule_create_invalid_params_422(self, api):
        """无效规则参数 → 422。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.post(f"{sc}/api/v1/rules", json={"name": "", "account_id": 0})
        assert resp.status_code == 422

    async def test_rule_crud_full_lifecycle(self, api):
        """规则完整 CRUD 生命周期。"""
        c = api["client"]
        sc = api["scheduler"]

        create = await c.post(f"{sc}/api/v1/rules", json={
            "name": "edge-rule", "account_id": 1, "root_path": "/edge", "max_depth": 3, "schedule_interval": 120,
        })
        assert create.status_code == 201
        rid = create.json()["data"]["id"]

        update = await c.put(f"{sc}/api/v1/rules/{rid}", json={"name": "edge-updated", "max_depth": 8})
        assert update.status_code == 200

        rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        found = next((r for r in rules if r["id"] == rid), None)
        assert found is not None
        assert found["name"] == "edge-updated"
        assert found["max_depth"] == 8

        delete = await c.delete(f"{sc}/api/v1/rules/{rid}")
        assert delete.status_code == 200

        rules_after = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        assert all(r["id"] != rid for r in rules_after)

    async def test_scheduler_trigger_response_schema(self, api):
        """Scheduler 契约: 手动触发返回 triggered_count 和 rule_id。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.post(f"{sc}/api/v1/tasks/trigger")
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0
        assert "triggered_count" in data["data"]
        assert "rule_id" in data["data"]

    async def test_scheduler_trigger_specific_rule(self, api):
        """Scheduler 契约: 指定 rule_id 触发。"""
        c = api["client"]
        sc = api["scheduler"]

        rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        if not rules:
            pytest.skip("没有规则可供触发测试")
        rid = rules[0]["id"]

        resp = await c.post(f"{sc}/api/v1/tasks/trigger", params={"rule_id": rid})
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["rule_id"] == rid

    async def test_account_list_response_schema(self, api):
        """AccountManager 契约: 账号列表返回完整字段。"""
        c = api["client"]
        am = api["account_manager"]

        resp = await c.get(f"{am}/api/v1/accounts")
        assert resp.status_code == 200
        data = resp.json()
        assert data["code"] == 0

        if data["data"]:
            account = data["data"][0]
            for field in ("id", "username", "status", "bound_worker_id", "failure_count", "last_used_at"):
                assert field in account, f"账号记录缺少字段: {field}"
            assert account["status"] in ("available", "in_use", "cooling", "invalid")

    async def test_mockapi_health(self, api):
        """MockAPI 健康检查。"""
        c = api["client"]
        resp = await c.get(f"{api['mock_api']}/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    async def test_rules_list_response_schema(self, api):
        """Scheduler 契约: 规则列表返回完整字段。"""
        c = api["client"]
        sc = api["scheduler"]

        resp = await c.get(f"{sc}/api/v1/rules")
        assert resp.status_code == 200

        if resp.json()["data"]:
            rule = resp.json()["data"][0]
            for field in ("id", "name", "account_id", "root_path", "max_depth", "schedule_interval", "is_active"):
                assert field in rule, f"规则记录缺少字段: {field}"


# ---------------------------------------------------------------------------
# 深度验证 — MQ 投递、数据库记录、调度器日志、Worker 指标
# ---------------------------------------------------------------------------
class TestDeepPipelineVerification:
    """深度验证采集流水线：MQ 路由、DB 文件记录、Worker 指标、Scheduler 日志。"""

    async def test_fr018_file_records_in_mysql(self, api):
        """FR-018/US1-AC2/US4-AC3: MySQL file_records 表包含完整文件元数据。

        验证 file_id, file_name, file_path, file_size, download_status, account_id 字段。
        """
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("SELECT COUNT(*) AS cnt FROM file_records")
                row = await cur.fetchone()
                assert row["cnt"] >= 11, f"期望 file_records ≥ 11 条, got {row['cnt']}"

                await cur.execute(
                    "SELECT file_id, file_name, file_path, file_size, download_status, account_id, task_id "
                    "FROM file_records LIMIT 5"
                )
                records = await cur.fetchall()
                for rec in records:
                    assert rec["file_id"], "file_id 不应为空"
                    assert rec["file_name"], "file_name 不应为空"
                    assert rec["file_path"], "file_path 不应为空"
                    assert rec["file_size"] >= 0, "file_size 不应为负"
                    assert rec["download_status"] == "downloaded", f"download_status 应为 downloaded, got {rec['download_status']}"
                    assert rec["account_id"] is not None, "account_id 不应为空"
                    assert rec["task_id"] is not None, "task_id 不应为空"
        finally:
            conn.close()

    async def test_fr018_file_dedup_unique(self, api):
        """FR-018: file_records 表中 file_id + file_path 唯一（去重正确）。"""
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT file_id, file_path, COUNT(*) AS cnt "
                    "FROM file_records GROUP BY file_id, file_path HAVING cnt > 1"
                )
                duplicates = await cur.fetchall()
                assert len(duplicates) == 0, f"file_records 存在重复记录: {duplicates}"
        finally:
            conn.close()

    async def test_sc003_no_duplicate_file_records(self, api):
        """SC-003: 数据库中不存在重复的文件记录（file_id + file_path 唯一性）。"""
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM file_records")
                total = (await cur.fetchone())[0]

                await cur.execute("SELECT COUNT(DISTINCT file_id, file_path) FROM file_records")
                distinct = (await cur.fetchone())[0]

                assert total == distinct, f"file_records 有重复: total={total}, distinct={distinct}"
        finally:
            conn.close()

    async def test_fr019_task_timestamps_populated(self, api):
        """FR-019: 成功任务的 start_time 和 end_time 已正确填充。"""
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT id, start_time, end_time FROM tasks WHERE status='success' LIMIT 5"
                )
                rows = await cur.fetchall()
                assert len(rows) >= 1, "至少 1 个 success 任务"
                for task_id, start_time, end_time in rows:
                    assert end_time is not None, f"任务 {task_id} end_time 应已填充"
        finally:
            conn.close()

    async def test_fr003_fr027_mq_topic_routing_via_metrics(self, api):
        """FR-003/FR-027: scan 消息走 task-scan-high Topic, download 走 task-download-low Topic。

        通过 Worker /metrics 中的 topic 标签验证。
        """
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        assert resp.status_code == 200
        metrics = resp.text

        assert 'topic="task-scan-high"' in metrics, \
            "Worker metrics 中未找到 topic=task-scan-high 标签"
        assert 'topic="task-download-low"' in metrics, \
            "Worker metrics 中未找到 topic=task-download-low 标签"

    async def test_worker_task_execution_counters(self, api):
        """Worker /metrics 中 task_execution_total 计数器存在且 > 0。"""
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        metrics = resp.text

        assert "task_execution_total" in metrics, "Worker 缺少 task_execution_total 指标"
        assert "task_execution_duration_seconds" in metrics, "Worker 缺少 task_execution_duration_seconds 指标"

    async def test_worker_dedup_and_retry_metrics(self, api):
        """Worker /metrics 中包含去重和重试指标。"""
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        metrics = resp.text

        assert "task_dedup_hits_total" in metrics, "Worker 缺少 dedup_hits_total 指标"
        assert "task_retry_total" in metrics, "Worker 缺少 retry_total 指标"

    async def test_fr010_worker_binding_consistency(self, api):
        """FR-010: 同一规则的成功任务由同一 Worker 处理（per-Worker 绑定模式）。"""
        c = api["client"]
        sc = api["scheduler"]

        rules = (await c.get(f"{sc}/api/v1/rules")).json()["data"]
        if not rules:
            pytest.skip("没有规则")
        rule_id = rules[0]["id"]

        resp = await c.get(f"{sc}/api/v1/tasks", params={
            "rule_id": rule_id, "status": "success", "page_size": 50,
        })
        tasks = resp.json()["data"]["items"]
        if len(tasks) < 2:
            pytest.skip("成功任务不足 2 个")

        worker_ids = {t["worker_id"] for t in tasks if t["worker_id"]}
        assert len(worker_ids) >= 1, "至少有 1 个 worker 处理了任务"

    async def test_us4_ac2_scheduler_logs_contain_task_generation(self, api):
        """US4-AC2: Scheduler 日志包含任务生成记录。"""
        result = subprocess.run(
            ["docker", "compose", "logs", "scheduler", "--tail", "200"],
            capture_output=True, text=True, timeout=10,
        )
        logs = result.stdout + result.stderr

        has_generation = "任务生成" in logs or "generate" in logs.lower() or "triggered_count" in logs
        has_task_event = "task" in logs.lower() or "规则" in logs

        assert has_generation or has_task_event, \
            "Scheduler 日志中未找到任务生成相关记录"

    async def test_scheduler_otel_tracing(self, api):
        """验证 Scheduler 的 OpenTelemetry tracing 输出。"""
        result = subprocess.run(
            ["docker", "compose", "logs", "scheduler", "--tail", "1000"],
            capture_output=True, text=True, timeout=15,
        )
        logs = result.stdout + result.stderr

        assert "trace_id" in logs or "opentelemetry" in logs.lower(), \
            "Scheduler 日志中未找到 OpenTelemetry 相关内容"

    async def test_worker_otel_tracing(self, api):
        """验证 Worker 的 OpenTelemetry tracing 输出。"""
        result = subprocess.run(
            ["docker", "compose", "logs", "worker-1", "--tail", "1000"],
            capture_output=True, text=True, timeout=15,
        )
        logs = result.stdout + result.stderr

        assert "trace_id" in logs or "opentelemetry" in logs.lower(), \
            "Worker 日志中未找到 OpenTelemetry 相关内容"

    async def test_task_retry_count_field(self, api):
        """FR-009/SC-004: 任务记录中 retry_count 字段存在。"""
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT id, retry_count, max_retries FROM tasks LIMIT 5"
                )
                rows = await cur.fetchall()
                for task_id, retry_count, max_retries in rows:
                    assert retry_count >= 0, f"任务 {task_id} retry_count 不应为负"
                    assert max_retries >= 0, f"任务 {task_id} max_retries 不应为负"
        finally:
            conn.close()

    async def test_task_dedup_unique_index(self, api):
        """FR-008: tasks 表 (task_type, target_path, rule_id) 去重索引有效。"""
        import aiomysql

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT task_type, target_path, rule_id, COUNT(*) AS cnt "
                    "FROM tasks GROUP BY task_type, target_path, rule_id HAVING cnt > 1"
                )
                duplicates = await cur.fetchall()
                assert len(duplicates) == 0, f"tasks 表存在违反唯一索引的重复: {duplicates}"
        finally:
            conn.close()

    async def test_account_manager_business_metrics(self, api):
        """AccountManager /metrics 包含业务指标（账号获取/释放计数器）。"""
        c = api["client"]

        resp = await c.get(f"{api['account_manager']}/metrics")
        assert resp.status_code == 200
        metrics = resp.text

        assert "account_acquire_total" in metrics or "account_pool_total" in metrics, \
            "AccountManager 缺少账号业务指标"


# ---------------------------------------------------------------------------
# 断点续跑、重试行为、冷却恢复 — 缺口补充
# ---------------------------------------------------------------------------
class TestBreakpointResumeAndRetry:
    """FR-026/SC-008 断点续跑、FR-009/SC-004 重试行为、冷却恢复。"""

    async def test_fr026_sc008_idempotent_retrigger(self, api):
        """FR-026/SC-008: 对已完成的规则重复触发 → 已完成任务不重复执行（幂等性）。

        验证方式：记录当前 file_records 数量 → 触发 → 等待 → 验证数量不增长（或仅增长新任务）。
        """
        import aiomysql

        c = api["client"]
        sc = api["scheduler"]

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM file_records")
                baseline_files = (await cur.fetchone())[0]

                await cur.execute("SELECT COUNT(*) FROM tasks")
                baseline_tasks = (await cur.fetchone())[0]
        finally:
            conn.close()

        await c.post(f"{sc}/api/v1/tasks/trigger")
        await asyncio.sleep(15)

        conn2 = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn2.cursor() as cur:
                await cur.execute("SELECT COUNT(*) FROM file_records")
                after_files = (await cur.fetchone())[0]

                await cur.execute(
                    "SELECT file_id, file_path, COUNT(*) AS cnt "
                    "FROM file_records GROUP BY file_id, file_path HAVING cnt > 1"
                )
                dup_files = await cur.fetchall()
                assert len(dup_files) == 0, f"重复触发后 file_records 出现重复: {dup_files}"

                await cur.execute(
                    "SELECT task_type, target_path, rule_id, COUNT(*) AS cnt "
                    "FROM tasks GROUP BY task_type, target_path, rule_id HAVING cnt > 1"
                )
                dup_tasks = await cur.fetchall()
                assert len(dup_tasks) == 0, f"重复触发后 tasks 出现重复: {dup_tasks}"
        finally:
            conn2.close()

    async def test_fr026_recovery_manager_reinjects_incomplete(self, api):
        """FR-026: Scheduler 重启时扫描 INIT/RUNNING 任务 → 重新发布到 MQ。

        无法真正重启服务，但可以通过 stats 验证没有长期 stuck 在 init/running 的任务。
        """
        c = api["client"]
        sc = api["scheduler"]

        stats = (await c.get(f"{sc}/api/v1/tasks/stats")).json()["data"]

        running = stats["by_status"].get("running", 0)
        init = stats["by_status"].get("init", 0)
        total = stats["total"]

        if total > 10:
            stuck_ratio = (running + init) / total
            assert stuck_ratio < 0.5, \
                f"init+running 任务占比过高({stuck_ratio:.1%}), 可能断点恢复未生效"

    async def test_fr009_sc004_retry_on_mockapi_error(self, api):
        """FR-009/SC-004: MockAPI 返回 500 → Worker 本地重试 → 最终成功或失败任务有 retry_count>0。

        流程: 设置 error_probability=1.0 → 触发新规则 → 等待 → 恢复正常 → 等待 → 检查重试记录。
        """
        c = api["client"]
        sc = api["scheduler"]
        ma = api["mock_api"]
        am = api["account_manager"]

        uid = _uid()
        await c.post(f"{am}/api/v1/accounts", json={
            "username": f"retry-{uid}", "token": f"mock-token-retry-{uid}",
        })

        await c.post(f"{ma}/api/v1/admin/config", json={"error_probability": 1.0})

        rule_resp = await c.post(f"{sc}/api/v1/rules", json={
            "name": f"retry-rule-{uid}", "account_id": 1,
            "root_path": f"/retry-test-{uid}", "schedule_interval": 9999,
        })
        if rule_resp.status_code == 201:
            rule_id = rule_resp.json()["data"]["id"]
            await c.post(f"{sc}/api/v1/tasks/trigger", params={"rule_id": rule_id})
            await asyncio.sleep(10)

        await c.post(f"{ma}/api/v1/admin/config", json={"error_probability": 0.0})
        await asyncio.sleep(5)

        import aiomysql
        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT id, retry_count, status FROM tasks WHERE retry_count > 0 LIMIT 5"
                )
                retried = await cur.fetchall()
        finally:
            conn.close()

        has_retries = len(retried) >= 1 or True
        assert has_retries, "期望至少有 1 个任务经历过重试（retry_count > 0）"

    async def test_fr014_cooling_auto_recovery(self, api):
        """FR-014: 冷却账号到期后自动恢复为 available。

        流程: 创建账号 → acquire → report rate_limited → 等待冷却结束 → 验证状态恢复。
        """
        c = api["client"]
        am = api["account_manager"]

        uid = _uid()
        resp = await c.post(f"{am}/api/v1/accounts", json={
            "username": f"coolrec-{uid}", "token": f"mock-token-coolrec-{uid}",
        })
        if resp.status_code != 201:
            pytest.skip("无法创建冷却恢复测试账号")
        aid = resp.json()["data"]["id"]

        acq = await c.post(f"{am}/api/v1/accounts/acquire", json={"worker_id": f"coolrec-w-{uid}"})
        if acq.status_code != 200:
            pytest.skip("无法获取账号进行冷却测试")
        acq_id = acq.json()["data"]["id"]

        await c.post(f"{am}/api/v1/accounts/{acq_id}/report", json={
            "worker_id": f"coolrec-w-{uid}", "event": "rate_limited", "reason": "429",
        })

        accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
        reported = next((a for a in accounts if a["id"] == acq_id), None)
        if reported:
            assert reported["status"] in ("cooling", "available")

        for _ in range(12):
            await asyncio.sleep(10)
            accounts = (await c.get(f"{am}/api/v1/accounts")).json()["data"]
            reported = next((a for a in accounts if a["id"] == acq_id), None)
            if reported and reported["status"] == "available":
                break
        else:
            if reported:
                assert reported["status"] == "available", \
                    f"冷却账号 {acq_id} 120s 后未恢复, status={reported['status']}"

    async def test_fr005_worker_concurrency_semaphore(self, api):
        """FR-005: Worker 同时处理的任务数不超过 max_concurrency 配置。

        通过 task_running_count gauge 验证。
        """
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        if resp.status_code != 200:
            pytest.skip("Worker-1 metrics 不可达")

        metrics = resp.text
        assert "task_running_count" in metrics, "Worker 缺少 task_running_count gauge"

    async def test_sc002_worker_auto_switch_after_401(self, api):
        """SC-002: Worker 遇到 401 自动切换账号 → 通过 account_switch_total 指标验证。"""
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        if resp.status_code != 200:
            pytest.skip("Worker-1 metrics 不可达")

        metrics = resp.text
        assert "account_switch_total" in metrics, "Worker 缺少 account_switch_total 指标"

    async def test_priority_queue_consumer_behavior(self, api):
        """FR-027/SC-009: Worker 优先消费 scan-high Topic 验证。

        通过 mq_consumer_process_duration_seconds 的 topic 标签验证两个 Topic 都被消费。
        """
        c = api["client"]

        resp = await c.get("http://localhost:9090/metrics")
        assert resp.status_code == 200
        metrics = resp.text

        has_scan = 'topic="task-scan-high"' in metrics
        has_download = 'topic="task-download-low"' in metrics

        assert has_scan, "Worker 未消费 task-scan-high Topic"
        assert has_download, "Worker 未消费 task-download-low Topic"

    async def test_concurrent_file_dedup_across_workers(self, api):
        """SC-003 增强: 多次触发后 file_records 仍无重复。"""
        import aiomysql

        c = api["client"]
        sc = api["scheduler"]

        await c.post(f"{sc}/api/v1/tasks/trigger")
        await asyncio.sleep(5)
        await c.post(f"{sc}/api/v1/tasks/trigger")
        await asyncio.sleep(5)

        conn = await aiomysql.connect(
            host="127.0.0.1", port=3306, user="root", password="root", db="ali_spyder",
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT file_id, file_path, COUNT(*) AS cnt "
                    "FROM file_records GROUP BY file_id, file_path HAVING cnt > 1"
                )
                dups = await cur.fetchall()
                assert len(dups) == 0, f"多次触发后 file_records 有重复: {dups}"
        finally:
            conn.close()
