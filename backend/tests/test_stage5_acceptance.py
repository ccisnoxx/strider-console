"""阶段 5 端到端联调与验收测试套件：
1. 双 Dispatcher / 双连接并发资源申请、下划线表名互斥与原代次释放验证。
2. 多故障路由打满常规池与队列时的 STOP 硬隔离响应 + 超过 1026 次连续失败封顶退避。
3. 真实 NodeAgent 受控日志代理（中断非封口）+ Flask API 鉴权转发 + Prometheus Exporter + Alertmanager 闭环。
4. Flask 真实托管 `frontend/dist` 生产构建产物与未授权 API 拦截校验。
5. 可选真实 MySQL 8.4 InnoDB 迁移与并发锁门槛（设置 CONSOLE_TEST_USE_MYSQL=1 启用）。
"""

from __future__ import annotations

import io
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.output import Capture
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.api import create_app
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker
from strider_console.metrics import FORBIDDEN_LABELS, MetricsServer, collect_platform_metrics
from strider_console.models import (
    crawl_run,
    deployment,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.node_agent import NodeAgent, NodeConfig
from strider_console.release_manifest import load_release_manifest
from strider_console.services import (
    access,
    alerts,
    logs,
    nodes,
    publications,
    releases,
    resources,
    schedules,
    triggers,
)
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests._sqlite_compat import make_sqlite_engine
from tests.test_c06_mysql import transaction_store

REPO_ROOT = Path(__file__).resolve().parents[2]
FRAMEWORK = load_release_manifest(REPO_ROOT / "release-manifest.json")["strider"]["version"]


def _manifest_yaml(project_id: str, entry: str) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {FRAMEWORK}\n"
        "spiders:\n"
        f"  - name: {entry}\n"
        "    kind: Spider\n"
        f"    factory: {project_id}.workers:build_{entry}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        threads:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 2\n"
    )


def _setup_local_project(
    engine: sa.Engine,
    pub_root: Path,
    biz_redis,
    *,
    project_id: str,
    entry: str,
    table: str,
    dataset_id: str | None = None,
    mysql_instance: str = "mysql_srv_s5",
    mysql_db: str = "s5_db",
):
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, dataset_id or f"ds_{project_id}", generation=1)
    manifest_text = _manifest_yaml(project_id, entry)
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    digest = "sha256:" + "d" * 64
    build_id = f"rel_{project_id}_1"
    target_id = f"dep_{project_id}_1"
    sink_id = f"{project_id}_sink"
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": mysql_instance, "db": mysql_db},
    }
    artifacts_path = pub_root / "artifacts.json"
    targets_path = pub_root / "targets.json"
    artifacts = json.loads(artifacts_path.read_text()) if artifacts_path.exists() else {}
    targets = json.loads(targets_path.read_text()) if targets_path.exists() else {}
    artifacts[build_id] = {
        "repository": f"https://example.com/{project_id}.git",
        "git_ref": "refs/heads/main",
        "git_sha": "35952e7f16ebba4170a6477da7e92a7b186db47c",
        "image_digest": digest,
        "image_id": digest,
        "source_digest": digest,
        "lock_digest": digest,
        "python_version": "3.12.11",
        "framework_version": FRAMEWORK,
        "manifest": manifest_text,
        "registry": registry,
        "passed": True,
    }
    targets[target_id] = {
        "project_id": project_id,
        "environment": "prod",
        "release_id": build_id,
        "pool": "default",
        "control_ref": f"ctrl_{project_id}",
        "config_revision": "cfg_s5",
        "binding_revision": "bind_s5",
        "bindings": bindings,
    }
    artifacts_path.write_text(json.dumps(artifacts), encoding="utf-8")
    targets_path.write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "prod")
    proof = publications.identity(plan, ver)

    checks = {
        "entries": {entry: "Spider"},
        "queue_governance": observed_governance(entry),
        "image_id": digest,
        "python": "3.12.11",
        "strider": FRAMEWORK,
        "registry_digest": request_digest(registry),
        "bindings": bindings,
        "redis_generations": {"app_redis": 1},
        "redis_process_ids": {"app_redis": ident.process_run_id},
        "pipeline": sink_id,
        "delivery": ["transactional"],
        "sink_targets": {sink_id: table},
        "strict": True,
        "preflight_pids": {entry: 5011},
    }
    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 8,
                "checks": checks,
                "error": None,
            }
        ),
        encoding="utf-8",
    )

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository=artifacts[build_id]["repository"]))
        op_id = access.create_account(conn, f"op_{project_id}", "StriderStage5Pass!2026")
        access.create_account(
            conn, f"adm_{project_id}", "StriderStage5Admin!2026", admin_scopes=[(project_id, "prod")]
        )
        adm_tok = access.login(conn, f"adm_{project_id}", "StriderStage5Admin!2026")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, project_id, "prod", op_id, "operator")
        op_tok = access.login(conn, f"op_{project_id}", "StriderStage5Pass!2026")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "release.create")
        _, st1 = releases.publish(
            conn, op_sess, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
        )
        assert st1 == 201
        _, st2 = releases.publish(
            conn, op_sess, "deployment.create", {"environment": "prod", "release_id": build_id, "target_id": target_id}
        )
        assert st2 == 201
        _, st3 = releases.publish(
            conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
        )
        assert st3 == 200
    return {
        "project_id": project_id,
        "target_id": target_id,
        "build_id": build_id,
        "digest": digest,
        "registry": registry,
        "namespace": plan["namespace"],
        "control_ref": f"ctrl_{project_id}",
        "op_token": op_tok,
        "op_sess": op_sess,
    }


def test_dual_dispatcher_concurrent_resource_claim_and_stale_generation_release(
    redis_factory, tmp_path, monkeypatch
):
    """文件型 WAL 多连接并发验证：双竞争者仅一人获锁、下划线表名不串锁、旧代次释放不伤新代次。"""
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("s5_conc_biz")

    db_file = tmp_path / "console_stage5.db"
    engine = make_sqlite_engine(db_file)
    try:
        p1 = _setup_local_project(
            engine, pub_root, biz_redis, project_id="s5_a", entry="sync_a", table="orders_v2", dataset_id="ds_shared_s5"
        )
        p2 = _setup_local_project(
            engine, pub_root, biz_redis, project_id="s5_b", entry="sync_b", table="orders_v2", dataset_id="ds_shared_s5"
        )
        p3 = _setup_local_project(
            engine, pub_root, biz_redis, project_id="s5_x", entry="sync_x", table="ordersXv2", dataset_id="ds_shared_s5"
        )

        with engine.begin() as conn:
            j1 = schedules.create_job(
                conn, p1["op_sess"], {"project_id": "s5_a", "environment": "prod", "entry": "sync_a", "expected_default_revision": 1}
            )[0]["job_id"]
            j2 = schedules.create_job(
                conn, p2["op_sess"], {"project_id": "s5_b", "environment": "prod", "entry": "sync_b", "expected_default_revision": 1}
            )[0]["job_id"]
            j3 = schedules.create_job(
                conn, p3["op_sess"], {"project_id": "s5_x", "environment": "prod", "entry": "sync_x", "expected_default_revision": 1}
            )[0]["job_id"]

        barrier = threading.Barrier(3)

        def _trigger(sess, job_id, idem):
            barrier.wait()
            return triggers.submit(engine, sess, job_id, idem, {})

        with ThreadPoolExecutor(max_workers=3) as pool:
            f1 = pool.submit(_trigger, p1["op_sess"], j1, "s5-conc-1")
            f2 = pool.submit(_trigger, p2["op_sess"], j2, "s5-conc-2")
            f3 = pool.submit(_trigger, p3["op_sess"], j3, "s5-conc-3")
            r1, r2, r3 = f1.result(), f2.result(), f3.result()

        # orders_v2 的两个竞争者必须严格一胜一阻；ordersXv2 不应被下划线通配符误伤
        assert sorted([r1["decision"], r2["decision"]]) == ["ACCEPTED", "BLOCKED"]
        winner = r1 if r1["decision"] == "ACCEPTED" else r2
        loser = r2 if winner is r1 else r1
        assert loser["reason"] == "resource_busy"
        # 跨项目冲突按隔离契约不向外部项目泄漏持有者 crawl_run_id
        assert "blocked_by" not in loser
        assert r3["decision"] == "ACCEPTED"

        # 原代次释放语义：旧代次释放不得解除当前占用，原代次才释放
        tbl_key = resources.mysql_key("mysql_srv_s5", "s5_db", "orders_v2")
        with engine.begin() as conn:
            row = conn.execute(
                sa.select(resource_claim.c.crawl_run_id, resource_claim.c.generation).where(
                    resource_claim.c.resource_key == tbl_key
                )
            ).one()
            assert row.crawl_run_id == winner["crawl_run_id"]
            assert resources.release_claims(conn, winner["crawl_run_id"], {tbl_key: row.generation - 1}) == {}
            assert resources.release_claims(conn, winner["crawl_run_id"], {tbl_key: row.generation}) == {
                tbl_key: row.generation
            }
    finally:
        engine.dispose()


def test_stage5_stop_hard_isolation_under_multi_route_saturation():
    """多条故障慢路由打满常规池及队列时，健康路由的 STOP 仍必须在独立 STOP 池极速完成。"""
    policy = DispatchPolicy(
        max_workers=2,
        stop_workers=2,
        max_queued_tasks=2,
        per_route_concurrency=2,
        io_deadline_sec=5.0,
        route_failure_threshold=2,
        route_backoff_base_sec=1.0,
        route_backoff_max_sec=30.0,
    )
    tracker = RouteTracker(policy)
    release_slow = threading.Event()
    slow_started = threading.Event()
    started_count = 0
    started_lock = threading.Lock()
    stop_done = threading.Event()

    def _slow_route():
        nonlocal started_count
        with started_lock:
            started_count += 1
            if started_count >= 2:
                slow_started.set()
        release_slow.wait(timeout=5.0)
        return False

    try:
        # 2 条不同慢路由各提交 2 个任务 -> 2 running + 2 queued，完全打满常规池与有界队列
        slow_futs = []
        for idx in range(4):
            route = ("ctrl_bad", f"ns_bad_{idx % 2}")
            fut, err = tracker.submit("normal", route, item_id=f"slow_{idx}", fn=_slow_route)
            assert err is None and fut is not None
            slow_futs.append(fut)
        assert slow_started.wait(timeout=2.0)

        # 第 5 个常规任务必须命中 queue_full，而非无限堆积
        overflow_fut, overflow_err = tracker.submit(
            "normal", ("ctrl_bad", "ns_bad_extra"), item_id="slow_overflow", fn=lambda: False
        )
        assert overflow_fut is None and overflow_err == "queue_full"
        snap_busy = tracker.pool_snapshot()
        assert snap_busy["normal"]["running"] == 2
        assert snap_busy["normal"]["queued"] == 2
        assert snap_busy["normal"]["rejected_queue_full"] == 1

        # 此时健康路由的 STOP 任务必须在独立 STOP 池立即完成
        t0 = time.monotonic()
        stop_fut, stop_err = tracker.submit(
            "stop",
            ("ctrl_ok", "ns_ok"),
            item_id="stop_healthy_1",
            fn=lambda: (stop_done.set(), False)[1],
        )
        assert stop_err is None and stop_fut is not None
        stop_fut.result(timeout=1.0)
        assert stop_done.is_set()
        assert (time.monotonic() - t0) < 0.5

        release_slow.set()
        for f in slow_futs:
            f.result(timeout=3.0)

        snap_after = tracker.pool_snapshot()
        assert snap_after["normal"]["total_active"] == 0
        assert snap_after["stop"]["total_active"] == 0

        # 超过 1026 次连续失败后绝不溢出且退避严格封顶
        bad_route = ("ctrl_bad", "ns_overflow")
        for _ in range(1200):
            tracker.release(bad_route, transport_failed=True, now=100.0)
        rs = tracker.snapshot(now=100.0)[bad_route]
        assert rs["consecutive_failures"] == 1200
        assert rs["backoff_remaining_sec"] <= 30.0
    finally:
        release_slow.set()
        tracker.close()


def test_stage5_node_agent_log_proxy_metrics_and_alertmanager_closed_loop(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """真实 NodeAgent 代理 + 中断日志非封口 + Flask API 转发 + Prometheus Exporter + Alertmanager 闭环。"""
    pub_root = tmp_path / "pub"
    log_root = tmp_path / "node_logs"
    pub_root.mkdir()
    log_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))

    ctrl_redis = redis_factory("s5_obs_ctrl")
    biz_redis = redis_factory("s5_obs_biz")

    project_id = "s5_obs"
    entry = "obs_spider"
    build_id = "rel_s5_obs_1"
    target_id = "dep_s5_obs_1"
    node_id = "node_s5_01"
    proxy_token = "stage5-node-proxy-secret-token"
    digest = "sha256:" + "e" * 64
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, f"ds_{project_id}", generation=1)
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_s5_node", "db": "biz_db"},
    }
    artifacts = {
        build_id: {
            "repository": f"https://example.com/{project_id}.git",
            "git_ref": "refs/heads/main",
            "git_sha": "35952e7f16ebba4170a6477da7e92a7b186db47c",
            "image_digest": digest,
            "image_id": digest,
            "source_digest": digest,
            "lock_digest": digest,
            "python_version": "3.12.11",
            "framework_version": FRAMEWORK,
            "manifest": _manifest_yaml(project_id, entry),
            "registry": registry,
            "passed": True,
        }
    }
    targets = {
        target_id: {
            "project_id": project_id,
            "environment": "prod",
            "release_id": build_id,
            "pool": "pool_s5",
            "control_ref": "ctrl_s5_docker",
            "config_revision": "cfg_s5",
            "binding_revision": "bind_s5",
            "bindings": bindings,
            "backend": "docker",
        }
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets), encoding="utf-8")
    checks = {
        "entries": {entry: "Spider"},
        "queue_governance": observed_governance(entry),
        "image_id": digest,
        "python": "3.12.11",
        "strider": FRAMEWORK,
        "registry_digest": request_digest(registry),
        "bindings": bindings,
        "redis_generations": {"app_redis": 1},
        "redis_process_ids": {"app_redis": ident.process_run_id},
        "pipeline": "s5_obs_sink",
        "delivery": ["transactional"],
        "sink_targets": {"s5_obs_sink": "obs_items"},
        "strict": True,
        "preflight_pids": {entry: 5021},
    }

    # 1. 启动真实 NodeAgent（受控日志代理 + 心跳 + /metrics）
    agent = NodeAgent(
        NodeConfig(
            node_id=node_id,
            deployment_id=target_id,
            publications_root=str(pub_root),
            log_root=str(log_root),
            control_redis=ctrl_redis.endpoint,
            worker_image="strider-worker:s5",
            capacity=4,
            log_proxy_host="127.0.0.1",
            log_proxy_port=0,
            log_proxy_token=proxy_token,
            heartbeat_interval_sec=1.0,
            reattach_interval_sec=1.0,
            poll_interval_sec=0.1,
            checks=checks,
            reconcile_on_start=False,
        )
    )
    agent.start(start_supervisor=False)

    # 2. 启动真实平台 Prometheus MetricsServer
    metrics_server = MetricsServer(
        host="127.0.0.1",
        port=0,
        collector=lambda: collect_platform_metrics(console_engine),
    )
    metrics_server.start()

    # 3. 启动真实本地 Alertmanager 接收端
    received_alerts: list[tuple[str, list[dict]]] = []

    class _AlertHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            received_alerts.append((self.path, json.loads(raw.decode("utf-8"))))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *_args):
            pass

    am_server = ThreadingHTTPServer(("127.0.0.1", 0), _AlertHandler)
    am_port = am_server.server_address[1]
    am_thread = threading.Thread(target=am_server.serve_forever, daemon=True)
    am_thread.start()

    try:
        # 登记项目、部署和节点
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id=project_id, repository=artifacts[build_id]["repository"]))
            access.create_account(conn, "adm_s5_obs", "StriderStage5Admin!2026", [(project_id, "prod")])
            op_uid = access.create_account(conn, "op_s5_obs", "StriderStage5Pass!2026")
            adm_tok = access.login(conn, "adm_s5_obs", "StriderStage5Admin!2026")["access_token"]
            adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
            access.set_role(conn, adm_sess, project_id, "prod", op_uid, "operator")
            op_tok = access.login(conn, "op_s5_obs", "StriderStage5Pass!2026")["access_token"]
            op_sess = access.authenticate(conn, f"Bearer {op_tok}", "release.create")
            assert releases.publish(
                conn, op_sess, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
            )[1] == 201
            assert releases.publish(
                conn, op_sess, "deployment.create", {"environment": "prod", "release_id": build_id, "target_id": target_id}
            )[1] == 201
            assert releases.publish(
                conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
            )[1] == 200
            reg = nodes.manage(conn, op_sess, target_id, "register", node_id)
            assert reg["state"] == "ACCEPTING" and reg["capacity"] == 4

            job_id = schedules.create_job(
                conn, op_sess, {"project_id": project_id, "environment": "prod", "entry": entry, "expected_default_revision": 1}
            )[0]["job_id"]

        # 通过真实触发受理路径创建运行并占用 node_s5_01 槽位
        trig = triggers.submit(console_engine, op_sess, job_id, "s5-obs-trigger-1", {})
        assert trig["decision"] == "ACCEPTED"
        run_id = trig["crawl_run_id"]
        with console_engine.begin() as conn:
            ex_row = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == run_id)
            ).one()
            exec_id = ex_row.id
            ctrl_run_id = ex_row.control_run_id
            conn.execute(
                execution.update()
                .where(execution.c.id == exec_id)
                .values(owner_epoch=1, control_status="failed", exit_status="VERIFIED", exit_code=1)
            )

        # 写入真实未封口的中断日志（走完整 Capture.drain + persist(finalize=...) 路径）
        log_dir = logs.resolve_directory(log_root, ctrl_run_id, 1, node_id=node_id)
        log_dir.parent.mkdir(parents=True, exist_ok=True)
        journal = logs.Journal(log_dir, 65536, 4)
        cap = Capture(
            journal,
            64,
            execution_id=exec_id,
            owner_epoch=1,
            control_run_id=ctrl_run_id,
            collector_source="docker_logs",
        )
        cap.drain("stdout", io.BytesIO(b"worker started for stage5\n"))
        cap.drain("stderr", io.BytesIO(b"Error response from daemon: configured logging driver does not support reading\n"))
        cap.persist(
            finalize=lambda c: c._emit(
                {
                    "type": "gap",
                    "reason": "collector_interrupted",
                    "exit_code": 1,
                    "source": "docker_logs",
                    "at": time.time(),
                }
            )
        )

        # 通过真实 Flask API 验证前端托管、未授权拦截、节点列表与代理日志读取
        monkeypatch.setattr("strider_console.api.platform_engine", lambda: console_engine)
        monkeypatch.setenv(
            "CONSOLE_NODE_LOG_PROXIES",
            json.dumps({node_id: {"base_url": agent.proxy.base_url, "token": proxy_token}}),
        )
        monkeypatch.setenv("CONSOLE_UI_ROOT", str(REPO_ROOT / "frontend" / "dist"))
        app = create_app()
        client = app.test_client()

        index_resp = client.get("/")
        assert index_resp.status_code == 200
        assert b"Strider Console" in index_resp.data
        assert client.get("/api/v1/projects").status_code == 401

        login_resp = client.post(
            "/api/v1/auth/login",
            json={"username": "op_s5_obs", "password": "StriderStage5Pass!2026"},
        )
        assert login_resp.status_code == 200
        headers = {"Authorization": f"Bearer {login_resp.get_json()['access_token']}"}

        nodes_resp = client.get(f"/api/v1/deployments/{target_id}/nodes", headers=headers)
        assert nodes_resp.status_code == 200
        assert nodes_resp.get_json()["nodes"][0]["node_id"] == node_id

        logs_resp = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1",
            headers=headers,
        )
        assert logs_resp.status_code == 200
        payload = logs_resp.get_json()
        assert payload["closed"] is False
        gap_events = [ev for ev in payload["events"] if ev["type"] == "gap"]
        assert len(gap_events) == 1
        assert gap_events[0]["reason"] == "collector_interrupted"
        assert gap_events[0]["exit_code"] == 1

        # 抓取平台与节点两个真实 /metrics 端点，验证节点 /metrics 鉴权拦截及 Prometheus 0.0.4 零高基数禁忌标签
        with pytest.raises(urllib.error.HTTPError) as unauth_err:
            urllib.request.urlopen(f"{agent.proxy.base_url}/metrics", timeout=3.0)
        assert unauth_err.value.code == 401

        for url, req_headers in (
            (f"{metrics_server.base_url}/metrics", {}),
            (f"{agent.proxy.base_url}/metrics", {"Authorization": f"Bearer {proxy_token}"}),
        ):
            req = urllib.request.Request(url, headers=req_headers)
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                body = resp.read().decode("utf-8")
            assert "# HELP " in body and "# TYPE " in body
            for forbidden in FORBIDDEN_LABELS:
                assert not re.search(rf"\b{re.escape(forbidden)}=", body), (
                    f"Forbidden label {forbidden} leaked in {url}"
                )

        # 验证 Alertmanager 协议适配真实 HTTP 投递
        webhook = alerts.Webhook(
            f"http://127.0.0.1:{am_port}/api/v2/alerts",
            format="alertmanager",
            console_base_url="https://console.example.internal",
        )
        ok = webhook.send(
            {
                "event_id": "evt_s5_am_1",
                "transition": "firing",
                "checked_at": "2026-12-15T00:00:00Z",
                "project_id": project_id,
                "environment": "prod",
                "job_id": job_id,
                "crawl_run_id": run_id,
                "execution_id": exec_id,
                "owner_epoch": 1,
                "control_status": "failed",
                "exit_status": "VERIFIED",
                "acceptance_status": "UNKNOWN",
                "reason": "manual_review",
            }
        )
        assert ok is True
        assert len(received_alerts) == 1
        path, am_payload = received_alerts[0]
        assert path == "/api/v2/alerts"
        assert isinstance(am_payload, list) and len(am_payload) == 1
        assert am_payload[0]["labels"]["alertname"] == "Strider_manual_review"
        assert am_payload[0]["annotations"]["crawl_run_id"] == run_id
        assert run_id in am_payload[0]["generatorURL"]
    finally:
        agent.stop()
        metrics_server.stop()
        am_server.shutdown()
        am_server.server_close()


@pytest.mark.skipif(
    os.environ.get("CONSOLE_TEST_USE_MYSQL") != "1",
    reason="需要真实 MySQL 8.4 实例：设置 CONSOLE_TEST_USE_MYSQL=1 与 CONSOLE_MYSQL_* 后执行 InnoDB 集成门槛。",
)
def test_stage5_mysql_innodb_migration_and_concurrent_locks_gate():
    """生产 MySQL 8.4 InnoDB 集成门槛：Alembic 全量迁移 + /healthz + 多连接 Barrier 并发申请/释放/继承竞争与下划线转义。"""
    from alembic import command
    from alembic.config import Config
    from sqlalchemy.exc import OperationalError
    from strider_console.db import PLATFORM_SCHEMA_REVISION, platform_engine

    alembic_cfg = Config(str(REPO_ROOT / "backend" / "alembic.ini"))
    command.upgrade(alembic_cfg, "head")

    engine = platform_engine()
    try:
        app = create_app()
        health = app.test_client().get("/healthz")
        assert health.status_code == 200
        assert health.get_json() == {"database": "ok", "revision": PLATFORM_SCHEMA_REVISION}

        # 准备满足 MySQL 8.4 外键与触发器约束的隔离测试父记录（仅在 finally 释放 resource_claim，不删除只追加表）
        from datetime import UTC, datetime

        suffix = uuid4().hex[:8]
        proj_id = f"p_s5m_{suffix}"
        rel_id = f"rel_s5m_{suffix}"
        dep_id = f"dep_s5m_{suffix}"
        base_job_id = f"job_s5m_{suffix}"
        with engine.begin() as conn:
            conn.execute(project.insert().values(id=proj_id, repository="https://example.com/s5m.git"))
            conn.execute(
                release.insert().values(
                    id=rel_id,
                    project_id=proj_id,
                    git_sha="a" * 40,
                    image_digest="sha256:" + "a" * 64,
                    lock_digest="sha256:" + "a" * 64,
                    manifest="apiVersion: strider.console/v1",
                    registry={"s": "m:f"},
                    framework_version="1.0.0a2",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id=dep_id,
                    project_id=proj_id,
                    release_id=rel_id,
                    environment="prod",
                    pool="default",
                    control_ref="ctrl_s5m",
                    namespace=f"ns_s5m_{suffix}",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={"strict": True},
                )
            )
            conn.execute(
                job.insert().values(
                    id=base_job_id,
                    project_id=proj_id,
                    deployment_id=dep_id,
                    revision=1,
                    entry="s",
                    parameters={},
                    mutex_rules={},
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )

        def _seed_fk_run(conn, run_id: str, *, exec_id: str | None = None, claims: dict[str, int] | None = None):
            trig_id = f"tr_{run_id}"
            snap = {
                "project_id": proj_id,
                "job_id": base_job_id,
                "crawl_run_id": run_id,
                "deployment": {"id": dep_id, "environment": "prod"},
                "resource_keys": sorted(claims) if claims else [],
            }
            conn.execute(
                trigger_record.insert().values(
                    id=trig_id,
                    job_id=base_job_id,
                    trigger_key=f"tk_{run_id}",
                    source="manual",
                    caller="innodb_gate",
                    request_digest="d" * 32,
                    decision="ACCEPTED",
                    response={"decision": "ACCEPTED"},
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id=run_id,
                    trigger_id=trig_id,
                    runtime_run_id=f"rt_{run_id}",
                    snapshot=snap,
                )
            )
            if exec_id is not None:
                conn.execute(
                    execution.insert().values(
                        id=exec_id,
                        crawl_run_id=run_id,
                        control_run_id=f"ctrl_{run_id}",
                        role="solo",
                        slot=0,
                        attempt=1,
                        control_ref="ctrl_s5m",
                        namespace=f"ns_s5m_{suffix}",
                    )
                )
                if claims is not None:
                    conn.execute(
                        run_event.insert().values(
                            id=f"ev_{uuid4().hex}",
                            crawl_run_id=run_id,
                            execution_id=exec_id,
                            source="console",
                            owner_epoch=0,
                            event_key="0:intent:START",
                            occurred_at=datetime.now(UTC).replace(tzinfo=None),
                            payload={"claims": claims},
                        )
                    )

        # 1. 下划线转义与基础互斥验证
        run_a = f"run_a_{suffix}"
        key_a = resources.mysql_key("s5_mysql", f"db_{suffix}", "orders_v2")
        key_x = resources.mysql_key("s5_mysql", f"db_{suffix}", "ordersXv2")
        with engine.begin() as conn:
            _seed_fk_run(conn, run_a)
            gens = resources.reserve(conn, f"job_a_{suffix}", [key_a])
            conn.execute(
                resource_claim.update()
                .where(resource_claim.c.resource_key == key_a)
                .values(crawl_run_id=run_a, reason="innodb_gate")
            )
        try:
            with engine.begin() as conn:
                with pytest.raises(resources.Busy):
                    resources.reserve(conn, f"job_b_{suffix}", [key_a])
                gens_x = resources.reserve(conn, f"job_x_{suffix}", [key_x])
                assert key_x in gens_x
        finally:
            with engine.begin() as conn:
                resources.release_claims(conn, run_a, {key_a: gens[key_a]})

        # 分区可以由不同运行同时持有。同分区、整表或并发写入模式都不能越过现有分区占用。
        table = ("s5_mysql", f"db_{suffix}", "orders_v2")
        left, right = (resources.mysql_partition_key(*table, "shard", n) for n in (1, 2))
        run_b = f"run_b_{suffix}"
        with engine.begin() as conn:
            _seed_fk_run(conn, run_b)
            first = resources.reserve(conn, base_job_id, [left])
            conn.execute(resource_claim.update().where(resource_claim.c.resource_key == left).values(crawl_run_id=run_a))
        try:
            with engine.begin() as conn:
                for conflicting in (left, key_a, resources.mysql_concurrent_key(*table, "writer")):
                    with pytest.raises(resources.Busy):
                        resources.reserve(conn, base_job_id, [conflicting])
                second = resources.reserve(conn, base_job_id, [right])
                conn.execute(resource_claim.update().where(resource_claim.c.resource_key == right).values(crawl_run_id=run_b))
                assert dict(conn.execute(sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                                         .where(resource_claim.c.resource_key.in_([left, right]))).all()) == {
                    left: run_a, right: run_b,
                }
                resources.release_claims(conn, run_b, second)
        finally:
            with engine.begin() as conn:
                resources.release_claims(conn, run_a, first)

        # 2. 多连接 Barrier 并发竞争：6 条独立 InnoDB 连接反序申请共享双表资源，仅允许 1 位合法持有者且零未捕获死锁
        k_t1 = resources.mysql_key("s5_race", f"db_{suffix}", "shared_alpha")
        k_t2 = resources.mysql_key("s5_race", f"db_{suffix}", "shared_beta")
        workers_n = 6
        with engine.begin() as conn:
            for idx in range(workers_n):
                _seed_fk_run(conn, f"run_race_{suffix}_{idx}")
            for idx in range(3):
                _seed_fk_run(conn, f"run_next_{suffix}_{idx}")
        barrier = threading.Barrier(workers_n)
        winners: list[tuple[str, dict[str, int]]] = []
        busies: list[str] = []
        errors: list[BaseException] = []
        guard = threading.Lock()

        def _reserve_worker(idx: int):
            run_tag = f"run_race_{suffix}_{idx}"
            job_tag = f"job_race_{suffix}_{idx}"
            keys = [k_t1, k_t2] if idx % 2 == 0 else [k_t2, k_t1]
            barrier.wait(timeout=10.0)
            for attempt in range(4):
                try:
                    with engine.begin() as conn:
                        claimed = resources.reserve(conn, job_tag, keys)
                        conn.execute(
                            resource_claim.update()
                            .where(resource_claim.c.resource_key.in_(claimed))
                            .values(crawl_run_id=run_tag, reason="innodb_concurrent_gate")
                        )
                    with guard:
                        winners.append((run_tag, claimed))
                    return
                except resources.Busy:
                    with guard:
                        busies.append(run_tag)
                    return
                except OperationalError as exc:
                    code = getattr(getattr(exc, "orig", None), "args", (None,))[0]
                    if code in (1213, 1205) and attempt < 3:
                        time.sleep(0.02 * (attempt + 1))
                        continue
                    with guard:
                        errors.append(exc)
                    return
                except BaseException as exc:
                    with guard:
                        errors.append(exc)
                    return

        threads = [threading.Thread(target=_reserve_worker, args=(i,)) for i in range(workers_n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)
            assert not t.is_alive()

        assert not errors, f"InnoDB concurrent reserve raised unexpected errors: {errors!r}"
        assert len(winners) == 1, f"expected exactly 1 winner, got {winners!r}"
        assert len(busies) == workers_n - 1
        win_run, win_gens = winners[0]

        k_inh_job = resources.job_slot(f"job_inh_{suffix}")
        k_inh_tbl = resources.mysql_key("s5_inh", f"db_{suffix}", "inherit_target")
        try:
            with engine.connect() as conn:
                owners = dict(
                    conn.execute(
                        sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                        .where(resource_claim.c.resource_key.in_([k_t1, k_t2]))
                    ).all()
                )
            assert owners == {k_t1: win_run, k_t2: win_run}

            # 3. 并发释放与再抢占竞争 + 旧代次释放守卫：旧代释放绝不能释放新持有者占用
            b2 = threading.Barrier(4)
            next_winners: list[tuple[str, dict[str, int]]] = []
            next_errors: list[BaseException] = []

            def _releaser():
                b2.wait(timeout=10.0)
                with engine.begin() as conn:
                    resources.release_claims(conn, win_run, win_gens)

            def _contender(idx: int):
                r_id = f"run_next_{suffix}_{idx}"
                j_id = f"job_next_{suffix}_{idx}"
                b2.wait(timeout=10.0)
                deadline = time.monotonic() + 2.0
                attempt = 0
                while time.monotonic() < deadline:
                    attempt += 1
                    try:
                        with engine.begin() as conn:
                            claimed = resources.reserve(conn, j_id, [k_t1, k_t2])
                            conn.execute(
                                resource_claim.update()
                                .where(resource_claim.c.resource_key.in_(claimed))
                                .values(crawl_run_id=r_id, reason="innodb_next_gate")
                            )
                        with guard:
                            next_winners.append((r_id, claimed))
                        return
                    except resources.Busy:
                        time.sleep(0.02)
                    except OperationalError as exc:
                        code = getattr(getattr(exc, "orig", None), "args", (None,))[0]
                        if code in (1213, 1205):
                            time.sleep(min(0.05, 0.01 * attempt))
                            continue
                        with guard:
                            next_errors.append(exc)
                        return
                    except BaseException as exc:
                        with guard:
                            next_errors.append(exc)
                        return

            t_rel = threading.Thread(target=_releaser)
            t_cont = [threading.Thread(target=_contender, args=(i,)) for i in range(3)]
            t_rel.start()
            for t in t_cont:
                t.start()
            t_rel.join(timeout=10.0)
            for t in t_cont:
                t.join(timeout=10.0)

            assert not next_errors, f"concurrent release/reserve errors: {next_errors!r}"
            assert len(next_winners) == 1
            new_run, new_gens = next_winners[0]
            assert new_gens[k_t1] == win_gens[k_t1] + 1
            assert new_gens[k_t2] == win_gens[k_t2] + 1

            # 迟到的旧代释放必须被拒绝，且新持有者占用完好无损
            with engine.begin() as conn:
                stale_released = resources.release_claims(conn, win_run, win_gens)
                assert stale_released == {}
                owners_after = dict(
                    conn.execute(
                        sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                        .where(resource_claim.c.resource_key.in_([k_t1, k_t2]))
                    ).all()
                )
            assert owners_after == {k_t1: new_run, k_t2: new_run}

            # 4. 多连接继承（inherit）与并发新抢占（reserve）竞争：仅允许其一胜出，绝不破坏归属
            inh_run = f"run_inh_{suffix}"
            inh_exec = f"ex_inh_{suffix}"
            inh_rival = f"run_inh_rival_{suffix}"
            inh_job_id = f"job_inh_{suffix}"
            with engine.begin() as conn:
                inh_gens = resources.reserve(conn, inh_job_id, [k_inh_job, k_inh_tbl])
                _seed_fk_run(conn, inh_run, exec_id=inh_exec, claims=inh_gens)
                _seed_fk_run(conn, inh_rival)
                conn.execute(
                    resource_claim.update()
                    .where(resource_claim.c.resource_key.in_(inh_gens))
                    .values(crawl_run_id=inh_run, reason="innodb_inherit_seed")
                )
                # 模拟核实退出后先释放计算槽，保留业务表占用以待恢复继承
                resources.release_claims(conn, inh_run, {k_inh_job: inh_gens[k_inh_job]})
                inh_worker = conn.execute(sa.select(execution).where(execution.c.id == inh_exec)).one()

            inh_snap = {"job_id": inh_job_id, "resource_keys": sorted([k_inh_job, k_inh_tbl])}
            b3 = threading.Barrier(2)
            inh_outcome: list[str] = []
            inh_errors: list[BaseException] = []

            def _inheritor():
                b3.wait(timeout=10.0)
                for attempt in range(4):
                    try:
                        with engine.begin() as conn:
                            new_inh = resources.inherit(conn, inh_worker, inh_snap)
                            conn.execute(
                                resource_claim.update()
                                .where(resource_claim.c.resource_key == k_inh_job)
                                .values(crawl_run_id=inh_run, reason="innodb_inherited")
                            )
                        with guard:
                            inh_outcome.append(f"inherited:{new_inh[k_inh_tbl]}")
                        return
                    except resources.NotReady:
                        with guard:
                            inh_outcome.append("inherit_blocked")
                        return
                    except OperationalError as exc:
                        code = getattr(getattr(exc, "orig", None), "args", (None,))[0]
                        if code in (1213, 1205) and attempt < 3:
                            time.sleep(0.02 * (attempt + 1))
                            continue
                        with guard:
                            inh_errors.append(exc)
                        return
                    except BaseException as exc:
                        with guard:
                            inh_errors.append(exc)
                        return

            def _rival_reserver():
                b3.wait(timeout=10.0)
                for attempt in range(4):
                    try:
                        with engine.begin() as conn:
                            claimed = resources.reserve(conn, inh_job_id, [k_inh_job])
                            conn.execute(
                                resource_claim.update()
                                .where(resource_claim.c.resource_key == k_inh_job)
                                .values(crawl_run_id=inh_rival, reason="innodb_rival")
                            )
                        with guard:
                            inh_outcome.append(f"rival:{claimed[k_inh_job]}")
                        return
                    except resources.Busy:
                        with guard:
                            inh_outcome.append("rival_busy")
                        return
                    except OperationalError as exc:
                        code = getattr(getattr(exc, "orig", None), "args", (None,))[0]
                        if code in (1213, 1205) and attempt < 3:
                            time.sleep(0.02 * (attempt + 1))
                            continue
                        with guard:
                            inh_errors.append(exc)
                        return
                    except BaseException as exc:
                        with guard:
                            inh_errors.append(exc)
                        return

            t_inh = threading.Thread(target=_inheritor)
            t_riv = threading.Thread(target=_rival_reserver)
            t_inh.start()
            t_riv.start()
            t_inh.join(timeout=10.0)
            t_riv.join(timeout=10.0)

            assert not inh_errors, f"concurrent inherit/reserve errors: {inh_errors!r}"
            assert len(inh_outcome) == 2
            # 严格互斥：要么继承成功且对手 Busy，要么对手抢占计算槽成功且继承 NotReady
            with engine.connect() as conn:
                final_inh_owners = dict(
                    conn.execute(
                        sa.select(resource_claim.c.resource_key, resource_claim.c.crawl_run_id)
                        .where(resource_claim.c.resource_key.in_([k_inh_job, k_inh_tbl]))
                    ).all()
                )
            if any(o.startswith("inherited:") for o in inh_outcome):
                assert "rival_busy" in inh_outcome
                assert final_inh_owners == {k_inh_job: inh_run, k_inh_tbl: inh_run}
            else:
                assert "inherit_blocked" in inh_outcome
                assert any(o.startswith("rival:") for o in inh_outcome)
                assert final_inh_owners == {k_inh_job: inh_rival, k_inh_tbl: inh_run}

            # 5. R6 真实 InnoDB 并发门禁：diagnostics.process_one 与 access.logout（ON DELETE SET NULL）多轮 Barrier 竞争，零未捕获 1213 死锁
            from unittest.mock import patch as _patch
            from strider_console.dispatcher import diagnostics as _diag
            from strider_console.models import diagnostic_operation as _diag_op

            diag_run = f"run_diag_{suffix}"
            with engine.begin() as conn:
                _seed_fk_run(conn, diag_run, exec_id=f"ex_diag_{suffix}")
                diag_uid = access.create_account(
                    conn, f"s5_diag_{suffix}", "StrongPass_12345678!"
                )
                diag_admin_name = f"s5_diag_admin_{suffix}"
                access.create_account(
                    conn,
                    diag_admin_name,
                    "StrongPass_Admin_12345678!",
                    [(proj_id, "prod")],
                )
                diag_admin_tok = access.login(
                    conn, diag_admin_name, "StrongPass_Admin_12345678!"
                )["access_token"]
                diag_admin_sess = access.authenticate(
                    conn, f"Bearer {diag_admin_tok}", "member.grant"
                )
            for round_idx in range(10):
                with engine.begin() as conn:
                    access.set_role(conn, diag_admin_sess, proj_id, "prod", diag_uid, "operator")
                    tok = access.login(conn, f"s5_diag_{suffix}", "StrongPass_12345678!")["access_token"]
                    sess = access.authenticate(conn, f"Bearer {tok}", "diagnosis.read")
                    op_id = f"diag_{suffix}_{round_idx}"
                    conn.execute(
                        _diag_op.insert().values(
                            id=op_id,
                            crawl_run_id=diag_run,
                            account_id=sess.caller,
                            session_ref=sess.token_hash,
                            kind="uncertain",
                            state="PENDING",
                        )
                    )
                b_diag = threading.Barrier(2)
                diag_errs: list[BaseException] = []

                def _do_logout(s=sess):
                    try:
                        b_diag.wait(timeout=10.0)
                        with engine.begin() as c:
                            access.logout(c, s)
                    except BaseException as exc:
                        with guard:
                            diag_errs.append(exc)

                def _do_claim():
                    try:
                        b_diag.wait(timeout=10.0)
                        with _patch.object(_diag, "inspect_object", return_value=("DONE", "ok", {"items": []})):
                            _diag.process_one(engine, control=object())
                    except BaseException as exc:
                        with guard:
                            diag_errs.append(exc)

                t_lo = threading.Thread(target=_do_logout)
                t_cl = threading.Thread(target=_do_claim)
                t_lo.start()
                t_cl.start()
                t_lo.join(timeout=10.0)
                t_cl.join(timeout=10.0)
                assert not diag_errs, f"InnoDB logout/diagnostics race failed on round {round_idx}: {diag_errs!r}"
                with engine.connect() as conn:
                    st = conn.scalar(sa.select(_diag_op.c.state).where(_diag_op.c.id == op_id))
                assert st in ("DONE", "REJECTED")
        finally:
            with engine.begin() as conn:
                conn.execute(
                    resource_claim.update()
                    .where(resource_claim.c.resource_key.in_([k_t1, k_t2, k_inh_job, k_inh_tbl]))
                    .values(crawl_run_id=None, reason=None)
                )
    finally:
        engine.dispose()


def test_stage5_capture_identity_spoofing_protection_enriched_end_and_compose_env(tmp_path):
    """回归 P1/P2 风险复核修复：
    1. Worker stdout 伪造 control_run_id/execution_id/owner_epoch 必须被 Capture._emit 强制覆盖。
    2. 正常封口 end 必须携带 control_run_id 与 owner_epoch 以匹配 LokiReader，且 Reader.page 重连仍判 closed=True。
    3. inspect_journal_state 恢复 last_metric_sample，防止重启续采误报 metrics_missing。
    4. 生产 compose.yaml 正确透传 Loki / Alertmanager / Metrics / 派发硬隔离环境变量。
    """
    import yaml

    run_id = f"run_{uuid4().hex}"
    exec_id = f"ex_{uuid4().hex[:12]}"
    log_dir = tmp_path / "journal_spoof" / run_id / "2"
    log_dir.parent.mkdir(parents=True, exist_ok=True)
    journal = logs.Journal(log_dir, 65536, 4)
    cap = Capture(
        journal,
        64,
        execution_id=exec_id,
        owner_epoch=2,
        control_run_id=run_id,
        collector_source="docker_logs",
    )
    spoof_line = (
        'strider.event {"message":"attempt spoof","level":"INFO",'
        '"control_run_id":"run_00000000000000000000000000000000",'
        '"execution_id":"ex_victim","owner_epoch":999}\n'
    ).encode("utf-8")
    metric_line = b'strider.metric.json {"sample":7,"succeeded":10,"failed":0,"ready":1}\n'
    cap.drain("stdout", io.BytesIO(spoof_line + metric_line))
    cap.drain("stderr", io.BytesIO(b""))
    cap.persist()

    # 校验落盘 JSONL：每条事件（含 log、gap、metric、end）均被强制绑定真实运行身份
    lines = [json.loads(raw) for raw in (log_dir / "1.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [ev["type"] for ev in lines] == ["log", "gap", "metric", "gap", "end"]
    for ev in lines:
        assert ev["control_run_id"] == run_id
        assert ev["execution_id"] == exec_id
        assert ev["owner_epoch"] == 2
    assert lines[0]["message"] == "attempt spoof"

    # inspect_journal_state 准确识别封口与末次指标序号
    st = logs.inspect_journal_state(log_dir)
    assert st["sealed"] is True
    assert st["last_metric_sample"] == 7

    # 重启续采恢复 initial_metric_sequence=7 后接收样本 #8，不应误报 metrics_missing
    resume_dir = tmp_path / "journal_resume" / run_id / "2"
    resume_dir.parent.mkdir(parents=True, exist_ok=True)
    cap2 = Capture(
        logs.Journal(resume_dir, 65536, 4),
        64,
        execution_id=exec_id,
        owner_epoch=2,
        control_run_id=run_id,
        initial_event_seq=st["last_seq"],
        initial_metric_sequence=st["last_metric_sample"],
    )
    cap2.drain("stdout", io.BytesIO(b'strider.metric.json {"sample":8,"succeeded":12,"failed":0,"ready":0}\nstrider.metrics.end 8\n'))
    cap2.drain("stderr", io.BytesIO(b""))
    cap2.persist()
    resumed_events = [
        json.loads(raw) for raw in (resume_dir / "1.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert [ev["type"] for ev in resumed_events] == ["metric", "end"]
    assert resumed_events[0]["sample"] == 8

    # Reader.page 首次读取与 EOF 后重连均正确识别 closed=True
    reader = logs.Reader(log_dir, exec_id, 2)
    p1 = reader.page(None, 100)
    assert p1["closed"] is True
    p2 = reader.page(p1["next_cursor"], 100)
    assert p2["closed"] is True
    assert "gap" not in p2

    # 校验生产 compose.yaml 透传阶段 2/3 新增环境变量
    compose = yaml.safe_load(
        (REPO_ROOT / "deploy" / "production" / "compose.yaml").read_text(encoding="utf-8")
    )
    web_env = compose["services"]["web"]["environment"]
    disp_env = compose["services"]["dispatcher"]["environment"]
    for key in ("CONSOLE_LOKI_URL", "CONSOLE_LOKI_TOKEN", "CONSOLE_LOKI_TENANT"):
        assert key in web_env
    for key in (
        "CONSOLE_ALERT_FORMAT",
        "CONSOLE_PUBLIC_URL",
        "CONSOLE_METRICS_BIND",
        "CONSOLE_DISPATCH_STOP_WORKERS",
        "CONSOLE_DISPATCH_MAX_QUEUED_TASKS",
        "CONSOLE_DISPATCH_IO_DEADLINE_SEC",
    ):
        assert key in disp_env


def test_p3_canonical_claim_lock_order_and_scheduler_deadlock_retry(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """P3-3 回归：
    1. BatchSpider 混合键集下，reserve / locked_claims / release_claims 的 SQL 加锁顺序完全一致。
    2. scheduler.tick() 遇 InnoDB 1213 瞬时死锁时有界重试并继续推进后续候选作业。
    """
    from datetime import UTC, datetime, timedelta
    from unittest.mock import patch

    from strider_console.models import schedule
    from strider_console.scheduler import tick

    job_k = resources.job_slot("job_batch_1")
    tbl_k = resources.mysql_key("srv_1", "db_1", "orders_batch")
    part_k = resources.mysql_partition_key("srv_1", "db_1", "orders_batch", "dt", 20261215)
    batch_k = json.dumps(["batch", "srv_1", "db_1", "coord_1", "daily"], separators=(",", ":"))
    keys = [batch_k, part_k, tbl_k, job_k]

    # 校验规范排序：job(0) < mysql(1) < mysql_partition(2) < batch(3)
    expected_order = [job_k, tbl_k, part_k, batch_k]
    assert sorted(keys, key=resources.claim_lock_order) == expected_order

    observed_sql_keys: list[str] = []

    @sa.event.listens_for(console_engine, "before_cursor_execute")
    def _capture(_conn, _cursor, statement, parameters, _ctx, _many):
        if "resource_claim" not in statement:
            return
        vals = parameters if isinstance(parameters, (list, tuple)) else (parameters.values() if isinstance(parameters, dict) else ())
        for v in vals:
            if isinstance(v, str) and v in keys:
                observed_sql_keys.append(v)

    def _first_seen_order(seq: list[str]) -> list[str]:
        out: list[str] = []
        for item in seq:
            if item not in out:
                out.append(item)
        return out

    try:
        # 1a. reserve() 首次加锁顺序（预占 job + mysql 锚点 + batch）
        reserve_keys = [batch_k, tbl_k, job_k]
        observed_sql_keys.clear()
        with console_engine.begin() as conn:
            gens = resources.reserve(conn, "job_batch_1", reserve_keys)
            for k in reserve_keys:
                conn.execute(
                    resource_claim.update()
                    .where(resource_claim.c.resource_key == k)
                    .values(crawl_run_id="cr_lock_order_1", reason="batch_test")
                )
        assert _first_seen_order(observed_sql_keys) == [job_k, tbl_k, batch_k]

        # 1b. locked_claims() 加锁顺序必须与 reserve() 完全一致
        observed_sql_keys.clear()
        with console_engine.begin() as conn:
            locked = resources.locked_claims(conn, [batch_k, tbl_k, job_k])
        assert set(locked) == {job_k, tbl_k, batch_k}
        assert _first_seen_order(observed_sql_keys) == [job_k, tbl_k, batch_k]

        # 1c. release_claims() 加锁顺序必须与 reserve() 完全一致
        observed_sql_keys.clear()
        with console_engine.begin() as conn:
            rel = resources.release_claims(conn, "cr_lock_order_1", {batch_k: gens[batch_k], tbl_k: gens[tbl_k], job_k: gens[job_k]})
        assert set(rel) == {job_k, tbl_k, batch_k}
        assert _first_seen_order(observed_sql_keys) == [job_k, tbl_k, batch_k]
    finally:
        sa.event.remove(console_engine, "before_cursor_execute", _capture)

    # 2. 验证 scheduler.tick() 在首轮命中 MySQL 1213 死锁后有界重试成功且推进全部候选作业
    pub_root = tmp_path / "pub_dl"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("s5_dl_biz")
    p1 = _setup_local_project(
        console_engine, pub_root, biz_redis, project_id="s5_dl1", entry="dl_a", table="dl_tbl_a", dataset_id="ds_dl"
    )
    p2 = _setup_local_project(
        console_engine, pub_root, biz_redis, project_id="s5_dl2", entry="dl_b", table="dl_tbl_b", dataset_id="ds_dl"
    )
    due = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=3)
    with console_engine.begin() as conn:
        j1 = schedules.create_job(
            conn, p1["op_sess"], {"project_id": "s5_dl1", "environment": "prod", "entry": "dl_a", "expected_default_revision": 1}
        )[0]["job_id"]
        j2 = schedules.create_job(
            conn, p2["op_sess"], {"project_id": "s5_dl2", "environment": "prod", "entry": "dl_b", "expected_default_revision": 1}
        )[0]["job_id"]
        for idx, jid in enumerate((j1, j2), start=1):
            conn.execute(
                schedule.insert().values(
                    id=f"sch_dl_{idx}",
                    job_id=jid,
                    environment="prod",
                    cron="0 0 * * *",
                    timezone="UTC",
                    catch_up_minutes=30,
                    enabled=True,
                    revision=1,
                    next_at=due,
                )
            )

    from strider_console import scheduler as sched_mod

    orig_advance = sched_mod._advance
    attempts = {"j1": 0}

    def _flaky_advance(conn, job_id):
        if job_id == j1 and attempts["j1"] == 0:
            attempts["j1"] += 1
            raise sa.exc.OperationalError("UPDATE", {}, Exception(1213, "Deadlock found when trying to get lock"))
        return orig_advance(conn, job_id)

    with patch.object(sched_mod, "_advance", side_effect=_flaky_advance):
        res = tick(console_engine)
    assert attempts["j1"] == 1
    assert len(res) == 2
    assert {r["job_id"] for r in res} == {j1, j2}


def test_p3_runtime_latency_histograms_and_run_deeplink_route(console_engine, redis_factory, tmp_path, monkeypatch):
    _check_histograms_and_deeplink(console_engine, redis_factory, tmp_path, monkeypatch, None)


@pytest.mark.skipif(not os.getenv("CONSOLE_C06_MYSQL_SOCKET"), reason="需独占 MySQL 验证真实业务读取")
def test_mysql_runtime_latency_histograms_and_run_deeplink_route(console_engine, redis_factory, tmp_path, monkeypatch):
    with transaction_store() as store:
        _check_histograms_and_deeplink(console_engine, redis_factory, tmp_path, monkeypatch, store)


def _check_histograms_and_deeplink(console_engine, redis_factory, tmp_path, monkeypatch, histogram_store):
    """P3-1 + P3-2 回归：
    1. 真实 scheduler.tick + dispatcher.cycle (START 确认 -> STOP 确认 -> 退出核实) 驱动全部 4 个延迟直方图产生真实观测计数。
    2. Flask 托管 frontend/dist 时 /runs/<crawl_run_id> 返回 SPA index.html，非法路径返回 404。
    """
    from datetime import UTC, datetime, timedelta

    from strider import control as strider_control
    from strider.control import LocalExitProof
    from strider.control.models import RunStatus

    from strider_console.adapters.strider.dispatch import Control
    from strider_console.dispatcher import cycle
    from strider_console.metrics import RuntimeMetrics
    from strider_console.models import schedule
    from strider_console.services import stops

    pub_root = tmp_path / "pub_hist"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    ctrl_redis = redis_factory("s5_hist_ctrl")
    biz_redis = redis_factory("s5_hist_biz")

    if histogram_store:
        mysql = histogram_store.route["business"]["mysql"]
        instance = histogram_store.server
    else:
        # 无专用业务库时只替换空表读取。Redis 准入、START、STOP 和指标仍走真实入口。
        from collections import Counter

        from strider_console.adapters.strider import evidence

        def empty_storage(_engine, snapshot, **kwargs):
            sink, = snapshot["deployment"]["sink_targets"]
            return {"inputs": {sink: {"receipts": Counter(), "commits": []}}, "gaps": [], "failures": []}

        # v2 首发使用 F11，不再经过结算的 storage_observation。保留真实 Redis 视图和准入判定。
        from unittest.mock import Mock
        from strider.exact_view import exact_view
        from strider_console.adapters.strider import admission

        def queue_view(run, *, receipt_store, sink_ids, **options):
            assert len(sink_ids) == 1
            return exact_view(run, **options)

        monkeypatch.setattr(admission, "_reader", lambda config: Mock())
        monkeypatch.setattr(admission, "_verify_storage", lambda *args: None)
        monkeypatch.setattr(admission, "exact_view", queue_view)
        monkeypatch.setattr(evidence, "storage_observation", empty_storage)
        mysql = {"database": "s5_db"}
        instance = "mysql_srv_s5"
    env = _setup_local_project(
        console_engine, pub_root, biz_redis, project_id="s5_hist", entry="hist_sync", table="orders",
        mysql_instance=instance, mysql_db=mysql["database"],
    )
    due = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=2)
    with console_engine.begin() as conn:
        job_id = schedules.create_job(
            conn,
            env["op_sess"],
            {"project_id": "s5_hist", "environment": "prod", "entry": "hist_sync", "expected_default_revision": 1},
        )[0]["job_id"]
        conn.execute(
            schedule.insert().values(
                id="sch_hist_1",
                job_id=job_id,
                environment="prod",
                cron="0 0 * * *",
                timezone="UTC",
                catch_up_minutes=30,
                enabled=True,
                revision=1,
                next_at=due,
            )
        )

    route = {
        "backend": "local",
        "control_ref": env["control_ref"],
        "namespace": env["namespace"],
        "release_id": env["build_id"],
        "image_digest": env["digest"],
        "config_revision": "cfg_s5",
        "binding_revision": "bind_s5",
        "registry": env["registry"],
        "ready": True,
        "terminal_retention_seconds": 3600,
        "redis": ctrl_redis.endpoint,
        "business": {
            "redis": biz_redis.endpoint,
            "mysql": mysql,
        },
    }
    ctrl = Control({env["target_id"]: route})
    rm = RuntimeMetrics()

    # 1. cycle(startup=True) 触发到期计划（schedule_due_lag）+ 派发并确认 START（dispatch_start_confirm）
    cycle(console_engine, ctrl, startup=True, run_scheduler=True, runtime_metrics=rm)
    with console_engine.connect() as conn:
        ex_row = conn.execute(sa.select(execution)).one()
    run_id = ex_row.crawl_run_id

    # 2. 写入模拟运行态 -> 提交 STOP -> cycle 确认 STOP（stop_request_to_confirm）
    now_ts = time.time()
    with ctrl_redis.client(decode_responses=False) as r:
        store = strider_control.RedisRunStore(r, ex_row.namespace)
        rec = store.get(ex_row.control_run_id)
        assert rec is not None
        rec.status = RunStatus.RUNNING
        rec.owner_epoch = 1
        rec.activation_stage = "activated"
        rec.execution_backend = "local_process"
        rec.host_id = "host-hist"
        rec.supervisor_id = "sup-hist"
        rec.pid = 9001
        rec.execution_ref = "pid:9001"
        rec.process_birth_time = now_ts - 3.0
        rec.launch_pending = False
        store.save(rec)
    stops.submit(console_engine, env["op_sess"], run_id)
    cycle(console_engine, ctrl, startup=True, run_scheduler=False, runtime_metrics=rm)

    # 3. 写入可信退出证明 -> cycle 核实退出（stop_confirm_to_exit）
    with ctrl_redis.client(decode_responses=False) as r:
        store = strider_control.RedisRunStore(r, ex_row.namespace)
        rec = store.get(ex_row.control_run_id)
        assert rec is not None
        rec.status = RunStatus.STOPPED
        rec.owner_epoch = 1
        rec.termination_unverified = False
        rec.exit_code = 0
        rec.finished_at = time.time()
        rec.exit_proof = LocalExitProof(
            run_id=ex_row.control_run_id,
            owner_epoch=1,
            supervisor_id="sup-hist",
            host_id="host-hist",
            execution_ref="pid:9001",
            pid=9001,
            process_birth_time=rec.process_birth_time,
            exit_code=0,
            observed_at=rec.finished_at,
            source="local_process.poll",
        )
        store.save(rec)
    cycle(console_engine, ctrl, startup=True, run_scheduler=False, runtime_metrics=rm)

    metrics_text = collect_platform_metrics(console_engine, runtime_metrics=rm)
    for metric_name in (
        "strider_schedule_due_lag_seconds_count",
        "strider_dispatch_start_confirm_seconds_count",
        "strider_stop_request_to_confirm_seconds_count",
        "strider_stop_confirm_to_exit_seconds_count",
    ):
        match = re.search(rf"^{metric_name}(?:\{{[^}}]*\}})?\s+([0-9]+)$", metrics_text, re.MULTILINE)
        assert match is not None and int(match.group(1)) >= 1, f"{metric_name} 未采集到真实打点:\n{metrics_text}"

    # 4. 验证 Alertmanager generatorURL 对应的 /runs/<run_id> 前端直达路由
    monkeypatch.setattr("strider_console.api.platform_engine", lambda: console_engine)
    monkeypatch.setenv("CONSOLE_UI_ROOT", str(REPO_ROOT / "frontend" / "dist"))
    app = create_app()
    client = app.test_client()
    ok_resp = client.get(f"/runs/{run_id}")
    assert ok_resp.status_code == 200
    assert b"Strider Console" in ok_resp.data
    assert client.get("/runs/bad$id!").status_code == 404


