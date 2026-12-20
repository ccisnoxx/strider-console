"""阶段 3 回归与验收测试：结构化遥测 SDK、去重增量累计、Prometheus exporter、Journal GC、授权 LokiReader 与 Alertmanager 适配。"""

from __future__ import annotations

import io
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
import yaml

from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.api import create_app
from strider_console.dispatcher import __main__ as dispatcher_main
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker
from strider_console.dispatcher.__main__ import _requires_metrics_token
from strider_console.io_deadline import remaining_io_timeout
from strider_console.metrics import (
    FORBIDDEN_LABELS,
    MetricsServer,
    PrometheusTextBuilder,
    RuntimeMetrics,
    collect_platform_metrics,
)
from strider_console.models import (
    alert_notification,
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    execution_node,
    job,
    project,
    release,
    resource_claim,
    trigger_record,
)
from strider_console.node_agent import NodeAgent, NodeConfig
from strider_console.services import access, alerts, logs
from strider_console.telemetry import (
    PeriodicMetricSampler,
    TelemetryEmitter,
    TelemetryIdentity,
    TelemetryLogHandler,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_p0_metrics_auth_and_telemetry_bounds():
    assert _requires_metrics_token("0.0.0.0") is True
    assert _requires_metrics_token("127.0.0.1") is False
    assert _requires_metrics_token("::1") is False

    buf = io.StringIO()
    emitter = TelemetryEmitter(stream=buf)
    payload = emitter.emit_event(
        "test.large",
        "safe",
        fields={
            "nested": {"cookie": "secret-cookie", "value": "x" * 2000},
            "rows": list(range(100)),
        },
    )
    assert "cookie" not in payload["fields"]["nested"]
    assert len(buf.getvalue().encode("utf-8")) <= 64 * 1024

    emitter.emit_event("test.huge", "safe", fields={"body": "x" * (128 * 1024)})
    assert len(buf.getvalue().splitlines()[-1].encode("utf-8")) <= 64 * 1024


def test_maintenance_runtime_metrics_projection():
    runtime = RuntimeMetrics()
    runtime.record_maintenance_start("maint:diagnostics", timestamp=100.0)
    runtime.record_maintenance_finish("maint:diagnostics", success=False, timestamp=101.0)
    runtime.record_maintenance_start("maint:diagnostics", timestamp=102.0)
    runtime.record_maintenance_finish("maint:diagnostics", success=False, timestamp=103.0)
    runtime.record_maintenance_finish("maint:diagnostics", success=True, timestamp=104.0)

    snapshot = runtime.maintenance_snapshot()
    assert snapshot["maint:diagnostics"]["last_started_ts"] == 102.0
    assert snapshot["maint:diagnostics"]["last_success_ts"] == 104.0
    assert snapshot["maint:diagnostics"]["last_error_ts"] == 103.0
    assert snapshot["maint:diagnostics"]["consecutive_failures"] == 0


def test_maintenance_queue_depth_and_oldest_lag_are_bounded():
    entered = [threading.Event(), threading.Event()]
    release = threading.Event()
    policy = DispatchPolicy(max_workers=2, stop_workers=1, maintenance_workers=2, maintenance_max_queued=1)
    tracker = RouteTracker(policy)

    def blocking(index):
        entered[index].set()
        release.wait(timeout=3.0)

    try:
        assert tracker.submit_maintenance("maint:block-1", lambda: blocking(0))[1] is None
        assert tracker.submit_maintenance("maint:block-2", lambda: blocking(1))[1] is None
        assert all(event.wait(timeout=2.0) for event in entered)
        assert tracker.submit_maintenance("maint:queued", lambda: None)[1] is None

        snapshot = tracker.pool_snapshot()["maintenance"]
        assert snapshot["running"] == 2
        assert snapshot["queued"] == 1
        assert snapshot["queued_oldest_age_seconds"] >= 0.0
    finally:
        release.set()
        tracker.close(wait=True)


def test_maintenance_timeout_exports_failure_metrics(console_engine):
    policy = DispatchPolicy(
        max_workers=2,
        stop_workers=1,
        maintenance_workers=2,
        maintenance_max_queued=4,
        maintenance_io_deadline_sec=0.01,
    )
    tracker = RouteTracker(policy)
    runtime_metrics = RuntimeMetrics()

    def slow_deadline_task(_engine, _control):
        time.sleep(0.03)
        remaining_io_timeout(1.0, minimum=0.001)

    try:
        with patch.object(dispatcher_main, "process_one", side_effect=slow_deadline_task), \
             patch.object(dispatcher_main, "process_recovery", return_value=None), \
             patch.object(dispatcher_main, "process_auto_recovery", return_value=None), \
             patch.object(dispatcher_main, "process_manual_review", return_value=None), \
             patch.object(dispatcher_main, "rollup_runs", return_value=None):
            result = dispatcher_main.dispatch_maintenance(
                MagicMock(),
                MagicMock(),
                tracker,
                runtime_metrics=runtime_metrics,
            )
            assert result["maint:diagnostics"] == "submitted"
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                state = runtime_metrics.maintenance_snapshot().get("maint:diagnostics", {})
                if state.get("consecutive_failures") == 1:
                    break
                time.sleep(0.01)

        text = collect_platform_metrics(
            console_engine,
            tracker=tracker,
            runtime_metrics=runtime_metrics,
            now=time.time(),
        )

        def metric_value(prefix: str) -> float:
            line = next(line for line in text.splitlines() if line.startswith(prefix))
            return float(line.rsplit(" ", 1)[1])

        assert metric_value(
            'strider_maintenance_task_consecutive_failures{task="maint:diagnostics"}'
        ) == 1
        started = metric_value(
            'strider_maintenance_task_last_started_timestamp_seconds{task="maint:diagnostics"}'
        )
        errored = metric_value(
            'strider_maintenance_task_last_error_timestamp_seconds{task="maint:diagnostics"}'
        )
        assert started > 0
        assert errored > started
        assert metric_value(
            'strider_maintenance_task_last_success_timestamp_seconds{task="maint:diagnostics"}'
        ) == 0
    finally:
        tracker.close(wait=True)


def test_telemetry_sdk_emitter_handler_sampler_and_deduplicated_worker_deltas(tmp_path):
    # 1. SDK 发射：TelemetryIdentity.from_env + TelemetryEmitter + TelemetryLogHandler + PeriodicMetricSampler
    ident = TelemetryIdentity.from_env(
        {
            "STRIDER_PROJECT_ID": "shop",
            "STRIDER_ENVIRONMENT": "prod",
            "STRIDER_DEPLOYMENT_ID": "dep_shop_1",
            "STRIDER_NODE_ID": "node-1",
            "STRIDER_CRAWL_RUN_ID": "cr_001",
            "STRIDER_EXECUTION_ID": "exec_001",
            "STRIDER_CONTROL_RUN_ID": "run_" + "1" * 32,
            "STRIDER_OWNER_EPOCH": "2",
        }
    )
    buf = io.StringIO()
    emitter = TelemetryEmitter(ident, stream=buf)
    emitter.emit_event(
        "sink.flush",
        "flushed batch https://user:secret@host/path",
        component="pipeline",
        fields={"rows": 50, "api_token": "should-be-dropped"},
        trace_id="trace_abc_01",
        commit_id="c" * 32,
        evidence_ref="INC-100",
    )

    logger = logging.getLogger("test.strider.telemetry.sdk")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    handler = TelemetryLogHandler(emitter)
    logger.addHandler(handler)
    try:
        logger.warning("retry scheduled", extra={"event": "req.retry", "fields": {"attempt": 2}})
    finally:
        logger.removeHandler(handler)

    ticks = [
        {"succeeded": 5, "failed": 1, "ready": 10},
        {"succeeded": 12, "failed": 2, "ready": 4},
        {"succeeded": 12, "failed": 2, "ready": 0},
    ]
    idx = [0]

    def _collect():
        if idx[0] >= len(ticks):
            raise RuntimeError("transient read error")
        item = ticks[idx[0]]
        idx[0] += 1
        return item

    sampler = PeriodicMetricSampler(emitter, _collect, interval_sec=10.0)
    assert sampler.sample_once() is True
    assert sampler.sample_once() is True
    assert sampler.sample_once() is True
    assert sampler.sample_once() is False  # 异常转为 unavailable 缺口，不抛异常中断 Worker
    sampler.stop(final_sample=False)

    # 2. 通过 DockerLoggingBackend 采集两轮短生命周期 Worker，验证结构化字段安全投影与按执行去重增量统计
    log_root = tmp_path / "logs"
    backend = DockerLoggingBackend("strider-worker:test", log_root, node_id="node-1")

    def _run_worker(run_id: str, lines: bytes):
        out_r, out_w = os.pipe()
        err_r, err_w = os.pipe()
        backend._log_stream_factory = lambda _ref: (os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb"))
        with patch(
            "strider.control.DockerExecutionBackend.spawn",
            return_value=SimpleNamespace(execution_ref=f"docker:{run_id}"),
        ):
            backend.spawn(
                run_id=run_id,
                owner_epoch=1,
                target="shop:build",
                bootstrap_envelope={},
                activation_token="t",
                activation_timeout_seconds=10.0,
                env={},
            )
        with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb") as ew:
            ow.write(lines)
        assert backend.flush(timeout=3.0) is True

    run_1 = "run_" + "1" * 32
    run_2 = "run_" + "2" * 32
    _run_worker(run_1, buf.getvalue().encode("utf-8"))

    # 第二个短生命周期 Worker 计数从 0 重置为 3 -> 7
    buf2 = io.StringIO()
    e2 = TelemetryEmitter(TelemetryIdentity(project="shop"), stream=buf2)
    e2.emit_metric(succeeded=3, failed=0, ready=4)
    e2.emit_metric(succeeded=7, failed=1, ready=0)
    e2.end_metrics()
    _run_worker(run_2, buf2.getvalue().encode("utf-8"))

    page1 = logs.serve_node_logs(
        log_root,
        control_run_id=run_1,
        execution_id="exec_001",
        owner_epoch=1,
        cursor=None,
        limit=50,
        node_id="node-1",
    )
    assert page1["closed"] is True
    ev_flush = next(e for e in page1["events"] if e.get("event") == "sink.flush")
    assert ev_flush["project"] == "shop"
    assert ev_flush["environment"] == "prod"
    assert ev_flush["trace_id"] == "trace_abc_01"
    assert ev_flush["commit_id"] == "c" * 32
    assert ev_flush["evidence_ref"] == "INC-100"
    assert ev_flush["fields"] == {"rows": 50}  # api_token 被过滤
    assert "secret" not in ev_flush["message"]
    assert any(e.get("event") == "req.retry" and e.get("level") == "WARNING" for e in page1["events"])
    assert any(e["type"] == "gap" and e["reason"] == "metrics_unavailable" for e in page1["events"])

    # 去重增量验证：Worker 1 最终 12/2 + Worker 2 最终 7/1 = 19/3（绝非重复相加 5+12+12+3+7=39）
    stats = backend.telemetry_snapshot()
    assert stats["worker_requests_succeeded_total"] == 19
    assert stats["worker_requests_failed_total"] == 3
    assert stats["last_sample_timestamp"] is not None


def test_prometheus_exporter_cardinality_guard_platform_metrics_and_http_server(console_engine, tmp_path):
    # 1. 低基数护栏：高基数标签必须直接拒绝
    builder = PrometheusTextBuilder()
    for bad in ("crawl_run_id", "execution_id", "request_id", "trace_id", "url"):
        assert bad in FORBIDDEN_LABELS
        with pytest.raises(ValueError, match="禁止高基数指标标签"):
            builder.add_metric("strider_bad_metric", "gauge", "bad", [({bad: "x"}, 1)])

    # 2. 写入平台表数据 + RouteTracker + RuntimeMetrics + 节点心跳，校验全维度 Prometheus 文本输出
    now_dt = datetime.now(UTC).replace(tzinfo=None)
    older_dt = now_dt - timedelta(seconds=90)
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="obsp", repository="https://example.com/obsp.git"))
        conn.execute(
            release.insert().values(
                id="rel_obs_1",
                project_id="obsp",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "1" * 64,
                manifest="apiVersion: strider.console/v1",
                registry={"s": "m:f"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_obs_1",
                project_id="obsp",
                release_id="rel_obs_1",
                environment="prod",
                pool="pool_1",
                control_ref="ctrl_obs",
                namespace="obsp:prod:rel_obs_1:pool_1:dep_obs_1",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_obs_1",
                project_id="obsp",
                deployment_id="dep_obs_1",
                revision=1,
                entry="s",
                parameters={},
                mutex_rules=[],
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="tr_obs_1",
                job_id="job_obs_1",
                trigger_key="k1",
                source="schedule",
                caller="scheduler",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={},
                created_at=older_dt,
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id="cr_obs_1",
                trigger_id="tr_obs_1",
                runtime_run_id="run_" + "a" * 32,
                snapshot={
                    "crawl_run_id": "cr_obs_1",
                    "project_id": "obsp",
                    "deployment": {"environment": "prod"},
                },
                acceptance_status="PENDING",
                created_at=older_dt,
            )
        )
        conn.execute(
            execution.insert().values(
                id="exec_obs_1",
                crawl_run_id="cr_obs_1",
                control_run_id="run_" + "a" * 32,
                role="seeder",
                slot=0,
                attempt=1,
                control_ref="ctrl_obs",
                namespace="obsp:prod:rel_obs_1:pool_1:dep_obs_1",
                desired_state="STOP",
                control_status="succeeded",
                exit_status="VERIFIED",
                owner_epoch=1,
                observed_at=older_dt,
                created_at=older_dt,
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                id="out_start_1",
                execution_id="exec_obs_1",
                action="START",
                request_digest="d" * 64,
                phase="PENDING",
                created_at=older_dt,
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                id="out_stop_1",
                execution_id="exec_obs_1",
                action="STOP",
                request_digest="d" * 64,
                phase="UNKNOWN",
                created_at=older_dt,
            )
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key='["node","obsp","prod","pool_1","node_1",0]',
                crawl_run_id="cr_obs_1",
                generation=1,
                reason="in_flight",
            )
        )
        conn.execute(
            execution_node.insert().values(
                project_id="obsp",
                environment="prod",
                pool="pool_1",
                node_id="node_1",
                capacity=4,
                accepting=True,
            )
        )
        conn.execute(
            alert_notification.insert().values(
                job_id="job_obs_1",
                environment="prod",
                reason="run_failed",
                attempts=2,
                payload={"event_id": "ev1", "checked_at": older_dt.isoformat() + "Z"},
            )
        )

    pub_root = tmp_path / "pub"
    hb_dir = pub_root / "live" / "dep_obs_1" / "nodes" / "node_1"
    hb_dir.mkdir(parents=True)
    now_ts = time.time()
    (hb_dir / "status.json").write_text(
        json.dumps({"observed_at": int(now_ts - 7)}), encoding="utf-8"
    )

    policy = DispatchPolicy(max_workers=2, stop_workers=2, route_failure_threshold=1)
    tracker = RouteTracker(policy)
    rt_metrics = RuntimeMetrics()
    rt_metrics.record_scheduler_tick(now_ts)
    rt_metrics.schedule_due_lag.observe(0.3)
    rt_metrics.stop_request_to_confirm.observe(0.15)
    try:
        route = ("ctrl_obs", "obsp:prod:rel_obs_1:pool_1:dep_obs_1")
        assert tracker.try_acquire(route, item_id="x1") is True
        tracker.release(route, transport_failed=True, item_id="x1")

        server = MetricsServer(
            host="127.0.0.1",
            port=0,
            token="prom-token-1",
            collector=lambda: collect_platform_metrics(
                console_engine,
                tracker=tracker,
                publications_root=pub_root,
                runtime_metrics=rt_metrics,
                now=now_ts,
            ),
        )
        server.start()
        try:
            with pytest.raises(urllib.error.HTTPError) as unauth:
                urllib.request.urlopen(f"{server.base_url}/metrics", timeout=3)
            assert unauth.value.code == 401

            req = urllib.request.Request(
                f"{server.base_url}/metrics",
                headers={"Authorization": "Bearer prom-token-1"},
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                assert resp.status == 200
                assert "text/plain" in resp.headers.get("Content-Type", "")
                text = resp.read().decode("utf-8")
        finally:
            server.stop()
    finally:
        tracker.close(wait=True)

    assert 'strider_triggers_total{decision="ACCEPTED",source="schedule"} 1' in text
    assert "strider_dispatch_pending_count 1" in text
    assert "strider_dispatch_pending_oldest_age_seconds " in text
    assert "strider_stop_pending_count 1" in text
    assert 'strider_dispatch_pool_workers{pool="stop"} 2' in text
    assert "strider_maintenance_queue_depth 0" in text
    assert "strider_maintenance_queue_lag_seconds 0" in text
    assert 'strider_route_backed_off_count{control_ref="ctrl_obs"} 1' in text
    assert "strider_runs_exited_unsettled 1" in text
    assert "strider_cooperation_groups_waiting 1" in text
    assert "strider_resource_claims_held 1" in text
    assert 'strider_node_slots_total{environment="prod",pool="pool_1"} 4' in text
    assert 'strider_node_slots_used{environment="prod",pool="pool_1"} 1' in text
    assert 'strider_node_heartbeat_max_age_seconds{deployment="dep_obs_1"} ' in text
    assert "strider_alert_outbox_pending 1" in text
    assert "strider_alert_outbox_failed_attempts_total 2" in text
    assert 'strider_schedule_due_lag_seconds_bucket{le="0.5"} 1' in text
    assert "cr_obs_1" not in text and "exec_obs_1" not in text


def test_journal_gc_skips_active_writers_and_node_agent_exposes_metrics(redis_factory, tmp_path):
    log_root = tmp_path / "logs"
    run_active = "run_" + "a" * 32
    run_old = "run_" + "b" * 32
    run_mid = "run_" + "c" * 32
    run_new = "run_" + "d" * 32

    now_ts = time.time()

    def _write_seg(run_id: str, payload_size: int, mtime: float):
        d = logs.directory(log_root, run_id, 1, node_id="node_gc")
        j = logs.Journal(d, 1048576, 5)
        with j.writing():
            j.emit({"type": "log", "message": "x" * payload_size})
        for f in d.iterdir():
            os.utime(f, (mtime, mtime))
        os.utime(d, (mtime, mtime))
        return d

    d_old = _write_seg(run_old, 1000, now_ts - 7200)
    d_mid = _write_seg(run_mid, 1000, now_ts - 600)
    d_new = _write_seg(run_new, 1000, now_ts - 60)

    d_active = logs.directory(log_root, run_active, 1, node_id="node_gc")
    j_active = logs.Journal(d_active, 1048576, 5)
    with j_active.writing():
        j_active.emit({"type": "log", "message": "a" * 1000})
        # 持有活跃写锁期间触发 GC：过期目录与超预算旧目录被清理，活跃目录绝不被删除！
        res = logs.prune_node_journals(
            log_root,
            max_age_seconds=3600,
            max_total_bytes=2200,
            now=now_ts,
        )
    assert res["skipped_active"] == 1
    assert res["removed_dirs"] == 2
    assert d_active.is_dir()
    assert not d_old.is_dir()
    assert not d_mid.is_dir()
    assert d_new.is_dir()

    # 验证 NodeAgent 的 /metrics 端点受 Bearer 保护且暴露节点遥测指标
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    ctrl_redis = redis_factory("obs_na_ctrl")
    biz_redis = redis_factory("obs_na_biz")
    from tests.test_node_agent import _prepare_remote_publication

    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="namet", entry="na_sync", target_id="dep_namet_1"
    )
    cfg = NodeConfig(
        node_id="node_gc",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="strider-worker:test",
        capacity=3,
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        log_proxy_token="node-metrics-tok",
        checks=meta["checks"],
        reconcile_on_start=False,
    )
    agent = NodeAgent(cfg)
    agent.start(start_supervisor=False)
    try:
        with pytest.raises(urllib.error.HTTPError) as unauth:
            urllib.request.urlopen(f"{agent.proxy.base_url}/metrics", timeout=3)
        assert unauth.value.code == 401

        req = urllib.request.Request(
            f"{agent.proxy.base_url}/metrics",
            headers={"Authorization": "Bearer node-metrics-tok"},
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            assert resp.status == 200
            body = resp.read().decode("utf-8")
        assert 'strider_node_agent_capacity{node="node_gc"} 3' in body
        assert 'strider_telemetry_journal_dirs{node="node_gc"} 2' in body
        assert 'strider_worker_requests_succeeded_total{node="node_gc"} 0' in body
        # 未收到过采样时绝不补零暴露 last_sample_timestamp_seconds
        assert "strider_telemetry_last_sample_timestamp_seconds" not in body
    finally:
        agent.stop()


def test_authorized_loki_reader_enforces_rbac_pagination_and_safe_logql(
    console_engine, tmp_path, monkeypatch
):
    run_id = "cr_" + "7" * 32
    exec_id = "exec_" + "8" * 32
    ctrl_id = "run_" + "9" * 32
    loki_token = "loki-read-secret"
    seen_queries: list[dict] = []

    loki_values = [
        [
            "1700000100000000000",
            json.dumps(
                {
                    "type": "log",
                    "stream": "stdout",
                    "level": "INFO",
                    "event": "job.boot",
                    "message": "from loki",
                    "control_run_id": ctrl_id,
                    "owner_epoch": 1,
                }
            ),
        ],
        [
            "1700000101000000000",
            json.dumps({"type": "end", "control_run_id": ctrl_id, "owner_epoch": 1}),
        ],
    ]

    class _LokiHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get("Authorization") != f"Bearer {loki_token}":
                self.send_response(401)
                self.end_headers()
                return
            parsed = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            seen_queries.append(
                {
                    "path": parsed.path,
                    "query": qs.get("query", [""])[0],
                    "tenant": self.headers.get("X-Scope-OrgID"),
                }
            )
            payload = {
                "status": "success",
                "data": {"resultType": "streams", "result": [{"stream": {}, "values": loki_values}]},
            }
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    loki_server = ThreadingHTTPServer(("127.0.0.1", 0), _LokiHandler)
    loki_port = loki_server.server_address[1]
    t = threading.Thread(target=loki_server.serve_forever, daemon=True)
    t.start()

    try:
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="lokip", repository="https://example.com/lokip.git"))
            access.create_account(conn, "adm_loki", "AdminPass_12345678!", [("lokip", "prod")])
            op_uid = access.create_account(conn, "op_loki", "OperPass_123456789!")
            adm_tok = access.login(conn, "adm_loki", "AdminPass_12345678!")["access_token"]
            adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
            access.set_role(conn, adm_sess, "lokip", "prod", op_uid, "operator")
            op_tok = access.login(conn, "op_loki", "OperPass_123456789!")["access_token"]
            op_sess = access.authenticate(conn, f"Bearer {op_tok}", "run.read")

            conn.execute(
                release.insert().values(
                    id="rel_lk_1",
                    project_id="lokip",
                    git_sha="2" * 40,
                    image_digest="sha256:" + "2" * 64,
                    lock_digest="sha256:" + "2" * 64,
                    manifest="apiVersion: strider.console/v1",
                    registry={"s": "m:f"},
                    framework_version="1.0.0a2+st402.1",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id="dep_lk_1",
                    project_id="lokip",
                    release_id="rel_lk_1",
                    environment="prod",
                    pool="default",
                    control_ref="ctrl_lk",
                    namespace="lokip:prod:rel_lk_1:default:dep_lk_1",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={},
                )
            )
            conn.execute(
                job.insert().values(
                    id="job_lk_1",
                    project_id="lokip",
                    deployment_id="dep_lk_1",
                    revision=1,
                    entry="s",
                    parameters={},
                    mutex_rules=[],
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )
            conn.execute(
                trigger_record.insert().values(
                    id="tr_lk_1",
                    job_id="job_lk_1",
                    trigger_key="lk1",
                    source="manual",
                    caller="op_loki",
                    request_digest="d" * 64,
                    decision="ACCEPTED",
                    response={"crawl_run_id": run_id},
                )
            )
            snap = {
                "project_id": "lokip",
                "job_id": "job_lk_1",
                "job_revision": 1,
                "trigger_id": "tr_lk_1",
                "crawl_run_id": run_id,
                "runtime_run_id": ctrl_id,
                "control_run_id": ctrl_id,
                "execution_id": exec_id,
                "entry": "s",
                "spider_kind": "Spider",
                "parameters": {},
                "acceptance_rules": {},
                "recovery_mode": "none",
                "resource_keys": [],
                "release": {
                    "id": "rel_lk_1",
                    "git_sha": "2" * 40,
                    "image_digest": "sha256:" + "2" * 64,
                    "framework_version": "1.0.0a2+st402.1",
                },
                "deployment": {
                    "id": "dep_lk_1",
                    "environment": "prod",
                    "pool": "default",
                    "backend": "docker",
                    "node": {"id": "node_lk", "capacity": 2, "slot": 0},
                    "control_ref": "ctrl_lk",
                    "namespace": "lokip:prod:rel_lk_1:default:dep_lk_1:node:node_lk",
                    "config_revision": "c1",
                    "binding_revision": "b1",
                },
            }
            conn.execute(
                crawl_run.insert().values(
                    id=run_id,
                    trigger_id="tr_lk_1",
                    runtime_run_id=ctrl_id,
                    snapshot=snap,
                )
            )
            conn.execute(
                execution.insert().values(
                    id=exec_id,
                    crawl_run_id=run_id,
                    control_run_id=ctrl_id,
                    role="worker",
                    slot=0,
                    attempt=1,
                    control_ref="ctrl_lk",
                    namespace="lokip:prod:rel_lk_1:default:dep_lk_1:node:node_lk",
                    desired_state="RUN",
                    control_status="succeeded",
                    exit_status="VERIFIED",
                    owner_epoch=1,
                )
            )
            conn.execute(
                dispatch_outbox.insert().values(
                    id="out_lk_1",
                    execution_id=exec_id,
                    action="START",
                    request_digest="d" * 64,
                    phase="CONFIRMED",
                )
            )

        monkeypatch.delenv("CONSOLE_LOG_ROOT", raising=False)
        monkeypatch.delenv("CONSOLE_NODE_LOG_PROXIES", raising=False)
        monkeypatch.setenv("CONSOLE_LOKI_URL", f"http://127.0.0.1:{loki_port}")
        monkeypatch.setenv("CONSOLE_LOKI_TOKEN", loki_token)
        monkeypatch.setenv("CONSOLE_LOKI_TENANT", "tenant_prod")

        with patch("strider_console.api.platform_engine", return_value=console_engine):
            app = create_app()
        client = app.test_client()
        headers = {"Authorization": f"Bearer {op_tok}"}

        # 详情显式暴露 loki 模式
        det = client.get(f"/api/v1/runs/{run_id}", headers=headers).get_json()
        assert det["capabilities"]["logs"] == {"available": True, "mode": "loki", "reason": None}

        # 分页读取（limit=1）：第 1 页 log，第 2 页 end -> closed=True
        p1 = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1&limit=1",
            headers=headers,
        ).get_json()
        assert len(p1["events"]) == 1 and p1["events"][0]["event"] == "job.boot"
        assert p1["closed"] is False
        assert p1["next_cursor"].startswith(f"{exec_id}:1:loki:")

        p2 = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1&limit=1&cursor={urllib.parse.quote(p1['next_cursor'])}",
            headers=headers,
        ).get_json()
        assert p2["closed"] is True
        assert p2["events"][0]["type"] == "end"

        # 校验发往 Loki 的 LogQL 严格只用低基数流标签 + JSON 精确字段过滤
        assert seen_queries
        assert seen_queries[0]["tenant"] == "tenant_prod"
        assert (
            seen_queries[0]["query"]
            == f'{{service="strider-console", node="node_lk"}} | json | control_run_id="{ctrl_id}" | owner_epoch="1"'
        )

        # 伪造游标返回 400
        bad = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1&cursor=bad:1:loki:0:0",
            headers=headers,
        )
        assert bad.status_code == 400

        # 登出撤权后返回 401，且绝不再请求 Loki
        before_count = len(seen_queries)
        with console_engine.begin() as conn:
            access.logout(conn, op_sess)
        denied = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1",
            headers=headers,
        )
        assert denied.status_code == 401
        assert len(seen_queries) == before_count
    finally:
        loki_server.shutdown()


def test_alertmanager_webhook_adapter_and_observability_configs_are_valid():
    received: list[tuple[str | None, object]] = []

    class _Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append((self.headers.get("Idempotency-Key"), body))
            if self.path == "/dead":
                self.send_response(401)
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Receiver)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base_payload = {
            "job_id": "job_1",
            "environment": "prod",
            "project_id": "books",
            "reason": "exit_unverified",
            "transition": "firing",
            "event_id": "evt_fire_1",
            "crawl_run_id": "cr_1",
            "execution_id": "exec_1",
            "owner_epoch": 2,
            "control_status": "failed",
            "exit_status": "UNVERIFIED",
            "acceptance_status": "UNKNOWN",
            "checked_at": "2026-12-15T01:00:00Z",
        }
        am_hook = alerts.Webhook(
            f"http://127.0.0.1:{port}/api/v2/alerts",
            format="alertmanager",
            console_base_url="https://console.example.com",
        )
        assert am_hook.send(base_payload) is True
        assert am_hook.send({**base_payload, "transition": "resolved", "event_id": "evt_res_1"}) is True

        custom_hook = alerts.Webhook(f"http://127.0.0.1:{port}/webhook")
        assert custom_hook.send(base_payload) is True
        dead_hook = alerts.Webhook(f"http://127.0.0.1:{port}/dead")
        assert dead_hook.send_result(base_payload) == "dead_letter"
    finally:
        srv.shutdown()

    assert len(received) == 4
    # firing
    key1, body1 = received[0]
    assert key1 == "evt_fire_1" and isinstance(body1, list) and len(body1) == 1
    assert body1[0]["labels"]["source"] == "business_fact"
    assert body1[0]["labels"]["reason"] == "exit_unverified"
    assert "crawl_run_id" not in body1[0]["labels"]
    assert body1[0]["annotations"]["crawl_run_id"] == "cr_1"
    assert body1[0]["annotations"]["next_step"]
    assert body1[0]["generatorURL"] == "https://console.example.com/runs/cr_1"
    assert "endsAt" not in body1[0]
    # resolved
    _, body2 = received[1]
    assert body2[0]["endsAt"] == "2026-12-15T01:00:00Z"
    # custom format unchanged
    _, body3 = received[2]
    assert isinstance(body3, dict) and body3["event_id"] == "evt_fire_1"
    assert received[3][0] == "evt_fire_1"

    # 校验可观测性配置文件语法与关键边界约束
    prom_cfg = yaml.safe_load((REPO_ROOT / "deploy" / "observability" / "prometheus.yml").read_text(encoding="utf-8"))
    assert len(prom_cfg["scrape_configs"]) == 2
    rules = yaml.safe_load(
        (REPO_ROOT / "deploy" / "observability" / "prometheus-alerts.yaml").read_text(encoding="utf-8")
    )
    all_rules = [r for g in rules["groups"] for r in g["rules"]]
    assert len(all_rules) >= 10
    assert all(r["labels"]["source"] == "metrics" for r in all_rules)

    obs_compose = yaml.safe_load(
        (REPO_ROOT / "deploy" / "observability" / "compose.observability.yaml").read_text(encoding="utf-8")
    )
    assert set(obs_compose["services"]) == {"prometheus", "loki", "alloy", "grafana"}
    assert "promtail" not in obs_compose["services"]
    assert "--storage.path=/var/lib/alloy/data" in obs_compose["services"]["alloy"]["command"]

    alloy_river = (REPO_ROOT / "deploy" / "observability" / "alloy.river").read_text(encoding="utf-8")
    assert "loki.source.file" in alloy_river and "loki.write" in alloy_river
