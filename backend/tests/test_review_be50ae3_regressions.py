"""针对 be50ae3 深度审查报告（F1–F8、F11 尾游标、F12）的端到端回归测试。"""

from __future__ import annotations

import fcntl
import json
import os
import threading
import time
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
import yaml

from strider_console.adapters.strider.diagnostics import _acquire_drain_lock
from strider_console.adapters.strider.output import (
    Capture,
    DockerLoggingBackend,
    TelemetryStats,
    _parse_docker_timestamp_line,
)
from strider_console.dispatcher import __main__ as dispatcher_main
from strider_console.dispatcher.cooperation import finalize_groups
from strider_console.dispatcher.diagnostics import process_one
from strider_console.dispatcher.recovery import process_recovery
from strider_console.dispatcher.isolation import (
    OUTCOME_NOOP,
    OUTCOME_REMOTE_SUCCESS,
    OUTCOME_TRANSPORT_FAILURE,
    DispatchPolicy,
    IoDeadlineExceeded,
    RouteTracker,
    operation_deadline,
)
from strider_console.metrics import collect_platform_metrics
from strider_console.metrics import RuntimeMetrics
from strider_console.io_deadline import remaining_io_timeout
from strider_console.models import (
    alert_state,
    crawl_run,
    deployment,
    diagnostic_operation,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.node_agent import NodeConfig, NodeConfigError, verify_docker_engine
from strider_console.services import access, alerts, details, evidence, logs, resources

REPO_ROOT = Path(__file__).resolve().parents[2]


def _seed_basic_run(
    engine,
    *,
    project_id: str,
    job_id: str,
    run_id: str,
    exec_id: str,
    ctrl_id: str,
    ctrl_ref: str = "ctrl_main",
    namespace: str = "ns_main",
    exit_status: str = "PENDING",
    control_status: str | None = "running",
    owner_epoch: int | None = 1,
    hold_claims: bool = True,
    members: list[dict] | None = None,
):
    slot_key = resources.job_slot(job_id)
    biz_key = resources.mysql_key("srv1", "biz_db", f"tbl_{job_id}")
    res_keys = [slot_key, biz_key]
    dep_id = f"dep_{job_id}"
    rel_id = f"rel_{job_id}"
    trig_id = f"tr_{uuid4().hex[:16]}"
    snapshot = {
        "project_id": project_id,
        "job_id": job_id,
        "entry": "demo_spider",
        "spider_kind": "Spider",
        "trigger_id": trig_id,
        "crawl_run_id": run_id,
        "runtime_run_id": ctrl_id,
        "control_run_id": ctrl_id,
        "execution_id": exec_id,
        "parameters": {},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "resource_keys": res_keys,
        "release": {
            "id": rel_id,
            "git_sha": "a" * 40,
            "framework_version": "1.0.0a2",
            "image_digest": "sha256:" + "b" * 64,
        },
        "deployment": {
            "id": dep_id,
            "environment": "prod",
            "pool": "default",
            "backend": "local",
            "control_ref": ctrl_ref,
            "namespace": namespace,
            "config_revision": "cfg1",
            "binding_revision": "bind1",
            "identity": "id1",
            "local_operations": ["diagnostics", "recovery"],
            "sink_targets": {},
        },
    }
    if members is not None:
        snapshot["members"] = members
        snapshot["cooperation"] = {"group_id": f"grp_{run_id}"}

    with engine.begin() as conn:
        if not conn.scalar(sa.select(project.c.id).where(project.c.id == project_id)):
            conn.execute(
                project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git")
            )
        conn.execute(
            release.insert().values(
                id=rel_id,
                project_id=project_id,
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest="apiVersion: strider.console/v1",
                registry={"demo_spider": "mod:cls"},
                framework_version="1.0.0a2",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id=dep_id,
                project_id=project_id,
                release_id=rel_id,
                environment="prod",
                pool="default",
                control_ref=ctrl_ref,
                namespace=namespace,
                config_revision="cfg1",
                binding_revision="bind1",
                bindings={},
                readiness={"strict": True},
            )
        )
        conn.execute(
            job.insert().values(
                id=job_id,
                project_id=project_id,
                deployment_id=dep_id,
                revision=1,
                entry="demo_spider",
                parameters={},
                mutex_rules={},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id=trig_id,
                job_id=job_id,
                trigger_key=f"k_{trig_id}",
                source="manual",
                caller="tester",
                request_digest="d" * 32,
                decision="ACCEPTED",
                response={"decision": "ACCEPTED"},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id=run_id,
                trigger_id=trig_id,
                runtime_run_id=ctrl_id,
                snapshot=snapshot,
                acceptance_status="PENDING",
            )
        )
        if members is None:
            conn.execute(
                execution.insert().values(
                    id=exec_id,
                    crawl_run_id=run_id,
                    control_run_id=ctrl_id,
                    role="solo",
                    slot=0,
                    attempt=1,
                    control_ref=ctrl_ref,
                    namespace=namespace,
                    control_status=control_status,
                    exit_status=exit_status,
                    owner_epoch=owner_epoch,
                    evidence_status="CONFIRMED" if exit_status == "VERIFIED" else "PENDING",
                )
            )
            from strider_console.services.snapshots import request_digest

            conn.execute(
                dispatch_outbox.insert().values(
                    id="start_" + uuid4().hex[:16],
                    execution_id=exec_id,
                    action="START",
                    request_digest=request_digest(snapshot),
                    phase="CONFIRMED",
                )
            )
        else:
            for idx, m in enumerate(members):
                conn.execute(
                    execution.insert().values(
                        id=m["execution_id"],
                        crawl_run_id=run_id,
                        control_run_id=m["control_run_id"],
                        role=m["role"],
                        slot=idx,
                        attempt=1,
                        control_ref=ctrl_ref,
                        namespace=namespace,
                        control_status=m.get("control_status", "running"),
                        exit_status=m.get("exit_status", "PENDING"),
                        owner_epoch=1,
                        evidence_status=m.get("evidence_status", "PENDING"),
                    )
                )
        if hold_claims:
            for k in res_keys:
                conn.execute(
                    resource_claim.insert().values(
                        resource_key=k, crawl_run_id=run_id, generation=1, reason="active"
                    )
                )
            conn.execute(
                run_event.insert().values(
                    id="ev_claim_" + uuid4().hex[:12],
                    crawl_run_id=run_id,
                    execution_id=exec_id,
                    source="console",
                    owner_epoch=0,
                    event_key=f"{exec_id}:intent:START",
                    occurred_at=datetime.now(UTC).replace(tzinfo=None),
                    payload={"claims": {k: 1 for k in res_keys}},
                )
            )
    return snapshot


# ---------------------------------------------------------------------------
# F1: 维护通道异步化、主循环不阻塞 STOP、非阻塞排空锁与短事务外调
# ---------------------------------------------------------------------------


def test_f1_slow_maintenance_does_not_block_main_loop_or_healthy_stop():
    maint_entered = threading.Event()
    release_maint = threading.Event()
    stop_completed = threading.Event()

    def slow_diag(_engine, _control):
        maint_entered.set()
        release_maint.wait(timeout=5.0)

    policy = DispatchPolicy(
        max_workers=2,
        stop_workers=1,
        maintenance_workers=2,
        maintenance_max_queued=4,
        maintenance_io_deadline_sec=5.0,
    )
    tracker = RouteTracker(policy)
    try:
        with patch.object(dispatcher_main, "process_one", side_effect=slow_diag), \
             patch.object(dispatcher_main, "process_recovery", return_value=None), \
             patch.object(dispatcher_main, "process_manual_review", return_value=None):
            t0 = time.monotonic()
            res1 = dispatcher_main.dispatch_maintenance(MagicMock(), MagicMock(), tracker, sync=False)
            elapsed_submit = time.monotonic() - t0
            assert elapsed_submit < 0.2, f"dispatch_maintenance blocked main loop: {elapsed_submit:.2f}s"
            assert res1["maint:diagnostics"] == "submitted"
            assert maint_entered.wait(timeout=2.0)

            # 下一轮主循环再次触发维护时去重跳过且立即返回
            res2 = dispatcher_main.dispatch_maintenance(MagicMock(), MagicMock(), tracker, sync=False)
            assert res2["maint:diagnostics"] == "item_active"

            # 在慢维护占用 maintenance 池期间，健康路由 STOP 立即在独立 stop 池完成
            t_stop = time.monotonic()
            fut, err = tracker.submit(
                "stop",
                ("ctrl_healthy", "ns_ok"),
                item_id="stop:healthy_1",
                fn=lambda: (stop_completed.set(), False)[1],
            )
            assert err is None and fut is not None
            fut.result(timeout=1.0)
            assert stop_completed.is_set()
            assert time.monotonic() - t_stop < 0.3
            assert tracker.pool_snapshot()["maintenance"]["running"] >= 1
    finally:
        release_maint.set()
        tracker.close(wait=True)


@pytest.mark.parametrize("sync", [True, False])
def test_f1_maintenance_deadline_records_runtime_failure(sync):
    policy = DispatchPolicy(
        max_workers=1 if sync else 2,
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
                sync=sync,
                runtime_metrics=runtime_metrics,
            )
            if sync:
                assert result["maint:diagnostics"] == "deadline_exceeded"
            else:
                assert result["maint:diagnostics"] == "submitted"
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    if runtime_metrics.maintenance_snapshot().get("maint:diagnostics", {}).get(
                        "consecutive_failures"
                    ) == 1:
                        break
                    time.sleep(0.01)
            state = runtime_metrics.maintenance_snapshot()["maint:diagnostics"]
            assert state["consecutive_failures"] == 1
            assert state["last_error_ts"] is not None
    finally:
        tracker.close(wait=True)


def test_f1_drain_lock_is_non_blocking_and_respects_io_deadline(tmp_path):
    gate = tmp_path / "run_1.drain"
    gate.write_bytes(b"lock")
    holder = gate.open("rb")
    waiter = gate.open("rb")
    try:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # 在 operation_deadline 下必须按截止时间抛出 IoDeadlineExceeded，绝不无限阻塞
        t0 = time.monotonic()
        with pytest.raises(IoDeadlineExceeded):
            with operation_deadline(0.12):
                _acquire_drain_lock(waiter, timeout=2.0)
        assert time.monotonic() - t0 < 0.6

        # 无外部 operation_deadline 时也按本地 timeout 返回 False
        t1 = time.monotonic()
        assert _acquire_drain_lock(waiter, timeout=0.08) is False
        assert time.monotonic() - t1 < 0.5
    finally:
        fcntl.flock(holder, fcntl.LOCK_UN)
        holder.close()
        waiter.close()


def test_f1_diagnostics_external_io_runs_outside_platform_transaction(tmp_path):
    """验证 diagnostics.process_one 在调用 inspect_object 期间不持有平台数据库事务/写锁。"""
    from tests._sqlite_compat import make_sqlite_engine

    db_file = tmp_path / "f1_diag.sqlite"
    engine = make_sqlite_engine(db_file)
    try:
        run_id = "cr_" + uuid4().hex[:20]
        exec_id = "exec_" + uuid4().hex[:20]
        ctrl_id = "run_" + uuid4().hex
        _seed_basic_run(
            engine,
            project_id="f1p",
            job_id="job_f1",
            run_id=run_id,
            exec_id=exec_id,
            ctrl_id=ctrl_id,
        )
        with engine.begin() as conn:
            acc_id = access.create_account(conn, "f1_admin", "StrongPass_12345678!", [("f1p", "prod")])
            token = access.login(conn, "f1_admin", "StrongPass_12345678!")["access_token"]
            sess = access.authenticate(conn, f"Bearer {token}", "diagnosis.read")
            op_id = "diag_" + uuid4().hex[:16]
            conn.execute(
                diagnostic_operation.insert().values(
                    id=op_id,
                    crawl_run_id=run_id,
                    account_id=acc_id,
                    session_ref=sess.token_hash,
                    kind="command",
                    state="PENDING",
                )
            )

        entered_external = threading.Event()
        release_external = threading.Event()
        concurrent_write_ok = threading.Event()

        def fake_inspect(_control, _snapshot, _worker, _kind, _claims, _held, _ticket, **_kwargs):
            entered_external.set()
            assert release_external.wait(timeout=3.0)
            return "DONE", None, {"epoch": 1, "generations": [], "truncated": False, "items": []}

        with patch("strider_console.dispatcher.diagnostics.inspect_object", side_effect=fake_inspect):
            t = threading.Thread(target=process_one, args=(engine, MagicMock()))
            t.start()
            assert entered_external.wait(timeout=2.0)

            # 文件型 SQLite 开启 BEGIN IMMEDIATE；若 process_one 仍持写事务，此并发写事务必将阻塞直至超时。
            t_write = time.monotonic()
            with engine.begin() as conn:
                conn.execute(
                    execution.update()
                    .where(execution.c.id == exec_id)
                    .values(observed_at=datetime.now(UTC).replace(tzinfo=None))
                )
                concurrent_write_ok.set()
            assert concurrent_write_ok.is_set()
            assert time.monotonic() - t_write < 0.5

            release_external.set()
            t.join(timeout=3.0)
            assert not t.is_alive()

        with engine.connect() as conn:
            row = conn.execute(
                sa.select(diagnostic_operation.c.state, diagnostic_operation.c.reason)
                .where(diagnostic_operation.c.id == op_id)
            ).one()
        assert row.state == "DONE"
    finally:
        engine.dispose()


def test_f1_recovery_external_io_runs_outside_platform_transaction(tmp_path):
    """验证 recovery.process_recovery 外部只读核对期间不持有平台写锁，且代次变化后阶段 3 拒绝。"""
    from strider_console.services.snapshots import request_digest
    from tests._sqlite_compat import make_sqlite_engine
    from tests.fixtures_settlement import freeze_transaction, observed_governance

    db_file = tmp_path / "f1_rec.sqlite"
    engine = make_sqlite_engine(db_file)
    try:
        run_id = "cr_" + uuid4().hex[:20]
        exec_id = "exec_" + uuid4().hex[:20]
        ctrl_id = "run_" + uuid4().hex
        snapshot = _seed_basic_run(
            engine,
            project_id="f1rp",
            job_id="job_f1r",
            run_id=run_id,
            exec_id=exec_id,
            ctrl_id=ctrl_id,
            control_status="failed",
            exit_status="VERIFIED",
        )
        dep_id = snapshot["deployment"]["id"]
        # 重跑快照与部署使用同一套 v2 事务合同，资源重新按新运行 ID 计算。
        targets = {"default:main": "tbl_job_f1r"}
        bindings = {"queue": "redis1", "out": "srv1"}
        readiness = {
            "queue_governance": observed_governance("demo_spider"),
            "ready": True, "strict": True, "delivery": ["transactional"], "sink_targets": targets,
            "resources": {"queue": {"kind": "redis", "db": 0}, "out": {"kind": "mysql", "db": "biz_db"}},
        }
        snapshot["deployment"]["sink_targets"] = targets
        snapshot["resource_keys"] = resources.resource_keys(
            "job_f1r", "demo_spider", tuple(bindings), bindings, readiness, ctrl_id,
        )
        freeze_transaction(snapshot)
        with engine.begin() as conn:
            conn.execute(deployment.update().where(deployment.c.id == dep_id).values(
                bindings=bindings, readiness=readiness,
            ))
            conn.execute(crawl_run.update().where(crawl_run.c.id == run_id).values(snapshot=snapshot))
            conn.execute(dispatch_outbox.update().where(dispatch_outbox.c.execution_id == exec_id).values(
                request_digest=request_digest(snapshot),
            ))
            access.create_account(conn, "f1r_admin", "StrongPass_12345678!", [("f1rp", "prod")])
            op_id_acc = access.create_account(conn, "f1r_op", "StrongOpPass_123456!")
            adm_tok = access.login(conn, "f1r_admin", "StrongPass_12345678!")["access_token"]
            adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
            access.set_role(conn, adm_sess, "f1rp", "prod", op_id_acc, "operator")
            op_tok = access.login(conn, "f1r_op", "StrongOpPass_123456!")["access_token"]
            sess = access.authenticate(conn, f"Bearer {op_tok}", "run.rerun")
            op_id = "op_rec_" + uuid4().hex[:14]
            conn.execute(
                run_operation.insert().values(
                    id=op_id,
                    crawl_run_id=run_id,
                    execution_id=exec_id,
                    account_id=op_id_acc,
                    session_ref=sess.token_hash,
                    kind="rerun",
                    request_key="rk_" + uuid4().hex[:16],
                    state="PENDING",
                )
            )

        entered_external = threading.Event()
        release_external = threading.Event()
        fake_entry = SimpleNamespace(
            name="demo_spider",
            kind="Spider",
            is_script=False,
            connections=tuple(bindings),
            settlement_adapter=None,
            parameters=(),
            recovery_modes=(),
            cooperative=False,
            resource_policy=None,
            capabilities=None,
        )

        def fake_fetch(_route, _snap):
            entered_external.set()
            assert release_external.wait(timeout=3.0)
            return {"check": {"gaps": [], "inputs": {}}, "inventory": None, "gaps": ["queue_unavailable"]}

        fake_ctrl = MagicMock()
        fake_ctrl.routes = {dep_id: {"business": {}}}

        with patch("strider_console.dispatcher.recovery.verified_entry", return_value=fake_entry), \
             patch("strider_console.dispatcher.recovery._fetch_business_facts", side_effect=fake_fetch):
            t = threading.Thread(target=process_recovery, args=(engine, fake_ctrl))
            t.start()
            assert entered_external.wait(timeout=2.0)

            # 阶段 2 外部读取期间，另一连接可立即获取平台库写事务并推进状态
            t_write = time.monotonic()
            with engine.begin() as conn:
                conn.execute(
                    execution.update()
                    .where(execution.c.id == exec_id)
                    .values(superseded=True)
                )
            assert time.monotonic() - t_write < 0.5

            release_external.set()
            t.join(timeout=3.0)
            assert not t.is_alive()

        # 阶段 3 检测到 execution 在事务外已被 superseded，保守拒绝不重复派发
        with engine.connect() as conn:
            row = conn.execute(
                sa.select(run_operation.c.state, run_operation.c.reason).where(run_operation.c.id == op_id)
            ).one()
        assert row.state == "REJECTED"
        assert row.reason == "stale_execution"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# F2: Alertmanager 周期续报、首次 startsAt 固化、恢复短窗重报与重启重建
# ---------------------------------------------------------------------------


def test_f2_alertmanager_periodic_resync_preserves_starts_at_and_resends_resolved(console_engine):
    received: list[list[dict]] = []

    class _AMHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append(body)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _AMHandler)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()

    try:
        run_id = "cr_" + uuid4().hex[:20]
        exec_id = "exec_" + uuid4().hex[:20]
        ctrl_id = "run_" + uuid4().hex
        _seed_basic_run(
            console_engine,
            project_id="f2p",
            job_id="job_f2",
            run_id=run_id,
            exec_id=exec_id,
            ctrl_id=ctrl_id,
            control_status="failed",
            exit_status="UNVERIFIED",
        )
        with console_engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.id == exec_id)
                .values(alert_due_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=1))
            )

        alerts.scan(console_engine)
        hook = alerts.Webhook(
            f"http://127.0.0.1:{port}/api/v2/alerts",
            format="alertmanager",
            console_base_url="https://console.example.com",
            resync_interval_sec=60.0,
            alert_ttl_sec=240.0,
            resolved_resend_window_sec=180.0,
        )
        hook.deliver(console_engine)
        assert len(received) >= 1
        first_unverified = next(
            item
            for batch in received
            for item in batch
            if item["labels"]["reason"] == "exit_unverified"
        )
        original_starts_at = first_unverified["startsAt"]

        # 第 1 次周期续报（t0）：显式续期 endsAt，且保持首次 startsAt
        t0 = datetime(2026, 12, 15, 2, 0, 0)
        received.clear()
        synced1 = hook.sync_alertmanager(console_engine, now_utc=t0, monotonic_now=100.0)
        assert synced1 >= 1
        am_t0 = next(a for a in received[0] if a["labels"]["reason"] == "exit_unverified")
        assert am_t0["startsAt"] == original_starts_at
        assert am_t0["endsAt"] == "2026-12-15T02:04:00Z"

        # 未满 resync_interval 不重复发送
        assert hook.sync_alertmanager(console_engine, now_utc=t0 + timedelta(seconds=30), monotonic_now=130.0) == 0

        # 超过 resync_interval 后继续续期 endsAt，确保超过 5 分钟默认 resolve_timeout 仍保持 firing
        t1 = t0 + timedelta(seconds=360)
        received.clear()
        synced2 = hook.sync_alertmanager(console_engine, now_utc=t1, monotonic_now=460.0)
        assert synced2 >= 1
        am_t1 = next(a for a in received[0] if a["labels"]["reason"] == "exit_unverified")
        assert am_t1["startsAt"] == original_starts_at
        assert am_t1["endsAt"] == "2026-12-15T02:10:00Z"

        # 模拟 dispatcher 重启（全新 Webhook 实例）：首轮立即从持久化 alert_state 重建活跃告警
        hook_restarted = alerts.Webhook(
            f"http://127.0.0.1:{port}/api/v2/alerts",
            format="alertmanager",
            resync_interval_sec=60.0,
            alert_ttl_sec=240.0,
            resolved_resend_window_sec=180.0,
        )
        received.clear()
        assert hook_restarted.sync_alertmanager(console_engine, now_utc=t1 + timedelta(seconds=10), monotonic_now=1.0) >= 1
        am_reboot = next(a for a in received[0] if a["labels"]["reason"] == "exit_unverified")
        assert am_reboot["startsAt"] == original_starts_at

        # 故障真正恢复：endsAt == resolved_at，startsAt 保持最初触发时间，且在恢复窗内重报、超窗停止
        with console_engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.id == exec_id)
                .values(
                    exit_status="VERIFIED",
                    alert_due_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=1),
                )
            )
        alerts.scan(console_engine)
        with console_engine.connect() as conn:
            conds = conn.scalar(
                sa.select(alert_state.c.conditions).filter_by(job_id="job_f2", environment="prod")
            )
        resolved_at = conds["exit_unverified"]["resolved_at"]
        assert conds["exit_unverified"]["active"] is False
        assert conds["exit_unverified"]["starts_at"] == original_starts_at
        assert isinstance(resolved_at, str)

        resolved_dt = datetime.fromisoformat(resolved_at.replace("Z", "+00:00")).replace(tzinfo=None)
        received.clear()
        hook_restarted.sync_alertmanager(
            console_engine,
            now_utc=resolved_dt + timedelta(seconds=30),
            monotonic_now=100.0,
        )
        res_alert = next(a for batch in received for a in batch if a["labels"]["reason"] == "exit_unverified")
        assert res_alert["startsAt"] == original_starts_at
        assert res_alert["endsAt"] == resolved_at

        # 超过 resolved_resend_window 后不再重报该已恢复告警
        received.clear()
        hook_restarted.sync_alertmanager(
            console_engine,
            now_utc=resolved_dt + timedelta(seconds=300),
            monotonic_now=500.0,
        )
        assert not any(a["labels"]["reason"] == "exit_unverified" for batch in received for a in batch)
    finally:
        srv.shutdown()
        srv.server_close()


# ---------------------------------------------------------------------------
# F3: Docker 日志源时间水位、积压重启不漏行、边界重叠去重
# ---------------------------------------------------------------------------


def test_f3_docker_log_backlog_restart_uses_source_ts_and_deduplicates_overlap(tmp_path):
    run_id = "run_" + "f" * 32
    exec_id = "exec_" + "e" * 32
    node_id = "node_f3"
    log_dir = logs.directory(tmp_path, run_id, 1, node_id=node_id)

    # 1. 积压场景：容器在 01:00:01 生成日志，采集器在 01:05:00（滞后 5 分钟）才读到并落盘，随后 01:05:10 发生中断。
    pre_journal = logs.Journal(log_dir, 65536, 5)
    pre_cap = Capture(
        pre_journal,
        32,
        control_run_id=run_id,
        execution_id=exec_id,
        owner_epoch=1,
        collector_source="docker_logs",
        parse_docker_timestamps=True,
    )
    ts_old_obs = datetime(2026, 12, 15, 1, 5, 0, tzinfo=UTC).timestamp()
    with pre_journal.writing():
        pre_cap.record(
            "stdout",
            b'2026-12-15T01:00:01.000000000Z strider.event {"level":"INFO","message":"msg_1"}\n',
            ts_old_obs,
        )
        pre_cap.record(
            "stdout",
            b'2026-12-15T01:00:01.500000000Z strider.event {"level":"INFO","message":"msg_boundary_dup"}\n',
            ts_old_obs + 1.0,
        )
        # 模拟采集器自身在更晚时间写出的中断缺口：绝不能推进业务源日志水位！
        pre_cap._emit(
            {
                "type": "gap",
                "reason": "collector_interrupted",
                "source": "docker_logs",
                "at": ts_old_obs + 10.0,
                "observed_at": ts_old_obs + 10.0,
            }
        )

    state = logs.inspect_journal_state(log_dir)
    assert state["sealed"] is False
    assert state["durable_source_ts"] == "2026-12-15T01:00:01.500000000Z"
    assert state["resume_since"] == "2026-12-15T01:00:01.500000000Z"

    # 2. 模拟真实 Docker Engine 按 source_ts >= --since 过滤的全量容器日志（含积压在 01:00:02/03 的未落盘记录）
    docker_container_lines = [
        b'2026-12-15T01:00:01.000000000Z strider.event {"level":"INFO","message":"msg_1"}\n',
        b'2026-12-15T01:00:01.500000000Z strider.event {"level":"INFO","message":"msg_boundary_dup"}\n',
        b'2026-12-15T01:00:01.500000000Z strider.event {"level":"INFO","message":"msg_same_ns_new"}\n',
        b'2026-12-15T01:00:02.000000000Z strider.event {"level":"INFO","message":"msg_backlog_2"}\n',
        b'2026-12-15T01:00:03.000000000Z strider.event {"level":"INFO","message":"msg_backlog_3"}\n',
    ]

    seen_since: list[str | int | None] = []

    class _CleanProc:
        returncode = 0

        def wait(self, timeout=None):
            return 0

        def poll(self):
            return 0

        def terminate(self):
            pass

    def fake_docker_stream(_ref: str, *, since: str | int | None = None):
        seen_since.append(since)
        _, since_ns, _ = _parse_docker_timestamp_line(f"{since} x\n".encode())
        out_r, out_w = os.pipe()
        err_r, err_w = os.pipe()
        with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb"):
            for raw in docker_container_lines:
                _, line_ns, _ = _parse_docker_timestamp_line(raw)
                if since_ns is None or (line_ns is not None and line_ns >= since_ns):
                    ow.write(raw)
        return _CleanProc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")

    backend = DockerLoggingBackend(
        "worker:test",
        tmp_path,
        node_id=node_id,
        log_stream_factory=fake_docker_stream,
    )
    assert backend.reattach(run_id=run_id, owner_epoch=1, execution_ref="docker:cid_f3") is True
    assert backend.flush(timeout=3.0) is True
    assert seen_since == ["2026-12-15T01:00:01.500000000Z"]

    # 读取全部归档事件：5 条业务日志必须完整且零重复，且无漏行
    page = logs.Reader(log_dir, exec_id, 1).page(None, 50)
    assert page["closed"] is True
    messages = [e["message"] for e in page["events"] if e["type"] == "log"]
    assert messages == [
        "msg_1",
        "msg_boundary_dup",
        "msg_same_ns_new",
        "msg_backlog_2",
        "msg_backlog_3",
    ]

    # 验证真实命令行构造包含 --timestamps 与精确 RFC3339Nano --since
    real_backend = DockerLoggingBackend("worker:test", tmp_path, node_id=node_id)
    with patch("strider_console.adapters.strider.output.subprocess.Popen") as popen_mock:
        popen_mock.return_value = MagicMock(stdout=MagicMock(), stderr=MagicMock())
        real_backend._open_container_streams("docker:cid_real", since="2026-12-15T01:00:01.500000000Z")
        cmd = popen_mock.call_args.args[0]
        assert cmd == [
            "docker",
            "logs",
            "--follow",
            "--timestamps",
            "--since",
            "2026-12-15T01:00:01.500000000Z",
            "cid_real",
        ]


# ---------------------------------------------------------------------------
# F4: 部署模板路径、节点专用镜像含 Docker CLI、readiness 挂载与节点 Alloy
# ---------------------------------------------------------------------------


def test_f4_deployment_templates_compose_paths_dockerfile_and_docker_check():
    obs_compose_path = REPO_ROOT / "deploy" / "observability" / "compose.observability.yaml"
    prod_dir = REPO_ROOT / "deploy" / "production"
    obs_dir = REPO_ROOT / "deploy" / "observability"
    obs_cfg = yaml.safe_load(obs_compose_path.read_text(encoding="utf-8"))

    # 按 Docker Compose 合并规则：所有相对挂载源按首文件目录 deploy/production/ 与独立目录 deploy/observability/ 解析均须真实存在
    checked_sources = []
    for svc_name in ("prometheus", "alloy"):
        for vol in obs_cfg["services"][svc_name]["volumes"]:
            src = vol.split(":", 1)[0]
            if src.startswith("."):
                checked_sources.append(src)
                assert (prod_dir / src).resolve().is_file(), f"从 deploy/production 解析失败: {src}"
                assert (obs_dir / src).resolve().is_file(), f"从 deploy/observability 解析失败: {src}"
    assert len(checked_sources) == 3

    # 节点专用镜像独立于 console.Dockerfile，含 Docker CLI 与双摘要强校验
    node_df = (REPO_ROOT / "deploy" / "compose" / "node-agent.Dockerfile").read_text(encoding="utf-8")
    console_df = (REPO_ROOT / "deploy" / "compose" / "console.Dockerfile").read_text(encoding="utf-8")
    assert "docker-cli" in node_df and "docker --version" in node_df
    assert "--verify-file-sha256" in node_df and "--require-exact-version" in node_df
    assert "docker-cli" not in console_df

    # node-agent.compose.yaml 使用节点专用镜像、挂载 readiness-checks.json 并自带 node-alloy 边车
    node_compose = yaml.safe_load((prod_dir / "node-agent.compose.yaml").read_text(encoding="utf-8"))
    agent_svc = node_compose["services"]["node-agent"]
    assert agent_svc["build"]["dockerfile"] == "deploy/compose/node-agent.Dockerfile"
    assert any("/etc/strider-node/readiness-checks.json" in v for v in agent_svc["volumes"])
    assert (prod_dir / "readiness-checks.example.json").is_file()

    alloy_svc = node_compose["services"]["node-alloy"]
    assert any("alloy.river:/etc/alloy/config.alloy" in v for v in alloy_svc["volumes"])
    assert any("node_logs}:/var/lib/strider-console/logs:ro" in v for v in alloy_svc["volumes"])
    assert (prod_dir / "../observability/alloy.river").resolve().is_file()

    # Docker Engine 启动校验
    ok_proc = MagicMock(returncode=0, stdout="27.5.1\n", stderr="")
    assert verify_docker_engine("docker", command_runner=lambda _cmd: ok_proc) == "27.5.1"

    bad_proc = MagicMock(returncode=1, stdout="", stderr="Cannot connect to the Docker daemon")
    with pytest.raises(NodeConfigError, match="Docker Engine 不可用"):
        verify_docker_engine("docker", command_runner=lambda _cmd: bad_proc)
    with pytest.raises(NodeConfigError, match="未找到 Docker CLI"):
        verify_docker_engine("definitely-missing-docker-cli-bin-xyz")


# ---------------------------------------------------------------------------
# F5: 已退出未结算等待时长使用不可变 exit_verified_at，不被后续对账刷新归零
# ---------------------------------------------------------------------------


def test_f5_exited_unsettled_age_not_reset_by_repeated_observations(console_engine):
    run_id = "cr_" + uuid4().hex[:20]
    exec_id = "exec_" + uuid4().hex[:20]
    ctrl_id = "run_" + uuid4().hex
    snapshot = _seed_basic_run(
        console_engine,
        project_id="f5p",
        job_id="job_f5",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id=ctrl_id,
        control_status="running",
        exit_status="PENDING",
    )

    obs_result = {
        "owner_epoch": 1,
        "status": "succeeded",
        "observation": {
            "activation_stage": "activated",
            "identity": {"pid": 12345},
            "exit_code": 0,
            "launch_pending": False,
            "termination_unverified": False,
            "finished_at": datetime.now(UTC).isoformat(),
            "receipt_at": datetime.now(UTC).isoformat(),
            "exit_proof": {"exit_code": 0, "observed_at": datetime.now(UTC).isoformat()},
            "receipt": {
                "run_id": ctrl_id,
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "incomplete",
                    "succeeded": 1,
                    "dead": 0,
                    "uncertain": 0,
                    "pending_events": 0,
                    "failed_events": 0,
                },
            },
        },
    }
    unsettled_facts = {
        "inventory": {
            "queue": {"ready": 2, "processing": 0, "delayed": 0, "pending_acks": 0},
            "outbox": {"pending": 0, "leased": 0, "failed": 0},
        },
        "check": None,
        "gaps": ["queue.ready"],
    }

    now_utc = datetime.now(UTC).replace(tzinfo=None)
    # 首次核实退出：写入 exit_verified_at
    with console_engine.begin() as conn:
        worker = conn.execute(sa.select(execution).where(execution.c.id == exec_id)).one()
        evidence.apply_observation(
            conn, worker, snapshot, obs_result, unsettled_facts, {"observed_at": now_utc}
        )
    # 模拟该运行已核实退出 720 秒（超过 600s 告警阈值）
    verified_720s_ago = now_utc - timedelta(seconds=720)
    with console_engine.begin() as conn:
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_id)
            .values(exit_verified_at=verified_720s_ago, observed_at=verified_720s_ago)
        )

    # 后续多轮正常终态对账（带非空 settlement）刷新 observed_at 到当前时刻，但绝不能覆盖 exit_verified_at
    for _ in range(3):
        with console_engine.begin() as conn:
            worker = conn.execute(sa.select(execution).where(execution.c.id == exec_id)).one()
            evidence.apply_observation(
                conn,
                worker,
                snapshot,
                obs_result,
                unsettled_facts,
                {"observed_at": now_utc},
            )

    with console_engine.connect() as conn:
        row = conn.execute(
            sa.select(execution.c.exit_verified_at, execution.c.observed_at).where(
                execution.c.id == exec_id
            )
        ).one()
    assert abs((row.exit_verified_at - verified_720s_ago).total_seconds()) < 1.0
    assert abs((row.observed_at - now_utc).total_seconds()) < 1.0

    text = collect_platform_metrics(console_engine, now=now_utc.replace(tzinfo=UTC).timestamp())
    age_line = next(
        line
        for line in text.splitlines()
        if line.startswith("strider_runs_exited_unsettled_oldest_age_seconds ")
    )
    age_val = float(age_line.split()[1])
    assert age_val >= 715.0, f"expected >= 715s (>600s alert threshold), got {age_val}"


# ---------------------------------------------------------------------------
# F6: TelemetryStats 活跃长任务基线不被 >2048 短任务淘汰重复累计
# ---------------------------------------------------------------------------


def test_f6_telemetry_stats_active_long_run_survives_2049_short_runs():
    stats = TelemetryStats(max_tracked_runs=2048)
    long_key = ("run_long_0", 1)
    stats.register_run(long_key)
    stats.record_metric_sample(long_key, succeeded=10, failed=1, observed_at=1000.0)

    # 交错完成 2,500 个短任务（超过 2,048 历史缓存上限）
    for i in range(1, 2501):
        key = (f"run_short_{i}", 1)
        stats.register_run(key)
        stats.record_metric_sample(key, succeeded=10, failed=0, observed_at=1000.0 + i)
        stats.finish_run(key)

    # 长任务再次上报相同累计值 10（无新增请求）：总增量必须为 0
    stats.record_metric_sample(long_key, succeeded=10, failed=1, observed_at=4000.0)
    snap = stats.snapshot()
    assert snap["worker_requests_succeeded_total"] == 25010
    assert snap["worker_requests_failed_total"] == 1
    assert snap["active_tracked_runs"] == 1
    assert snap["finished_tracked_runs"] == 2048

    # 长任务新增 3 条成功与 2 条失败：仅累加真实增量
    stats.record_metric_sample(long_key, succeeded=13, failed=3, observed_at=4005.0)
    snap2 = stats.snapshot()
    assert snap2["worker_requests_succeeded_total"] == 25013
    assert snap2["worker_requests_failed_total"] == 3


# ---------------------------------------------------------------------------
# F7 & F8: Alloy 剔除 filename/定标源时间，LokiReader 防乱序多段提前封口
# ---------------------------------------------------------------------------


def test_f7_f8_alloy_drops_filename_sets_timestamp_and_loki_reader_guards_out_of_order_end():
    alloy_text = (REPO_ROOT / "deploy" / "observability" / "alloy.river").read_text(encoding="utf-8")
    assert "stage.label_drop" in alloy_text and '"filename"' in alloy_text
    assert "stage.label_keep" in alloy_text
    assert "stage.timestamp" in alloy_text and '"RFC3339Nano"' in alloy_text and '"UnixNs"' in alloy_text

    ctrl_id = "run_" + "a" * 32
    exec_id = "exec_" + "b" * 32
    # 模拟短尾段（seq=3, seq=4 end）先于旧分段（seq=1, seq=2）进入 Loki
    ingested_rows: list[list[str]] = [
        [
            "1700000103000000000",
            json.dumps({"type": "log", "seq": 3, "message": "tail_3", "control_run_id": ctrl_id, "owner_epoch": 1}),
        ],
        [
            "1700000104000000000",
            json.dumps({"type": "end", "seq": 4, "control_run_id": ctrl_id, "owner_epoch": 1}),
        ],
    ]

    class _LokiHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            payload = {
                "status": "success",
                "data": {"resultType": "streams", "result": [{"stream": {}, "values": list(ingested_rows)}]},
            }
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _LokiHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        reader = logs.LokiReader(
            {"base_url": f"http://127.0.0.1:{port}"},
            ctrl_id,
            exec_id,
            1,
            run_created_at=datetime.fromtimestamp(1700000000, UTC).replace(tzinfo=None),
        )
        # 阶段 1：仅有尾段 seq=3,4 -> 绝不提前封口，明确标识 source_ended=True & ingestion_complete=False
        p1 = reader.page(None, 50)
        assert p1["closed"] is False
        assert p1["source_ended"] is True
        assert p1["ingestion_complete"] is False
        assert p1["gap"] == "loki_ingestion_incomplete"
        assert p1["next_cursor"] is None

        # 阶段 2：旧分段 seq=1,2 晚到入库 -> 重读同一游标获得完整有序 1..4 并正常封口
        ingested_rows.extend(
            [
                [
                    "1700000101000000000",
                    json.dumps({"type": "log", "seq": 1, "message": "head_1", "control_run_id": ctrl_id, "owner_epoch": 1}),
                ],
                [
                    "1700000102000000000",
                    json.dumps({"type": "log", "seq": 2, "message": "head_2", "control_run_id": ctrl_id, "owner_epoch": 1}),
                ],
            ]
        )
        p2 = reader.page(p1["next_cursor"], 50)
        assert p2["closed"] is True
        assert p2["source_ended"] is True
        assert p2["ingestion_complete"] is True
        assert "gap" not in p2
        assert [e["seq"] for e in p2["events"]] == [1, 2, 3, 4]
        assert [e.get("message") for e in p2["events"][:3]] == ["head_1", "head_2", "tail_3"]
        assert p2["events"][-1]["type"] == "end"
    finally:
        srv.shutdown()
        srv.server_close()


# ---------------------------------------------------------------------------
# F11: events_page 末页返回 tail_cursor 支持历史浏览后增量续拉最新事件
# ---------------------------------------------------------------------------


def test_f11_events_page_returns_tail_cursor_for_incremental_catchup(console_engine):
    run_id = "cr_" + uuid4().hex[:20]
    exec_id = "exec_" + uuid4().hex[:20]
    ctrl_id = "run_" + uuid4().hex
    _seed_basic_run(
        console_engine,
        project_id="f11p",
        job_id="job_f11",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id=ctrl_id,
    )
    base_ts = datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=10)
    with console_engine.begin() as conn:
        access.create_account(conn, "f11_admin", "StrongPass_12345678!", [("f11p", "prod")])
        tok = access.login(conn, "f11_admin", "StrongPass_12345678!")["access_token"]
        sess = access.authenticate(conn, f"Bearer {tok}", "run.read")
        for i in range(1, 4):
            conn.execute(
                run_event.insert().values(
                    id=f"ev_f11_{i}",
                    crawl_run_id=run_id,
                    execution_id=exec_id,
                    source="console",
                    owner_epoch=1,
                    event_key=f"k_{i:04d}",
                    occurred_at=base_ts + timedelta(seconds=i),
                    observed_at=base_ts + timedelta(seconds=i),
                    payload={"reason": f"step_{i}"},
                )
            )

    with console_engine.begin() as conn:
        p1 = details.events_page(conn, sess, run_id, limit=10, direction="asc")
    assert p1["has_more"] is False
    assert p1["next_cursor"] is None
    assert isinstance(p1["tail_cursor"], str)
    assert len(p1["items"]) >= 3

    # 翻到末尾后新增 2 条运行事件，使用 tail_cursor 增量拉取只得到新增 2 条且零重复
    with console_engine.begin() as conn:
        for i in (4, 5):
            conn.execute(
                run_event.insert().values(
                    id=f"ev_f11_{i}",
                    crawl_run_id=run_id,
                    execution_id=exec_id,
                    source="console",
                    owner_epoch=1,
                    event_key=f"k_{i:04d}",
                    occurred_at=base_ts + timedelta(seconds=i),
                    observed_at=base_ts + timedelta(seconds=i),
                    payload={"reason": f"step_{i}"},
                )
            )
    with console_engine.begin() as conn:
        p2 = details.events_page(conn, sess, run_id, cursor=p1["tail_cursor"], limit=10, direction="asc")
    assert [item["reason"] for item in p2["items"]] == ["step_4", "step_5"]
    assert p2["tail_cursor"] != p1["tail_cursor"]


# ---------------------------------------------------------------------------
# F12: 路由半开探测遇合作组无外部 I/O 空操作（NOOP）绝不清除退避状态
# ---------------------------------------------------------------------------


def test_f12_cooperation_noop_does_not_reset_half_open_route_backoff(console_engine):
    now = [100.0]
    policy = DispatchPolicy(
        max_workers=1,
        route_failure_threshold=2,
        route_backoff_base_sec=5.0,
        route_backoff_max_sec=30.0,
    )
    tracker = RouteTracker(policy, clock=lambda: now[0])
    route = ("ctrl_flaky", "ns_coop")

    # 构造未就绪的合作组（成员仍在 running，_finalize 本地早退，无任何外部 I/O）
    run_id = "cr_" + uuid4().hex[:20]
    lead_id = "exec_lead_" + uuid4().hex[:12]
    cons_id = "exec_cons_" + uuid4().hex[:12]
    _seed_basic_run(
        console_engine,
        project_id="f12p",
        job_id="job_f12",
        run_id=run_id,
        exec_id=lead_id,
        ctrl_id="run_" + uuid4().hex,
        ctrl_ref=route[0],
        namespace=route[1],
        members=[
            {
                "execution_id": lead_id,
                "control_run_id": "run_" + uuid4().hex,
                "role": "seeder",
                "control_status": "running",
                "exit_status": "PENDING",
            },
            {
                "execution_id": cons_id,
                "control_run_id": "run_" + uuid4().hex,
                "role": "consumer",
                "control_status": "running",
                "exit_status": "PENDING",
            },
        ],
    )

    # 先触发两次真实传输失败进入退避，再推进时钟至半开窗口到期
    tracker.release(route, outcome=OUTCOME_TRANSPORT_FAILURE)
    tracker.release(route, outcome=OUTCOME_TRANSPORT_FAILURE)
    assert tracker.snapshot()[route]["consecutive_failures"] == 2
    assert tracker.snapshot()[route]["backed_off"] is True

    now[0] += 10.0  # 退避到期，进入半开状态
    assert tracker.snapshot()[route]["backed_off"] is False

    # 合作组取得半开名额后因成员未就绪本地早退（NOOP）：绝不能把故障路由误判为恢复健康！
    fake_control = MagicMock()
    finalize_groups(console_engine, fake_control, tracker=tracker, policy=policy)
    fake_control.bind.assert_not_called()

    after_noop = tracker.snapshot()[route]
    assert after_noop["consecutive_failures"] == 2
    assert after_noop["probing"] is False
    assert after_noop["in_flight"] == 0

    # 只有真实远端观察成功（REMOTE_SUCCESS）才清除失败次数
    assert tracker.try_acquire(route, item_id="real_probe") is True
    assert tracker.snapshot()[route]["probing"] is True
    tracker.release(route, outcome=OUTCOME_REMOTE_SUCCESS, item_id="real_probe")
    assert tracker.snapshot()[route]["consecutive_failures"] == 0
    assert tracker.snapshot()[route]["backed_off"] is False
