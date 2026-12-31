"""P4 / WP3 回归测试：作业级受控自动恢复策略、指数退避与预算上限、安全硬闸门、审计与告警。"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.dispatcher.auto_recovery import (
    execute_due_auto_recoveries,
    process_auto_recovery,
    schedule_auto_recoveries,
)
from strider_console.models import (
    alert_notification,
    audit_log,
    auto_recovery_attempt,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    job,
    member,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.services import access, alerts, details, resources, snapshots
from strider_console.services.snapshots import effective, request_digest
from strider_console.services.triggers import attach_claims
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import observed_governance
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_AR = f"""apiVersion: strider.console/v1
project: p4_ar
framework:
  name: strider
  version: {CURRENT_STRIDER_VERSION}
spiders:
  - name: books
    kind: Spider
    factory: p4_ar.workers:build_books
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      modes:
        - checkpoint
        - consume_only
    connections:
      - app_redis
      - app_mysql
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
  - name: air
    kind: AirSpider
    factory: p4_ar.workers:build_air
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_mysql
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""


def _setup_deployment(tmp_path: Path, monkeypatch, *, environment: str = "prod"):
    tmp_path.mkdir(parents=True, exist_ok=True)
    pub_root = tmp_path / f"pub_{environment}"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    live_dir = pub_root / "live" / "dep_ar1"
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {"identity": "ident_ar1", "observed_at": int(time.time()), "capacity": 4, "error": None}
        ),
        encoding="utf-8",
    )
    engine = make_sqlite_engine(tmp_path / f"p4_ar_{environment}.db")
    readiness = {
        "ready": True,
        "backend": "local",
        "identity": "ident_ar1",
        "strider": CURRENT_STRIDER_VERSION,
        "strict": True,
        "delivery": ["transactional"],
        "entries": {"air": "AirSpider"},
        "resources": {
            "app_redis": {"kind": "redis", "db": 0, "generation": 1},
            "app_mysql": {"kind": "mysql", "db": "db_ar"},
        },
        "entry_sink_targets": {
            "books": {"sink_books": "t_books"},
            "air": {"sink_air": "t_air"},
        },
        "queue_governance": observed_governance("books"),
        "recovery": {
            "books": {
                "modes": ["checkpoint", "consume_only"],
                "plan": {"binding_id": "b1", "snapshot_id": "s1", "seed_count": 3},
            },
        },
    }
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p4_ar", repository="https://example.invalid/p4_ar"))
        conn.execute(
            release.insert().values(
                id="rel_ar1",
                project_id="p4_ar",
                git_sha="a" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=MANIFEST_AR,
                registry={"books": "p4_ar.workers:build_books", "air": "p4_ar.workers:build_air"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_ar1",
                project_id="p4_ar",
                environment=environment,
                release_id="rel_ar1",
                pool="pool_a",
                control_ref="ctrl_a",
                namespace=f"p4_ar:{environment}:rel_ar1:pool_a:dep_ar1",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings={"app_redis": "redis_a", "app_mysql": "mysql_a"},
                readiness=readiness,
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p4_ar",
                environment=environment,
                deployment_id="dep_ar1",
                revision=1,
            )
        )
    return engine


def _setup_env(tmp_path: Path, monkeypatch, *, environment: str = "prod", with_rbac=False):
    engine = _setup_deployment(tmp_path, monkeypatch, environment=environment)
    with engine.begin() as conn:
        op_id = access.create_account(conn, "op_ar", "OpArPass1234567!")
        conn.execute(
            member.insert().values(
                project_id="p4_ar", environment=environment, account_id=op_id, role="operator"
            )
        )
        op_token = access.login(conn, "op_ar", "OpArPass1234567!")["access_token"]
        dev_token = None
        if with_rbac:
            access.create_account(
                conn, "admin_ar", "AdminArPass12345!", admin_scopes=[("p4_ar", environment)]
            )
            dev_id = access.create_account(conn, "dev_ar", "DevArPass123456!")
            conn.execute(
                member.insert().values(
                    project_id="p4_ar", environment=environment, account_id=dev_id, role="developer"
                )
            )
            dev_token = access.login(conn, "dev_ar", "DevArPass123456!")["access_token"]
    return engine, op_id, op_token, dev_token


def _make_client(engine):
    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
    return app.test_client()


def test_auto_recovery_policy_validation_and_rbac(tmp_path: Path, monkeypatch):
    engine, _, op_token, dev_token = _setup_env(tmp_path, monkeypatch, environment="prod", with_rbac=True)
    client = _make_client(engine)
    op_hdr = {"Authorization": f"Bearer {op_token}"}
    dev_hdr = {"Authorization": f"Bearer {dev_token}"}

    # 1. 创建作业时校验 recover_only 与 recovery_mode=none 冲突
    resp = client.post(
        "/api/v1/jobs",
        headers=op_hdr,
        json={
            "project_id": "p4_ar",
            "environment": "prod",
            "entry": "books",
            "expected_default_revision": 1,
            "recovery_mode": "none",
            "auto_recovery_policy": {
                "enabled": True,
                "strategy": "recover_only",
            },
        },
    )
    assert resp.status_code == 400
    assert resp.get_json()["error"] == "invalid_auto_recovery_policy"

    # 2. 创建合法作业（启用自动恢复策略）
    resp = client.post(
        "/api/v1/jobs",
        headers=op_hdr,
        json={
            "project_id": "p4_ar",
            "environment": "prod",
            "entry": "books",
            "expected_default_revision": 1,
            "recovery_mode": "checkpoint",
            "display_name": "图书主采集",
            "auto_recovery_policy": {
                "enabled": True,
                "strategy": "recover_then_rerun",
                "retry_on": ["oom_killed", "runtime_failed"],
                "max_retries": 2,
                "initial_delay_seconds": 30,
                "backoff_multiplier": 2.0,
                "max_delay_seconds": 300,
                "window_seconds": 3600,
                "window_max_restarts": 5,
            },
        },
    )
    assert resp.status_code == 201, resp.get_json()
    job_id = resp.get_json()["job_id"]

    # 3. prod 环境 developer 编辑策略返回 403
    denied = client.patch(
        f"/api/v1/jobs/{job_id}/policy",
        headers=dev_hdr,
        json={
            "expected_revision": 1,
            "auto_recovery_policy": {"enabled": False},
        },
    )
    assert denied.status_code == 403

    # 4. 非法参数边界拒绝（max_retries=6 / max_delay < initial_delay / 空 retry_on）
    for bad in (
        {"enabled": True, "max_retries": 6},
        {"enabled": True, "initial_delay_seconds": 120, "max_delay_seconds": 60},
        {"enabled": True, "retry_on": []},
        {"enabled": True, "backoff_multiplier": 5.0},
    ):
        r = client.patch(
            f"/api/v1/jobs/{job_id}/policy",
            headers=op_hdr,
            json={"expected_revision": 1, "auto_recovery_policy": bad},
        )
        assert r.status_code == 400, bad
        assert r.get_json()["error"] == "invalid_auto_recovery_policy"

    # 5. operator 正常更新策略并递增 revision
    updated = client.patch(
        f"/api/v1/jobs/{job_id}/policy",
        headers=op_hdr,
        json={
            "expected_revision": 1,
            "auto_recovery_policy": {
                "enabled": True,
                "strategy": "recover_only",
                "retry_on": ["oom_killed"],
                "max_retries": 3,
                "initial_delay_seconds": 60,
                "backoff_multiplier": 1.5,
                "max_delay_seconds": 600,
                "window_seconds": 1800,
                "window_max_restarts": 4,
            },
        },
    )
    assert updated.status_code == 200, updated.get_json()
    body = updated.get_json()
    assert body["revision"] == 2
    assert body["auto_recovery_policy"]["max_retries"] == 3
    assert body["auto_recovery_policy"]["strategy"] == "recover_only"

    # 6. test 环境 developer 允许修改自动恢复策略
    engine_t, _, op_t, dev_t = _setup_env(tmp_path, monkeypatch, environment="test", with_rbac=True)
    client_t = _make_client(engine_t)
    created_t = client_t.post(
        "/api/v1/jobs",
        headers={"Authorization": f"Bearer {op_t}"},
        json={
            "project_id": "p4_ar",
            "environment": "test",
            "entry": "air",
            "expected_default_revision": 1,
        },
    )
    assert created_t.status_code == 201
    tid = created_t.get_json()["job_id"]
    ok_dev = client_t.patch(
        f"/api/v1/jobs/{tid}/policy",
        headers={"Authorization": f"Bearer {dev_t}"},
        json={
            "expected_revision": 1,
            "auto_recovery_policy": {"enabled": True, "strategy": "rerun_only"},
        },
    )
    assert ok_dev.status_code == 200, ok_dev.get_json()


def _seed_single_run(
    engine,
    *,
    job_id: str,
    entry_name: str = "books",
    recovery_mode: str = "checkpoint",
    policy: dict,
    owner_id: str | None = None,
    display_name: str | None = "图书主采集",
    release_business_claims: bool = False,
    control_status: str = "failed",
    exit_code: int = 137,
    exit_status: str = "VERIFIED",
    evidence_status: str = "CONFIRMED",
    acceptance_status: str = "FAILED",
    desired_state: str = "RUN",
    open_manual_review: bool = False,
):
    run_id = f"cr_{uuid4().hex}"
    exec_id = f"exec_{uuid4().hex}"
    ctrl_id = f"run_{uuid4().hex}"
    tr_id = f"tr_{uuid4().hex}"
    with engine.begin() as conn:
        exists_job = conn.scalar(sa.select(job.c.id).where(job.c.id == job_id))
        if exists_job is None:
            conn.execute(
                job.insert().values(
                    id=job_id,
                    project_id="p4_ar",
                    deployment_id="dep_ar1",
                    revision=1,
                    entry=entry_name,
                    parameters={},
                    mutex_rules={"overlap": "SKIP"},
                    recovery_mode=recovery_mode,
                    auto_recovery_policy=policy,
                    acceptance_rules={},
                    metadata_revision=1,
                    display_name=display_name,
                    owner_account_id=owner_id,
                    tags=["核心"],
                )
            )
        dep = conn.execute(sa.select(deployment).where(deployment.c.id == "dep_ar1")).one()
        aliases = ["app_redis", "app_mysql"] if entry_name == "books" else ["app_mysql"]
        kind = "Spider" if entry_name == "books" else "AirSpider"
        keys = resources.resource_keys(
            job_id,
            entry_name,
            aliases,
            dep.bindings,
            dep.readiness,
            ctrl_id,
            kind=kind,
            parameters={},
        )
        gens = resources.reserve(conn, job_id, keys)
        conn.execute(
            trigger_record.insert().values(
                id=tr_id,
                job_id=job_id,
                trigger_key=f"manual:{tr_id}",
                source="manual",
                caller=owner_id or "usr_op",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={
                    "decision": "ACCEPTED",
                    "project_id": "p4_ar",
                    "environment": "prod",
                    "job_id": job_id,
                    "crawl_run_id": run_id,
                    "trigger_id": tr_id,
                },
            )
        )
        snapshots.record_initial_run(
            conn,
            trigger_id=tr_id,
            crawl_run_id=run_id,
            runtime_run_id=ctrl_id,
            execution_id=exec_id,
            control_run_id=ctrl_id,
            intent_id=f"start_{uuid4().hex}",
            parameters={},
            resource_keys=keys,
        )
        attach_claims(conn, run_id, exec_id, gens, 1)
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == exec_id)
            .values(phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_id)
            .values(
                desired_state=desired_state,
                control_status=control_status,
                activation_stage="activated",
                owner_epoch=1,
                exit_status=exit_status,
                unverified_since=sa.func.utc_timestamp(6) if exit_status == "UNVERIFIED" else None,
                exit_code=exit_code,
                evidence_status=evidence_status,
            )
        )
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == run_id)
            .values(acceptance_status=acceptance_status, recovery_failure_at=sa.func.utc_timestamp(6),
                    recovery_due_at=sa.func.utc_timestamp(6))
        )
        now_dt = datetime.now(UTC).replace(tzinfo=None)
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                owner_epoch=1,
                source="exit",
                event_key="exit:1",
                occurred_at=now_dt,
                payload={"exit_code": exit_code, "source": "local"},
            )
        )
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                owner_epoch=1,
                source="control",
                event_key="control:1",
                occurred_at=now_dt,
                payload={
                    "status": control_status,
                    "activation_stage": "activated",
                    "termination_unverified": False,
                    "launch_pending": False,
                    "seeds": {"cursor": 2, "complete": False},
                    "identity": {"pid": 1234},
                },
            )
        )
        if open_manual_review:
            conn.execute(
                run_event.insert().values(
                    id=f"ev_{uuid4().hex}",
                    crawl_run_id=run_id,
                    execution_id=exec_id,
                    owner_epoch=1,
                    source="manual",
                    event_key="manual:1",
                    occurred_at=now_dt,
                    payload={"reason": "manual_review_requested"},
                )
            )
        # 释放计算槽（模拟 verified exit 释放 job_slot）
        if exit_status == "VERIFIED":
            jslot = resources.job_slot(job_id)
            to_release = {k: g for k, g in gens.items() if release_business_claims or k == jslot}
            resources.release_claims(conn, run_id, to_release)
    return run_id, exec_id


def _fail_execution(engine, run_id: str, exec_id: str, *, job_id: str, exit_code: int = 137, release_all: bool = False):
    with engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == exec_id)
            .values(phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_id)
            .values(
                control_status="failed",
                activation_stage="activated",
                owner_epoch=1,
                exit_status="VERIFIED",
                exit_code=exit_code,
                evidence_status="CONFIRMED",
            )
        )
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == run_id)
            .values(acceptance_status="FAILED", recovery_failure_at=sa.func.utc_timestamp(6),
                    recovery_due_at=sa.func.utc_timestamp(6))
        )
        now_dt = datetime.now(UTC).replace(tzinfo=None)
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                owner_epoch=1,
                source="exit",
                event_key=f"exit:{exec_id}",
                occurred_at=now_dt,
                payload={"exit_code": exit_code, "source": "local"},
            )
        )
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                owner_epoch=1,
                source="control",
                event_key=f"control:{exec_id}",
                occurred_at=now_dt,
                payload={
                    "status": "failed",
                    "activation_stage": "activated",
                    "termination_unverified": False,
                    "launch_pending": False,
                    "seeds": {"cursor": 2, "complete": False},
                    "identity": {"pid": 1234},
                },
            )
        )
        claims = resources.original_claims(conn, exec_id)
        jslot = resources.job_slot(job_id)
        to_release = {k: g for k, g in claims.items() if release_all or k == jslot}
        resources.release_claims(conn, run_id, to_release)


def test_oom_backoff_chain_and_exhausted_alert(tmp_path: Path, monkeypatch):
    engine, op_id, op_token, _ = _setup_env(tmp_path, monkeypatch, environment="prod")
    policy = {
        "enabled": True,
        "strategy": "recover_then_rerun",
        "retry_on": ["oom_killed", "runtime_failed"],
        "max_retries": 2,
        "initial_delay_seconds": 30,
        "backoff_multiplier": 2.0,
        "max_delay_seconds": 600,
        "window_seconds": 3600,
        "window_max_restarts": 10,
    }
    run_id, exec1_id = _seed_single_run(
        engine,
        job_id="job_oom",
        entry_name="books",
        recovery_mode="checkpoint",
        policy=policy,
        owner_id=op_id,
        exit_code=137,
    )

    t0 = datetime.now(UTC).replace(tzinfo=None)
    assert schedule_auto_recoveries(engine, now=t0) == 1
    # 幂等：重复扫描不产生第二条排程
    assert schedule_auto_recoveries(engine, now=t0) == 0

    with engine.connect() as conn:
        ar1 = conn.execute(sa.select(auto_recovery_attempt)).one()
        assert ar1.attempt_no == 1
        assert ar1.strategy == "recover"
        assert ar1.trigger_reason == "oom_killed"
        assert ar1.state == "SCHEDULED"
        assert ar1.scheduled_at == t0 + timedelta(seconds=30)

    fake_control = MagicMock()
    fake_control.routes = {"dep_ar1": {"control": "redis://fake"}}
    fake_record = SimpleNamespace(successor_run_id=None, seed_cursor=2, seed_complete=False,
                                  seed_verified=2, seed_generation="g", seed_dataset="data", seed_intent=None)
    fake_current = {
        "status": "failed",
        "owner_epoch": 1,
        "observation": {
            "termination_unverified": False,
            "launch_pending": False,
            "exit_proof": {"exit_code": 137, "source": "local", "observed_at": "2026-01-01T00:00:00Z"},
            "seeds": {"cursor": 2, "complete": False},
            "identity": {"pid": 1234},
        },
    }
    fake_facts = {
        "check": {
            "gaps": [],
            "inputs": {"sink_books": {"receipts": Counter(), "commits": []}},
        },
        "inventory": {
            "task_dispatch": "NOT_APPLICABLE",
            "queue": {
                "pending_keys": ["k1", "k2"],
                "completed_keys": [],
                "ready": 2,
                "delayed": 0,
                "completed": 0,
                "tombstone_evictions": 0,
            },
            "outbox": {"succeeded": 0},
        },
        "gaps": [],
    }

    with (
        patch(
            "strider_console.dispatcher.recovery._read_previous_control",
            return_value=(fake_record, fake_current),
        ),
        patch(
            "strider_console.dispatcher.recovery._fetch_business_facts",
            return_value=fake_facts,
        ),
    ):
        # 未到退避时间，不执行
        assert execute_due_auto_recoveries(engine, fake_control, now=t0 + timedelta(seconds=15)) == 0
        # 到达 30s，执行第 1 次 recover
        assert execute_due_auto_recoveries(engine, fake_control, now=t0 + timedelta(seconds=30)) == 1

    with engine.connect() as conn:
        ar1 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 1)).one()
        assert ar1.state == "ACCEPTED"
        exec2_id = ar1.target_execution_id
        assert exec2_id is not None and exec2_id != exec1_id
        assert ar1.target_crawl_run_id == run_id
        audits = conn.execute(
            sa.select(audit_log).where(audit_log.c.action == "run.auto_recover")
        ).all()
        assert len(audits) == 1
        assert audits[0].account_id == "system:auto_recovery"
        assert audits[0].decision == "ALLOW"
        # 验证 details.detail 返回 auto_recovery_policy 与 auto_recovery_attempts
        op_actor = access.Session(op_id, access._digest(op_token))
        det = details.detail(conn, op_actor, run_id)
        assert det["auto_recovery_policy"]["max_retries"] == 2
        assert len(det["auto_recovery_attempts"]) == 1
        assert det["auto_recovery_attempts"][0]["state"] == "ACCEPTED"
        # 原地接续沿用 Run ID，新执行不能把上一代的 ACCEPTED 当作自己的决定。
        assert det["execution_id"] == exec2_id
        assert det["auto_recovery_status"]["state"] == "UNKNOWN"

    # 第 2 次执行再次 OOM 失败 -> 指数退避 30 * 2^1 = 60s
    _fail_execution(engine, run_id, exec2_id, job_id="job_oom", exit_code=137)
    with engine.begin() as conn:
        assert details.detail(conn, op_actor, run_id)["auto_recovery_status"]["state"] == "PENDING"
    t1 = t0 + timedelta(seconds=90)
    assert schedule_auto_recoveries(engine, now=t1) == 1
    with engine.connect() as conn:
        ar2 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 2)).one()
        assert ar2.state == "SCHEDULED"
        assert ar2.scheduled_at == t1 + timedelta(seconds=60)

    with (
        patch(
            "strider_console.dispatcher.recovery._read_previous_control",
            return_value=(fake_record, fake_current),
        ),
        patch(
            "strider_console.dispatcher.recovery._fetch_business_facts",
            return_value=fake_facts,
        ),
    ):
        assert execute_due_auto_recoveries(engine, fake_control, now=t1 + timedelta(seconds=60)) == 1

    with engine.connect() as conn:
        ar2 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 2)).one()
        assert ar2.state == "ACCEPTED"
        exec3_id = ar2.target_execution_id

    # 第 3 次执行仍然 OOM -> 触发 max_retries=2 预算耗尽（EXHAUSTED + 告警）
    _fail_execution(engine, run_id, exec3_id, job_id="job_oom", exit_code=137)
    t2 = t1 + timedelta(seconds=200)
    assert schedule_auto_recoveries(engine, now=t2) == 1
    with engine.connect() as conn:
        ar3 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 3)).one()
        assert ar3.state == "EXHAUSTED"
        assert ar3.detail == "max_retries_exceeded:2/2"
        notifs = conn.execute(
            sa.select(alert_notification).where(alert_notification.c.reason == "auto_recovery_exhausted")
        ).all()
        assert len(notifs) == 1
        payload = notifs[0].payload
        assert payload["stage"] == "auto_recovery"
        assert payload["job_display_name"] == "图书主采集"
        assert payload["owner_username"] == "op_ar"
        am = alerts.format_alertmanager_payload(payload, console_base_url="https://console.example")[0]
        assert am["labels"]["severity"] == "critical"
        assert am["labels"]["reason"] == "auto_recovery_exhausted"
        assert am["annotations"]["auto_recovery_detail"] == "max_retries_exceeded:2/2"
        assert "自动恢复策略" in am["annotations"]["summary"]


def test_hard_gates_user_stop_unverified_conflict_manual_review(tmp_path: Path, monkeypatch):
    policy = {
        "enabled": True,
        "strategy": "recover_then_rerun",
        "retry_on": ["runtime_failed", "oom_killed"],
        "max_retries": 2,
        "initial_delay_seconds": 30,
        "backoff_multiplier": 2.0,
        "max_delay_seconds": 300,
        "window_seconds": 3600,
        "window_max_restarts": 5,
    }
    # A. 用户主动停止：绝不重启也不生成 attempt
    eng_stop, op_stop, _, _ = _setup_env(tmp_path / "case_stop", monkeypatch, environment="prod")
    _seed_single_run(
        eng_stop,
        job_id="job_stop",
        policy=policy,
        owner_id=op_stop,
        control_status="stopped",
        desired_state="STOP",
        exit_code=0,
    )
    assert schedule_auto_recoveries(eng_stop) == 0
    with eng_stop.connect() as conn:
        assert conn.scalar(sa.select(crawl_run.c.recovery_evaluation)) == "user_stopped"
        assert conn.execute(sa.select(auto_recovery_attempt)).all() == []
        assert conn.execute(sa.select(alert_notification)).all() == []

    # B/C/D. 退出未核验 / 证据冲突 / 人工核对未结案：全部 BLOCKED + auto_recovery_blocked 告警
    cases = [
        (
            "case_unv",
            "exit_unverified",
            dict(control_status="failed", exit_status="UNVERIFIED", acceptance_status="PENDING", exit_code=1),
        ),
        (
            "case_conf",
            "evidence_conflict",
            dict(
                control_status="failed",
                exit_status="VERIFIED",
                evidence_status="CONFLICT",
                acceptance_status="UNKNOWN",
                exit_code=1,
            ),
        ),
        (
            "case_mr",
            "manual_review_open",
            dict(
                control_status="failed",
                exit_status="VERIFIED",
                evidence_status="CONFIRMED",
                acceptance_status="FAILED",
                open_manual_review=True,
                exit_code=1,
            ),
        ),
    ]
    for sub, expected_detail, kwargs in cases:
        eng, op_id, _, _ = _setup_env(tmp_path / sub, monkeypatch, environment="prod")
        run_id, _ = _seed_single_run(eng, job_id=f"job_{sub}", policy=policy, owner_id=op_id, **kwargs)
        # 未核实要实际等待 30 秒，冲突和人工核对立即阻断。
        observed = datetime.now(UTC).replace(tzinfo=None)
        if expected_detail == "exit_unverified":
            assert schedule_auto_recoveries(eng, now=observed) == 0
            observed += timedelta(seconds=30)
        assert schedule_auto_recoveries(eng, now=observed) == 1
        with eng.connect() as conn:
            row = conn.execute(sa.select(auto_recovery_attempt)).one()
            assert row.crawl_run_id == run_id
            assert row.state == "BLOCKED"
            assert row.trigger_reason == "unsafe_state"
            assert row.detail == expected_detail
            notif = conn.execute(
                sa.select(alert_notification).where(alert_notification.c.reason == "auto_recovery_blocked")
            ).one()
            assert notif.payload["auto_recovery_detail"] == expected_detail


def test_rerun_chain_and_sliding_window_budget(tmp_path: Path, monkeypatch):
    engine, op_id, _, _ = _setup_env(tmp_path, monkeypatch, environment="prod")
    policy = {
        "enabled": True,
        "strategy": "rerun_only",
        "retry_on": ["delivery_incomplete", "runtime_failed"],
        "max_retries": 5,
        "initial_delay_seconds": 10,
        "backoff_multiplier": 1.0,
        "max_delay_seconds": 60,
        "window_seconds": 3600,
        "window_max_restarts": 2,
    }
    cr1, _ = _seed_single_run(
        engine,
        job_id="job_win",
        entry_name="air",
        recovery_mode="none",
        policy=policy,
        owner_id=op_id,
        release_business_claims=True,
        control_status="succeeded",
        exit_code=0,
        acceptance_status="FAILED",
    )

    fake_control = MagicMock()
    fake_control.routes = {"dep_ar1": {"control": "redis://fake"}}
    fake_control.bind.return_value = SimpleNamespace(store=SimpleNamespace(redis_client=MagicMock()))
    fresh_facts = {
        "check": {
            "gaps": [],
            "inputs": {"sink_air": {"receipts": Counter(), "commits": []}},
        },
        "inventory": None,
        "gaps": [],
    }
    t0 = datetime.now(UTC).replace(tzinfo=None)

    with patch(
        "strider_console.dispatcher.recovery._fetch_business_facts",
        return_value=fresh_facts,
    ):
        assert schedule_auto_recoveries(engine, now=t0) == 1
        assert execute_due_auto_recoveries(engine, fake_control, now=t0 + timedelta(seconds=10)) == 1
        # 幂等：重复执行无副作用
        res = process_auto_recovery(engine, fake_control, now=t0 + timedelta(seconds=11))
        assert res == {"scheduled": 0, "executed": 0}

    with engine.connect() as conn:
        ar1 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 1)).one()
        assert ar1.strategy == "rerun"
        assert ar1.trigger_reason == "delivery_incomplete"
        assert ar1.state == "ACCEPTED"
        cr2 = ar1.target_crawl_run_id
        exec2 = ar1.target_execution_id
        assert cr2 is not None and cr2 != cr1
        cr2_row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == cr2)).one()
        assert cr2_row.snapshot["root_crawl_run_id"] == cr1
        tr_row = conn.execute(
            sa.select(trigger_record).where(trigger_record.c.id == cr2_row.trigger_id)
        ).one()
        assert tr_row.source == "auto_recovery"
        assert tr_row.caller == "system:auto_recovery"

    # 第 2 个运行失败 -> 第 2 次 rerun 成功
    _fail_execution(engine, cr2, exec2, job_id="job_win", exit_code=1, release_all=True)
    t1 = t0 + timedelta(seconds=60)
    with patch(
        "strider_console.dispatcher.recovery._fetch_business_facts",
        return_value=fresh_facts,
    ):
        assert schedule_auto_recoveries(engine, now=t1) == 1
        assert execute_due_auto_recoveries(engine, fake_control, now=t1 + timedelta(seconds=10)) == 1

    with engine.connect() as conn:
        ar2 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 2)).one()
        assert ar2.root_crawl_run_id == cr1
        assert ar2.state == "ACCEPTED"
        cr3 = ar2.target_crawl_run_id
        exec3 = ar2.target_execution_id

    # 第 3 个运行在同 3600s 窗口内失败 -> 触发 window_max_restarts=2 预算耗尽
    _fail_execution(engine, cr3, exec3, job_id="job_win", exit_code=1, release_all=True)
    t2 = t1 + timedelta(seconds=60)
    assert schedule_auto_recoveries(engine, now=t2) == 1
    with engine.connect() as conn:
        ar3 = conn.execute(sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.attempt_no == 3)).one()
        assert ar3.root_crawl_run_id == cr1
        assert ar3.state == "EXHAUSTED"
        assert ar3.detail == "window_budget_exceeded:2/2"
        exhausted_alerts = conn.execute(
            sa.select(alert_notification).where(alert_notification.c.reason == "auto_recovery_exhausted")
        ).all()
        assert len(exhausted_alerts) == 1


def test_unverified_grace_pagination_and_stage3_fence(tmp_path: Path, monkeypatch):
    """回归验证 P1-4（防 24h 队头饥饿游标分页）、P2-2c（瞬态 UNVERIFIED 宽限窗口）与 P2-3（阶段 3 接管栅栏）。"""
    # 1. P2-2c：UNVERIFIED 宽限期内暂缓落盘 BLOCKED，过宽限期才阻断并告警
    eng_g, op_g, _, _ = _setup_env(tmp_path / "grace", monkeypatch, environment="prod")
    policy_g = {
        "enabled": True,
        "strategy": "rerun_only",
        "retry_on": ["oom_killed"],
        "max_retries": 2,
        "initial_delay_seconds": 10,
        "backoff_multiplier": 1.0,
        "max_delay_seconds": 60,
        "window_seconds": 3600,
        "window_max_restarts": 5,
    }
    run_g, ex_g = _seed_single_run(
        eng_g,
        job_id="job_grace",
        entry_name="air",
        recovery_mode="none",
        policy=policy_g,
        owner_id=op_g,
        control_status="failed",
        exit_status="UNVERIFIED",
        acceptance_status="PENDING",
        exit_code=1,
    )
    t0 = datetime.now(UTC).replace(tzinfo=None)
    with eng_g.begin() as conn:
        conn.execute(
            execution.update().where(execution.c.id == ex_g).values(observed_at=t0)
        )
    # 宽限期（30s）内不落 BLOCKED，允许后续对账转为 VERIFIED
    assert schedule_auto_recoveries(eng_g, now=t0 + timedelta(seconds=10), unverified_grace_seconds=30) == 0
    with eng_g.connect() as conn:
        assert conn.execute(sa.select(auto_recovery_attempt)).all() == []
    # 超过 30s 宽限期后正式 BLOCKED
    assert schedule_auto_recoveries(eng_g, now=t0 + timedelta(seconds=35), unverified_grace_seconds=30) == 1
    with eng_g.connect() as conn:
        ar_row = conn.execute(sa.select(auto_recovery_attempt)).one()
        assert ar_row.state == "BLOCKED"
        assert ar_row.detail == "exit_unverified"

    # 2. P1-4：70 条不匹配 retry_on 的失败运行不能饿死第 71 条 OOM 运行
    eng_p, op_p, _, _ = _setup_env(tmp_path / "page", monkeypatch, environment="prod")
    for i in range(70):
        _seed_single_run(
            eng_p,
            job_id=f"job_skip_{i}",
            entry_name="air",
            recovery_mode="none",
            policy=policy_g,
            owner_id=op_p,
            release_business_claims=True,
            control_status="failed",
            exit_status="VERIFIED",
            acceptance_status="FAILED",
            exit_code=1,  # runtime_failed 不在 retry_on=["oom_killed"] 内
        )
    run_target, _ = _seed_single_run(
        eng_p,
        job_id="job_target_oom",
        entry_name="air",
        recovery_mode="none",
        policy=policy_g,
        owner_id=op_p,
        release_business_claims=True,
        control_status="failed",
        exit_status="VERIFIED",
        acceptance_status="FAILED",
        exit_code=137,  # 命中 oom_killed
    )
    assert schedule_auto_recoveries(eng_p, now=datetime.now(UTC).replace(tzinfo=None)) == 1
    with eng_p.connect() as conn:
        found = conn.execute(sa.select(auto_recovery_attempt)).one()
        assert found.crawl_run_id == run_target
        assert found.state == "SCHEDULED"

    # 3. P2-3：阶段 2 期间若另一个派发器接管并刷新 updated_at，滞后派发器阶段 3 不得覆写记录
    t_exec = datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=20)
    fake_ctrl = MagicMock()
    fake_ctrl.routes = {"dep_ar1": {"control": "redis://fake"}}
    fake_ctrl.bind.return_value = SimpleNamespace(store=SimpleNamespace(redis_client=MagicMock()))

    def _simulate_takeover_and_fail(route, snap):
        with eng_p.begin() as conn:
            conn.execute(
                auto_recovery_attempt.update()
                .where(auto_recovery_attempt.c.id == found.id)
                .values(updated_at=t_exec + timedelta(seconds=5))
            )
        raise RuntimeError("boom") if False else __import__("strider_console.dispatcher.recovery", fromlist=["Blocked"]).Blocked("simulated_stale_error")

    with patch(
        "strider_console.dispatcher.recovery._fetch_business_facts",
        side_effect=_simulate_takeover_and_fail,
    ):
        assert execute_due_auto_recoveries(eng_p, fake_ctrl, now=t_exec) == 0

    with eng_p.connect() as conn:
        after = conn.execute(
            sa.select(auto_recovery_attempt).where(auto_recovery_attempt.c.id == found.id)
        ).one()
        # 滞后派发器因 updated_at 栅栏不匹配放弃写入，未将新接管者覆写为 BLOCKED
        assert after.state == "EXECUTING"
        assert after.updated_at == t_exec + timedelta(seconds=5)


def test_dual_thread_concurrent_process_auto_recovery_exact_once(tmp_path: Path, monkeypatch):
    """双线程屏障并发调用 process_auto_recovery，验证精确一次建单与执行且无报错。"""
    import threading

    engine, op_id, _, _ = _setup_env(tmp_path, monkeypatch, environment="prod")
    policy = {
        "enabled": True,
        "strategy": "rerun_only",
        "retry_on": ["oom_killed"],
        "max_retries": 2,
        "initial_delay_seconds": 10,
        "backoff_multiplier": 1.0,
        "max_delay_seconds": 60,
        "window_seconds": 3600,
        "window_max_restarts": 5,
    }
    cr1, _ = _seed_single_run(
        engine,
        job_id="job_race",
        entry_name="air",
        recovery_mode="none",
        policy=policy,
        owner_id=op_id,
        release_business_claims=True,
        control_status="failed",
        exit_code=137,
        acceptance_status="FAILED",
    )
    fake_control = MagicMock()
    fake_control.routes = {"dep_ar1": {"control": "redis://fake"}}
    fake_control.bind.return_value = SimpleNamespace(store=SimpleNamespace(redis_client=MagicMock()))
    fresh_facts = {
        "check": {"gaps": [], "inputs": {"sink_air": {"receipts": Counter(), "commits": []}}},
        "inventory": None,
        "gaps": [],
    }
    t0 = datetime.now(UTC).replace(tzinfo=None)
    barrier_sched = threading.Barrier(2)
    barrier_exec = threading.Barrier(2)
    sched_counts: list[int] = []
    exec_counts: list[int] = []
    errors: list[BaseException] = []

    def _worker():
        try:
            barrier_sched.wait(timeout=5)
            sched_counts.append(schedule_auto_recoveries(engine, now=t0))
            barrier_exec.wait(timeout=5)
            exec_counts.append(
                execute_due_auto_recoveries(engine, fake_control, now=t0 + timedelta(seconds=15))
            )
        except BaseException as exc:
            errors.append(exc)

    with patch(
        "strider_console.dispatcher.recovery._fetch_business_facts",
        return_value=fresh_facts,
    ):
        threads = [threading.Thread(target=_worker) for _ in range(2)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=10)

    assert not errors, errors
    assert sum(sched_counts) == 1
    assert sum(exec_counts) == 1
    with engine.connect() as conn:
        attempts = conn.execute(sa.select(auto_recovery_attempt)).all()
        assert len(attempts) == 1
        assert attempts[0].state == "ACCEPTED"
        child_runs = conn.execute(
            sa.select(crawl_run).where(crawl_run.c.parent_run_id == cr1)
        ).all()
        assert len(child_runs) == 1


