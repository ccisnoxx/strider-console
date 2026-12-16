"""P2 / WP4 回归测试：业务告警上下文增强、Alertmanager 低基数指纹稳定性、脱敏截断与旧版载荷兼容。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import (
    alert_notification,
    crawl_run,
    deployment,
    deployment_default,
    execution,
    job,
    project,
    release,
    run_event,
    trigger_record,
)
from strider_console.services import access, alerts
from strider_console.services.resources import job_slot
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = """apiVersion: strider.console/v1
project: p2_alert
framework:
  name: strider
  version: 1.0.0a2+st402.1
spiders:
  - name: books
    kind: Spider
    factory: p2_alert.workers:build_books
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_redis
      - app_mysql
"""


def _seed_alert_job(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "alert_ctx.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p2_alert", repository="repo_alert"))
        conn.execute(
            release.insert().values(
                id="rel_a1",
                project_id="p2_alert",
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest=MANIFEST_YAML,
                registry={"books": "p2_alert.workers:build_books"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_a1",
                project_id="p2_alert",
                release_id="rel_a1",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p2_alert:prod:rel_a1:local:dep_a1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={"ready": True, "backend": "local"},
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p2_alert",
                environment="prod",
                deployment_id="dep_a1",
                revision=1,
            )
        )
        alice_id = access.create_account(conn, "alice_ops", "AlicePass_12345678!", [("p2_alert", "prod")])
        bob_id = access.create_account(conn, "bob_ops", "BobPass_1234567890!")
        conn.execute(
            job.insert().values(
                id="job_alert_1",
                project_id="p2_alert",
                deployment_id="dep_a1",
                revision=1,
                entry="books",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
                display_name="图书类目日更",
                owner_account_id=alice_id,
                tags=["核心", "图书"],
                runbook_note=(
                    "失败时先核对上游限流状态。\n"
                    "切勿使用 mysql://root:supersecret@db:3306/app 或 "
                    "Bearer tok_secret_xyz 或 eyJhbGciOiJIUzI1NiJ9.payload.sig 或 "
                    "password=leaked_pwd。\n" + ("补充排查步骤 " * 50)
                ),
            )
        )
    return engine, alice_id, bob_id


def _insert_run_and_execution(
    engine: sa.Engine,
    *,
    job_id: str,
    generation: int,
    control_status: str,
    exit_status: str,
    exit_code: int | None,
    acceptance_status: str,
    evidence_status: str = "CONFIRMED",
    cooperative: bool = False,
):
    now = datetime.now(UTC).replace(tzinfo=None)
    run_id = f"cr_{uuid4().hex}"
    tr_id = f"tr_{uuid4().hex}"
    exec_id = f"exec_{uuid4().hex}"
    ctrl_id = f"run_{uuid4().hex}"
    snap: dict = {
        "project_id": "p2_alert",
        "job_id": job_id,
        "job_revision": 1,
        "trigger_id": tr_id,
        "crawl_run_id": run_id,
        "runtime_run_id": ctrl_id,
        "control_run_id": ctrl_id,
        "execution_id": exec_id,
        "entry": "books",
        "spider_kind": "Spider",
        "parameters": {},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "resource_keys": [job_slot(job_id)],
        "deployment": {"id": "dep_a1", "environment": "prod"},
    }
    extra_members = []
    if cooperative:
        c1_id = f"exec_{uuid4().hex}"
        c2_id = f"exec_{uuid4().hex}"
        snap["members"] = [
            {"execution_id": exec_id, "role": "seeder", "slot": 0},
            {"execution_id": c1_id, "role": "consumer", "slot": 0},
            {"execution_id": c2_id, "role": "consumer", "slot": 1},
        ]
        extra_members = [(c1_id, 0), (c2_id, 1)]

    with engine.begin() as conn:
        conn.execute(
            trigger_record.insert().values(
                id=tr_id,
                job_id=job_id,
                trigger_key=f"alert_gen_{generation}",
                source="manual",
                caller="alice_ops",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": run_id},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id=run_id,
                trigger_id=tr_id,
                runtime_run_id=ctrl_id,
                snapshot=snap,
                acceptance_status=acceptance_status,
            )
        )
        conn.execute(
            execution.insert().values(
                id=exec_id,
                crawl_run_id=run_id,
                control_run_id=ctrl_id,
                role="seeder" if cooperative else "worker",
                slot=0,
                attempt=1,
                control_ref="ctrl-local",
                namespace="p2_alert:prod:rel_a1:local:dep_a1",
                desired_state="RUN",
                control_status=control_status,
                exit_status=exit_status,
                exit_code=exit_code,
                evidence_status=evidence_status,
                owner_epoch=1,
                alert_due_at=now - timedelta(seconds=1),
            )
        )
        for cid, slot in extra_members:
            conn.execute(
                execution.insert().values(
                    id=cid,
                    crawl_run_id=run_id,
                    control_run_id=f"run_{uuid4().hex}",
                    role="consumer",
                    slot=slot,
                    attempt=1,
                    control_ref="ctrl-local",
                    namespace="p2_alert:prod:rel_a1:local:dep_a1",
                    desired_state="RUN",
                    control_status="succeeded",
                    exit_status="VERIFIED",
                    exit_code=0,
                    evidence_status="CONFIRMED",
                    owner_epoch=1,
                    alert_due_at=None,
                )
            )
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=exec_id,
                source="console",
                event_key="intent:START",
                occurred_at=now,
                payload={"claims": {job_slot(job_id): generation}},
            )
        )
    return run_id, exec_id


def test_alert_payload_enrichment_redaction_and_fingerprint_stability(tmp_path: Path):
    engine, _alice_id, bob_id = _seed_alert_job(tmp_path)

    # 1. 第 1 代协作运行失败 -> 触发 firing 告警，校验上下文丰富、脱敏、截断与协作统计
    run1_id, _ = _insert_run_and_execution(
        engine,
        job_id="job_alert_1",
        generation=1,
        control_status="failed",
        exit_status="VERIFIED",
        exit_code=137,
        acceptance_status="FAILED",
        cooperative=True,
    )
    alerts.scan(engine)

    with engine.connect() as conn:
        notifs = conn.execute(
            sa.select(alert_notification).order_by(alert_notification.c.id)
        ).all()
    firing = next(n for n in notifs if n.reason == "run_failed")
    fp = firing.payload
    assert fp["transition"] == "firing"
    assert fp["entry"] == "books"
    assert fp["job_display_name"] == "图书类目日更"
    assert fp["owner_username"] == "alice_ops"
    assert fp["tags"] == ["核心", "图书"]
    assert fp["stage"] == "execution_runtime"
    assert "控制态 failed" in fp["confirmed_facts"]
    assert "退出码 137" in fp["confirmed_facts"]
    assert "协作组 3 实例（失败 1 / 未核验 0 / 成功 2）" in fp["confirmed_facts"]
    # 运维提示单行、<=256 且脱敏所有凭据特征
    rb = fp["runbook_excerpt"]
    assert "\n" not in rb and len(rb) <= 256
    assert "supersecret" not in rb
    assert "tok_secret_xyz" not in rb
    assert "eyJhbGciOiJIUzI1NiJ9" not in rb
    assert "leaked_pwd" not in rb
    assert "[REDACTED]" in rb

    am_firing = alerts.format_alertmanager_payload(
        fp, console_base_url="https://console.internal"
    )[0]
    assert set(am_firing["labels"]) == {
        "alertname",
        "service",
        "source",
        "severity",
        "project_id",
        "environment",
        "job_id",
        "reason",
    }
    assert "图书类目日更（books）" in am_firing["annotations"]["summary"]
    assert "负责人 alice_ops" in am_firing["annotations"]["summary"]
    assert am_firing["annotations"]["owner"] == "alice_ops"
    assert am_firing["annotations"]["tags"] == "核心, 图书"
    assert am_firing["annotations"]["stage"] == "execution_runtime"
    assert am_firing["annotations"]["confirmed_facts"] == fp["confirmed_facts"]
    assert am_firing["annotations"]["runbook"] == rb
    assert am_firing["generatorURL"] == f"https://console.internal/runs/{run1_id}"

    # 2. 故障期间修改作业名称、负责人与标签，再由第 2 代运行成功触发 resolved
    with engine.begin() as conn:
        conn.execute(
            job.update()
            .where(job.c.id == "job_alert_1")
            .values(display_name="图书全量同步V2", owner_account_id=bob_id, tags=["全量"])
        )
    _insert_run_and_execution(
        engine,
        job_id="job_alert_1",
        generation=2,
        control_status="succeeded",
        exit_status="VERIFIED",
        exit_code=0,
        acceptance_status="PASSED",
    )
    alerts.scan(engine)

    with engine.connect() as conn:
        notifs2 = conn.execute(
            sa.select(alert_notification)
            .where(alert_notification.c.reason == "run_failed")
            .order_by(alert_notification.c.id)
        ).all()
    assert len(notifs2) == 2
    rp = notifs2[1].payload
    assert rp["transition"] == "resolved"
    assert rp["job_display_name"] == "图书全量同步V2"
    assert rp["owner_username"] == "bob_ops"

    am_resolved = alerts.format_alertmanager_payload(
        rp, console_base_url="https://console.internal"
    )[0]
    # 关键不变量：修改业务元数据后 Alertmanager labels 指纹 100% 不变
    assert am_resolved["labels"] == am_firing["labels"]
    assert "图书全量同步V2" in am_resolved["annotations"]["summary"]
    assert am_resolved["annotations"]["owner"] == "bob_ops"
    assert "endsAt" in am_resolved


def test_legacy_alert_payload_formats_cleanly_without_new_fields():
    legacy = {
        "job_id": "job_legacy_1",
        "environment": "prod",
        "project_id": "shop",
        "reason": "delivery_abnormal",
        "transition": "firing",
        "event_id": "evt_legacy_1",
        "crawl_run_id": "cr_legacy_1",
        "execution_id": "exec_legacy_1",
        "owner_epoch": 1,
        "control_status": "succeeded",
        "exit_status": "VERIFIED",
        "acceptance_status": "FAILED",
        "checked_at": "2026-12-15T01:00:00Z",
    }
    am = alerts.format_alertmanager_payload(legacy)[0]
    assert am["labels"]["job_id"] == "job_legacy_1"
    assert am["labels"]["reason"] == "delivery_abnormal"
    assert "job_legacy_1" in am["annotations"]["summary"]
    assert am["annotations"]["stage"] == "delivery_settlement"
    assert "owner" not in am["annotations"]
    assert "runbook" not in am["annotations"]


def test_runbook_excerpt_redacts_prefixed_env_creds_basic_cookie_and_quoted_secrets():
    samples = [
        ("DB_PASSWORD=SuperSecret123", "SuperSecret123"),
        ("CLIENT_SECRET=cs_live_99999", "cs_live_99999"),
        ("ACCESS_TOKEN=ghp_abc123456", "ghp_abc123456"),
        ("MY_API_KEY=sk-test-12345", "sk-test-12345"),
        ("Authorization: Basic dXNlcjpwYXNz", "dXNlcjpwYXNz"),
        ("Cookie: session=abc123456; sid=xyz999", "abc123456"),
        ('password="my secret value" 请查上游', "secret value"),
    ]
    for raw, leaked in samples:
        sanitized = alerts._sanitize_runbook_excerpt(raw)
        assert sanitized is not None
        assert leaked not in sanitized, f"未能脱敏: {raw!r} -> {sanitized!r}"
        assert "[REDACTED]" in sanitized
    # 确认 Cookie 分号后的第二段凭据也一并脱敏，但后续正常中文保留
    sanitized_cookie = alerts._sanitize_runbook_excerpt("Cookie: session=abc123456; sid=xyz999 请查上游")
    assert "xyz999" not in sanitized_cookie
    assert "请查上游" in sanitized_cookie
