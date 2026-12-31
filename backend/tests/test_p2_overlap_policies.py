"""P2 / WP3 回归测试：作业重叠策略（SKIP / COALESCE_ONE / REPLACE）、后台安全晋升与取消等待。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    alert_notification,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    job,
    pending_trigger,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.scheduler.pending import promote
from strider_console.services import access
from strider_console.services.resources import job_slot
from strider_console.services.triggers import decide
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import observed_governance
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = f"""apiVersion: strider.console/v1
project: p2_overlap
framework:
  name: strider
  version: {CURRENT_STRIDER_VERSION}
spiders:
  - name: books
    kind: Spider
    factory: p2_overlap.workers:build_books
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
    parameters:
      type: object
      additionalProperties: false
      properties:
        threads:
          type: integer
          minimum: 1
          maximum: 8
          default: 2
  - name: books_alt
    kind: Spider
    factory: p2_overlap.workers:build_books_alt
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
    parameters:
      type: object
      additionalProperties: false
      properties:
        threads:
          type: integer
          minimum: 1
          maximum: 8
          default: 1
"""


def _setup_env(tmp_path: Path, *, with_viewer=False):
    engine = make_sqlite_engine(tmp_path / "overlap.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p2_overlap", repository="repo_overlap"))
        conn.execute(
            release.insert().values(
                id="rel_o1",
                project_id="p2_overlap",
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest=MANIFEST_YAML,
                registry={
                    "books": "p2_overlap.workers:build_books",
                    "books_alt": "p2_overlap.workers:build_books_alt",
                },
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_o1",
                project_id="p2_overlap",
                release_id="rel_o1",
                environment="prod",
                pool="local",
                control_ref="ctrl-local",
                namespace="p2_overlap:prod:rel_o1:local:dep_o1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={
                    "queue_governance": observed_governance("books", "books_alt"),
                    "ready": True,
                    "strict": True,
                    "backend": "local",
                    "sink_targets": {"books_sink": "books_tbl"},
                    "delivery": ["transactional"],
                    "resources": {
                        "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                        "app_mysql": {"kind": "mysql", "db": "o_db"},
                    },
                },
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p2_overlap",
                environment="prod",
                deployment_id="dep_o1",
                revision=1,
            )
        )
        access.create_account(conn, "o_adm", "AdminPass_12345678!", [("p2_overlap", "prod")])
        op_id = access.create_account(conn, "o_op", "OperPass_123456789!")
        adm_tok = access.login(conn, "o_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p2_overlap", "prod", op_id, "operator")
        op_tok = access.login(conn, "o_op", "OperPass_123456789!")["access_token"]
        vw_tok = None
        if with_viewer:
            vw_id = access.create_account(conn, "o_vw", "ViewPass_123456789!")
            access.set_role(conn, adm_sess, "p2_overlap", "prod", vw_id, "viewer")
            vw_tok = access.login(conn, "o_vw", "ViewPass_123456789!")["access_token"]
    return engine, op_tok, vw_tok


def _hdr(tok: str, key: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {tok}"}
    if key:
        headers["Idempotency-Key"] = key
    return headers


def _create_job(client, tok: str, *, entry: str = "books", mutex_rules: dict | None = None) -> str:
    body: dict = {
        "project_id": "p2_overlap",
        "environment": "prod",
        "entry": entry,
        "expected_default_revision": 1,
    }
    if mutex_rules is not None:
        body["mutex_rules"] = mutex_rules
    res = client.post("/api/v1/jobs", json=body, headers=_hdr(tok))
    assert res.status_code == 201, res.get_json()
    return res.get_json()["job_id"]


def _mark_run_running(engine: sa.Engine, run_id: str):
    with engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(
                dispatch_outbox.c.execution_id.in_(
                    sa.select(execution.c.id).where(execution.c.crawl_run_id == run_id)
                ),
                dispatch_outbox.c.action == "START",
            )
            .values(phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.crawl_run_id == run_id)
            .values(control_status="running", exit_status="PENDING")
        )


def _release_run_claims(engine: sa.Engine, run_id: str):
    with engine.begin() as conn:
        conn.execute(
            resource_claim.update()
            .where(resource_claim.c.crawl_run_id == run_id)
            .values(crawl_run_id=None, reason=None)
        )


def _schedule_trigger_in_db(engine: sa.Engine, job_id: str, seq: int) -> dict:
    with engine.begin() as conn:
        current = conn.execute(sa.select(job).where(job.c.id == job_id).with_for_update()).one()
        target = conn.execute(
            sa.select(deployment).where(deployment.c.id == current.deployment_id)
        ).one()
        moment = conn.scalar(sa.select(sa.func.utc_timestamp(6)))
        return decide(
            conn,
            current,
            target,
            trigger_key=f"schedule:test:{seq}",
            digest=f"digest_{seq}",
            caller="scheduler",
            supplied={},
            scheduled_at=moment,
            schedule_info={
                "id": "sch_1",
                "revision": 1,
                "environment": "prod",
                "kind": "cron",
                "cron": "*/5 * * * *",
                "timezone": "UTC",
                "catch_up_minutes": 15,
                "scheduled_at": moment.isoformat() + "Z",
            },
        )


def test_skip_default_and_policy_optimistic_lock(tmp_path: Path):
    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(client, op_tok)

        # 默认 SKIP：首轮受理，重叠跳过
        r1 = client.post(f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "k1"))
        assert r1.status_code == 202
        assert r1.get_json()["decision"] == "ACCEPTED"

        r2 = client.post(f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "k2"))
        assert r2.status_code == 200
        assert r2.get_json()["decision"] == "SKIPPED"
        assert r2.get_json()["reason"] == "job_overlap"

        # 非法策略返回 400
        bad = client.patch(
            f"/api/v1/jobs/{job_id}/policy",
            json={
                "expected_revision": 1,
                "mutex_rules": {"overlap": "COALESCE_ONE", "wait_timeout_seconds": 10},
            },
            headers=_hdr(op_tok),
        )
        assert bad.status_code == 400
        assert bad.get_json()["error"] == "invalid_mutex_rules"

        # 过期 revision 返回 409 job_changed
        stale = client.patch(
            f"/api/v1/jobs/{job_id}/policy",
            json={"expected_revision": 99, "mutex_rules": {"overlap": "COALESCE_ONE"}},
            headers=_hdr(op_tok),
        )
        assert stale.status_code == 409
        assert stale.get_json()["error"] == "job_changed"

        # 正常更新策略并递增 revision
        ok = client.patch(
            f"/api/v1/jobs/{job_id}/policy",
            json={
                "expected_revision": 1,
                "mutex_rules": {"overlap": "COALESCE_ONE", "wait_timeout_seconds": 900},
            },
            headers=_hdr(op_tok),
        )
        assert ok.status_code == 200
        body = ok.get_json()
        assert body["revision"] == 2
        assert body["mutex_rules"] == {"overlap": "COALESCE_ONE", "wait_timeout_seconds": 900}

        # 列表返回最新 mutex_rules
        page = client.get(
            "/api/v1/projects/p2_overlap/jobs?environment=prod", headers=_hdr(op_tok)
        ).get_json()
        assert page["jobs"][0]["revision"] == 2
        assert page["jobs"][0]["mutex_rules"] == {
            "overlap": "COALESCE_ONE",
            "wait_timeout_seconds": 900,
        }


def test_coalesce_one_merges_five_triggers_manual_priority_and_promotes(tmp_path: Path):
    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(
            client,
            op_tok,
            mutex_rules={"overlap": "COALESCE_ONE", "wait_timeout_seconds": 600},
        )
        r1 = client.post(
            f"/api/v1/jobs/{job_id}/runs",
            json={"parameters": {"threads": 2}},
            headers=_hdr(op_tok, "run1"),
        )
        assert r1.status_code == 202
        run1_id = r1.get_json()["crawl_run_id"]
        _mark_run_running(engine, run1_id)

        # 连续 5 次重叠：第 1 次计划进槽，第 2 次手动覆盖参数，后 3 次计划合并计数但不覆盖手动参数
        s1 = _schedule_trigger_in_db(engine, job_id, 1)
        assert s1["decision"] == "QUEUED"
        assert s1["reason"] == "queued_waiting"

        m2 = client.post(
            f"/api/v1/jobs/{job_id}/runs",
            json={"parameters": {"threads": 7}},
            headers=_hdr(op_tok, "man2"),
        )
        assert m2.status_code == 202
        assert m2.get_json()["decision"] == "QUEUED"
        assert m2.get_json()["reason"] == "coalesced_into_pending"

        for seq in (2, 3, 4):
            sx = _schedule_trigger_in_db(engine, job_id, seq)
            assert sx["decision"] == "QUEUED"
            assert sx["reason"] == "coalesced_into_pending"

        # 仅存在 1 个活跃等待槽，coalesced_count == 4，保留手动参数
        with engine.connect() as conn:
            rows = conn.execute(
                sa.select(pending_trigger).where(pending_trigger.c.active_slot == job_id)
            ).all()
            assert len(rows) == 1
            prow = rows[0]
            assert prow.state == "WAITING"
            assert prow.coalesced_count == 4
            assert prow.source == "manual"
            assert prow.supplied_parameters == {"threads": 7}

        page = client.get(
            "/api/v1/projects/p2_overlap/jobs?environment=prod", headers=_hdr(op_tok)
        ).get_json()
        assert page["jobs"][0]["pending_trigger"]["state"] == "WAITING"
        assert page["jobs"][0]["pending_trigger"]["coalesced_count"] == 4

        # 旧运行未释放槽位时晋升器绝不强抢
        assert promote(engine) == []

        # 旧运行自然释放后晋升器创建新运行并沿用手动参数 threads=7
        _release_run_claims(engine, run1_id)
        promoted = promote(engine)
        assert len(promoted) == 1
        assert promoted[0]["decision"] == "ACCEPTED"
        run2_id = promoted[0]["crawl_run_id"]
        assert run2_id and run2_id != run1_id

        with engine.connect() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run2_id))
            assert snap["parameters"]["threads"] == 7
            prow2 = conn.execute(
                sa.select(pending_trigger).where(pending_trigger.c.id == prow.id)
            ).one()
            assert prow2.state == "PROMOTED"
            assert prow2.active_slot is None
            assert prow2.promoted_run_id == run2_id

        # 验证 wait_timeout 超时过期
        r3 = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "wait_exp_1")
        )
        assert r3.status_code == 202
        assert r3.get_json()["decision"] == "QUEUED"
        pid_exp = r3.get_json()["pending_trigger_id"]
        with engine.begin() as conn:
            conn.execute(
                pending_trigger.update()
                .where(pending_trigger.c.id == pid_exp)
                .values(deadline_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=5))
            )
        expired = promote(engine)
        assert len(expired) == 1
        assert expired[0]["decision"] == "BLOCKED"
        assert expired[0]["reason"] == "wait_timeout"
        with engine.connect() as conn:
            erow = conn.execute(
                sa.select(pending_trigger).where(pending_trigger.c.id == pid_exp)
            ).one()
            assert erow.state == "EXPIRED"
            assert erow.active_slot is None


def test_replace_stops_old_waits_for_verified_exit_and_promotes(tmp_path: Path):
    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(
            client,
            op_tok,
            mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 300},
        )
        r1 = client.post(
            f"/api/v1/jobs/{job_id}/runs",
            json={"parameters": {"threads": 2}},
            headers=_hdr(op_tok, "rep_r1"),
        )
        run1_id = r1.get_json()["crawl_run_id"]
        _mark_run_running(engine, run1_id)

        # 发起 REPLACE 触发：旧运行收到 STOP，新触发进入 STOPPING_OLD
        r2 = client.post(
            f"/api/v1/jobs/{job_id}/runs",
            json={"parameters": {"threads": 5}},
            headers=_hdr(op_tok, "rep_r2"),
        )
        assert r2.status_code == 202
        body2 = r2.get_json()
        assert body2["decision"] == "QUEUED"
        assert body2["reason"] == "replacing_active_run"
        assert body2["replacing_run_id"] == run1_id
        pid = body2["pending_trigger_id"]

        with engine.connect() as conn:
            worker = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == run1_id)
            ).one()
            assert worker.desired_state == "STOP"
            stop_row = conn.execute(
                sa.select(dispatch_outbox).where(
                    dispatch_outbox.c.execution_id == worker.id,
                    dispatch_outbox.c.action == "STOP",
                )
            ).one_or_none()
            assert stop_row is not None

        # exit_status 仍为 PENDING -> 不晋升
        assert promote(engine) == []

        # exit_status 已 VERIFIED 但作业槽仍未释放 -> 绝不强抢
        with engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.crawl_run_id == run1_id)
                .values(control_status="stopped", exit_status="VERIFIED")
            )
        assert promote(engine) == []

        # 槽位自然释放后安全晋升，并沿用 threads=5
        _release_run_claims(engine, run1_id)
        promoted = promote(engine)
        assert len(promoted) == 1
        assert promoted[0]["decision"] == "ACCEPTED"
        run2_id = promoted[0]["crawl_run_id"]
        with engine.connect() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run2_id))
            assert snap["parameters"]["threads"] == 5
            prow = conn.execute(
                sa.select(pending_trigger).where(pending_trigger.c.id == pid)
            ).one()
            assert prow.state == "PROMOTED"
            assert prow.active_slot is None


def test_replace_guards_unverified_conflict_manual_review_and_timeout(tmp_path: Path):
    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(
            client,
            op_tok,
            mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 300},
        )
        run1_id = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "g_r1")
        ).get_json()["crawl_run_id"]
        _mark_run_running(engine, run1_id)

        # 1. 前置守卫：旧运行已是 UNVERIFIED 时直接拒绝，不建等待槽也不释放占用
        with engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.crawl_run_id == run1_id)
                .values(exit_status="UNVERIFIED")
            )
        blocked_upfront = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "g_upfront")
        )
        assert blocked_upfront.status_code == 200
        assert blocked_upfront.get_json()["decision"] == "BLOCKED"
        assert blocked_upfront.get_json()["reason"] == "holder_requires_manual_review"

        # 2. 途中守卫：先恢复为 PENDING 发起 REPLACE，再转为 UNVERIFIED / CONFLICT / manual_review / timeout
        cases = [
            ("unverified", "ABORTED", "old_run_unverified"),
            ("conflict", "ABORTED", "old_run_conflict"),
            ("manual_review", "ABORTED", "old_run_manual_review"),
            ("timeout", "EXPIRED", "replace_timeout"),
        ]
        for idx, (mode, exp_state, exp_reason) in enumerate(cases):
            with engine.begin() as conn:
                conn.execute(
                    execution.update()
                    .where(execution.c.crawl_run_id == run1_id)
                    .values(
                        desired_state="RUN",
                        control_status="running",
                        exit_status="PENDING",
                        evidence_status="PENDING",
                        owner_epoch=1,
                    )
                )
                conn.execute(
                    run_event.delete().where(
                        run_event.c.crawl_run_id == run1_id,
                        sa.or_(
                            run_event.c.source == "manual",
                            run_event.c.event_key == "intent:STOP",
                        ),
                    )
                )
                conn.execute(
                    dispatch_outbox.delete().where(
                        dispatch_outbox.c.execution_id.in_(
                            sa.select(execution.c.id).where(execution.c.crawl_run_id == run1_id)
                        ),
                        dispatch_outbox.c.action == "STOP",
                    )
                )
            res = client.post(
                f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, f"g_case_{idx}")
            )
            assert res.status_code == 202
            pid = res.get_json()["pending_trigger_id"]

            with engine.begin() as conn:
                worker_id = conn.scalar(
                    sa.select(execution.c.id).where(execution.c.crawl_run_id == run1_id)
                )
                if mode == "unverified":
                    conn.execute(
                        execution.update()
                        .where(execution.c.id == worker_id)
                        .values(exit_status="UNVERIFIED")
                    )
                elif mode == "conflict":
                    conn.execute(
                        execution.update()
                        .where(execution.c.id == worker_id)
                        .values(evidence_status="CONFLICT")
                    )
                elif mode == "manual_review":
                    conn.execute(
                        run_event.insert().values(
                            id=f"ev_{uuid4().hex}",
                            crawl_run_id=run1_id,
                            execution_id=worker_id,
                            owner_epoch=1,
                            source="manual",
                            event_key=f"manual:open:{idx}",
                            occurred_at=datetime.now(UTC).replace(tzinfo=None),
                            payload={"note": "checking"},
                        )
                    )
                elif mode == "timeout":
                    conn.execute(
                        pending_trigger.update()
                        .where(pending_trigger.c.id == pid)
                        .values(
                            deadline_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=5)
                        )
                    )

            out = promote(engine)
            assert len(out) == 1
            assert out[0]["decision"] == "BLOCKED"
            assert out[0]["reason"] == exp_reason
            with engine.connect() as conn:
                prow = conn.execute(
                    sa.select(pending_trigger).where(pending_trigger.c.id == pid)
                ).one()
                assert prow.state == exp_state
                assert prow.active_slot is None
                # 绝不强抢旧运行的 resource_claim
                holder_now = conn.scalar(
                    sa.select(resource_claim.c.crawl_run_id).where(
                        resource_claim.c.resource_key == job_slot(job_id)
                    )
                )
                assert holder_now == run1_id
                # 确认触发了 replace_aborted 业务告警通知
                aborted_notifs = conn.execute(
                    sa.select(alert_notification)
                    .where(
                        alert_notification.c.job_id == job_id,
                        alert_notification.c.reason == "replace_aborted",
                    )
                    .order_by(alert_notification.c.id.desc())
                ).all()
                assert aborted_notifs
                assert aborted_notifs[0].payload["replace_abort_reason"] == exp_reason
                assert aborted_notifs[0].payload["stage"] == "overlap_policy"


def test_replace_cooperative_group_stops_all_members_and_waits_for_all(tmp_path: Path):
    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(
            client,
            op_tok,
            mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 300},
        )
        run1_id = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={}, headers=_hdr(op_tok, "coop_r1")
        ).get_json()["crawl_run_id"]
        _mark_run_running(engine, run1_id)

        # 为 run1 补充 2 个协作成员（模拟 seeder + 2 consumer 实例组）
        c1_id = f"exec_{uuid4().hex}"
        c2_id = f"exec_{uuid4().hex}"
        with engine.begin() as conn:
            seeder = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == run1_id)
            ).one()
            for cid, slot in ((c1_id, 0), (c2_id, 1)):
                conn.execute(
                    execution.insert().values(
                        id=cid,
                        crawl_run_id=run1_id,
                        attempt=1,
                        role="consumer",
                        slot=slot,
                        control_run_id=f"run_{uuid4().hex}",
                        control_ref=seeder.control_ref,
                        namespace=seeder.namespace,
                        desired_state="RUN",
                        control_status="running",
                        exit_status="PENDING",
                        evidence_status="PENDING",
                    )
                )
                conn.execute(
                    dispatch_outbox.insert().values(
                        id=f"out_{uuid4().hex}",
                        execution_id=cid,
                        action="START",
                        request_digest=f"dig_{slot}",
                        phase="CONFIRMED",
                    )
                )

        # REPLACE 触发：应向全部 3 名成员写入 STOP；二次重叠 REPLACE 幂等合并且不重复发 STOP
        r2 = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={"parameters": {"threads": 3}}, headers=_hdr(op_tok, "coop_r2")
        )
        assert r2.status_code == 202
        assert r2.get_json()["decision"] == "QUEUED"
        r3 = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={"parameters": {"threads": 6}}, headers=_hdr(op_tok, "coop_r3")
        )
        assert r3.status_code == 202
        assert r3.get_json()["decision"] == "QUEUED"
        assert r3.get_json()["pending_trigger_id"] == r2.get_json()["pending_trigger_id"]

        with engine.connect() as conn:
            members = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == run1_id)
            ).all()
            assert len(members) == 3
            assert all(m.desired_state == "STOP" for m in members)
            stop_cnt = conn.scalar(
                sa.select(sa.func.count())
                .select_from(dispatch_outbox)
                .where(
                    dispatch_outbox.c.execution_id.in_([m.id for m in members]),
                    dispatch_outbox.c.action == "STOP",
                )
            )
            assert stop_cnt == 3

        # 仅 2/3 成员 VERIFIED（即使槽已放）也不能晋升
        with engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.id.in_([seeder.id, c1_id]))
                .values(control_status="stopped", exit_status="VERIFIED")
            )
        _release_run_claims(engine, run1_id)
        assert promote(engine) == []

        # 第 3 个成员也 VERIFIED 后安全晋升
        with engine.begin() as conn:
            conn.execute(
                execution.update()
                .where(execution.c.id == c2_id)
                .values(control_status="stopped", exit_status="VERIFIED")
            )
        promoted = promote(engine)
        assert len(promoted) == 1
        assert promoted[0]["decision"] == "ACCEPTED"


def test_cross_job_resource_busy_never_triggers_replace_and_cancel_pending_rbac(tmp_path: Path):
    engine, op_tok, vw_tok = _setup_env(tmp_path, with_viewer=True)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_a = _create_job(client, op_tok, entry="books")
        job_b = _create_job(
            client,
            op_tok,
            entry="books_alt",
            mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 300},
        )
        run_a = client.post(
            f"/api/v1/jobs/{job_a}/runs", json={}, headers=_hdr(op_tok, "cross_a")
        ).get_json()["crawl_run_id"]
        _mark_run_running(engine, run_a)

        # Job B 与 Job A 竞争同一 books_tbl：跨作业 resource_busy 绝不触发 REPLACE，也不停 Job A
        res_b = client.post(
            f"/api/v1/jobs/{job_b}/runs", json={}, headers=_hdr(op_tok, "cross_b")
        )
        assert res_b.status_code == 200
        assert res_b.get_json()["decision"] == "BLOCKED"
        assert res_b.get_json()["reason"] == "resource_busy"
        with engine.connect() as conn:
            wa = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_a)).one()
            assert wa.desired_state == "RUN"

        # 释放 Job A，测试 Job B 自身 REPLACE + POST /pending/cancel 权限与语义
        _release_run_claims(engine, run_a)
        run_b1 = client.post(
            f"/api/v1/jobs/{job_b}/runs", json={}, headers=_hdr(op_tok, "b1")
        ).get_json()["crawl_run_id"]
        _mark_run_running(engine, run_b1)
        rep = client.post(
            f"/api/v1/jobs/{job_b}/runs", json={}, headers=_hdr(op_tok, "b2")
        )
        assert rep.status_code == 202
        pid = rep.get_json()["pending_trigger_id"]

        # viewer 无 run.stop 权限 -> 403
        forb = client.post(f"/api/v1/jobs/{job_b}/pending/cancel", json={}, headers=_hdr(vw_tok))
        assert forb.status_code == 403

        # operator 取消等待槽：清空 active_slot，但不撤回已发给 run_b1 的 STOP
        cancel = client.post(
            f"/api/v1/jobs/{job_b}/pending/cancel", json={}, headers=_hdr(op_tok)
        )
        assert cancel.status_code == 200
        cdata = cancel.get_json()
        assert cdata["cancelled"] is True
        assert cdata["previous_state"] == "STOPPING_OLD"
        assert cdata["pending_trigger_id"] == pid

        with engine.connect() as conn:
            prow = conn.execute(
                sa.select(pending_trigger).where(pending_trigger.c.id == pid)
            ).one()
            assert prow.state == "CANCELLED"
            assert prow.active_slot is None
            wb = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == run_b1)
            ).one()
            assert wb.desired_state == "STOP"


def test_review_regressions_no_queue_jump_stable_deadline_and_pending_check(tmp_path: Path):
    import pytest

    engine, op_tok, _ = _setup_env(tmp_path)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        job_id = _create_job(
            client,
            op_tok,
            mutex_rules={"overlap": "COALESCE_ONE", "wait_timeout_seconds": 600},
        )
        run1_id = client.post(
            f"/api/v1/jobs/{job_id}/runs", json={"parameters": {"threads": 2}}, headers=_hdr(op_tok, "qj_r1")
        ).get_json()["crawl_run_id"]
        _mark_run_running(engine, run1_id)

        # 1. 计划触发先入槽，记录首次 deadline_at；后续计划合并不得无限顺延 deadline_at
        s1 = _schedule_trigger_in_db(engine, job_id, 10)
        assert s1["decision"] == "QUEUED"
        pid = s1["pending_trigger_id"]
        with engine.connect() as conn:
            init_deadline = conn.scalar(
                sa.select(pending_trigger.c.deadline_at).where(pending_trigger.c.id == pid)
            )
        s2 = _schedule_trigger_in_db(engine, job_id, 11)
        assert s2["decision"] == "QUEUED"
        with engine.connect() as conn:
            after_deadline = conn.scalar(
                sa.select(pending_trigger.c.deadline_at).where(pending_trigger.c.id == pid)
            )
        assert after_deadline == init_deadline

        # 手动触发覆盖参数（threads=7）
        m1 = client.post(
            f"/api/v1/jobs/{job_id}/runs",
            json={"parameters": {"threads": 7}},
            headers=_hdr(op_tok, "qj_m1"),
        )
        assert m1.status_code == 202

        # 2. 旧运行刚释放 job_slot，但在 promote() 运行之前有新计划触发到达 -> 绝不允许插队抢占！
        _release_run_claims(engine, run1_id)
        s3 = _schedule_trigger_in_db(engine, job_id, 12)
        assert s3["decision"] == "QUEUED"
        assert s3["reason"] == "coalesced_into_pending"
        assert s3["pending_trigger_id"] == pid

        # 随后 promote() 晋升唯一一轮，且完整保留手动参数 threads=7
        promoted = promote(engine)
        assert len(promoted) == 1
        assert promoted[0]["decision"] == "ACCEPTED"
        with engine.connect() as conn:
            snap = conn.scalar(
                sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == promoted[0]["crawl_run_id"])
            )
            assert snap["parameters"]["threads"] == 7
            assert conn.scalar(sa.select(trigger_record.c.id).limit(1)) is not None

        # 3. SQL 三值逻辑防护：用 models.pending_trigger 真实 CHECK 约束建表验证，确保 NULL 不绕过
        ck_expr = next(
            str(c.sqltext)
            for c in pending_trigger.constraints
            if isinstance(c, sa.CheckConstraint) and c.name == "ck_pending_active_slot"
        )
        raw_db = sa.create_engine("sqlite:///:memory:")
        with raw_db.begin() as rconn:
            rconn.exec_driver_sql(
                f"CREATE TABLE pt_chk (job_id TEXT NOT NULL, active_slot TEXT UNIQUE, "
                f"state TEXT NOT NULL, CHECK ({ck_expr}))"
            )
            with pytest.raises(sa.exc.IntegrityError):
                rconn.exec_driver_sql("INSERT INTO pt_chk VALUES ('job_1', NULL, 'WAITING')")
            with pytest.raises(sa.exc.IntegrityError):
                rconn.exec_driver_sql("INSERT INTO pt_chk VALUES ('job_1', NULL, 'STOPPING_OLD')")
            rconn.exec_driver_sql("INSERT INTO pt_chk VALUES ('job_1', 'job_1', 'WAITING')")
            rconn.exec_driver_sql("INSERT INTO pt_chk VALUES ('job_1', NULL, 'PROMOTED')")
