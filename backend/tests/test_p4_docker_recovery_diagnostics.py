"""P4 / WP2 回归测试：远程 Docker 节点分层 diagnostics（command/uncertain 可操作、request 热重投保守拦截）与 recovery（同节点多槽 recover 与跨节点漂移 rerun）。"""

from __future__ import annotations

from collections import Counter
import json
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.diagnostics import _can_publish
from strider_console.api import create_app
from strider_console.dispatcher.recovery import process_recovery
from strider_console.models import (
    crawl_run,
    deployment,
    deployment_default,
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
from strider_console.release_manifest import PROTOCOL_VERSIONS
from strider_console.services import access, nodes, publications, resources, snapshots
from strider_console.services.snapshots import effective, request_digest, supports_operation
from strider_console.services.triggers import attach_claims
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import observed_governance
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_DOCKER_REC = """apiVersion: strider.console/v1
project: p4_drec
framework:
  name: strider
  version: 1.0.0a2
spiders:
  - name: books
    kind: Spider
    factory: p4_drec.workers:build_books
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
    resource_profile: browser-medium
    parameters:
      type: object
      additionalProperties: false
      properties: {}
"""


def _write_node(
    pub_root: Path,
    dep_id: str,
    node_id: str,
    ident: str,
    checks: dict,
    *,
    capacity=4,
    labels=None,
    base_namespace: str | None = None,
):
    d = pub_root / "live" / dep_id / "nodes" / node_id
    d.mkdir(parents=True, exist_ok=True)
    ns_base = base_namespace or f"p4_drec:prod:rel_d1:pool_d:{dep_id}"
    rep = {
        "identity": ident,
        "observed_at": int(time.time()),
        "capacity": capacity,
        "checks": checks,
        "error": None,
        "node_id": node_id,
        "namespace": publications.node_namespace(ns_base, node_id),
        "backend": "docker",
        "labels": labels or [],
    }
    (d / "status.json").write_text(json.dumps(rep), encoding="utf-8")


def test_docker_diagnostics_remote_drain_gate_and_operation_matrix():
    assert (
        _can_publish(
            MagicMock(),
            MagicMock(),
            {"deployment": {"backend": "docker", "id": "dep_1"}},
            SimpleNamespace(desired_state="RUN"),
            SimpleNamespace(status=SimpleNamespace(value="running"), pid=123),
            MagicMock(),
            sending=True,
        )
        is False
    )
    docker_single = {
        "spider_kind": "Spider",
        "deployment": {"backend": "docker", "local_operations": ["diagnostics", "rerun"]},
    }
    assert supports_operation(docker_single, "diagnostics") is True
    assert supports_operation(docker_single, "recover") is False
    assert supports_operation(docker_single, "rerun") is True

    docker_coop = {
        "spider_kind": "Spider",
        "members": [{"execution_id": "e1"}, {"execution_id": "e2"}],
        "deployment": {"backend": "docker", "local_operations": ["diagnostics", "rerun"]},
    }
    assert supports_operation(docker_coop, "diagnostics") is True
    assert supports_operation(docker_coop, "recover") is False
    assert supports_operation(docker_coop, "rerun") is True

    # P1-5: 确认 pending.TRANSIENT_BLOCK_REASONS 包含 P4 瞬态容量码
    from strider_console.scheduler.pending import TRANSIENT_BLOCK_REASONS

    assert {"insufficient_slots", "project_quota_exceeded", "all_nodes_stale"} <= TRANSIENT_BLOCK_REASONS


@pytest.mark.parametrize(
    ("version", "legacy"), [("1.0.0a2", True), (CURRENT_STRIDER_VERSION, True), (CURRENT_STRIDER_VERSION, False)]
)
def test_docker_same_node_multislot_recover_and_cross_node_failover_rerun(
    tmp_path: Path, monkeypatch, version, legacy
):
    pub_root = tmp_path / "pub"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    engine = make_sqlite_engine(tmp_path / "p4_drec.db")
    checks = {
        "image_id": "sha256:" + "1" * 64,
        "python": "3.12.11",
        "strider": version,
        "strict": True,
    }
    if not legacy:
        checks["docker_seed_protocol"] = dict(PROTOCOL_VERSIONS)
    checks_digest = publications.node_checks(checks)
    ident = "ident_p4_drec"
    rec_plan = {"binding_id": "b1", "snapshot_id": "s1", "seed_count": 10}

    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p4_drec", repository="repo_drec"))
        conn.execute(
            release.insert().values(
                id="rel_d1",
                project_id="p4_drec",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=MANIFEST_DOCKER_REC.replace("1.0.0a2", version),
                registry={"books": "p4_drec.workers:build_books"},
                framework_version=version,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_d1",
                project_id="p4_drec",
                release_id="rel_d1",
                environment="prod",
                pool="pool_d",
                control_ref="ctrl-d1",
                namespace="p4_drec:prod:rel_d1:pool_d:dep_d1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={
                    "queue_governance": observed_governance("books"),
                    "ready": True,
                    "strict": True,
                    "delivery": ["transactional"],
                    "backend": "docker",
                    "identity": ident,
                    "strider": version,
                    "node_checks": checks_digest,
                    **({} if legacy else {"docker_seed_protocol": checks["docker_seed_protocol"]}),
                    "sink_targets": {"books_sink": "books_tbl"},
                    "recovery": {"books": {"modes": ["checkpoint", "consume_only"], "plan": rec_plan}},
                    "resources": {
                        "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                        "app_mysql": {"kind": "mysql", "db": "db1"},
                    },
                },
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p4_drec", environment="prod", deployment_id="dep_d1", revision=1
            )
        )
        conn.execute(
            job.insert().values(
                id="job_d1",
                project_id="p4_drec",
                deployment_id="dep_d1",
                revision=1,
                entry="books",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="checkpoint",
                resource_profile="browser-medium",
            )
        )
        access.create_account(conn, "adm_d", "AdminPass_12345678!", [("p4_drec", "prod")])
        op_id = access.create_account(conn, "op_d", "OperPass_123456789!")
        adm_tok = access.login(conn, "adm_d", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p4_drec", "prod", op_id, "operator")
        op_tok = access.login(conn, "op_d", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.register")

        # 注册两个 browser 节点：node-a (cap 4) 与 node-b (cap 4)
        _write_node(pub_root, "dep_d1", "node-a", ident, checks, capacity=4, labels=["browser"])
        _write_node(pub_root, "dep_d1", "node-b", ident, checks, capacity=4, labels=["browser"])
        nodes.manage(conn, op_sess, "dep_d1", "register", "node-a")
        nodes.manage(conn, op_sess, "dep_d1", "register", "node-b")

        # 构造运行 1：落在 node-a 槽位 [0, 1]，已 VERIFIED 失败退出，释放计算槽（job + node），保留业务资源
        tr_id = f"tr_{uuid4().hex}"
        run_id = f"cr_{uuid4().hex}"
        rt_id = f"run_{uuid4().hex}"
        ex_id = f"exec_{uuid4().hex}"
        target = conn.execute(sa.select(deployment).where(deployment.c.id == "dep_d1")).one()
        placements, node_keys = nodes.allocate_on_node(conn, target, "node-a", 2, required_labels=("browser",))
        biz_keys = resources.resource_keys(
            "job_d1", "books", ("app_redis", "app_mysql"), target.bindings, target.readiness, rt_id
        )
        all_keys = sorted([*biz_keys, *node_keys])
        gens = resources.reserve(conn, "job_d1", all_keys)
        conn.execute(
            trigger_record.insert().values(
                id=tr_id,
                job_id="job_d1",
                trigger_key="manual:init",
                source="manual",
                caller=op_id,
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": run_id, "project_id": "p4_drec", "environment": "prod"},
            )
        )
        snapshots.record_initial_run(
            conn,
            trigger_id=tr_id,
            crawl_run_id=run_id,
            runtime_run_id=rt_id,
            execution_id=ex_id,
            control_run_id=rt_id,
            intent_id=f"start_{uuid4().hex}",
            parameters={},
            resource_keys=all_keys,
            node=[placements],
        )
        attach_claims(conn, run_id, ex_id, gens, 1)
        # 模拟核实退出：释放计算槽（job_slot 与 node-a 槽 0/1），并将槽 0 占给其他运行以验证 recover 自动选新槽 [2, 3]
        compute_claims = {k: g for k, g in gens.items() if json.loads(k)[0] in ("job", "node")}
        resources.release_claims(conn, run_id, compute_claims)
        conn.execute(
            execution.update()
            .where(execution.c.id == ex_id)
            .values(
                control_status="failed",
                exit_status="VERIFIED",
                exit_code=137,
                evidence_status="CONFIRMED",
                owner_epoch=1,
            )
        )
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == ex_id)
            .values(phase="CONFIRMED")
        )
        proof = {"exit_code": 137, "container_id": "a" * 64}
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=ex_id,
                source="exit",
                owner_epoch=1,
                event_key="1:exit:0",
                occurred_at=sa.text("UTC_TIMESTAMP(6)"),
                payload=proof,
            )
        )
        conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=run_id,
                execution_id=ex_id,
                source="control",
                owner_epoch=1,
                event_key="1:control:0",
                occurred_at=sa.text("UTC_TIMESTAMP(6)"),
                payload={"seeds": {"cursor": 4, "complete": False}, "identity": {"host_id": "node-a"}},
            )
        )

    if legacy:
        # 历史节点未核验投种协议，不能创建恢复作业或原地恢复。
        with patch("strider_console.api.platform_engine", return_value=engine):
            client = create_app().test_client()
            bad_job = client.post(
                "/api/v1/jobs",
                json={
                    "project_id": "p4_drec",
                    "environment": "prod",
                    "entry": "books",
                    "expected_default_revision": 1,
                    "recovery_mode": "checkpoint",
                },
                headers={"Authorization": f"Bearer {op_tok}"},
            )
            if version == "1.0.0a2":
                assert bad_job.status_code == 409
                assert bad_job.get_json()["error"] == "entry_not_ready"
            else:
                assert bad_job.status_code == 400
                assert bad_job.get_json()["error"] == "unsupported_recovery"

            sub_rec = client.post(
                f"/api/v1/runs/{run_id}/recover",
                json={"execution_id": ex_id},
                headers={"Authorization": f"Bearer {op_tok}", "Idempotency-Key": "k-rec-1"},
            )
            assert sub_rec.status_code == 409
            assert sub_rec.get_json()["error"] == "unsupported_release"

            denied = client.post(
                f"/api/v1/runs/{run_id}/rerun",
                json={"execution_id": ex_id},
                headers={"Authorization": f"Bearer {op_tok}", "Idempotency-Key": "legacy-rerun"},
            )
            assert denied.status_code == 409 and denied.get_json()["error"] == "unsupported_release"
        return

    with engine.connect() as conn:
        frozen = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
    assert supports_operation(frozen, "recover")
    assert effective(frozen, "new", "next", {"node": {**placements, "slots": [2, 3]}})["deployment"]["node"]["slots"] == [2, 3]
    with pytest.raises(ValueError, match="前序控制节点"):
        effective(frozen, "new", "next", {"node": {**placements, "id": "node-b"}})

    # 2. 释放运行 1 全部占用并把 node-a 停收，验证 Docker 独立 rerun 自动跨节点故障漂移至 node-b（占 2 槽）
    with engine.connect() as conn:
        all_held = conn.execute(
            sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                resource_claim.c.crawl_run_id == run_id
            )
        ).all()
    with engine.begin() as conn:
        resources.release_claims(conn, run_id, dict(all_held))
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.drain")
        nodes.manage(conn, op_sess, "dep_d1", "drain", "node-a")

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        sub2 = client.post(
            f"/api/v1/runs/{run_id}/rerun",
            json={"execution_id": ex_id},
            headers={"Authorization": f"Bearer {op_tok}", "Idempotency-Key": "k-rerun-1"},
        )
        assert sub2.status_code == 202
        op_rerun_id = sub2.get_json()["id"]

    fake_ctrl = MagicMock()
    fake_ctrl.routes = {"dep_d1": {"business": {"redis": {}, "mysql": {}}}}
    fresh_facts = {
        "check": {"gaps": [], "inputs": {"books_sink": {"receipts": Counter(), "commits": []}}},
        "inventory": {
            "task_dispatch": "NOT_APPLICABLE",
            "before_first_claim": True,
            "queue": {
                "pending_keys": [], "completed_keys": [],
                "ready": 0, "delayed": 0, "completed": 0,
            },
            "outbox": {"succeeded": 0},
        },
        "gaps": [],
    }
    with patch("strider_console.dispatcher.recovery._fetch_business_facts", return_value=fresh_facts):
        process_recovery(engine, fake_ctrl)

    with engine.connect() as conn:
        rr = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_rerun_id)).one()
        assert rr.state == "ACCEPTED", rr.reason
        child_id = rr.response["crawl_run_id"]
        child_run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == child_id)).one()
        assert child_run.parent_run_id == run_id
        assert child_run.runtime_run_id != rt_id
        original = {k for k in frozen["resource_keys"] if json.loads(k)[0] == "redis"}
        current = {k for k in child_run.snapshot["resource_keys"] if json.loads(k)[0] == "redis"}
        assert len(original) == len(current) == 2 and original.isdisjoint(current)
        assert all(child_run.runtime_run_id in key for key in current)
        assert child_run.snapshot["deployment"]["node"]["id"] == "node-b"
        assert child_run.snapshot["deployment"]["node"]["slots"] == [0, 1]
        assert child_run.snapshot["resource_profile"]["name"] == "browser-medium"


def test_cooperative_rerun_dispatch_consumer_seeder_profile_and_digest_guard(tmp_path: Path, monkeypatch):
    """回归验证 P0-2（协作组 rerun consumer 派发不抛 NoResultFound 且不与 seeder 冲突）、P2-1 与 P2-4。"""
    from strider_console.dispatcher import Claim, send
    from strider_console.node_agent import NodeAgent
    from strider_console.profiles import DEFAULT_PROFILE_NAME

    pub_root = tmp_path / "pub_coop"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    engine = make_sqlite_engine(tmp_path / "p4_coop_rerun.db")
    manifest_coop = f"""apiVersion: strider.console/v1
project: p4_coop
framework:
  name: strider
  version: {CURRENT_STRIDER_VERSION}
spiders:
  - name: books
    kind: Spider
    factory: p4_coop.workers:build_books
    execution:
      mode: oneshot
      replicas: 1
      cooperative_consumers: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_redis
      - app_mysql
    resource_profile: heavy-mem
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""
    checks = {"image_id": "sha256:" + "1" * 64, "python": "3.12.11", "strider": CURRENT_STRIDER_VERSION, "strict": True}
    checks["docker_seed_protocol"] = dict(PROTOCOL_VERSIONS)
    checks_digest = publications.node_checks(checks)
    ident = "ident_coop1"
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p4_coop", repository="repo_coop"))
        conn.execute(
            release.insert().values(
                id="rel_c1",
                project_id="p4_coop",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=manifest_coop,
                registry={"books": "p4_coop.workers:build_books"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_c1",
                project_id="p4_coop",
                release_id="rel_c1",
                environment="prod",
                pool="pool_c",
                control_ref="ctrl-c1",
                namespace="p4_coop:prod:rel_c1:pool_c:dep_c1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={
                    "queue_governance": observed_governance("books"),
                    "ready": True,
                    "strict": True,
                    "delivery": ["transactional"],
                    "backend": "docker",
                    "identity": ident,
                    "strider": CURRENT_STRIDER_VERSION,
                    "node_checks": checks_digest,
                    "docker_seed_protocol": checks["docker_seed_protocol"],
                    "sink_targets": {"books_sink": "books_tbl"},
                    "cooperation": {"entry": "books", "consumers": 1, "binding_id": "b1", "snapshot_id": "s1", "seed_count": 3},
                    "resources": {
                        "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                        "app_mysql": {"kind": "mysql", "db": "appdb"},
                    },
                },
            )
        )
        conn.execute(
            job.insert().values(
                id="job_c1",
                project_id="p4_coop",
                deployment_id="dep_c1",
                revision=1,
                entry="books",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                acceptance_rules={},
                metadata_revision=1,
            )
        )
        access.create_account(conn, "adm_c", "AdminPass_12345678!", [("p4_coop", "prod")])
        op_id = access.create_account(conn, "op_c", "OperPass_123456789!")
        adm_tok = access.login(conn, "adm_c", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p4_coop", "prod", op_id, "operator")
        op_tok = access.login(conn, "op_c", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.register")
        # 普通节点放 seeder（无标签，cap=2），大内存节点放 consumer（high-mem 标签，cap=4）
        coop_ns = "p4_coop:prod:rel_c1:pool_c:dep_c1"
        _write_node(pub_root, "dep_c1", "node-plain", ident, checks, capacity=2, labels=[], base_namespace=coop_ns)
        _write_node(pub_root, "dep_c1", "node-big", ident, checks, capacity=4, labels=["high-mem"], base_namespace=coop_ns)
        nodes.manage(conn, op_sess, "dep_c1", "register", "node-plain")
        nodes.manage(conn, op_sess, "dep_c1", "register", "node-big")

        target = conn.execute(sa.select(deployment).where(deployment.c.id == "dep_c1")).one()
        from strider_console.profiles import get_profile

        placements, node_keys = nodes.allocate(conn, target, 2, profile=get_profile("heavy-mem"))
        assert placements[0]["id"] == "node-plain"
        assert placements[1]["id"] == "node-big"
        assert len(placements[1]["slots"]) == 4

        rt_id = f"run_{uuid4().hex}"
        run_id = f"cr_{uuid4().hex}"
        tr_id = f"tr_{uuid4().hex}"
        seeder_ex = f"exec_{uuid4().hex}"
        biz_keys = resources.resource_keys(
            "job_c1", "books", ("app_redis", "app_mysql"), target.bindings, target.readiness, rt_id
        )
        all_keys = sorted([*biz_keys, *node_keys])
        gens = resources.reserve(conn, "job_c1", all_keys)
        conn.execute(
            trigger_record.insert().values(
                id=tr_id,
                job_id="job_c1",
                trigger_key="manual:coop-init",
                source="manual",
                caller=op_id,
                request_digest="e" * 64,
                decision="ACCEPTED",
                response={"crawl_run_id": run_id, "project_id": "p4_coop", "environment": "prod"},
            )
        )
        snapshots.record_initial_run(
            conn,
            trigger_id=tr_id,
            crawl_run_id=run_id,
            runtime_run_id=rt_id,
            execution_id=seeder_ex,
            control_run_id=rt_id,
            intent_id=f"start_{uuid4().hex}",
            parameters={},
            resource_keys=all_keys,
            node=placements,
        )
        attach_claims(conn, run_id, seeder_ex, gens, 1)
        # 模拟 seeder NOT_STARTED + consumer VERIFIED failed，释放所有占用，验证 P2-2b 协作 rerun 放行
        resources.release_claims(conn, run_id, gens)
        members = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).all()
        for m in members:
            if m.role == "seeder":
                conn.execute(
                    execution.update().where(execution.c.id == m.id).values(exit_status="NOT_STARTED", control_status="stopped")
                )
            else:
                conn.execute(
                    execution.update().where(execution.c.id == m.id).values(exit_status="VERIFIED", control_status="failed", evidence_status="CONFIRMED")
                )
                conn.execute(
                    dispatch_outbox.update().where(dispatch_outbox.c.execution_id == m.id).values(phase="CONFIRMED")
                )

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        sub = client.post(
            f"/api/v1/runs/{run_id}/rerun",
            json={"execution_id": seeder_ex},
            headers={"Authorization": f"Bearer {op_tok}", "Idempotency-Key": "k-coop-rr"},
        )
        assert sub.status_code == 202
        op_id_rr = sub.get_json()["id"]

    fake_ctrl = MagicMock()
    fake_ctrl.routes = {"dep_c1": {"business": {"redis": {}, "mysql": {}}}}
    fresh_facts = {
        "check": {"gaps": [], "inputs": {"books_sink": {"receipts": Counter(), "commits": []}}},
        "inventory": {
            "task_dispatch": "NOT_APPLICABLE",
            "queue": {
                "pending_keys": [], "completed_keys": [],
                "ready": 0, "delayed": 0, "completed": 0, "tombstone_evictions": 0,
            },
            "outbox": {"succeeded": 0},
        },
        "gaps": [],
    }
    with patch("strider_console.dispatcher.recovery._fetch_business_facts", return_value=fresh_facts):
        process_recovery(engine, fake_ctrl)

    with engine.connect() as conn:
        rr = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_id_rr)).one()
        assert rr.state == "ACCEPTED", rr.reason
        child_id = rr.response["crawl_run_id"]
        parent = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        child = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == child_id))
        assert child["cooperation"]["seed_count"] == parent["cooperation"]["seed_count"] == 3
        assert child["runtime_run_id"] != parent["runtime_run_id"]
        assert {m["control_run_id"] for m in parent["members"]}.isdisjoint(
            m["control_run_id"] for m in child["members"]
        )
        child_execs = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == child_id)).all()
        consumer = next(e for e in child_execs if e.role == "consumer")
        out_row = conn.execute(
            sa.select(dispatch_outbox).where(dispatch_outbox.c.execution_id == consumer.id)
        ).one()
        child_run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == child_id)).one()

    # 将 consumer 意图置为 CLAIMED，模拟 seeder 已投种导致队列非空，验证 _send_claimed(consumer) 既不抛 NoResultFound 也不报 queue_unverified
    with engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.id == out_row.id)
            .values(phase="CLAIMED", claim_epoch=1, lease_until=sa.text("UTC_TIMESTAMP(6) + INTERVAL 30 SECOND"))
        )
    non_empty_facts = {
        "check": {"gaps": [], "inputs": {"books_sink": {"receipts": Counter(), "commits": []}}},
        "inventory": {
            "task_dispatch": "NOT_APPLICABLE",
            "queue": {
                "pending_keys": ["already_seeded"], "completed_keys": [],
                "ready": 1, "delayed": 0, "completed": 0, "tombstone_evictions": 0,
            },
            "outbox": {"succeeded": 0},
        },
        "gaps": [],
    }
    fake_service = MagicMock()
    fake_ctrl.observe.return_value = {
        "source": "created",
        "status": "queued",
        "owner_epoch": 0,
        "receipt": None,
        "observation": {
            "activation_stage": "queued",
            "launch_pending": True,
            "termination_unverified": False,
            "exit_proof": None,
            "exit_code": None,
            "finished_at": None,
            "seeds": None,
            "identity": {},
        },
    }
    fake_ctrl.inspect_settlement.return_value = None
    fake_ctrl.bind.return_value = fake_service
    ticket = Claim(intent_id=out_row.id, epoch=1)
    with patch("strider_console.dispatcher.recovery._fetch_business_facts", return_value=non_empty_facts), \
         patch("strider_console.dispatcher._bind", return_value=fake_service):
        send(engine, fake_ctrl, ticket)

    with engine.connect() as conn:
        out_after = conn.execute(sa.select(dispatch_outbox).where(dispatch_outbox.c.id == out_row.id)).one()
        assert out_after.phase == "CONFIRMED", out_after.phase

    # P2-1 & P2-4: 验证 NodeAgent._resolve_run_profile 校验 digest 并在 seeder 回退时使用 http-small
    agent = object.__new__(NodeAgent)
    agent.context = SimpleNamespace(node_namespace="ns1")
    agent._manifest_profile_by_factory = {"p4_coop.workers:build_books": "heavy-mem"}
    agent._redis = MagicMock()
    agent._redis.get.return_value = json.dumps({"profile": "heavy-mem", "digest": "wrong_digest"}).encode()
    agent.store = MagicMock()
    agent.store.get.return_value = SimpleNamespace(
        request_digest="real_digest",
        cooperation=SimpleNamespace(seeder_id="run_seeder_1"),
    )
    assert agent._resolve_run_profile("run_seeder_1", "p4_coop.workers:build_books") == DEFAULT_PROFILE_NAME
    # consumer 且 digest 匹配时接受 heavy-mem
    agent._redis.get.return_value = json.dumps({"profile": "heavy-mem", "digest": "real_digest"}).encode()
    assert agent._resolve_run_profile("run_consumer_1", "p4_coop.workers:build_books") == "heavy-mem"
