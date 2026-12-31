"""P2 人工补证与受控结案专项回归测试：
1. 保留窗口过期转人工 -> 缺证据重核保守拒绝 -> 补证后重核自动结算释放并结案 -> 下一轮受理。
2. 不可逆业务缺口（已核实物理退出）-> 在途租约拦截 -> 离线处置后按原代次核销占用，严禁伪造 PASSED。
3. 安全边界：旧代资源代次不能释放新代运行占用、旧 Owner 代次证明被拒绝、退出未核实被拒绝、撤权/登出后拦截。
"""

import json
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from unittest.mock import patch
from uuid import uuid4

import sqlalchemy as sa
from strider import Request, control
from strider.control import LocalExitProof
from strider.control.models import RunStatus
from strider.core.serialization import serialize_request_v2
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.dispatch import Control
from strider_console.adapters.strider.redis_identity import (
    REDIS_IDENTITY_KEY,
    ensure_redis_identity,
)
from strider_console.api import create_app
from strider_console.dispatcher import cycle
from strider_console.dispatcher.manual_review import _inventory_work_state, process_manual_review
from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    project,
    resource_claim,
    run_event,
    run_operation,
)
from strider_console.services import access, details, publications, releases, schedules
from strider_console.services.evidence import needs_review
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests.fixtures_settlement import freeze_transaction


def _manifest(project_id: str, entry: str) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {version('strider')}\n"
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


def _setup_env(engine, pub_root, ctrl_redis, biz_redis, *, project_id="books", entry="books_sync",
               ledger=None, mode="none", with_viewer=False):
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, f"ds_{project_id}", generation=1)

    manifest_text = _manifest(project_id, entry)
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    sink, table = "books_sink", "books"
    if ledger:
        registry[entry] = "tests.c03_worker:redis_orders"
        manifest_text = manifest_text.replace(f"{project_id}.workers:build_{entry}", registry[entry])
        if mode != "none":
            manifest_text = manifest_text.replace("mode: none", f"modes: [{mode}]")
        sink, table = "default:main", "orders"
    digest = "sha256:" + "c" * 64
    build_id = f"rel_{project_id}_1"
    target_id = f"dep_{project_id}_1"
    mysql_uuid = ledger.server if ledger else "mysql_srv_mr_1"
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": mysql_uuid, "db": ledger.name if ledger else "biz_db"},
    }
    artifacts = {
        build_id: {
            "repository": f"https://example.com/{project_id}.git",
            "git_ref": "refs/heads/main",
            "git_sha": "3" * 40,
            "image_digest": digest,
            "image_id": digest,
            "source_digest": digest,
            "lock_digest": digest,
            "python_version": "3.12.11",
            "framework_version": version("strider"),
            "manifest": manifest_text,
            "registry": registry,
            "passed": True,
        }
    }
    targets = {
        target_id: {
            "project_id": project_id,
            "environment": "prod",
            "release_id": build_id,
            "pool": "default",
            "control_ref": "ctrl_main",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": bindings,
        }
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "prod")
    proof = publications.identity(plan, ver)

    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    status_payload = {
        "identity": proof,
        "observed_at": int(time.time()),
        "capacity": 4,
        "checks": {
            "entries": {entry: "Spider"},
            "queue_governance": observed_governance(entry),
            "image_id": digest,
            "python": "3.12.11",
            "strider": version("strider"),
            "registry_digest": request_digest(registry),
            "bindings": bindings,
            "redis_generations": {"app_redis": 1},
            "redis_process_ids": {"app_redis": ident.process_run_id},
            "pipeline": sink,
            "delivery": ["transactional"],
            "sink_targets": {sink: table},
            "strict": True,
            "preflight_pids": {entry: 2001},
        },
        "error": None,
    }
    if mode != "none":
        status_payload["checks"]["recovery"] = {
            entry: {"modes": [mode], "plan": {"binding_id": "orders", "snapshot_id": "one", "seed_count": 1}},
        }
    (live_dir / "status.json").write_text(json.dumps(status_payload), encoding="utf-8")

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository=artifacts[build_id]["repository"]))
        admin_uid = access.create_account(conn, f"admin_{project_id}", "AdminPass_12345678!", [(project_id, "prod")])
        op_uid = access.create_account(conn, f"op_{project_id}", "OperPass_123456789!")
        admin_login = access.login(conn, f"admin_{project_id}", "AdminPass_12345678!")
        admin_sess = access.authenticate(conn, f"Bearer {admin_login['access_token']}", "member.grant")
        access.set_role(conn, admin_sess, project_id, "prod", op_uid, "operator")
        if with_viewer:
            viewer_uid = access.create_account(conn, f"view_{project_id}", "ViewPass_123456789!")
            access.set_role(conn, admin_sess, project_id, "prod", viewer_uid, "viewer")
            viewer_login = access.login(conn, f"view_{project_id}", "ViewPass_123456789!")
        op_login = access.login(conn, f"op_{project_id}", "OperPass_123456789!")
        op_sess = access.authenticate(conn, f"Bearer {op_login['access_token']}", "run.start")
        _, st = releases.publish(
            conn, op_sess, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
        )
        assert st == 201
        _, st = releases.publish(
            conn,
            op_sess,
            "deployment.create",
            {"environment": "prod", "release_id": build_id, "target_id": target_id},
        )
        assert st == 201
        _, st = releases.publish(
            conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
        )
        assert st == 200
        job_res, st = schedules.create_job(
            conn,
            op_sess,
            {
                "project_id": project_id,
                "environment": "prod",
                "entry": entry,
                "expected_default_revision": 1,
                "min_inserted": {sink: 1},
                "recovery_mode": mode,
            },
        )
        assert st == 201

    route = {
        "backend": "local",
        "control_ref": "ctrl_main",
        "namespace": plan["namespace"],
        "release_id": build_id,
        "image_digest": digest,
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "registry": registry,
        "ready": True,
        "terminal_retention_seconds": 60,
        "redis": ctrl_redis.endpoint,
        "business": {
            "redis": biz_redis.endpoint,
            "mysql": ledger.route["business"]["mysql"] if ledger else {
                "host": "127.0.0.1", "port": 3306, "username": "u", "password": "p", "database": "biz_db",
            },
        },
    }
    return {
        "project_id": project_id,
        "entry": entry,
        "target_id": target_id,
        "namespace": plan["namespace"],
        "job_id": job_res["job_id"],
        "op_token": op_login["access_token"],
        "op_uid": op_uid,
        "op_sess": op_sess,
        "viewer_token": viewer_login["access_token"] if with_viewer else None,
        "ctrl": Control({target_id: route}),
    }


def _make_client(engine, pub_root, monkeypatch):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
    app.testing = True
    return app.test_client()


def _write_control_terminal(
    ctrl_redis,
    namespace: str,
    control_run_id: str,
    *,
    owner_epoch: int = 1,
    verified: bool = True,
    succeeded_count: int = 1,
    status: RunStatus = RunStatus.SUCCEEDED,
):
    with ctrl_redis.client(decode_responses=False) as r:
        store = control.RedisRunStore(r, namespace)
        rec = store.get(control_run_id)
        assert rec is not None
        now = time.time()
        rec.status = status
        rec.owner_epoch = owner_epoch
        rec.activation_stage = "activated"
        rec.execution_backend = "local_process"
        rec.host_id = "host-mr"
        rec.supervisor_id = "sup-mr"
        rec.pid = 7001
        rec.execution_ref = "pid:7001"
        rec.process_birth_time = now - 5.0
        rec.launch_pending = False
        rec.termination_unverified = not verified
        rec.exit_code = 0 if status == RunStatus.SUCCEEDED else 1
        rec.finished_at = now
        rec.exit_proof = (
            LocalExitProof(
                run_id=control_run_id,
                owner_epoch=owner_epoch,
                supervisor_id="sup-mr",
                host_id="host-mr",
                execution_ref="pid:7001",
                pid=7001,
                process_birth_time=rec.process_birth_time,
                exit_code=rec.exit_code,
                observed_at=now,
                source="local_process.poll",
            )
            if verified
            else None
        )
        rec.terminal_receipt = {
            "run_id": control_run_id,
            "owner_epoch": owner_epoch,
            "status": status.value,
            "exit_code": rec.exit_code,
            "finished_at": now,
            "run_result": {
                "execution_status": status.value,
                "delivery_status": "complete" if status == RunStatus.SUCCEEDED else "incomplete",
                "succeeded": succeeded_count,
                "dead": 0,
                "uncertain": 0,
                "pending_events": 0,
                "failed_events": 0,
                "shutdown_incomplete": False,
                "missing_evidence": [],
            },
        }
        store.save(rec)


def _complete_biz_queue(biz_redis, entry: str, runtime_run_id: str, req_ids: list[str], *, ack: bool = True):
    with biz_redis.client() as r:
        q = RedisLeaseQueue(f"{entry}:{runtime_run_id}", redis_client=r)
        for req_id in req_ids:
            q.enqueue(
                req_id,
                serialize_request_v2(
                    Request(url=f"https://example.com/{req_id}"),
                    run_id=runtime_run_id,
                    request_id=req_id,
                ),
            )
        leases = []
        for _ in req_ids:
            (leased,) = q.claim("worker-mr", lease_seconds=30.0, count=1)
            leases.append(leased)
            if ack:
                assert q.ack(leased.request_id, leased.lease_token)
        return leases


def _storage_check(runtime_run_id: str, req_ids: list[str], *, missing: bool = False):
    if missing:
        return {
            "tasks": None,
            "inputs": {"books_sink": {"receipts": Counter({(r, 1): 1 for r in req_ids}), "commits": []}},
            "failures": [],
            "gaps": [],
        }
    commits = [
        {
            "run_id": runtime_run_id,
            "sink_id": "books_sink",
            "target_table": "books",
            "evidence_source": "sink_commit",
            "first_receipt_id": idx, "statement_count": 1, "statement_sizes": [1],
            "ok": True,
            "status": "committed",
            "write_policy": "strict",
            "commit_id": f"{idx:032x}",
            "request_id": req_id,
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 1,
            "committed_count": 1,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": 1,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": 1,
        }
        for idx, req_id in enumerate(req_ids, start=1)
    ]
    return {
        "tasks": None,
        "inputs": {
            "books_sink": {
                "receipts": Counter({(r, 1): 1 for r in req_ids}),
                "commits": commits,
            }
        },
        "failures": [],
        "gaps": [],
    }


def _dispatch_fresh(engine, ctrl):
    # 首次 START 也查业务库。与后续重核相同，仅替代用例没有配置的 MySQL 读数。
    from tests.fixtures_settlement import redis_only_facts

    with patch(
        "strider_console.dispatcher.recovery._fetch_business_facts",
        side_effect=lambda route, snap: redis_only_facts(route, snap, _storage_check(snap["runtime_run_id"], [])),
    ):
        cycle(engine, ctrl, startup=True)


def test_retention_elapsed_reverify_settles_and_closes_via_api(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    ctrl_redis = redis_factory("mr_ctrl_1")
    biz_redis = redis_factory("mr_biz_1")
    env = _setup_env(console_engine, pub_root, ctrl_redis, biz_redis, with_viewer=True)
    client = _make_client(console_engine, pub_root, monkeypatch)
    op_headers = {"Authorization": f"Bearer {env['op_token']}"}
    viewer_headers = {"Authorization": f"Bearer {env['viewer_token']}"}

    # 1. 触发并派发运行
    resp = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "mr-run-1"},
    )
    assert resp.status_code == 202
    run_id = resp.get_json()["crawl_run_id"]
    _dispatch_fresh(console_engine, env["ctrl"])

    run_detail = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    eid = run_detail["execution_id"]
    _complete_biz_queue(biz_redis, env["entry"], run_detail["runtime_run_id"], ["r1"], ack=True)
    _write_control_terminal(ctrl_redis, env["namespace"], run_detail["control_run_id"])

    # 2. 首次结算缺少 commit 证据 -> 计算槽释放，3 项业务占用保留；模拟保留窗口过期转人工。
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(run_detail["runtime_run_id"], ["r1"], missing=True),
    ):
        cycle(console_engine, env["ctrl"], startup=True)

    # 回拨终态 control 事件时间以真实触发 retention_elapsed 转人工
    old_time = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=120)
    with console_engine.begin() as conn:
        conn.execute(
            run_event.update()
            .where(run_event.c.execution_id == eid, run_event.c.source == "control")
            .values(occurred_at=old_time)
        )
        worker = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
        assert needs_review(conn, worker, 60) is True

    # 确认详情与工单视图展示人工核对状态及 3 项业务占用
    ticket = client.get(f"/api/v1/runs/{run_id}/manual-review", headers=viewer_headers)
    assert ticket.status_code == 200
    tdata = ticket.get_json()
    assert tdata["open"] is True and tdata["closed"] is False
    assert len(tdata["held_claims"]) == 3
    assert tdata["eligible_modes"]["reverify"]["enabled"] is True

    # 权限校验：viewer 禁止提交人工核对处置
    denied = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "尝试重核"},
        headers={**viewer_headers, "Idempotency-Key": "mr-viewer-1"},
    )
    assert denied.status_code == 403

    # 3. 证据依然缺失时提交 reverify -> 保守拒绝释放，保留人工状态与全部业务占用
    sub1 = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "首轮补证核查"},
        headers={**op_headers, "Idempotency-Key": "mr-reverify-1"},
    )
    assert sub1.status_code == 202
    op1_id = sub1.get_json()["id"]

    # 幂等重放与冲突校验
    replay = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "首轮补证核查"},
        headers={**op_headers, "Idempotency-Key": "mr-reverify-1"},
    )
    assert replay.status_code == 202 and replay.get_json()["id"] == op1_id
    conflict = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "改了原因"},
        headers={**op_headers, "Idempotency-Key": "mr-reverify-1"},
    )
    assert conflict.status_code == 409

    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(run_detail["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True

    op1 = client.get(f"/api/v1/runs/{run_id}/operations/{op1_id}", headers=op_headers).get_json()
    assert op1["state"] == "REJECTED"
    assert op1["reason"] == "evidence_incomplete"
    assert len(op1["result"]["remaining_held"]) == 3

    # 4. 补齐提交证据后再次提交 reverify -> 自动结算释放全部占用并追加 manual_close 结案
    sub2 = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "补证到齐重核结案"},
        headers={**op_headers, "Idempotency-Key": "mr-reverify-2"},
    )
    assert sub2.status_code == 202
    op2_id = sub2.get_json()["id"]

    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(run_detail["runtime_run_id"], ["r1"], missing=False),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True

    op2 = client.get(f"/api/v1/runs/{run_id}/operations/{op2_id}", headers=op_headers).get_json()
    assert op2["state"] == "ACCEPTED" and op2["reason"] == "settled"
    assert op2["result"]["operator_id"] == env["op_uid"]

    after = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    assert after["settled"] is True
    assert after["acceptance_status"] == "PASSED"
    assert after["held"] == []
    assert after["manual_review"] is False
    assert after["manual_closed"] is True
    assert any(ev["source"] == "manual_close" and ev["operator_id"] == env["op_uid"] for ev in after["events"])

    # 5. 第二轮运行立即成功受理
    round2 = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "mr-run-2"},
    )
    assert round2.status_code == 202 and round2.get_json()["decision"] == "ACCEPTED"


def test_release_verified_exit_closes_irrecoverable_gap_without_faking_passed(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    ctrl_redis = redis_factory("mr_ctrl_2")
    biz_redis = redis_factory("mr_biz_2")
    env = _setup_env(console_engine, pub_root, ctrl_redis, biz_redis, project_id="orders", entry="orders_sync")
    client = _make_client(console_engine, pub_root, monkeypatch)
    op_headers = {"Authorization": f"Bearer {env['op_token']}"}

    run_id = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "rel-run-1"},
    ).get_json()["crawl_run_id"]
    _dispatch_fresh(console_engine, env["ctrl"])
    d = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    eid = d["execution_id"]

    # 1. 业务队列留有一条处理中租约（未 ack）-> 即使退出已核实，人工核销也必须被 in_flight_work_remaining 阻断
    lease, = _complete_biz_queue(biz_redis, env["entry"], d["runtime_run_id"], ["r1"], ack=False)
    _write_control_terminal(ctrl_redis, env["namespace"], d["control_run_id"])
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        cycle(console_engine, env["ctrl"], startup=True)

    ticket = client.get(f"/api/v1/runs/{run_id}/manual-review", headers=op_headers).get_json()
    assert len(ticket["held_claims"]) == 3
    expected_gens = ticket["expected_generations"]

    # 缺少 evidence_ref 时 API 直接返回 400
    bad_req = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "核销测试",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "rel-bad-1"},
    )
    assert bad_req.status_code == 400

    # 有在途租约时必须被拒绝
    op_inflight = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "离线核对完成",
            "evidence_ref": "INC-2026-0042",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "rel-inflight-1"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    res_inf = client.get(f"/api/v1/runs/{run_id}/operations/{op_inflight}", headers=op_headers).get_json()
    assert res_inf["state"] == "REJECTED" and res_inf["reason"] == "in_flight_work_remaining"

    def release_after_review(key):
        op = client.post(
            f"/api/v1/runs/{run_id}/manual-review",
            json={
                "execution_id": eid,
                "mode": "release_verified_exit",
                "reason": "旧备份丢墓碑，已离线核对业务表并释放",
                "evidence_ref": "INC-2026-0042",
                "expected_owner_epoch": 1,
                "expected_generations": expected_gens,
            },
            headers={**op_headers, "Idempotency-Key": key},
        ).get_json()["id"]
        with patch(
            "strider_console.adapters.strider.evidence.storage_observation",
            return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
        ):
            assert process_manual_review(console_engine, env["ctrl"]) is True
        return client.get(f"/api/v1/runs/{run_id}/operations/{op}", headers=op_headers).get_json()

    # 2. 单删 processing 仍有租约和正文，a3 原生库存必须拒绝这种不一致状态。
    with biz_redis.client() as r:
        q = RedisLeaseQueue(f"{env['entry']}:{d['runtime_run_id']}", redis_client=r)
        score = r.zscore(q.key_processing, lease.request_id)
        assert score is not None and r.delete(q.key_processing) == 1
        damaged = release_after_review("rel-damaged")
        assert damaged["state"] == "REJECTED" and damaged["reason"] == "inventory_unverified"
        assert len(client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()["held"]) == 3

        # 恢复本例原始索引，用原租约完成 ACK，再模拟完成墓碑过期。业务提交证据仍缺失。
        r.zadd(q.key_processing, {lease.request_id: score})
        assert q.ack(lease.request_id, lease.lease_token)
        assert r.pexpire(q.key_completed, 0)
        assert r.delete(q.key_eviction_baseline)
        r.hset(q.key_pending_root_acks, "root", "pending")
        pending = release_after_review("rel-pending-root")
        assert pending["state"] == "REJECTED" and pending["reason"] == "in_flight_work_remaining"
        assert len(client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()["held"]) == 3
        r.hdel(q.key_pending_root_acks, "root")
    res_ok = release_after_review("rel-ok-1")
    assert res_ok["state"] == "ACCEPTED" and res_ok["reason"] == "manual_verified_release"
    assert res_ok["result"]["released"] == expected_gens

    after = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    assert after["held"] == []
    assert after["manual_closed"] is True
    # 绝不伪造成功：保留真实 UNKNOWN 与 settled=False
    assert after["acceptance_status"] == "UNKNOWN"
    assert after["settled"] is False
    close_ev = next(ev for ev in after["events"] if ev["source"] == "manual_close")
    assert close_ev["operator_id"] == env["op_uid"]
    assert close_ev["evidence_ref"] == "INC-2026-0042"
    assert close_ev["outcome"] == "released_unsettled"

    # 3. 第二轮运行可正常受理，且获取新代次（generation=2）
    r2 = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "rel-run-2"},
    )
    assert r2.status_code == 202 and r2.get_json()["decision"] == "ACCEPTED"
    run2_id = r2.get_json()["crawl_run_id"]

    # 4. 关键安全验收：用 Run 1 的旧代次（generation=1）再次提交核销，绝不能释放 Run 2（generation=2）的资源！
    stale_op = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "重放旧代证明",
            "evidence_ref": "INC-OLD",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "rel-stale-gen-1"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    stale_res = client.get(f"/api/v1/runs/{run_id}/operations/{stale_op}", headers=op_headers).get_json()
    assert stale_res["state"] == "REJECTED"
    assert stale_res["reason"] in ("already_closed", "claim_generation_mismatch")

    with console_engine.connect() as conn:
        run2_claims = conn.execute(
            sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                resource_claim.c.crawl_run_id == run2_id
            )
        ).all()
    assert len(run2_claims) == 4
    sink_claim = next((g for k, g in run2_claims if '"mysql"' in k), None)
    assert sink_claim == 2  # Run 2 的新代次业务表锁丝毫未受旧代操作影响！


def test_unverified_exit_stale_owner_and_revoked_session_are_all_rejected(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    ctrl_redis = redis_factory("mr_ctrl_3")
    biz_redis = redis_factory("mr_biz_3")
    env = _setup_env(console_engine, pub_root, ctrl_redis, biz_redis, project_id="guard", entry="guard_sync")
    client = _make_client(console_engine, pub_root, monkeypatch)
    op_headers = {"Authorization": f"Bearer {env['op_token']}"}

    run_id = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "grd-run-1"},
    ).get_json()["crawl_run_id"]
    _dispatch_fresh(console_engine, env["ctrl"])
    d = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    eid = d["execution_id"]

    # 1. 退出未核实（termination_unverified=True，无 exit_proof）-> 禁止 release_verified_exit
    _write_control_terminal(ctrl_redis, env["namespace"], d["control_run_id"], owner_epoch=2, verified=False)
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        cycle(console_engine, env["ctrl"], startup=True)

    ticket = client.get(f"/api/v1/runs/{run_id}/manual-review", headers=op_headers).get_json()
    assert ticket["eligible_modes"]["release_verified_exit"]["disabled_reason"] == "exit_unverified"
    gens = ticket["expected_generations"]

    op_unver = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "退出未核实尝试释放",
            "evidence_ref": "INC-UNVER",
            "expected_owner_epoch": 2,
            "expected_generations": gens,
        },
        headers={**op_headers, "Idempotency-Key": "grd-unver-1"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    assert client.get(f"/api/v1/runs/{run_id}/operations/{op_unver}", headers=op_headers).get_json()["reason"] == "exit_unverified"

    # 2. 控制端返回旧 Owner 代次（epoch=1 < 当前 epoch=2）-> 必须拒绝 stale_owner_epoch 且保留全部占用
    _write_control_terminal(ctrl_redis, env["namespace"], d["control_run_id"], owner_epoch=1, verified=True)
    op_stale_epoch = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "旧代退出证明测试",
            "evidence_ref": "INC-STALE",
            "expected_owner_epoch": 2,
            "expected_generations": gens,
        },
        headers={**op_headers, "Idempotency-Key": "grd-stale-epoch-1"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    res_se = client.get(f"/api/v1/runs/{run_id}/operations/{op_stale_epoch}", headers=op_headers).get_json()
    assert res_se["state"] == "REJECTED" and res_se["reason"] == "stale_owner_epoch"

    # 3. 入队后操作人登出撤权 -> 派发器重新鉴权立即拒绝且不释放占用
    op_logout = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={"execution_id": eid, "mode": "reverify", "reason": "登出前提交"},
        headers={**op_headers, "Idempotency-Key": "grd-logout-1"},
    ).get_json()["id"]
    with console_engine.begin() as conn:
        access.logout(conn, env["op_sess"])
    assert process_manual_review(console_engine, env["ctrl"]) is True
    with console_engine.connect() as conn:
        row = conn.execute(sa.select(run_operation).where(run_operation.c.id == op_logout)).one()
        held_count = conn.scalar(
            sa.select(sa.func.count()).select_from(resource_claim).where(resource_claim.c.crawl_run_id == run_id)
        )
    assert row.state == "REJECTED" and row.reason == "unauthenticated"
    assert held_count == 4


def test_manual_release_rejects_unknown_inventory_and_respects_airspider_contract(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    # 1. 结算适配器驱动的三态库存矩阵：IDLE / BUSY / UNKNOWN
    spider_snap = {
        "spider_kind": "Spider",
        "deployment": {"sink_targets": {"main_sink": "items"}},
    }
    air_snap = {
        "spider_kind": "AirSpider",
        "deployment": {"sink_targets": {"main_sink": "items"}},
    }
    freeze_transaction(spider_snap)
    freeze_transaction(air_snap)
    idle_inv = {
        "queue": {"processing": 0, "pending_acks": 0},
        "outbox": {"leased": 0},
    }
    assert _inventory_work_state(spider_snap, None) == "UNKNOWN"
    assert _inventory_work_state(spider_snap, {"inventory": None, "gaps": ["queue_unavailable"]}) == "UNKNOWN"
    assert _inventory_work_state(
        spider_snap, {"inventory": {"queue": {"processing": 0}, "outbox": {"leased": 0}}, "gaps": []}
    ) == "UNKNOWN"
    assert _inventory_work_state(
        spider_snap,
        {"inventory": {"queue": {"processing": True, "pending_acks": 0}, "outbox": {"leased": 0}}, "gaps": []},
    ) == "UNKNOWN"
    assert _inventory_work_state(
        {**spider_snap, "settlement": {"adapter_id": "unknown.adapter", "version": "1", "config_digest": "x"}},
        {"inventory": idle_inv, "gaps": []},
    ) == "UNKNOWN"
    assert _inventory_work_state(
        spider_snap,
        {"inventory": {"queue": {"processing": 0, "pending_acks": 1}, "outbox": {"leased": 0}}, "gaps": []},
    ) == "BUSY"
    assert _inventory_work_state(
        spider_snap,
        {"inventory": {"queue": {"processing": 0, "pending_acks": 0}, "outbox": {"leased": 2}}, "gaps": []},
    ) == "BUSY"
    assert _inventory_work_state(spider_snap, {"inventory": idle_inv, "gaps": []}) == "IDLE"
    # AirSpider 明确不依赖业务 Redis，inventory=None 属于正常契约 IDLE，但缺失 facts 仍为 UNKNOWN。
    assert _inventory_work_state(air_snap, {"inventory": None, "check": None, "gaps": []}) == "IDLE"
    assert _inventory_work_state(air_snap, None) == "UNKNOWN"

    # 2. 端到端核销测试：已核实退出，但业务 Redis 身份缺失或不可达 -> 必须拒绝并保留全部占用
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    ctrl_redis = redis_factory("mr_ctrl_unk")
    biz_redis = redis_factory("mr_biz_unk")
    env = _setup_env(console_engine, pub_root, ctrl_redis, biz_redis, project_id="unkinv", entry="unk_sync")
    client = _make_client(console_engine, pub_root, monkeypatch)
    op_headers = {"Authorization": f"Bearer {env['op_token']}"}

    run_id = client.post(
        f"/api/v1/jobs/{env['job_id']}/runs",
        json={},
        headers={**op_headers, "Idempotency-Key": "unk-run-1"},
    ).get_json()["crawl_run_id"]
    _dispatch_fresh(console_engine, env["ctrl"])
    d = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    eid = d["execution_id"]

    _write_control_terminal(ctrl_redis, env["namespace"], d["control_run_id"])
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        cycle(console_engine, env["ctrl"], startup=True)

    ticket = client.get(f"/api/v1/runs/{run_id}/manual-review", headers=op_headers).get_json()
    assert len(ticket["held_claims"]) == 3
    expected_gens = ticket["expected_generations"]

    # 2a. 删除业务 Redis 持久身份（模拟身份缺失 / 绑定核验失败 -> inventory=None）
    with biz_redis.client() as r:
        r.delete(REDIS_IDENTITY_KEY)

    op_missing_id = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "身份缺失期间尝试核销",
            "evidence_ref": "INC-UNK-1",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "unk-rel-1"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    res_missing = client.get(
        f"/api/v1/runs/{run_id}/operations/{op_missing_id}", headers=op_headers
    ).get_json()
    assert res_missing["state"] == "REJECTED"
    assert res_missing["reason"] == "inventory_unverified"
    assert res_missing["result"]["evidence_summary"]["inventory_state"] == "UNKNOWN"
    assert len(client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()["held"]) == 3

    # 2b. 模拟业务 Redis 不可达（inventory=None, gaps=["queue_unavailable"]）
    dep_id = env["target_id"]
    orig_redis_cfg = dict(env["ctrl"].routes[dep_id]["business"]["redis"])
    env["ctrl"].routes[dep_id]["business"]["redis"] = {**orig_redis_cfg, "port": 1}
    try:
        op_unavail = client.post(
            f"/api/v1/runs/{run_id}/manual-review",
            json={
                "execution_id": eid,
                "mode": "release_verified_exit",
                "reason": "Redis 不可达期间尝试核销",
                "evidence_ref": "INC-UNK-2",
                "expected_owner_epoch": 1,
                "expected_generations": expected_gens,
            },
            headers={**op_headers, "Idempotency-Key": "unk-rel-2"},
        ).get_json()["id"]
        with patch(
            "strider_console.adapters.strider.evidence.storage_observation",
            return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
        ):
            assert process_manual_review(console_engine, env["ctrl"]) is True
        res_unavail = client.get(
            f"/api/v1/runs/{run_id}/operations/{op_unavail}", headers=op_headers
        ).get_json()
        assert res_unavail["state"] == "REJECTED"
        assert res_unavail["reason"] == "inventory_unverified"
        assert res_unavail["result"]["evidence_summary"]["inventory_state"] == "UNKNOWN"
        assert len(client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()["held"]) == 3
    finally:
        env["ctrl"].routes[dep_id]["business"]["redis"] = orig_redis_cfg

    # 2c. 业务 Redis 身份不匹配（queue_binding_mismatch -> inventory=None）同样必须拒绝
    with biz_redis.client() as r:
        ensure_redis_identity(r, "ds_wrong_binding", generation=1)
    op_mismatch = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "身份不匹配期间尝试核销",
            "evidence_ref": "INC-UNK-2B",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "unk-rel-2b"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    res_mismatch = client.get(
        f"/api/v1/runs/{run_id}/operations/{op_mismatch}", headers=op_headers
    ).get_json()
    assert res_mismatch["state"] == "REJECTED"
    assert res_mismatch["reason"] == "inventory_unverified"
    assert res_mismatch["result"]["evidence_summary"]["inventory_state"] == "UNKNOWN"
    assert len(client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()["held"]) == 3

    # 2d. 恢复正确业务 Redis 身份（ds_unkinv）且确认无在途租约 -> 核销放行，验收状态仍保持 UNKNOWN
    with biz_redis.client() as r:
        r.delete(REDIS_IDENTITY_KEY)
        ensure_redis_identity(r, "ds_unkinv", generation=1)
    op_ok = client.post(
        f"/api/v1/runs/{run_id}/manual-review",
        json={
            "execution_id": eid,
            "mode": "release_verified_exit",
            "reason": "恢复库存可读且确无在途租约后核销",
            "evidence_ref": "INC-UNK-3",
            "expected_owner_epoch": 1,
            "expected_generations": expected_gens,
        },
        headers={**op_headers, "Idempotency-Key": "unk-rel-3"},
    ).get_json()["id"]
    with patch(
        "strider_console.adapters.strider.evidence.storage_observation",
        return_value=_storage_check(d["runtime_run_id"], ["r1"], missing=True),
    ):
        assert process_manual_review(console_engine, env["ctrl"]) is True
    res_ok = client.get(f"/api/v1/runs/{run_id}/operations/{op_ok}", headers=op_headers).get_json()
    assert res_ok["state"] == "ACCEPTED" and res_ok["reason"] == "manual_verified_release"
    assert res_ok["result"]["evidence_summary"]["inventory_state"] == "IDLE"
    after = client.get(f"/api/v1/runs/{run_id}", headers=op_headers).get_json()
    assert after["held"] == [] and after["acceptance_status"] == "UNKNOWN"
