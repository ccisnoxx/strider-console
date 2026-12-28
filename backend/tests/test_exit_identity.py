"""C03 经控制适配器观察证据，再验证平台的退出、业务与资源投影。"""

import subprocess
import sys
import time
from collections import Counter
from dataclasses import asdict, replace
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
from strider import control
from strider.control.process_identity import get_process_birth_time

from strider_console.adapters.strider.dispatch import Conflict, Control
from strider_console.adapters.strider.evidence import execution_observation
from strider_console.dispatcher.manual_review import process_manual_review
from strider_console.models import crawl_run, execution, member, resource_claim, run_event, run_operation
from strider_console.services.evidence import apply_observation
from tests.test_console_g0 import _group
from tests.test_evidence_incremental_pagination import _commit_row
from tests.test_p4_auto_recovery import _make_client, _seed_single_run, _setup_env


def _record(run="ctrl", code=0, pid=123, birth=10.0):
    rec = control.RunRecord(
        run_id=run, spider_name="air", status=control.RunStatus.FAILED if code else control.RunStatus.SUCCEEDED,
        owner_epoch=2, host_id="node", supervisor_id="sup", pid=pid, execution_ref=f"pid:{pid}",
        process_birth_time=birth, activation_stage="activated", exit_code=code,
    )
    rec.request_digest = "digest"
    rec.exit_proof = control.LocalExitProof(**{
        "run_id": run, "owner_epoch": 2, "host_id": "node", "supervisor_id": "sup",
        "pid": pid, "process_birth_time": birth, "execution_ref": f"pid:{pid}",
        "exit_code": code, "observed_at": time.time(), "source": "local_process.poll",
    })
    rec.terminal_receipt = {
        "owner_epoch": 2, "exit_code": code, "status": rec.status.value,
        "run_result": {
            "execution_status": rec.status.value, "delivery_status": "complete", "succeeded": 1,
            "dead": 0, "uncertain": 0, "pending_events": 0, "failed_events": 0,
            "shutdown_incomplete": False,
        },
    }
    return rec


@pytest.mark.parametrize("change", [
    {"run_id": "other"}, {"owner_epoch": 3}, {"owner_epoch": True}, {"host_id": "other"},
    {"supervisor_id": "other"}, {"execution_ref": "pid:321"}, {"pid": 321},
    {"process_birth_time": 20.0}, {"observed_at": float("nan")}, {"observed_at": 1}, {"exit_code": False},
    {"exit_code": 1}, {"source": "receipt"},
])
def test_wrong_local_proof_cannot_be_consumed(change):
    rec = _record()
    # 从真实 a3 管理视图注入字段损坏，让不合法值确实抵达 Console 消费边界。
    view = control.AdminRunView(rec)
    view["exit_proof"].update(change)
    with patch.object(rec, "to_admin_dict", return_value=view):
        obs = execution_observation(rec)
    assert obs["exit_proof"] is None and obs["exit_issue"]


def test_docker_requires_frozen_node_actual_id_and_finished_inspect():
    rec = _record()
    rec.execution_backend = "docker"
    rec.pid = rec.process_birth_time = None
    rec.execution_ref = "docker:" + "b" * 64
    proof = {k: v for k, v in asdict(rec.exit_proof).items() if k not in ("pid", "process_birth_time")}
    proof.update(source="docker.inspect", execution_ref=rec.execution_ref,
                 finished_at="2026-12-26T01:00:00.123456789Z")
    rec.exit_proof = control.DockerExitProof(**proof)
    snap = {"control_run_id": "ctrl", "entry": "air", "parameters": {}, "deployment": {}}
    with pytest.raises(Conflict):
        Control._checked(rec, snap, "digest", "lookup")
    snap["deployment"]["node"] = {"id": "other"}
    with pytest.raises(Conflict):
        Control._checked(rec, snap, "digest", "lookup")
    snap["deployment"]["node"]["id"] = "node"
    assert Control._checked(rec, snap, "digest", "lookup")["observation"]["exit_proof"] == proof
    rec.launch_pending = True
    assert execution_observation(rec)["exit_proof"] is None
    rec.launch_pending = False
    view = control.AdminRunView(rec)
    with patch.object(rec, "to_admin_dict", return_value=view):
        view["exit_proof"]["finished_at"] = "0001-01-01T00:00:00Z"
        assert execution_observation(rec)["exit_proof"] is None
        view["exit_proof"]["finished_at"] = "2026-12-26T01:00:00Z"
        rec.execution_ref = view["execution_ref"] = view["exit_proof"]["execution_ref"] = "docker:planned-name"
        assert execution_observation(rec)["exit_proof"] is None


def test_unchecked_historical_exit_is_not_a_release_proof(tmp_path, monkeypatch):
    engine, *_ = _setup_env(tmp_path, monkeypatch)
    rid, eid = _seed_single_run(
        engine, job_id="job", entry_name="air", recovery_mode="none", policy={},
        exit_status="UNVERIFIED", evidence_status="INCOMPLETE", acceptance_status="PENDING",
    )
    with engine.begin() as conn:
        worker = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        rec = _record(snap["control_run_id"], 137, pid=1234)
        rec.owner_epoch = rec.terminal_receipt["owner_epoch"] = 1
        rec.exit_proof = None
        result = Control._checked(rec, snap, "digest", "lookup")
        apply_observation(conn, worker, snap, result, None, {})
        assert conn.scalar(sa.select(execution.c.exit_status)) == "UNVERIFIED"
        assert conn.scalar(sa.select(sa.func.count()).where(resource_claim.c.crawl_run_id == rid)) == 2


@pytest.mark.parametrize("status", ["running", "stopping", "peer_running", "peer_conflict"])
def test_live_control_blocks_release_even_after_archived_exit(tmp_path, monkeypatch, status):
    engine, operator, token, _ = _setup_env(tmp_path, monkeypatch)
    ctrl = MagicMock()
    if status.startswith("peer_"):
        with engine.begin() as conn:
            snap, observations = _group(conn, 1)
            rid, eid = snap["crawl_run_id"], snap["execution_id"]
            conn.execute(member.insert().values(
                project_id="evp", environment="prod", account_id=operator, role="operator",
            ))
        if status == "peer_running":
            ctrl._checked.side_effect = [{"owner_epoch": 1, "status": s} for s in ("succeeded", "running")]
        else:
            # 实时读到 stopped，归档为 succeeded。即使退出码相同也不能用取消组库存核销。
            ctrl.routes = {snap["deployment"]["id"]: {}}
            ctrl._checked.side_effect = [
                {"owner_epoch": 1, "status": "stopped" if m["role"] == "consumer" else "succeeded",
                 "observation": {
                     **observations[m["execution_id"]], "receipt_at": 1.0,
                     "exit_proof": {**observations[m["execution_id"]]["exit_proof"], "observed_at": 1.0},
                     "identity": {}, "activation_stage": "activated", "exit_identity_verified": True,
                     "finished_at": None, "exit_code": 0, "launch_pending": False, "termination_unverified": False,
                 }} for m in snap["members"]
            ]

            def cancelled_inventory(*args, **kwargs):
                assert kwargs["aborted_group"]
                return {"inventory": {"queue": {"processing": 0, "pending_acks": 0, "pending_root_acks": 0},
                                      "outbox": {"leased": 0}}, "check": {}, "gaps": []}

            monkeypatch.setattr("strider_console.dispatcher.manual_review.read_settlement", cancelled_inventory)
    else:
        rid, eid = _seed_single_run(
            engine, job_id="job", entry_name="air", recovery_mode="none", policy={},
            owner_id=operator, open_manual_review=True,
        )
        ctrl.observe.return_value = {"owner_epoch": 1, "status": status, "observation": {"exit_proof": None}}
        ctrl.inspect_settlement.return_value = {"gaps": [], "check": None, "inventory": None}
    client = _make_client(engine)
    path = f"/api/v1/runs/{rid}/manual-review"
    headers = {"Authorization": f"Bearer {token}"}
    held = client.get(path, headers=headers).get_json()["expected_generations"]
    assert held
    response = client.post(path, headers={**headers, "Idempotency-Key": "live-review"}, json={
        "mode": "release_verified_exit", "expected_owner_epoch": 1, "expected_generations": held,
        "execution_id": eid, "reason": "重新核验", "evidence_ref": "INC-2026-01",
    })
    assert response.status_code == 202, response.get_json()
    assert process_manual_review(engine, ctrl)
    with engine.connect() as conn:
        assert conn.execute(sa.select(run_operation.c.state, run_operation.c.reason)).one() == (
            "REJECTED", "evidence_conflict" if status == "peer_conflict" else "still_active",
        )
        assert not conn.scalar(sa.select(run_event.c.id).where(run_event.c.source == "manual_close"))
    assert client.get(path, headers=headers).get_json()["expected_generations"] == held


@pytest.mark.parametrize("code", [0, 17])
def test_late_child_proof_and_conflicts(tmp_path, monkeypatch, code):
    engine, *_ = _setup_env(tmp_path, monkeypatch)
    rid, eid = _seed_single_run(
        engine, job_id="job", entry_name="air", recovery_mode="none", policy={},
        exit_status="UNVERIFIED", evidence_status="INCOMPLETE", acceptance_status="PENDING",
    )
    with engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        with subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read(); sys.exit(int(sys.argv[1]))",
                               str(code)], stdin=subprocess.PIPE) as proc:
            birth = get_process_birth_time(proc.pid)
            proc.communicate(timeout=5)
            rec = _record(snap["control_run_id"], proc.returncode, proc.pid, birth)
        proof = rec.exit_proof

        def observe(raw):
            rec.exit_proof = raw
            result = Control._checked(rec, snap, "digest", "lookup")
            worker = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
            commit = dict(_commit_row(snap["runtime_run_id"], 1), sink_id="sink_air", target_table="t_air")
            inputs = {"sink_air": {"commits": [commit], "receipts": Counter({("req_1", 1): 1})}}
            check = {"gaps": [], "failures": [], "inputs": inputs}
            apply_observation(conn, worker, snap, result, {"check": check, "inventory": None, "gaps": []}, {})
            return conn.execute(sa.select(execution).where(execution.c.id == eid)).one()

        def claims():
            return conn.scalar(sa.select(sa.func.count()).where(resource_claim.c.crawl_run_id == rid))

        assert observe(None).exit_status == "UNVERIFIED" and claims() == 2
        assert observe(replace(proof, owner_epoch=1)).exit_status == "UNVERIFIED" and claims() == 2
        assert observe(proof).exit_status == "VERIFIED"
        assert observe(replace(proof, observed_at=time.time())).exit_status == "VERIFIED"
        assert observe(None).exit_status == "VERIFIED"
        assert conn.scalar(sa.select(sa.func.count()).where(
            run_event.c.source == "exit", run_event.c.owner_epoch == 2)) == 1
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == ("FAILED" if code else "PASSED")
        assert claims() == 0
        conflict = observe(replace(proof, process_birth_time=birth + 1, observed_at=time.time() + 2))
        assert (conflict.exit_status, conflict.evidence_status) == ("UNVERIFIED", "CONFLICT")


@pytest.mark.parametrize("local_role, scenario", [
    ("consumer", "busy_after_check"), ("seeder", "rechecked"), ("seeder", "cancelled"), ("consumer", "rejected"), ("consumer", "sending"),
    ("seeder", "early"), ("consumer", "early_failure"), ("consumer", "early_active"),
    ("consumer", "changed"), ("consumer", "new_owner"), ("consumer", "busy"),
    ("seeder", "redis_idle"), ("consumer", "redis_root_busy"), ("consumer", "redis_missing"),
    ("consumer", "missing_root_count"),
])
def test_partial_group_manual_release(tmp_path, monkeypatch, local_role, scenario, redis_factory):
    from strider_console.adapters.strider.dispatch import Unconfirmed
    from strider_console.dispatcher.cooperation import _finalize
    from strider_console.models import dispatch_outbox
    from strider_console.services.stops import cancel_unstarted, lock_attempt
    from tests.test_console_g0 import _prepare

    status, code = ("failed", 17) if scenario == "early_failure" else ("succeeded", 0)
    engine, operator, token, _ = _setup_env(tmp_path, monkeypatch)
    with engine.begin() as conn:
        dataset = "ds_partial" if scenario.startswith("redis_") else None
        snap = _prepare(conn, group=True, redis_dataset=dataset)
        local = next(m["execution_id"] for m in snap["members"] if m["role"] == local_role)
        ex, out = execution.c, dispatch_outbox.c
        conn.execute(execution.update().where(ex.id == local).values(owner_epoch=None, exit_code=None))
        conn.execute(execution.update().where(ex.id != local).values(
            owner_epoch=1, exit_status="VERIFIED", control_status=status, exit_code=code,
            evidence_status="CONFIRMED",
        ))
        conn.execute(dispatch_outbox.update().where(out.execution_id != local).values(phase="CONFIRMED"))
        cancel_unstarted(conn, *lock_attempt(conn, local), rejected=scenario == "rejected")
        conn.execute(member.insert().values(
            project_id="evp", environment="prod", account_id=operator, role="operator",
        ))
    if not scenario.startswith("early"):
        _finalize(engine, None, snap)
    if scenario == "sending":
        with engine.begin() as conn:
            conn.execute(dispatch_outbox.update().where(out.execution_id == local).values(phase="SENDING"))
    ctrl = MagicMock(routes={snap["deployment"]["id"]: {}})

    def checked(record, attempt, digest, action):
        if attempt["execution_id"] == local:
            raise Unconfirmed("not_found")
        if scenario == "changed":
            with engine.begin() as conn:
                conn.execute(dispatch_outbox.update().where(out.execution_id == local).values(phase="SENDING"))
        return {"status": "running" if scenario == "early_active" else status,
                "owner_epoch": 2 if scenario == "new_owner" else 1,
                "observation": {"identity": {}, "activation_stage": "activated",
                                "exit_proof": {"source": "docker_inspect", "exit_code": code, "observed_at": 1.0},
                                "exit_identity_verified": True, "finished_at": None, "exit_code": code,
                                "launch_pending": False, "termination_unverified": False}}

    ctrl._checked.side_effect = checked
    processing = int(scenario == "busy")
    if dataset:
        from strider.queue import RedisLeaseQueue
        from strider_console.adapters.strider.redis_identity import ensure_redis_identity

        inst = redis_factory()
        ctrl.routes[snap["deployment"]["id"]] = {"business": {"redis": inst.endpoint}}
        with inst.client() as client:
            if scenario != "redis_missing":
                ensure_redis_identity(client, dataset)
            if scenario == "redis_root_busy":
                queue = RedisLeaseQueue(f"{snap['entry']}:{snap['runtime_run_id']}", redis_client=client)
                client.hset(queue.key_pending_root_acks, "root", "pending")
    else:
        root = {} if scenario == "missing_root_count" else {"pending_root_acks": 0}
        monkeypatch.setattr("strider_console.dispatcher.manual_review.read_settlement", lambda *a, **kw: {
            "inventory": {"queue": {"processing": processing, "pending_acks": 0, **root},
                          "outbox": {"leased": 0}}, "check": {}, "gaps": [],
        })
    client = _make_client(engine)
    path = f"/api/v1/runs/{snap['crawl_run_id']}/manual-review"
    headers = {"Authorization": f"Bearer {token}"}
    ticket = client.get(path, headers=headers).get_json()
    held = ticket["expected_generations"]
    assert held
    if scenario != "sending":
        assert ticket["eligible_modes"]["release_verified_exit"]["enabled"]
    if scenario in ("rechecked", "busy_after_check"):
        detail = path.removesuffix("/manual-review")
        assert client.get(detail, headers=headers).get_json()["inventory"] is None
        review = client.post(path, headers={**headers, "Idempotency-Key": "check-partial"}, json={
            "mode": "reverify", "expected_owner_epoch": ticket["owner_epoch"],
            "execution_id": snap["execution_id"], "reason": "刷新库存",
        })
        assert review.status_code == 202 and process_manual_review(engine, ctrl)
        refreshed = client.get(detail, headers=headers).get_json()
        assert not refreshed["settled"] and refreshed["acceptance_status"] == "UNKNOWN"
        assert refreshed["inventory"] == {"queue": {"processing": 0, "pending_acks": 0, "pending_root_acks": 0}, "outbox": {"leased": 0}}
        checked_ticket = client.get(path, headers=headers).get_json()
        assert checked_ticket["expected_generations"] == held
        assert checked_ticket["operations"][0]["reason"] == "evidence_incomplete"
        ctrl.reset_mock()
        processing = int(scenario == "busy_after_check")
    response = client.post(path, headers={**headers, "Idempotency-Key": "partial-group"}, json={
        "mode": "reverify" if scenario == "early_active" else "release_verified_exit",
        "expected_owner_epoch": ticket["owner_epoch"],
        "expected_generations": held, "execution_id": snap["execution_id"],
        "reason": "核对部分取消的协作组", "evidence_ref": "INC-2026-02",
    })
    assert response.status_code == 202, response.get_json()
    process_manual_review(engine, ctrl)
    with engine.connect() as conn:
        result = conn.execute(sa.select(run_operation.c.state, run_operation.c.reason).where(
            run_operation.c.id == response.get_json()["id"],
        )).one()
    current = client.get(path, headers=headers).get_json()
    if scenario in ("cancelled", "rejected", "early", "early_failure", "rechecked", "redis_idle"):
        assert result == ("ACCEPTED", "manual_verified_release")
        assert not current["expected_generations"] and current["closed"]
        assert current["acceptance_status"] == ("FAILED" if code else "UNKNOWN")
        assert "cooperation_aborted" in current["missing_evidence"]["risks"]
        assert ctrl._checked.call_count == 1
        ctrl.group.assert_not_called()
    else:
        assert result.state != "ACCEPTED" and current["expected_generations"] == held
        if scenario in ("redis_missing", "missing_root_count"):
            assert result.reason == "inventory_unverified"
        if scenario == "redis_root_busy":
            assert result.reason == "in_flight_work_remaining"
        if scenario == "busy_after_check":
            assert result.reason == "in_flight_work_remaining"
            assert client.get(detail, headers=headers).get_json()["inventory"]["queue"]["processing"] == 1
        if scenario == "early_active":
            with engine.connect() as conn:
                assert not conn.scalar(sa.select(run_event.c.id).where(
                    run_event.c.source.in_(("cooperation", "release"))))


@pytest.mark.parametrize("lease", [1, 253402300000])
def test_terminal_with_unreleased_lease_cannot_authorize_exit(lease):
    from strider_console.adapters.strider.dispatch import Unconfirmed

    rec = _record()
    rec.owner_lease_expires_at = lease
    snap = {"control_run_id": "ctrl", "entry": "air", "parameters": {}, "deployment": {}}
    with pytest.raises(Unconfirmed, match="invalid_record"):
        Control._checked(rec, snap, "digest", "lookup")


@pytest.mark.parametrize("damage", ["absent", "time", "run", "epoch", "code", "lease", "record", "missing_lease"])
def test_admin_view_cannot_supply_or_replace_native_proof(damage):
    rec = _record()
    view = control.AdminRunView(rec)
    if damage == "absent":
        view["exit_proof"] = None
    elif damage == "time":
        view["exit_proof"]["observed_at"] += 1
    elif damage == "run":
        view["run_id"] = "other"
    elif damage == "epoch":
        rec.owner_epoch = view["owner_epoch"] = True
        rec.exit_proof = replace(rec.exit_proof, owner_epoch=1)
        view["exit_proof"]["owner_epoch"] = 1
    elif damage == "code":
        view["exit_code"] = None
    elif damage == "lease":
        view["owner_lease_expires_at"] = 1
    elif damage == "missing_lease":
        del view["owner_lease_expires_at"]
    else:
        rec.exit_proof = None
    with patch.object(rec, "to_admin_dict", return_value=view):
        obs = execution_observation(rec)
    assert obs["exit_proof"] is None and obs.get("exit_issue")
