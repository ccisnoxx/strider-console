"""C12 通过正常详情入口核对本次执行和有界恢复链。"""

from collections import Counter
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa

from strider_console.dispatcher import auto_recovery as ar, recovery
from strider_console.models import auto_recovery_attempt, crawl_run, execution, run_event
from strider_console.services.triggers import _holder_blocks_replace
from tests.test_p1_cooperative_view import _seed_cooperative_run
from tests.test_p4_auto_recovery import _make_client, _setup_env
from tests.test_recovery_timing import POLICY, _seed


def _reader(engine, token):
    client = _make_client(engine)

    def read(rid):
        response = client.get(f"/api/v1/runs/{rid}", headers={"Authorization": f"Bearer {token}"})
        assert response.status_code == 200
        return response.get_json()

    return read


@pytest.fixture
def platform(tmp_path, monkeypatch):
    engine, _, token, _ = _setup_env(tmp_path, monkeypatch)
    yield engine, _reader(engine, token)
    engine.dispose()


def test_settled_failure_from_pending_to_successor(platform):
    engine, read = platform
    rid, eid = _seed(engine)
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(run_event.insert().values(
            id="settled", crawl_run_id=rid, execution_id=eid, owner_epoch=1,
            source="assessment", event_key="1", occurred_at=now,
            payload={"settled": True, "acceptance_status": "FAILED"},
        ))

    def current():
        detail = read(rid)
        assert detail["settled"] and detail["acceptance_status"] == "FAILED"
        assert detail["held"] == []
        return detail["auto_recovery_status"]

    assert current()["state"] == "PENDING"
    assert read(rid)["auto_recovery_attempts"] == []
    assert ar.schedule_auto_recoveries(engine, now=now) == 1
    scheduled = current()
    assert scheduled["state"] == "SCHEDULED" and 0 < scheduled["check_in_seconds"] <= 10
    observed = []

    def inspect_while_executing(*args, **kwargs):
        observed.append(current()["state"])
        return {
            "check": {"gaps": [], "inputs": {"sink_air": {"receipts": Counter(), "commits": []}}},
            "inventory": None, "gaps": [],
        }

    control = MagicMock()
    control.routes = {"dep_ar1": {"control": "redis://fake"}}
    control.bind.return_value = SimpleNamespace(store=SimpleNamespace(redis_client=MagicMock()))
    with patch.object(recovery, "_fetch_business_facts", side_effect=inspect_while_executing):
        assert ar.execute_due_auto_recoveries(engine, control, now=now + timedelta(seconds=11)) == 1
    assert observed == ["EXECUTING"]
    accepted = current()
    assert accepted["state"] == "ACCEPTED"
    assert accepted["attempt"]["id"] == scheduled["attempt"]["id"]
    successor = read(accepted["attempt"]["target_crawl_run_id"])
    assert successor["parent_run_id"] == rid
    assert successor["auto_recovery_status"]["state"] != "ACCEPTED"


def test_current_attempt_outside_twenty_history_rows(platform):
    engine, read = platform
    rid, eid = _seed(engine)
    with engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.id == eid).values(attempt=22))
        conn.execute(execution.insert(), [
            dict(id=f"old_{i}", crawl_run_id=rid, control_run_id=f"control_{i}", role="worker",
                 slot=0, attempt=i + 1, superseded=True, control_ref="ctrl", namespace="test")
            for i in range(21)
        ])
        previous = datetime(2025, 1, 1)
        conn.execute(auto_recovery_attempt.insert(), [
            dict(id=f"prior{i}", crawl_run_id=rid, root_crawl_run_id=rid, job_id="job",
                 project_id="p4_ar", environment="prod", policy_revision=1, attempt_no=1,
                 strategy="rerun", trigger_reason="oom_killed", state="CANCELLED",
                 source_execution_id=f"old_{i}", scheduled_at=previous, created_at=previous)
            for i in range(21)
        ])
    assert read(rid)["auto_recovery_status"]["state"] == "PENDING"
    assert ar.schedule_auto_recoveries(engine) == 1
    detail = read(rid)
    current = detail["auto_recovery_status"]
    assert current["state"] == "SCHEDULED" and current["attempt"]["source_execution_id"] == eid
    assert len(detail["auto_recovery_attempts"]) == 20
    assert all(item["state"] == "CANCELLED" for item in detail["auto_recovery_attempts"])


def test_waiting_then_blocked_on_missing_exit(platform):
    engine, read = platform
    rid, _ = _seed(engine, exit_status="UNVERIFIED", acceptance_status="PENDING")
    now = datetime.now(UTC).replace(tzinfo=None)
    assert ar.schedule_auto_recoveries(engine, now=now) == 0
    waiting = read(rid)["auto_recovery_status"]
    assert (waiting["state"], waiting["reason"]) == ("WAITING", "waiting_for_exit")
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=31)) == 1
    blocked = read(rid)["auto_recovery_status"]
    assert blocked["state"] == "BLOCKED" and blocked["attempt"]["detail"] == "exit_unverified"


def test_skipped_and_legacy_failures_are_distinguishable(platform):
    engine, read = platform
    rid, _ = _seed(engine, exit_code=1)
    assert ar.schedule_auto_recoveries(engine) == 0
    assert read(rid)["auto_recovery_status"] == {"state": "NOT_REQUIRED", "reason": "policy_mismatch"}
    with engine.begin() as conn:
        conn.execute(crawl_run.update().values(recovery_evaluation=None, recovery_failure_at=None))
    assert read(rid)["auto_recovery_status"]["state"] == "UNKNOWN"


def test_group_uses_seeder_even_when_consumer_is_displayed(console_engine, tmp_path):
    seeded = _seed_cooperative_run(console_engine, tmp_path / "logs")
    rid = seeded["run_id"]
    with console_engine.begin() as conn:
        snapshot = conn.scalar(sa.select(crawl_run.c.snapshot))
        conn.execute(crawl_run.update().values(snapshot={**snapshot, "auto_recovery_policy": POLICY}))
        conn.execute(auto_recovery_attempt.insert().values(
            id="coop", crawl_run_id=rid, root_crawl_run_id=rid, job_id="job_coop_1",
            project_id="proj_coop", environment="prod", policy_revision=1, attempt_no=1,
            strategy="rerun", trigger_reason="oom_killed", state="EXHAUSTED",
            source_execution_id=seeded["seeder_exec"], scheduled_at=sa.func.utc_timestamp(6),
        ))
    detail = _reader(console_engine, seeded["vw_token"])(rid)
    assert detail["execution_id"] != seeded["seeder_exec"]
    assert detail["auto_recovery_status"]["state"] == "EXHAUSTED"


def test_successful_script_without_artifact_contract_needs_no_recovery(platform):
    engine, read = platform
    rid, _ = _seed(engine, control_status="succeeded", exit_code=0, acceptance_status="NOT_CONFIGURED")
    with engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        conn.execute(crawl_run.update().values(
            snapshot=dict(snap, spider_kind="PythonScript"), recovery_failure_at=None, recovery_due_at=None,
        ))
    detail = read(rid)
    assert detail["acceptance_status"] == "NOT_CONFIGURED"
    assert detail["auto_recovery_status"] == {"state": "NOT_REQUIRED", "reason": "no_failure"}


def test_group_consumer_ticket_in_all_entry_points(console_engine, tmp_path):
    seeded = _seed_cooperative_run(console_engine, tmp_path / "logs")
    rid = seeded["run_id"]
    read = _reader(console_engine, seeded["op_token"])
    for stage in ("open", "closed", "new_epoch"):
        with console_engine.begin() as conn:
            conn.execute(execution.update().values(
                control_status="succeeded", exit_status="VERIFIED", evidence_status="CONFIRMED",
            ))
            is_close = stage == "closed"
            eid = seeded["seeder_exec"] if is_close else seeded["consumer1_exec"]
            epoch = 1 if is_close else (3 if stage == "new_epoch" else 2)
            conn.execute(execution.update().where(execution.c.id == eid).values(owner_epoch=epoch))
            when = datetime(2026, 12, 26, 12, {"open": 0, "closed": 1, "new_epoch": 2}[stage])
            conn.execute(run_event.insert().values(
                id=stage, crawl_run_id=rid, execution_id=eid, owner_epoch=epoch, observed_at=when,
                source="manual_close" if is_close else "manual", event_key=stage, occurred_at=when,
                payload={"reason": "retention_elapsed"},
            ))
            workers = conn.execute(sa.select(execution)).all()
            blocked = _holder_blocks_replace(conn, workers)
        ticket = read(rid + "/manual-review")
        detail = read(rid)
        assert ticket["open"] == detail["manual_review"] == (not is_close)
        assert ticket["closed"] == detail["manual_closed"] == is_close
        assert blocked == (None if is_close else "holder_requires_manual_review")


def test_group_ticket_uses_its_own_epoch(console_engine, tmp_path):
    seeded = _seed_cooperative_run(console_engine, tmp_path / "logs")
    rid = seeded["run_id"]
    read = _reader(console_engine, seeded["op_token"])
    with console_engine.begin() as conn:
        conn.execute(execution.update().where(
            execution.c.id == seeded["consumer0_exec"]
        ).values(owner_epoch=2))
        conn.execute(run_event.insert().values(
            id="open", crawl_run_id=rid, execution_id=seeded["seeder_exec"], owner_epoch=1,
            source="manual", event_key="1", occurred_at=sa.func.utc_timestamp(6),
            payload={"reason": "retention_elapsed"},
        ))
    detail = read(rid)
    assert detail["owner_epoch"] == 2 and detail["manual_review"] and not detail["manual_closed"]
    with console_engine.begin() as conn:
        # 结束活跃消费者，使失败消费者成为展示成员。成员也曾进入人工核对。
        conn.execute(execution.update().where(
            execution.c.id == seeded["consumer0_exec"]
        ).values(control_status="stopped", exit_status="VERIFIED"))
        conn.execute(execution.update().where(
            execution.c.id == seeded["consumer1_exec"]
        ).values(owner_epoch=2))
        conn.execute(run_event.insert().values(
            id="member", crawl_run_id=rid, execution_id=seeded["consumer1_exec"], owner_epoch=2,
            source="manual", event_key="2", occurred_at=sa.func.utc_timestamp(6),
            payload={"reason": "retention_elapsed"},
        ))
        conn.execute(run_event.insert().values(
            id="close", crawl_run_id=rid, execution_id=seeded["seeder_exec"], owner_epoch=1,
            source="manual_close", event_key="1", occurred_at=sa.func.utc_timestamp(6),
            payload={"outcome": "released_unsettled"},
        ))
    detail = read(rid)
    assert detail["execution_id"] == seeded["consumer1_exec"]
    ticket = read(rid + "/manual-review")
    assert not detail["held"] and ticket["closed"] and not ticket["open"]
    assert detail["manual_closed"] and not detail["manual_review"]


@pytest.mark.parametrize("scenario", ["grace", "late_proof", "success", "during_read", "read_error"])
def test_replaced_owner_invalidates_unspent_recovery(platform, monkeypatch, scenario):
    from strider_console.services import evidence
    from tests.test_commit_admission import _empty

    engine, read = platform
    rid, eid = _seed(engine)
    now = datetime.now(UTC).replace(tzinfo=None)
    assert ar.schedule_auto_recoveries(engine, now=now) == 1
    due = now + timedelta(seconds=10)
    clock = [now]

    @sa.event.listens_for(engine, "connect")
    def clock_source(dbapi, record):
        dbapi.create_function("UTC_TIMESTAMP", 1, lambda _: clock[0].isoformat(" "))

    def observe(seconds, code):
        clock[0] = now + timedelta(seconds=seconds)
        with engine.begin() as conn:
            worker = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
            observation = {
                "identity": {"pid": 2002}, "activation_stage": "activated", "launch_pending": False,
                "termination_unverified": False, "finished_at": None, "exit_code": code,
                "exit_proof": None if code is None else {"exit_code": code, "source": "local", "observed_at": 1},
            }
            evidence.apply_observation(conn, worker, snap, {
                "owner_epoch": 2, "status": "succeeded" if code == 0 else "failed", "observation": observation,
            }, None, {"observed_at": sa.func.utc_timestamp(6)})

    def inspect(*args):
        if scenario in ("during_read", "read_error"):
            observe(10, 0)
        if scenario == "read_error":
            raise AttributeError("source changed")
        return _empty()

    monkeypatch.setattr(recovery, "_fetch_business_facts", inspect)
    control = MagicMock(routes={"dep_ar1": {}})
    if scenario in ("grace", "late_proof"):
        observe(9, None)
        assert ar.schedule_auto_recoveries(engine, now=due) == 0
    elif scenario == "success":
        observe(9, 0)
    if scenario == "read_error":
        with pytest.raises(AttributeError, match="source changed"):
            ar.execute_due_auto_recoveries(engine, control, now=due)
    else:
        ar.execute_due_auto_recoveries(engine, control, now=due)
    with engine.connect() as conn:
        attempt = conn.execute(sa.select(auto_recovery_attempt)).one()
        assert (attempt.state, attempt.detail) == ("CANCELLED", "source_changed")
        assert conn.scalar(sa.select(sa.func.count()).select_from(execution)) == 1
    if scenario in ("grace", "late_proof"):
        assert read(rid)["auto_recovery_status"]["state"] == "WAITING"
        engine.dispose()
        assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=38)) == 0
        if scenario == "late_proof":
            observe(39, 137)
        assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=39)) == 1
        with engine.connect() as conn:
            fresh = conn.execute(sa.select(auto_recovery_attempt)).one()
            assert fresh.attempt_no == 1
            if scenario == "late_proof":
                assert fresh.state == "SCHEDULED" and fresh.scheduled_at == now + timedelta(seconds=49)
            else:
                assert (fresh.state, fresh.detail) == ("BLOCKED", "exit_unverified")
    else:
        assert ar.schedule_auto_recoveries(engine, now=due) == 0
        assert read(rid)["auto_recovery_status"]["state"] == "NOT_REQUIRED"
