"""C07 / C08 真实投影、同代宽限与有界跨轮扫描。"""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa

from strider_console.dispatcher import auto_recovery as ar
from strider_console.models import auto_recovery_attempt as attempts, crawl_run, execution, run_event
from strider_console.services import evidence
from tests.test_p4_auto_recovery import _seed_single_run, _setup_deployment, _setup_env


POLICY = {
    "enabled": True, "strategy": "rerun_only", "retry_on": ["oom_killed"],
    "max_retries": 2, "initial_delay_seconds": 10, "backoff_multiplier": 2,
    "max_delay_seconds": 60, "window_seconds": 3600, "window_max_restarts": 5,
}


@pytest.fixture
def engine(tmp_path, monkeypatch):
    db = _setup_deployment(tmp_path, monkeypatch)
    try:
        yield db
    finally:
        db.dispose()


def _seed(engine, name="job", **kwargs):
    return _seed_single_run(
        engine, job_id=name, entry_name="air", recovery_mode="none",
        release_business_claims=True, policy=POLICY, **kwargs,
    )


def test_running_assessment_does_not_spend_grace(engine):
    rid, eid = _seed(engine, exit_status="UNVERIFIED", acceptance_status="PENDING")
    start = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(run_event.insert().values(
            id="old", crawl_run_id=rid, execution_id=eid, owner_epoch=1, source="assessment",
            occurred_at=start - timedelta(hours=1), observed_at=start - timedelta(hours=1),
            event_key="running", payload={"acceptance_status": "PENDING"},
        ))
        conn.execute(execution.update().values(observed_at=start))
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=2)) == 0
    with engine.begin() as conn:
        conn.execute(execution.update().values(exit_status="VERIFIED", exit_code=137))
        conn.execute(crawl_run.update().values(acceptance_status="FAILED"))
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=5)) == 1
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=31)) == 0
    with engine.connect() as conn:
        assert conn.execute(sa.select(attempts)).one().state == "SCHEDULED"


def test_new_failure_on_long_running_job(engine):
    for i in (1, 25):
        _, eid = _seed(engine, f"job_{i}")
        with engine.begin() as conn:
            conn.execute(execution.update().where(execution.c.id == eid).values(
                created_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=i),
            ))
    assert ar.schedule_auto_recoveries(engine) == 2


@pytest.mark.parametrize("seconds,expected", [(29, 0), (30, 1), (31, 1)])
def test_grace_boundary_after_restart(engine, seconds, expected):
    _seed(engine, exit_status="UNVERIFIED", acceptance_status="PENDING")
    with engine.begin() as conn:
        start = conn.scalar(sa.select(execution.c.unverified_since))
        conn.execute(execution.update().values(observed_at=start + timedelta(seconds=28)))
    engine.dispose()
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=seconds)) == expected
    with engine.connect() as conn:
        if expected:
            blocked = conn.execute(sa.select(attempts)).one()
            assert (blocked.state, blocked.detail) == ("BLOCKED", "exit_unverified")
        else:
            assert conn.scalar(sa.select(crawl_run.c.recovery_evaluation)) == "waiting_for_exit"


def test_epoch_reentry_and_late_proof_go_through_projection(engine):
    rid, eid = _seed(engine)
    start = datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=5)
    clock = [start]

    @sa.event.listens_for(engine, "connect")
    def clock_source(dbapi, record):
        dbapi.create_function("UTC_TIMESTAMP", 1, lambda _: clock[0].isoformat(" "))

    def observe(epoch, seconds, *, proof=False):
        clock[0] = start + timedelta(seconds=seconds)
        with engine.begin() as conn:
            w = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
            snap = conn.scalar(sa.select(crawl_run.c.snapshot))
            obs = {
                "identity": {"pid": 2000 + epoch}, "activation_stage": "activated",
                "launch_pending": False, "termination_unverified": False,
                "finished_at": None, "exit_code": 137 if proof else None,
                "exit_proof": {"exit_code": 137, "source": "local", "observed_at": 1} if proof else None,
            }
            evidence.apply_observation(
                conn, w, snap, {"owner_epoch": epoch, "status": "failed", "observation": obs},
                None, {"observed_at": sa.func.utc_timestamp(6)},
            )
            return conn.scalar(sa.select(execution.c.unverified_since))

    assert observe(2, 0) == start
    assert observe(2, 25) == start
    assert observe(3, 27) == start + timedelta(seconds=27)
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=31)) == 0
    assert observe(3, 32, proof=True) is None
    assert ar.schedule_auto_recoveries(engine, now=clock[0]) == 1
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=80)) == 0
    with engine.connect() as conn:
        assert conn.execute(sa.select(attempts)).one().trigger_reason == "oom_killed"


def test_unproven_start_gets_one_durable_observation(engine):
    rid, _ = _seed(engine, exit_status="UNVERIFIED", acceptance_status="PENDING")
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(execution.update().values(
            unverified_since=None, observed_at=now - timedelta(hours=4),
        ))
    assert ar.schedule_auto_recoveries(engine, now=now) == 0
    engine.dispose()
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=29)) == 0
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=30)) == 1
    with engine.begin() as conn:
        assert conn.scalar(sa.select(execution.c.unverified_since)) == now
        assert conn.execute(sa.select(run_event.c.payload).where(
            run_event.c.source == "recovery_clock")).scalar_one() == {"source": "first_observation"}
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        conn.execute(execution.update().values(exit_status="VERIFIED", unverified_since=None))
        evidence.record_acceptance(conn, rid, snap, "FAILED")
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=40)) == 0
    with engine.connect() as conn:
        assert conn.execute(sa.select(attempts.c.state)).scalar_one() == "BLOCKED"
        assert conn.scalar(sa.select(crawl_run.c.recovery_evaluation)) == "already_evaluated"


def test_first_late_business_failure_and_explicit_window_expiry(engine):
    now = datetime.now(UTC).replace(tzinfo=None)
    for i in (0, 1):
        rid, _ = _seed(engine, f"boundary_{i}", control_status="succeeded", exit_code=0)
        with engine.begin() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
            snap["auto_recovery_policy"]["retry_on"] = ["delivery_incomplete"]
            conn.execute(crawl_run.update().where(crawl_run.c.id == rid).values(
                snapshot=snap, acceptance_status="PASSED", recovery_failure_at=None, recovery_due_at=None,
            ))
            evidence.record_acceptance(conn, rid, snap, "FAILED")
            changed = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == rid)).one()
            assert now <= changed.recovery_failure_at <= changed.recovery_due_at
            failure = now - timedelta(hours=24, microseconds=i)
            conn.execute(crawl_run.update().where(crawl_run.c.id == rid).values(
                recovery_failure_at=failure, recovery_due_at=failure,
            ))
            evidence.record_acceptance(conn, rid, snap, "FAILED")
            assert conn.scalar(sa.select(crawl_run.c.recovery_failure_at).where(
                crawl_run.c.id == rid)) == failure
    assert ar.schedule_auto_recoveries(engine, now=now) == 1
    with engine.connect() as conn:
        assert conn.execute(sa.select(attempts)).one().trigger_reason == "delivery_incomplete"
        assert conn.scalar(sa.select(crawl_run.c.recovery_evaluation).where(
            crawl_run.c.id == rid)) == "window_expired"


def _bulk(engine, prefix, count=1):
    """同一冻结策略、完全相同时间戳的独立执行。最后 count 条匹配 OOM。"""
    from strider_console.models import trigger_record

    _seed(engine, exit_code=1)
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        conn.execute(crawl_run.update().values(recovery_failure_at=now, recovery_due_at=now))
        ids = [f"z{i:05d}" for i in range(1, prefix + count)]
        conn.execute(trigger_record.insert(), [
            dict(id=k, job_id="job", trigger_key=k, source="manual", caller="test",
                 request_digest=k, decision="ACCEPTED", response={}) for k in ids
        ])
        conn.execute(crawl_run.insert(), [
            dict(id=k, trigger_id=k, runtime_run_id=k, snapshot={**snap, "crawl_run_id": k,
                 "execution_id": k, "control_run_id": k, "runtime_run_id": k, "trigger_id": k},
                 acceptance_status="FAILED", recovery_due_at=now, recovery_failure_at=now)
            for k in ids
        ])
        conn.execute(execution.insert(), [
            dict(id=k, crawl_run_id=k, control_run_id=k, role="worker", slot=0, attempt=1,
                 namespace="test", control_ref="test", control_status="failed", owner_epoch=1,
                 exit_status="VERIFIED", evidence_status="CONFIRMED", exit_code=1 if i < prefix else 137)
            for i, k in enumerate(ids, start=1)
        ])
    return now


@pytest.mark.parametrize("prefix,arrivals,counts", [
    (511, False, [1]), (512, False, [0, 1]), (512, True, [0, 2]), (1025, True, [0, 0, 3]),
])
def test_persistent_progress_and_new_arrivals(engine, prefix, arrivals, counts):
    _bulk(engine, prefix)
    expected = [f"z{prefix:05d}"]
    for tick, count in enumerate(counts):
        engine.dispose()
        # NullPool 每笔事务用独立连接。仅在本轮保持 WAL 打开，避免每条候选都触发末连接检查点。
        # 不开外层事务，轮末关闭全部连接，再重新打开文件核对已提交的进度。
        with engine.connect():
            assert ar.schedule_auto_recoveries(engine) == count
        with engine.connect() as conn:
            assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run).where(
                crawl_run.c.recovery_evaluation == "policy_mismatch"
            )) == min((tick + 1) * 512, prefix)
        if arrivals and not count:
            _, eid = _seed(engine, f"later{tick}")
            expected.append(eid)
    with engine.connect() as conn:
        ids = conn.scalars(sa.select(attempts.c.source_execution_id)).all()
        assert sorted(ids) == sorted(expected)


def test_mid_page_stop_and_transaction_failure_leave_tail_due(engine, monkeypatch):
    now = _bulk(engine, 2, count=3)
    original = ar._evaluate_candidate

    def fail_third(conn, run, *args):
        if run.id == "z00002":
            raise RuntimeError("interrupted evaluation")
        return original(conn, run, *args)

    with monkeypatch.context() as m:
        m.setattr(ar, "_evaluate_candidate", fail_third)
        with pytest.raises(RuntimeError, match="interrupted"):
            ar.schedule_auto_recoveries(engine, now=now)
    with engine.connect() as conn:
        assert conn.scalars(sa.select(crawl_run.c.id).where(
            crawl_run.c.recovery_due_at.is_not(None)).order_by(crawl_run.c.id)).all() == [
            "z00002", "z00003", "z00004",
        ]
    assert ar.schedule_auto_recoveries(engine, now=now, limit=1) == 1
    engine.dispose()
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(pool.map(lambda _: ar.schedule_auto_recoveries(engine, now=now), range(2))) == 2
    with engine.connect() as conn:
        assert len(set(conn.scalars(sa.select(attempts.c.source_execution_id)))) == 3


@pytest.mark.parametrize("decision,expected", [("REJECTED", 1), ("ACCEPTED", 0)])
def test_manual_takeover_only_final_when_accepted(tmp_path, monkeypatch, decision, expected):
    from strider_console.models import run_operation

    engine, operator, _, _ = _setup_env(tmp_path, monkeypatch)
    rid, eid = _seed(engine)
    now = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(run_operation.insert().values(
            id="op", crawl_run_id=rid, execution_id=eid, account_id=operator,
            kind="rerun", request_key="m1", state="PENDING",
        ))
    assert ar.schedule_auto_recoveries(engine, now=now) == 0
    with engine.begin() as conn:
        assert conn.scalar(sa.select(crawl_run.c.recovery_due_at)) > now
        conn.execute(run_operation.update().values(state=decision))
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=2)) == expected
    assert ar.schedule_auto_recoveries(engine, now=now + timedelta(seconds=3)) == 0


def test_staggered_group_proof_cannot_expire_the_remaining_consumer(engine):
    rid, eid = _seed(engine, exit_status="UNVERIFIED", control_status="succeeded", exit_code=0)
    start = datetime.now(UTC).replace(tzinfo=None)
    with engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot))
        snap.update(members=[{"execution_id": eid}, {"execution_id": "peer"}])
        conn.execute(crawl_run.update().values(snapshot=snap))
        conn.execute(execution.update().values(role="seeder", unverified_since=start))
        conn.execute(execution.insert().values(
            id="peer", crawl_run_id=rid, control_run_id="peer", role="consumer",
            slot=0, attempt=1, owner_epoch=1, namespace="test", control_ref="test",
            control_status="failed", exit_status="UNVERIFIED", evidence_status="INCOMPLETE",
            unverified_since=start + timedelta(seconds=20),
        ))
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=29)) == 0
    with engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.id == eid).values(
            exit_status="VERIFIED", unverified_since=None,
        ))
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=30)) == 0
    with engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.id == "peer").values(
            exit_status="VERIFIED", unverified_since=None, exit_code=137, evidence_status="CONFIRMED",
        ))
    assert ar.schedule_auto_recoveries(engine, now=start + timedelta(seconds=50)) == 1
    with engine.connect() as conn:
        decision = conn.execute(sa.select(attempts)).one()
        assert (decision.source_execution_id, decision.trigger_reason) == (eid, "oom_killed")


@pytest.mark.parametrize("changed_first", [True, False])
def test_changed_owner_does_not_exhaust_another_runs_window(engine, changed_first):
    from strider_console.models import alert_notification

    def seed():
        return _seed_single_run(engine, job_id="shared", entry_name="air", recovery_mode="none",
                                release_business_claims=True, policy={**POLICY, "window_max_restarts": 1})

    first, eid = seed()
    assert ar.schedule_auto_recoveries(engine) == 1
    second, _ = seed()
    with engine.begin() as conn:
        w = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == first))
        evidence.apply_observation(conn, w, snap, {
            "owner_epoch": 2, "status": "succeeded", "observation": {
                "identity": {"pid": 4321}, "activation_stage": "activated", "exit_code": 0,
                "launch_pending": False, "termination_unverified": False, "finished_at": None,
                "exit_proof": {"source": "local", "exit_code": 0, "observed_at": 1},
            },
        }, None, {"observed_at": sa.func.utc_timestamp(6)})
        changed = conn.scalar(sa.select(crawl_run.c.recovery_due_at).where(crawl_run.c.id == first))
        conn.execute(crawl_run.update().where(crawl_run.c.id == second).values(
            recovery_due_at=changed + timedelta(seconds=1 if changed_first else -1),
        ))
    assert ar.schedule_auto_recoveries(engine, now=changed + timedelta(seconds=2)) == 1
    with engine.connect() as conn:
        assert dict(conn.execute(sa.select(attempts.c.crawl_run_id, attempts.c.state)).all()) == {
            first: "CANCELLED", second: "SCHEDULED",
        }
        assert not conn.scalar(sa.select(alert_notification.c.id).where(
            alert_notification.c.reason == "auto_recovery_exhausted"))
