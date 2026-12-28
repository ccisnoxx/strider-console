"""C09 从实际计划 tick 到等待槽晋升，使用数据库时钟。"""

from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    alert_notification, crawl_run, dispatch_outbox, execution, pending_trigger, schedule, trigger_record,
)
from strider_console.scheduler import tick
from strider_console.scheduler.pending import promote
from tests.test_p2_overlap_policies import (
    _create_job, _hdr, _mark_run_running, _release_run_claims, _setup_env,
)

MOMENT = datetime(2026, 12, 26, 10)


def _queue(tmp_path, mode, *, minutes=1, wait=3600):
    engine, tok, _ = _setup_env(tmp_path)
    clock = [MOMENT + timedelta(seconds=2)]

    @sa.event.listens_for(engine, "connect")
    def set_time(dbapi, record):
        dbapi.create_function("UTC_TIMESTAMP", 1, lambda _: clock[0].isoformat(" ", timespec="microseconds"))

    rules = {"overlap": mode}
    if mode == "COALESCE_ONE":
        rules["wait_timeout_seconds"] = wait
    else:
        rules["replace_timeout_seconds"] = min(600, wait)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        jid = _create_job(client, tok, mutex_rules=rules)
        run = client.post(f"/api/v1/jobs/{jid}/runs", json={"parameters": {"threads": 2}},
                          headers=_hdr(tok, "original")).get_json()["crawl_run_id"]
    _mark_run_running(engine, run)
    with engine.begin() as conn:
        conn.execute(schedule.insert().values(
            id="date1", job_id=jid, revision=3, kind="date", environment="prod",
            run_at=MOMENT, next_at=MOMENT, enabled=True, timezone="Asia/Shanghai",
            catch_up_minutes=minutes,
        ))
    tick(engine)
    with engine.connect() as conn:
        slot = conn.execute(sa.select(pending_trigger)).one()
        assert not conn.scalar(sa.select(schedule.c.enabled))
    return engine, clock, run, slot, tok


@pytest.mark.parametrize("mode", ["COALESCE_ONE", "REPLACE"])
def test_delayed_date_never_starts(tmp_path, mode):
    engine, clock, run, slot, _ = _queue(tmp_path, mode)
    clock[0] = MOMENT + timedelta(minutes=20)
    _finish(engine, run)
    result, = promote(engine)
    assert result["decision"] == "BLOCKED"
    assert result["reason"] == "misfire_expired"
    assert promote(engine) == []
    with engine.connect() as conn:
        assert conn.scalar(sa.select(pending_trigger.c.state)) == "EXPIRED"
        assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == 1
        actions = conn.scalars(sa.select(dispatch_outbox.c.action)).all()
        assert actions.count("START") == 1
        assert actions.count("STOP") == int(mode == "REPLACE")
        alerts = conn.scalars(sa.select(alert_notification.c.payload).where(
            alert_notification.c.reason == "replace_aborted"
        )).all()
        assert len(alerts) == int(mode == "REPLACE")
        if mode == "REPLACE":
            assert alerts[0]["pending_trigger_id"] == slot.id
            assert alerts[0]["replace_abort_reason"] == "misfire_expired"


def test_unknown_replacement_origin_alerts_without_restarting(tmp_path):
    engine, _, run, slot, _ = _queue(tmp_path, "REPLACE")
    with engine.begin() as conn:
        conn.execute(pending_trigger.update().values(selected_trigger_id=None, coalesced_count=2))
    result, = promote(engine)
    assert result["reason"] == "pending_origin_unknown"
    assert promote(engine) == []
    with engine.connect() as conn:
        alert = conn.execute(sa.select(alert_notification.c.payload)).scalar_one()
        assert alert["crawl_run_id"] == run and alert["pending_trigger_id"] == slot.id
        assert alert["replace_abort_reason"] == "pending_origin_unknown"
        assert sorted(conn.scalars(sa.select(dispatch_outbox.c.action))) == ["START", "STOP"]


def _finish(engine, run):
    from strider_console.models import execution
    with engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.crawl_run_id == run).values(
            exit_status="VERIFIED", control_status="stopped",
        ))
    _release_run_claims(engine, run)


@pytest.mark.parametrize("mode", ["COALESCE_ONE", "REPLACE"])
@pytest.mark.parametrize("offset,allowed", [(59, True), (60, True), (60.000001, False)])
def test_date_endpoints_and_frozen_origin(tmp_path, mode, offset, allowed):
    from strider_console.models import job
    engine, clock, run, slot, tok = _queue(tmp_path, mode, minutes=0)
    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        page = client.get("/api/v1/projects/p2_overlap/jobs?environment=prod", headers=_hdr(tok))
        ui = page.get_json()["jobs"][0]["pending_trigger"]
        assert ui["deadline_at"] == "2026-12-26T10:01:00Z"
        assert ui["selected_trigger_id"] == slot.origin_trigger_id

    with engine.begin() as conn:
        original = conn.scalar(sa.select(trigger_record.c.response).where(
            trigger_record.c.id == slot.origin_trigger_id))
        assert original["deadline_at"] == ui["deadline_at"]
        conn.execute(schedule.update().values(revision=4, catch_up_minutes=90, timezone="UTC"))
        conn.execute(job.update().values(parameters={"threads": 8}))
    _finish(engine, run)
    clock[0] = MOMENT + timedelta(seconds=offset)
    res, = promote(engine)
    assert res["selected_trigger_id"] == slot.origin_trigger_id
    assert res["schedule"] == original["schedule"]
    assert res["decision"] == ("ACCEPTED" if allowed else "BLOCKED")
    with engine.connect() as conn:
        record = conn.execute(sa.select(trigger_record).where(
            trigger_record.c.id == res["trigger_id"])).one()
        assert record.source == "schedule" and record.scheduled_at == MOMENT
        assert conn.scalar(sa.select(pending_trigger.c.active_slot)) is None
        if allowed:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(
                crawl_run.c.id == res["crawl_run_id"]))
            assert snap["schedule"] == original["schedule"]
            assert snap["parameters"] == {"threads": 2}
            assert snap["selected_trigger_id"] == original["trigger_id"]
        else:
            assert res["reason"] == "misfire_expired"
            assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == 1
            assert conn.scalar(sa.select(sa.func.count()).select_from(dispatch_outbox).where(
                dispatch_outbox.c.action == "START")) == 1
    assert promote(engine) == []
    tick(engine)
    assert promote(engine) == []


@pytest.mark.parametrize("mode,reason", [("COALESCE_ONE", "wait_timeout"), ("REPLACE", "replace_timeout")])
def test_short_wait_excludes_endpoint(tmp_path, mode, reason):
    engine, clock, run, slot, _ = _queue(tmp_path, mode, wait=60, minutes=5)
    _finish(engine, run)
    clock[0] = slot.deadline_at
    res, = promote(engine)
    assert res["reason"] == reason
    assert res["crawl_run_id"] is None


def test_manual_replaces_schedule_without_extending_slot(tmp_path):
    engine, clock, run, slot, tok = _queue(tmp_path, "COALESCE_ONE")
    clock[0] += timedelta(seconds=25)
    with patch("strider_console.api.platform_engine", return_value=engine):
        res = create_app().test_client().post(
            f"/api/v1/jobs/{slot.job_id}/runs", json={"parameters": {"threads": 7}},
            headers=_hdr(tok, "manual"),
        ).get_json()
    assert res["pending_trigger_id"] == slot.id
    with engine.begin() as conn:
        conn.execute(schedule.update().values(
            revision=4, run_at=clock[0], enabled=True, next_at=clock[0],
        ))
    tick(engine)
    _finish(engine, run)
    clock[0] += timedelta(minutes=5)
    result, = promote(engine)
    with engine.connect() as conn:
        current = conn.execute(sa.select(pending_trigger)).one()
        assert current.deadline_at == slot.deadline_at and current.coalesced_count == 2
        assert current.origin_trigger_id == slot.origin_trigger_id
        assert current.selected_trigger_id == res["trigger_id"]
        accepted = conn.execute(sa.select(trigger_record).where(
            trigger_record.c.id == result["trigger_id"])).one()
        assert accepted.source == "manual" and accepted.scheduled_at is None
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == result["crawl_run_id"]))
        assert "schedule" not in snap and snap["parameters"]["threads"] == 7
        assert snap["selected_trigger_id"] == res["trigger_id"]


@pytest.mark.parametrize("direct", [False, True])
def test_waiting_for_resource_crosses_cutoff(tmp_path, direct):
    from strider_console.services import triggers
    engine, clock, run, slot, _ = _queue(tmp_path, "COALESCE_ONE")
    _finish(engine, run)
    if direct:
        with engine.begin() as conn:
            conn.execute(pending_trigger.update().values(active_slot=None, state="CANCELLED"))
            conn.execute(schedule.update().values(
                id="next_date", revision=4, enabled=True, next_at=MOMENT, run_at=MOMENT,
            ))
    reserve = triggers.reserve

    def advance_after_lock(*args, **kwargs):
        result = reserve(*args, **kwargs)
        clock[0] += timedelta(minutes=5)
        return result

    with patch.object(triggers, "reserve", side_effect=advance_after_lock) as lock:
        tick(engine) if direct else promote(engine)
        lock.assert_called_once()
    with engine.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == 1
        assert conn.scalar(sa.select(sa.func.count()).select_from(dispatch_outbox)) == 1
        assert conn.scalar(sa.select(trigger_record.c.id).where(
            trigger_record.c.reason == "misfire_expired"))
        assert conn.scalar(sa.select(pending_trigger.c.active_slot)) is None


@pytest.mark.parametrize("merged", [False, True])
def test_legacy_slot_never_confuses_supplied_with_frozen_parameters(tmp_path, merged):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.script import ScriptDirectory
    from strider_console.models import job
    migration = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "migrations")).get_revision("0021")
    engine, clock, run, slot, tok = _queue(tmp_path, "COALESCE_ONE")
    with engine.begin() as conn:
        # SQLite 测试建表只克隆列和约束，降版前补上模型声明的普通索引。
        index = next(idx for idx in crawl_run.indexes if idx.name == "ix_run_recovery_due")
        index.create(conn, checkfirst=True)
        with Operations.context(MigrationContext.configure(conn)):
            migration.module.downgrade()
        origin = conn.scalar(sa.select(trigger_record.c.response).where(
            trigger_record.c.id == slot.origin_trigger_id))
        origin.pop("selected_trigger_id")
        conn.execute(trigger_record.update().where(
            trigger_record.c.id == slot.origin_trigger_id).values(response=origin))
        conn.execute(pending_trigger.update().values(
            supplied_parameters={}, coalesced_count=int(merged),
        ))
        conn.execute(job.update().values(parameters={"threads": 5}))
        with Operations.context(MigrationContext.configure(conn)):
            migration.module.upgrade()
        assert conn.execute(sa.select(pending_trigger.c.selected_trigger_id)).scalar_one() is None
        assert conn.execute(sa.select(crawl_run.c.recovery_due_at)).scalar_one() is None
    engine.dispose()
    _finish(engine, run)
    result, = promote(engine)
    if merged:
        assert result["reason"] == "pending_origin_unknown" and not result["crawl_run_id"]
    else:
        with engine.connect() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == result["crawl_run_id"]))
            assert snap["parameters"] == {"threads": 5}


def test_new_schedule_intent_replaces_date_and_keeps_the_wait_budget(tmp_path):
    engine, clock, run, slot, _ = _queue(tmp_path, "COALESCE_ONE")
    clock[0] = MOMENT + timedelta(seconds=40)
    with engine.begin() as conn:
        conn.execute(schedule.update().values(
            next_at=clock[0], run_at=clock[0], enabled=True, revision=4, catch_up_minutes=2,
        ))
    tick(engine)
    _finish(engine, run)
    clock[0] = MOMENT + timedelta(seconds=80)
    res, = promote(engine)
    assert res["decision"] == "ACCEPTED"
    with engine.connect() as conn:
        final = conn.execute(sa.select(pending_trigger)).one()
        assert final.deadline_at == slot.deadline_at
        assert final.selected_trigger_id != slot.origin_trigger_id
        assert res["selected_trigger_id"] == final.selected_trigger_id
        assert res["schedule"]["revision"] == 4
        assert res["schedule"]["scheduled_at"] == "2026-12-26T10:00:40Z"
        assert len(conn.scalars(sa.select(trigger_record.c.id).where(
            trigger_record.c.response["pending_trigger_id"].as_string() == slot.id,
            trigger_record.c.decision == "QUEUED",
        )).all()) == 2


@pytest.mark.parametrize("source", ["manual", "schedule"])
def test_initial_replace_stop_cannot_outlive_its_own_budget(tmp_path, source):
    from strider_console.services import stops
    engine, tok, _ = _setup_env(tmp_path)
    now = [MOMENT]

    @sa.event.listens_for(engine, "connect")
    def set_time(dbapi, record):
        dbapi.create_function("UTC_TIMESTAMP", 1, lambda _: now[0].isoformat(" ", timespec="microseconds"))

    original = stops.request_stop
    def delayed_stop(*args):
        original(*args)
        now[0] += timedelta(seconds=30)

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()
        jid = _create_job(client, tok, mutex_rules={"overlap": "REPLACE", "replace_timeout_seconds": 30})
        path = f"/api/v1/jobs/{jid}/runs"
        rid = client.post(path, json={}, headers=_hdr(tok, "original")).get_json()["crawl_run_id"]
        _mark_run_running(engine, rid)
        with patch.object(stops, "request_stop", side_effect=delayed_stop):
            if source == "manual":
                client.post(path, json={}, headers=_hdr(tok, "replace"))
            else:
                with engine.begin() as conn:
                    conn.execute(schedule.insert().values(
                        id="date1", job_id=jid, revision=1, kind="date", environment="prod",
                        run_at=MOMENT, next_at=MOMENT, enabled=True, timezone="Asia/Shanghai", catch_up_minutes=5,
                    ))
                tick(engine)
    with engine.connect() as conn:
        assert now[0] == MOMENT + timedelta(seconds=30)
        assert conn.scalar(sa.select(execution.c.desired_state)) == "RUN"
        assert not conn.scalar(sa.select(dispatch_outbox.c.id).where(dispatch_outbox.c.action == "STOP"))
        assert not conn.scalar(sa.select(pending_trigger.c.id))
        assert conn.scalar(sa.select(trigger_record.c.reason).where(
            trigger_record.c.decision == "SKIPPED")) == "replace_timeout"


def test_replace_lock_crosses_original_deadline_and_keeps_new_intent(tmp_path):
    from strider_console.services import stops
    engine, clock, run, slot, tok = _queue(tmp_path, "REPLACE", wait=60, minutes=5)
    original = stops.lock_members

    def crossed(*args):
        locked = original(*args)
        clock[0] = slot.deadline_at
        return locked

    with patch.object(stops, "lock_members", side_effect=crossed), patch(
        "strider_console.api.platform_engine", return_value=engine
    ):
        result = create_app().test_client().post(
            f"/api/v1/jobs/{slot.job_id}/runs", json={"parameters": {"threads": 6}},
            headers=_hdr(tok, "new-manual"),
        ).get_json()
    assert result["decision"] == "QUEUED" and result["pending_trigger_id"] != slot.id
    with engine.connect() as conn:
        old = conn.execute(sa.select(pending_trigger).where(pending_trigger.c.id == slot.id)).one()
        assert (old.state, old.abort_reason, old.active_slot) == ("EXPIRED", "replace_timeout", None)
        assert conn.scalar(sa.select(sa.func.count()).select_from(dispatch_outbox).where(
            dispatch_outbox.c.action == "STOP")) == 1
    assert promote(engine) == []
    _finish(engine, run)
    res, = promote(engine)
    assert res["selected_trigger_id"] == result["trigger_id"]
    assert res["decision"] == "ACCEPTED"


def test_original_manual_survives_first_merge_after_upgrade(tmp_path):
    engine, clock, run, slot, tok = _queue(tmp_path, "COALESCE_ONE")
    with engine.begin() as conn:
        tr = trigger_record.c
        original = conn.scalar(sa.select(tr.response).where(tr.id == slot.origin_trigger_id))
        original.pop("selected_trigger_id")
        original.pop("schedule")
        original["source"] = "manual"
        conn.execute(trigger_record.update().where(tr.id == slot.origin_trigger_id).values(
            scheduled_at=None, source="manual", response=original,
        ))
        conn.execute(pending_trigger.update().values(
            selected_trigger_id=None, source="manual", supplied_parameters={"threads": 4},
        ))
        conn.execute(schedule.update().values(
            revision=4, enabled=True, next_at=clock[0], run_at=clock[0],
        ))
    tick(engine)
    _finish(engine, run)
    result, = promote(engine)
    assert result["decision"] == "ACCEPTED"
    assert result["selected_trigger_id"] == slot.origin_trigger_id
    with engine.connect() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == result["crawl_run_id"]))
        assert "schedule" not in snap and snap["parameters"]["threads"] == 4


@pytest.mark.parametrize("closed", [True, False])
def test_replace_promotion_respects_consumer_review_after_group_close(tmp_path, closed):
    from strider_console.models import run_event

    engine, clock, rid, slot, _ = _queue(tmp_path, "REPLACE")
    with engine.begin() as conn:
        leader = conn.execute(sa.select(execution)).one()
        conn.execute(execution.update().values(role="seeder", owner_epoch=1, evidence_status="CONFIRMED"))
        conn.execute(execution.insert().values(
            id="peer", crawl_run_id=rid, control_run_id="peer_control", role="consumer", slot=0,
            namespace=leader.namespace, control_ref=leader.control_ref, attempt=1,
            owner_epoch=2, evidence_status="CONFIRMED",
        ))
        conn.execute(run_event.insert().values(
            id="review", crawl_run_id=rid, execution_id="peer", owner_epoch=2,
            observed_at=clock[0], occurred_at=clock[0], source="manual", event_key="1", payload={},
        ))
        if closed:
            clock[0] += timedelta(seconds=1)
            conn.execute(run_event.insert().values(
                id="closed", crawl_run_id=rid, execution_id=leader.id, owner_epoch=1,
                observed_at=clock[0], occurred_at=clock[0], source="manual_close", event_key="1", payload={},
            ))
    _finish(engine, rid)
    result, = promote(engine)
    if closed:
        assert result["decision"] == "ACCEPTED"
    else:
        assert result["reason"] == "old_run_manual_review"
    assert promote(engine) == []
