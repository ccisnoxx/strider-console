"""C06 全量准入与结算读取相同证据，单张异常工单不阻塞其他请求。"""

from collections import Counter
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.commits import read_inputs
from strider_console.dispatcher import auto_recovery, recovery
from strider_console.models import auto_recovery_attempt, crawl_run, execution, run_operation
from tests.test_batch3_architecture import (
    _insert_biz_commits, _make_fake_biz_mysql_engine, _seed_console_run_for_sinks,
)
from tests.test_p4_auto_recovery import _make_client, _seed_single_run, _setup_env
from tests.test_recovery_timing import POLICY
from tests.fixtures_settlement import freeze_transaction


@pytest.fixture
def pending_pair(tmp_path, monkeypatch):
    engine, op_id, token, _ = _setup_env(tmp_path, monkeypatch)
    client = _make_client(engine)
    for name in ("a", "b"):
        rid, eid = _seed_single_run(
            engine, job_id=name, entry_name="air", recovery_mode="none",
            owner_id=op_id, policy={}, release_business_claims=True,
        )
        response = client.post(
            f"/api/v1/runs/{rid}/rerun", json={"execution_id": eid},
            headers={"Authorization": f"Bearer {token}", "Idempotency-Key": "rerun-" + name},
        )
        assert response.status_code == 202, response.get_json()
    control = MagicMock()
    control.routes = {"dep_ar1": {}}
    return engine, control


def _states(engine):
    with engine.connect() as conn:
        op = run_operation.c
        return conn.execute(sa.select(op.state, op.reason).order_by(op.created_at, op.id)).all()


def _empty():
    return {"check": {"gaps": [], "inputs": {"sink_air": {"receipts": Counter(), "commits": []}}},
            "gaps": [], "inventory": None}


def test_rerun_rejects_owner_change_during_external_read(pending_pair, monkeypatch):
    engine, control = pending_pair

    def read(route, snapshot):
        with engine.begin() as conn:
            conn.execute(execution.update().where(
                execution.c.crawl_run_id == snapshot["parent_run_id"]
            ).values(owner_epoch=execution.c.owner_epoch + 1))
        return _empty()

    monkeypatch.setattr(recovery, "_fetch_business_facts", read)
    recovery.process_recovery(engine, control)
    assert _states(engine) == [("REJECTED", "stale_execution"), ("PENDING", None)]
    with engine.connect() as conn:
        assert not conn.scalar(sa.select(crawl_run.c.id).where(crawl_run.c.parent_run_id.is_not(None)))


def test_unreadable_target_does_not_block_next_operation(pending_pair, monkeypatch):
    engine, control = pending_pair
    seen = []
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE strider_sink_receipts(run_id, pipeline_name, request_id, fencing_token)")

    def read(route, snapshot):
        seen.append(snapshot["job_id"])
        if snapshot["job_id"] == "b":
            return _empty()
        with engine.connect() as conn:
            inputs = read_inputs(conn, snapshot, "mysql_a", "db_ar")
        return {"check": {"inputs": inputs, "gaps": []}, "gaps": []}

    monkeypatch.setattr(recovery, "_fetch_business_facts", read)
    for _ in range(2):
        recovery.process_recovery(engine, control)
    assert seen == ["a", "b"]
    assert _states(engine) == [("REJECTED", "target_unverified"), ("ACCEPTED", None)]


def test_read_fault_is_reported_and_does_not_retry_forever(pending_pair, monkeypatch):
    engine, control = pending_pair

    def read(route, snapshot):
        if snapshot["job_id"] == "a":
            raise AttributeError("unexpected reader failure")
        return _empty()

    monkeypatch.setattr(recovery, "_fetch_business_facts", read)
    with pytest.raises(AttributeError, match="unexpected reader failure"):
        recovery.process_recovery(engine, control)
    recovery.process_recovery(engine, control)
    assert _states(engine) == [("REJECTED", "recovery_read_failed"), ("ACCEPTED", None)]


@pytest.mark.parametrize("failure", [
    {"inputs": {"sink_air": {"error": "unavailable"}}},
    {"tasks": {"dispatch": {"counts": None, "missing": "unavailable"}}},
])
def test_temporary_storage_failure_rechecks_once(pending_pair, monkeypatch, failure):
    engine, control = pending_pair
    calls, delays = [], []

    def read(route, snapshot, *, admission):
        calls.append(snapshot["job_id"])
        if snapshot["job_id"] == "a":
            return {"check": failure, "gaps": []}
        return _empty()

    monkeypatch.setattr(recovery, "settlement", read)
    monkeypatch.setattr(recovery.time, "sleep", delays.append)
    for _ in range(2):
        recovery.process_recovery(engine, control)
    assert calls == ["a", "a", "b"] and len(delays) == 1
    assert _states(engine) == [("REJECTED", "deployment_not_ready"), ("ACCEPTED", None)]


@pytest.mark.parametrize("takeover", [False, True])
def test_auto_read_fault_ends_only_its_claim(tmp_path, monkeypatch, takeover):
    engine, operator, *_ = _setup_env(tmp_path, monkeypatch)
    for name in ("a", "b"):
        _seed_single_run(
            engine, job_id=name, entry_name="air", recovery_mode="none",
            owner_id=operator, policy=POLICY, release_business_claims=True,
        )
    now = datetime.now(UTC).replace(tzinfo=None)
    assert auto_recovery.schedule_auto_recoveries(engine, now=now) == 2
    ctrl = MagicMock(routes={"dep_ar1": {}})
    due = now + timedelta(seconds=15)
    claimed_by_peer = due + timedelta(seconds=1)
    ar = auto_recovery_attempt.c

    def read_fault(route, snapshot):
        if takeover:
            with engine.begin() as conn:
                conn.execute(auto_recovery_attempt.update().where(
                    ar.state == "EXECUTING").values(updated_at=claimed_by_peer))
        raise AttributeError("read fault")

    monkeypatch.setattr(recovery, "_fetch_business_facts", read_fault)
    with pytest.raises(AttributeError, match="read fault"):
        auto_recovery.execute_due_auto_recoveries(engine, ctrl, now=due)
    monkeypatch.setattr(recovery, "_fetch_business_facts", lambda route, snapshot: _empty())
    auto_recovery.execute_due_auto_recoveries(engine, ctrl, now=due)
    with engine.connect() as conn:
        accepted, other = conn.execute(sa.select(ar.state, ar.detail, ar.updated_at).order_by(ar.state)).all()
        assert accepted.state == "ACCEPTED"
        if takeover:
            assert (other.state, other.updated_at) == ("EXECUTING", claimed_by_peer)
        else:
            assert (other.state, other.detail) == ("BLOCKED", "recovery_read_failed")


def test_case_insensitive_store_cannot_mix_run_sink_or_request_identity(console_engine):
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, "cr_case", "run_a", {"Orders": "items"})
    biz = sa.create_engine("sqlite://")
    try:
        with biz.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE strider_sink_receipts (run_id TEXT COLLATE NOCASE, "
                "pipeline_name TEXT COLLATE NOCASE, request_id TEXT COLLATE NOCASE, fencing_token INTEGER)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE strider_sink_commits (commit_id TEXT, run_id TEXT COLLATE NOCASE, "
                "sink_id TEXT COLLATE NOCASE, request_id TEXT COLLATE NOCASE, target_table TEXT, "
                "fencing_token INTEGER, write_policy TEXT, result TEXT)"
            )
        _insert_biz_commits(biz, "run_a", "orders", "items", 1)
        _insert_biz_commits(biz, "RUN_A", "Orders", "items", 1, 1)
        _insert_biz_commits(biz, "run_a", "Orders", "items", 1, 2)
        with biz.connect() as conn:
            for opts in ({}, {"batch_limit": 2}, {"request_ids": {"req_Orders_0003"}}):
                target = read_inputs(conn, snap, "srv_b3", "biz_b3", **opts)["Orders"]
                assert [r["request_id"] for r in target["commits"]] == ["req_Orders_0003"]
                assert target["receipts"] == Counter({("req_Orders_0003", 1): 1})
                if "seal" in target:
                    assert target["seal"]["source_count"] == 1
            wrong = read_inputs(conn, snap, "srv_b3", "biz_b3", request_ids={"req_orders_0003"})["Orders"]
            assert wrong["commits"] == [] and wrong["receipts"] == Counter()
    finally:
        biz.dispose()


def test_exact_admission_and_paged_decoder_match(console_engine, monkeypatch):
    monkeypatch.setenv("CONSOLE_EVIDENCE_BATCH_LIMIT", "2")
    targets = {"main_sink": "items", "second": "extras"}
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, "cr_admission", "run_a", targets)
    biz = _make_fake_biz_mysql_engine()
    try:
        with biz.connect() as conn:
            empty = read_inputs(conn, snap, "srv_b3", "biz_b3")
            assert all(t["commits"] == [] and t["receipts"] == Counter() for t in empty.values())
        for index, (sink, table) in enumerate(targets.items()):
            _insert_biz_commits(biz, "run_a", sink, table, count=5, offset=10 * index)
        with biz.begin() as conn:
            exact = read_inputs(conn, snap, "srv_b3", "biz_b3")
            page = read_inputs(conn, snap, "srv_b3", "biz_b3", batch_limit=4)
            for sink in targets:
                assert exact[sink]["commits"][:2] == page[sink]["commits"]
                assert len(exact[sink]["commits"]) == exact[sink]["seal"]["source_count"] == 5
                assert not exact[sink]["seal"]["has_more"] and page[sink]["seal"]["has_more"]
                assert len(recovery._verified_requests(exact[sink], "run_a", sink, targets[sink], False, version="1")) == 5
                with pytest.raises(recovery.Blocked, match="target_unverified"):
                    recovery._verified_requests(page[sink], "run_a", sink, targets[sink], False, version="1")
            conn.exec_driver_sql("UPDATE strider_sink_commits SET result='[]' WHERE sink_id='second'")
            invalid = read_inputs(conn, snap, "srv_b3", "biz_b3")
            assert invalid["second"]["error"] == "invalid_evidence"
            assert invalid["main_sink"] == exact["main_sink"]
    finally:
        biz.dispose()


@pytest.mark.parametrize("change", [
    {"seal": {"source_count": 0, "has_more": True}},
    {"seal": {"source_count": 1, "has_more": False}},
    {"seal": {"source_count": 0, "has_more": False, "receipts_pending": True}},
    {"incremental": True}, {"commits": None}, {"receipts": None},
])
def test_incomplete_read_never_means_empty(console_engine, change):
    snap = {"spider_kind": "AirSpider", "runtime_run_id": "r",
            "deployment": {"sink_targets": {"sink_air": "t_air"}}}
    freeze_transaction(snap)
    facts = _empty()
    facts["check"]["inputs"]["sink_air"].update(change)
    with console_engine.connect() as conn, pytest.raises(recovery.Blocked, match="target_unverified"):
        recovery._validate_business_facts(conn, snap, facts, fresh=True)


@pytest.mark.parametrize("change", [
    {"evidence_source": None}, {"fencing_token": -1}, {"status": "ignored"},
    {"first_receipt_id": True}, {"first_receipt_id": 0}, {"statement_count": True},
    {"statement_sizes": [True]}, {"statement_sizes": [2]}, {"statement_sizes": [1, 0]},
    {"inserted_count": None}, {"breakdown_ambiguous": True}, {"warning_count": True},
])
def test_v2_rejects_damaged_metrics(change):
    from strider_console.services.commits import valid_commit
    from tests.test_evidence_incremental_pagination import _commit_row

    row = _commit_row("Run", 1)
    assert valid_commit(row, "Run", "main_sink", "items", version="2")
    assert not valid_commit({**row, **change}, "Run", "main_sink", "items", version="2")


@pytest.mark.parametrize("reason", ["different_sink_requests", "completed_without_commit", "missing_receipts",
                                    "unrecognized_detail"])
def test_rejected_operation_retains_only_known_evidence_reasons(pending_pair, monkeypatch, reason):
    engine, control = pending_pair
    monkeypatch.setattr(recovery, "settlement", lambda *a, **kw: {"gaps": ["exact_unavailable"], "reason": reason})
    recovery.process_recovery(engine, control)
    with engine.connect() as conn:
        op = run_operation.c
        row = conn.execute(sa.select(op.reason, op.response).where(op.state == "REJECTED")).one()
        assert row.reason == "target_unverified"
        assert row.response == (None if reason == "unrecognized_detail" else {"evidence_reason": reason})
