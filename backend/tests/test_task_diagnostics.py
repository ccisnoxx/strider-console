"""C10 核对任务库存、开批身份、派发及回执，保留未确认的小计。"""

from collections import Counter
from contextlib import nullcontext
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider import commits, tasks
from strider_console.dispatcher.manual_review import _inventory_work_state
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.manifest import MonitoringConfig
from strider_console.models import crawl_run, execution
from strider_console.services import delivery, diagnostic_summary, resources
from strider_console.services.evidence import Archive, _assess_and_release
from strider_console.services.monitoring_rollup import _compute_progress_and_eta
from tests.test_console_g0 import _held, _prepare
from tests.test_core_contracts import _worker
from tests.fixtures_settlement import freeze_transaction


def _snapshot(kind):
    deployment = {"id": "dep", "sink_targets": {"tasks": "items"}}
    if kind == "TaskSpider":
        deployment["task_table"] = "orders"
    if kind == "BatchSpider":
        deployment["batch"] = {"source": "orders", "table": "coordinator", "name": "daily",
                               "runs_table": "openings"}
    return freeze_transaction({
        "runtime_run_id": "run", "trigger_id": "trigger", "crawl_run_id": "cr_1",
        "deployment": deployment, "spider_kind": kind, "acceptance_rules": {},
        "resource_keys": [resources.mysql_key("server", "db", t) for t in ("orders", "items")],
    })


DISPATCH = {"active": 0, "unsettled": 0, "pending_nodes": 0}
STOCK = {"total": 2, "done": 1, "succeeded": 1, "failed": 0, "doing": 1, "todo": 0}
OUTCOME = {"done": 1, "succeeded": 1, "failed": 0}


@pytest.mark.parametrize("kind", ["TaskSpider", "BatchSpider"])
@pytest.mark.parametrize("case", ["exact", "paged", "more", "minimum", "no_ledger", "executed", "changed", "stable", "expired"])
def test_empty_run_through_archived_summaries(console_engine, kind, case):
    with console_engine.begin() as conn:
        snap = _prepare(conn)
        snap["spider_kind"] = kind
        identity = dict(dataset_id="dataset", generation=1, process_run_id="proc")
        snap["deployment"]["redis_identity"] = identity
        snap["deployment"].update(_snapshot(kind)["deployment"], sink_targets={"main_sink": "items"})
        snap["acceptance_rules"] = {"min_inserted": {"main_sink": 1}} if case == "minimum" else {}
        freeze_transaction(snap)
        conn.execute(execution.update().values(
            owner_epoch=1, exit_status="VERIFIED", evidence_status="CONFIRMED",
            control_status="succeeded", exit_code=0,
        ))
        worker = conn.execute(sa.select(execution)).one()
        receipt = {
            "run_id": worker.control_run_id, "owner_epoch": 1, "status": "succeeded", "exit_code": 0,
            "run_result": {
                "execution_status": "succeeded", "delivery_status": "complete", "succeeded": 0,
                "dead": 0, "uncertain": 0, "pending_events": 0, "failed_events": 0,
                "shutdown_incomplete": False,
            },
        }
        zero = dict(done=0, succeeded=0, failed=0)
        facts = {"dispatch": {"counts": DISPATCH}}
        if kind == "TaskSpider":
            facts.update(stock={"counts": dict(zero, total=0, todo=0, doing=0)}, settlement={"counts": zero})
            if case == "no_ledger":
                facts["settlement"] = {"missing": "no_run_receipts"}
        else:
            facts.update(origin="new", batch_id="1", batch_epoch=1, closed_by="local",
                         settlement=dict(zero, total=0))
            if case == "no_ledger":
                facts.update(missing="no_matching_close", settlement=None)
        target = {"receipts": Counter(), "commits": [], "incremental": case != "exact",
                  "seal": {"source_count": 0, "has_more": case == "more"}}
        check = {"tasks": facts, "failures": [], "gaps": [], "inputs": {"main_sink": target}}
        inventory = {"queue": {"completed": int(case == "executed")}, "identity": dict(identity, restarted=False),
                     "outbox": {"succeeded": 0}, "task_dispatch": DISPATCH}
        if case in ("executed", "changed", "expired"):
            inventory["queue"]["tombstone_evictions"] = 0
        else:
            inventory["before_first_claim"] = True
        if case in ("changed", "stable"):
            from strider_console.services.commits import archived_watermarks

            if case == "changed":
                receipt["run_result"].update(source_succeeded=1, source_failed=0, succeeded=1)
                inventory["queue"]["completed"] = 1
            target["seal"]["receipt_count"] = 0
            _assess_and_release(Archive(conn, worker, 1), worker, snap, receipt,
                                {"inventory": inventory, "check": check, "gaps": []}, [], False)
            prior = archived_watermarks(conn, snap["crawl_run_id"]).sink_states["main_sink"]
            assert prior["sealed"] and prior["complete"] and prior["commit_count"] == 0
            target.update(recheck_unchanged=True, stage="sealed_recheck", after_commit_id=None)
            if case == "changed":
                assert _held(conn) == 1
                if kind == "TaskSpider":
                    facts.update(stock={"counts": STOCK}, settlement={"counts": OUTCOME})
                else:
                    facts.update(settlement=dict(OUTCOME, total=1))
        archive = Archive(conn, worker, 1)
        _assess_and_release(archive, worker, snap, receipt,
                            {"inventory": inventory, "check": check, "gaps": []}, [], False)
        event = Archive(conn, worker, 1).events["assessment"][-1]
        passed = case in ("exact", "paged", "stable")
        assert event["settled"] is passed, event["risks"]
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == ("PASSED" if passed else "UNKNOWN")
        assert _held(conn) == (0 if passed else 1)


def _assess(kind, facts):
    receipt = {
        "run_id": "ctrl_1", "owner_epoch": 1, "status": "succeeded", "exit_code": 0,
        "run_result": {
            "execution_status": "succeeded", "delivery_status": "complete", "succeeded": 1,
            "dead": 0, "uncertain": 0, "pending_events": 0, "failed_events": 0,
            "source_succeeded": 1, "source_failed": 0, "shutdown_incomplete": False,
        },
    }
    return delivery.assess_observation(
        _worker(), _snapshot(kind), receipt, {"gaps": [], "failures": [], "tasks": facts}, summaries=[],
        inventory={"queue": {"completed": 1, "tombstone_evictions": 0}},
    )


@pytest.mark.parametrize("dispatch", [
    {"counts": {"active": 0}}, {"counts": {**DISPATCH, "active": False}},
    {"counts": {**DISPATCH, "unsettled": -1}}, {"counts": DISPATCH, "missing": "missing_schema"},
    {"counts": {**DISPATCH, "pending_nodes": 1}}, None,
])
def test_unconfirmed_dispatch_excludes_task_counts(dispatch):
    facts = {"dispatch": dispatch, "stock": {"counts": STOCK}, "settlement": {"counts": OUTCOME}}
    view, gaps = _assess("TaskSpider", facts)
    assert view["acceptance_status"] == "UNKNOWN" and gaps
    task = diagnostic_summary.summarize(view)["task_monitor"]
    assert not task["confirmed"] and task["settlement"] is None and task["retained"] == OUTCOME


@pytest.mark.parametrize("change,reason", [
    ({"batch_epoch": True}, "invalid_opening"), ({"origin": None}, "invalid_opening"),
    ({"closed_by": "unknown"}, "closer_missing"), ({"missing": "no_matching_close"}, "no_matching_close"),
    ({"settlement": {**OUTCOME, "total": 2}}, "invalid_outcome"),
    ({"settlement": {**OUTCOME, "failed": 1, "total": 1}}, "invalid_outcome"),
    ({"settlement": {**OUTCOME, "total": 1, "succeeded": True}}, "invalid_outcome"),
    ({"settlement": {"done": 1}}, "invalid_outcome"),
    ({"settlement": {**OUTCOME, "total": 1, "succeeded": 0, "failed": 1}}, "receipt_mismatch"),
])
def test_unverified_batch_preserves_only_unconfirmed_counts(change, reason):
    facts = {"origin": "takeover", "batch_id": "1", "batch_epoch": 2, "closed_by": "peer",
             "settlement": {**OUTCOME, "total": 1}, "dispatch": {"counts": DISPATCH}}
    view, gaps = _assess("BatchSpider", {**facts, **change})
    assert view["acceptance_status"] == "UNKNOWN" and f"batch.{reason}" in gaps
    batch = diagnostic_summary.summarize(view)["batch_monitor"]
    assert not batch["confirmed"] and batch["settlement"] is None and batch["retained"]
    view, gaps = _assess("BatchSpider", facts)
    assert not gaps and view["batch_monitor"]["confirmed"]


@pytest.mark.parametrize("kind", ["AirSpider", "TaskSpider", "BatchSpider"])
def test_tasks_named_sink_is_separate_from_source_and_dispatch(monkeypatch, console_engine, kind):
    snap = _snapshot(kind)
    connection = SimpleNamespace(
        exec_driver_sql=lambda _: SimpleNamespace(one=lambda: ("db", "server")), connection=object(),
    )
    store = SimpleNamespace(connect=lambda: nullcontext(connection))
    monkeypatch.setattr(commits, "read_inputs", lambda *a, **kw: {"tasks": {"receipts": Counter(), "commits": []}})
    source = {"dispatch": {"counts": DISPATCH}}
    if kind == "BatchSpider":
        source["missing"] = "no_opening"
        monkeypatch.setattr("strider_console.adapters.strider.batches.read_batch", lambda *a: source)
    elif kind == "TaskSpider":
        source.update(stock={"counts": STOCK}, settlement={"missing": "no_run_receipts"})
        monkeypatch.setattr(tasks, "read_tasks", lambda *a: source)
    check = delivery.storage_observation(store, snap)
    assert check["inputs"]["tasks"]["commits"] == []
    assert check["tasks"] == (None if kind == "AirSpider" else source)
    inventory = {"queue": {"ready": 0, "delayed": 0, "completed": 0, "tombstone_evictions": 0,
                           "processing": 0, "pending_acks": 0,
                           "pending_keys": [], "completed_keys": []},
                 "outbox": {"succeeded": 0, "leased": 0}, "task_dispatch": DISPATCH}
    facts = {"gaps": [], "check": check, "inventory": inventory}
    with console_engine.connect() as conn:
        _validate_business_facts(conn, snap, facts, fresh=True)
        assert _inventory_work_state(snap, facts) == "IDLE"
        if kind != "AirSpider":
            source["dispatch"] = {"counts": {**DISPATCH, "active": 1}}
            assert _inventory_work_state(snap, facts) == "BUSY"
            with pytest.raises(Blocked, match="settlement_unverified"):
                _validate_business_facts(conn, snap, facts, fresh=True)
            source["dispatch"] = {"missing": "missing_schema"}
            assert _inventory_work_state(snap, facts) == "UNKNOWN"


@pytest.mark.parametrize("kind", ["TaskSpider", "BatchSpider"])
def test_unconfirmed_requests_are_never_task_velocity_samples(kind):
    start = datetime(2026, 12, 25)
    params = dict(
        spider_kind=kind, control_status="running", exit_status="PENDING", started_at=start,
        now_dt=start + timedelta(seconds=900), duration_seconds=900, requests_succeeded=80,
        requests_failed=1, prior_samples=[{"ts": start.timestamp(), "done": 10}],
        prior_last_progress_at=start, mon_cfg=MonitoringConfig(),
    )
    key = "task_monitor" if kind == "TaskSpider" else "batch_monitor"
    metrics = _compute_progress_and_eta(**params, assessment={key: {"confirmed": False, "retained": OUTCOME}})
    assert metrics["work_done"] is None and metrics["progress_samples"] is None
    metrics = _compute_progress_and_eta(**params, assessment={key: {"confirmed": True, "settlement": OUTCOME}})
    assert metrics["work_done"] == 1 and metrics["effective_rate_per_min"] is None
    assert metrics["last_progress_at"] == params["now_dt"] and metrics["eta_status"] != "stalled"
    assert len(metrics["progress_samples"]) == 1


def test_preflight_requires_reproducible_source_and_bound_dispatch():
    db = object()
    source = tasks.MysqlTaskSource("orders", ["id"], mysqldb=db)
    tasks.check_task_source(source, tasks.MysqlTaskDispatchStore(db, task_table="orders"), db)
    for wrong in (
        tasks.MysqlTaskDispatchStore(db), tasks.MysqlTaskDispatchStore(object(), task_table="orders"),
        tasks.MysqlTaskDispatchStore(db, task_table="other"),
        tasks.MysqlTaskDispatchStore(db, task_table="orders", dispatch_table="custom"),
    ):
        with pytest.raises(TypeError, match="不匹配"):
            tasks.check_task_source(source, wrong, db)


@pytest.mark.parametrize("stock", [
    dict(total=1, **OUTCOME), {**STOCK, "todo": True}, {**STOCK, "doing": 0},
])
def test_v2_incomplete_stock_cannot_confirm_a_sealed_run(stock):
    facts = {"dispatch": {"counts": DISPATCH}, "stock": {"counts": stock}, "settlement": {"counts": OUTCOME}}
    view, gaps = _assess("TaskSpider", facts)
    assert "task.stock_missing" in gaps and view["acceptance_status"] == "UNKNOWN"
    assert view["task_monitor"]["retained"] == OUTCOME


def test_missing_native_diagnostics_are_not_zero(monkeypatch):
    conn = SimpleNamespace(connection=object())
    snap = _snapshot("TaskSpider")
    monkeypatch.setattr(tasks, "diagnostics", None)
    for name in ("task_inventory", "run_settlement", "dispatch_inventory", "batch_settlement"):
        assert tasks.native_facts(name) == {"counts": None, "missing": "unsupported_upstream_diagnostics"}
    assert tasks.read_tasks(conn, snap, "other", "db") == {"missing": "binding_mismatch"}
