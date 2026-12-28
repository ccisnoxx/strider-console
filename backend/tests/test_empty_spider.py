"""普通 Spider 的空执行合同。真实 Redis 和平台事务，MySQL 输入采用已封口的测试快照。"""

from collections import Counter

import pytest
import sqlalchemy as sa
from strider import RedisEventOutboxStore
from strider.core.events import RuntimeEvent
from strider.core.runtime_results import RunResult

from strider_console.adapters.strider.evidence import _inventory
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.models import crawl_run, execution
from strider_console.services.evidence import Archive, _assess_and_release
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import freeze_transaction
from tests.test_console_g0 import _held, _prepare


@pytest.fixture
def empty_run(console_engine, redis_factory):
    inst = redis_factory("empty")
    with inst.client() as client:
        ident = ensure_redis_identity(client, "empty_spider", generation=1)
    with console_engine.begin() as conn:
        snap = _prepare(conn, redis_dataset=ident.dataset_id)
        snap["release"]["framework_version"] = CURRENT_STRIDER_VERSION
        snap["deployment"]["redis_identity"] = {
            "dataset_id": ident.dataset_id, "generation": 1, "process_run_id": ident.process_run_id,
        }
        conn.execute(execution.update().values(
            control_status="succeeded", exit_status="VERIFIED", exit_code=0,
            evidence_status="CONFIRMED", owner_epoch=1,
        ))
        worker = conn.execute(sa.select(execution)).one()

    receipt = {
        "run_id": worker.control_run_id, "owner_epoch": 1, "status": "succeeded", "exit_code": 0,
        "run_result": RunResult("succeeded", "complete").to_dict(),
    }
    source = {
        "receipts": Counter(), "commits": [], "run_fence": False,
        "seal": {"source_count": 0, "has_more": False, "min_commit_id": None, "max_commit_id": None},
    }
    check = {"inputs": {"main_sink": source}, "failures": [], "gaps": []}

    def assess():
        inventory, gaps = _inventory(inst.endpoint, snap)
        facts = {"inventory": inventory, "gaps": gaps, "check": check}
        with console_engine.begin() as conn:
            conn.execute(crawl_run.update().values(snapshot=snap))
            _assess_and_release(Archive(conn, worker, 1), worker, snap, receipt, facts, [], False)
            last = Archive(conn, worker, 1).events["assessment"][-1]
            return last["acceptance_status"], last["settled"], _held(conn)

    return snap, inst, receipt, source, assess


@pytest.mark.parametrize("minimum, expected", [(None, "PASSED"), (0, "PASSED"), (1, "FAILED")])
def test_confirmed_empty_has_no_commits_but_measurable_floor(empty_run, minimum, expected):
    snap, _, _, _, assess = empty_run
    if minimum is not None:
        snap["acceptance_rules"] = {"min_inserted": {"main_sink": minimum}}
        freeze_transaction(snap)
    assert assess() == assess() == (expected, True, 0)


@pytest.mark.parametrize("fault", [
    "restart", "process", "version", "epoch", "result", "queue_stats", "activity", "missing_fence",
    "has_more", "receipts_pending", "missing_count", "missing_receipts", "other_sink", "cursor",
])
def test_unproven_zero_keeps_business_claims(empty_run, fault):
    snap, inst, receipt, source, assess = empty_run
    if fault == "restart":
        inst.restart()
    elif fault == "process":
        snap["deployment"]["redis_identity"].pop("process_run_id")
    elif fault == "version":
        freeze_transaction(snap, version="1")
    elif fault == "epoch":
        receipt["owner_epoch"] = 2
    elif fault == "result":
        receipt["run_result"] = None
    elif fault == "queue_stats":
        receipt["run_result"]["missing_evidence"] = ["queue_stats"]
    elif fault == "activity":
        receipt["run_result"]["succeeded"] = 1
    elif fault == "missing_fence":
        del source["run_fence"]
    elif fault in ("has_more", "receipts_pending"):
        source["seal"][fault] = True
    elif fault == "missing_count":
        del source["seal"]["source_count"]
    elif fault == "missing_receipts":
        source["receipts"] = None
    elif fault == "other_sink":
        snap["deployment"]["sink_targets"]["audit:side"] = "audit_log"
        freeze_transaction(snap)
    elif fault == "cursor":
        source["after_commit_id"] = "old"
    assert assess() == ("UNKNOWN", False, 3)


@pytest.mark.parametrize("trace", ["pending", "leased", "succeeded", "dead", "orphan", "extra", "fence", "unavailable"])
def test_prior_activity_survives_disappearance_and_intermediate_read_gap(empty_run, trace):
    snap, inst, _, source, assess = empty_run
    with inst.client() as client:
        before = set(client.scan_iter())
        if trace in ("pending", "leased", "succeeded", "dead"):
            outbox = RedisEventOutboxStore(f"s:{snap['runtime_run_id']}", redis_client=client)
            outbox.stage_events([RuntimeEvent("notification", "handler", request_id="req")])
            if trace != "pending":
                event, = outbox.claim_events(worker_id="test", limit=1)
                if trace == "succeeded":
                    assert outbox.ack_event(event.event.event_id, event.lease_token)
                elif trace == "dead":
                    outbox.nack_event(event.event.event_id, event.lease_token, force_dead=True)
                    assert outbox.stats()["dead"] == 1
        elif trace == "orphan":
            source["receipts"][("req", 1)] = 1
            source["error"] = "receipt_mismatch"
        elif trace == "extra":
            source["error"] = "unexpected_sink"
        elif trace == "fence":
            source["run_fence"] = True
        else:
            source["error"] = "unavailable"
        assert assess() == ("UNKNOWN", False, 3)
        for key in set(client.scan_iter()) - before:
            client.delete(key)
    source.update(error="unavailable", receipts=Counter(), run_fence=False)
    assert assess() == ("UNKNOWN", False, 3)
    del source["error"]
    assert assess() == (("PASSED", True, 0) if trace == "unavailable" else ("UNKNOWN", False, 3))
