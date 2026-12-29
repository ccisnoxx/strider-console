"""C11 常规库存与准入隔离，覆盖新归档与不可变历史。"""

import json
import time
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.redis_identity import (
    REDIS_IDENTITY_KEY,
    RedisIdentityInvalid,
    read_redis_identity,
)
from strider_console.dispatcher.manual_review import _evidence_summary
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.models import execution, run_event, run_operation
from strider_console.services import access, alerts, diagnostic_summary
from strider_console.services.evidence import Archive
from strider_console.services.monitoring_rollup import rollup_runs
from tests.test_evidence_incremental_pagination import _seed_run
from tests.test_g0_inventory import _read, _snapshot
from tests.test_p4_auto_recovery import _make_client
from tests.test_redis_identity_restart import _fake_storage_check, _serialized_req


def _legacy():
    ids = ["never-export-request-id"]
    return {
        "queue": {
            "ready": 8, "processing": 0, "delayed": True, "completed": 1,
            "pending_keys": ids, "completed_keys": ids, "other": {"ids": ids},
        },
        "outbox": {"pending": -1, "leased": 0, "dead": ids},
        "task_dispatch": {"active": 2, "unsettled": 0, "pending_nodes": 1, "keys": ids},
        "identity": {
            "dataset_id": "dataset", "generation": 2, "process_run_id": "A",
            "restarted": False, "debug": ids,
        },
        "metadata": {"items": ids},
    }


def test_assessment_and_manual_writes_are_bounded_and_do_not_change_admission(console_engine):
    inv = _legacy()
    facts = {"inventory": inv}
    raw = json.dumps(facts)
    with console_engine.begin() as conn:
        _, eid, _ = _seed_run(conn, run_id="cr_inv", created_at=datetime.now(UTC))
        worker = conn.execute(sa.select(execution)).one()
        log = Archive(conn, worker, 1)
        ids = inv["queue"]["pending_keys"]
        payload = {
            "inventory": inv, "risks": ["queue.ready"], "delivery_revisions": {"sink": 7},
            "task_monitor": {"stock": {"todo": 8, "keys": ids}, "missing": "runner_missing"},
            "batch_monitor": {"batch_id": "b", "batch_epoch": 1, "settlement": {"done": 4, "ids": ids}},
        }
        log.add("assessment", payload)
        log.add("assessment", payload)
        assert "assessment" not in log.events
        summary = _evidence_summary(worker, "UNKNOWN", payload, facts)
        assert "never-export" not in json.dumps(summary)
        log.add("manual_close", {"evidence_summary": summary})
        assert raw == json.dumps(facts)
        rows = dict(conn.execute(sa.select(run_event.c.source, run_event.c.payload)).all())
        assert "never-export" not in json.dumps(rows)
        assessment = rows["assessment"]
        assert assessment["inventory"] == summary["inventory"] == {
            "queue": {"ready": 8, "processing": 0, "completed": 1},
            "outbox": {"leased": 0},
            "task_dispatch": {"active": 2, "unsettled": 0, "pending_nodes": 1},
            "identity": {"dataset_id": "dataset", "generation": 2, "process_run_id": "A", "restarted": False},
        }
        assert assessment["risks"] == ["queue.ready"]
        assert assessment["delivery_revisions"] == {"sink": 7}
        assert assessment["task_monitor"] == {"stock": {"todo": 8}, "missing": "runner_missing"}
        assert assessment["batch_monitor"]["settlement"] == {"done": 4}
        assert list(log.previous_batches()) == [assessment["batch_monitor"]]
        assert not log.saw_other_process("A")
        assert log.saw_other_process("B")
        assert not Archive(conn, worker, 2).saw_other_process("B")
        for proc in ("B", "A"):
            log.add("assessment", {"inventory": {"identity": {"process_run_id": proc}}})
        assert log.saw_other_process("A")
        assert conn.scalar(sa.select(sa.func.count()).where(
            run_event.c.source == "assessment", run_event.c.execution_id == eid,
        )) == 3


def test_legacy_events_ticket_operations_and_monitoring_preserve_counts(console_engine):
    rid = "cr_legacy"
    now = datetime.now(UTC).replace(tzinfo=None)
    inv = _legacy()
    prior = [f"{i:032x}" for i in range(10000)]
    inv["queue"].update(pending_keys=prior[:5000], completed_keys=prior[5000:])
    recovery = {"prior_keys": prior, "repeatable_keys": prior, "resume_from": 87}
    manual = {"evidence_summary": {"inventory": inv, "inventory_state": "UNKNOWN"}}
    with console_engine.begin() as conn:
        _, eid, _ = _seed_run(conn, run_id=rid, created_at=now, control_status="running")
        conn.execute(execution.update().where(execution.c.id == eid).values(recovery=recovery))
        uid = access.create_account(conn, "reader", "ReaderPass_12345678!", [("evp", "prod")])
        token = access.login(conn, "reader", "ReaderPass_12345678!")["access_token"]
        for source, payload in (
            ("assessment", {
                "inventory": inv, "acceptance_status": "PENDING",
                "risks": ["queue.ready"], "delivery_status": "incomplete",
            }),
            ("manual_close", manual),
        ):
            conn.execute(run_event.insert().values(
                id=source, crawl_run_id=rid, execution_id=eid, source=source, owner_epoch=1,
                event_key=source, occurred_at=now, payload=payload,
            ))
        conn.execute(run_operation.insert().values(
            id="op", account_id=uid, execution_id=eid, crawl_run_id=rid, request_key="manual",
            kind="manual_review", state="REJECTED", response=manual,
        ))
        projected = conn.scalars(sa.select(diagnostic_summary.event_payload).select_from(run_event))
        assert "never-export" not in json.dumps(projected.all())
        failed = SimpleNamespace(
            id=eid, desired_state="RUN", control_status="failed", exit_status="VERIFIED", owner_epoch=1,
        )
        verdicts, _ = alerts._verdicts(conn, failed, "UNKNOWN")
        assert verdicts["delivery_abnormal"] is True
    assert rollup_runs(console_engine, log_root="", node_proxies={}) == 1
    client = _make_client(console_engine)

    def get(suffix):
        result = client.get(f"/api/v1/runs/{rid}{suffix}", headers={"Authorization": f"Bearer {token}"})
        assert result.status_code == 200
        assert b"never-export" not in result.data
        assert b"prior_keys" not in result.data and b"repeatable_keys" not in result.data
        assert prior[-1].encode() not in result.data
        return result.get_json()

    detail = get("")
    assert detail["attempts"][0]["prior_key_count"] == len(prior)
    assert detail["attempts"][0]["resume_from"] == 87
    assert detail["risks"] == ["queue.ready"]
    assert detail["business_summary"]["work_todo"] == 8
    assert detail["business_summary"]["work_doing"] == 0
    assert detail["inventory"]["queue"] == {"ready": 8, "processing": 0, "completed": 1}
    ticket = get("/manual-review")
    op = get("/operations/op")
    assert ticket["operations"][0]["result"] == op["result"]
    for rows in (detail["events"], ticket["events"], get("/events")["items"]):
        closed = next(r for r in rows if r["source"] == "manual_close")
        assert closed["evidence_summary"] == op["result"]["evidence_summary"]
        assert closed["evidence_summary"]["inventory"] == detail["inventory"]
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(execution.c.recovery)) == recovery
        assert conn.scalar(sa.select(run_operation.c.response)) == manual
        assert conn.scalar(sa.select(run_event.c.payload).where(run_event.c.source == "manual_close")) == manual

    # 同一详情入口也支持新版紧凑恢复依据。内部 seal 不进入 API。
    with console_engine.begin() as conn:
        conn.execute(execution.update().where(execution.c.id == eid).values(
            recovery={"prior_key_count": 100000, "exact_seal": "a" * 64, "resume_from": 87},
        ))
    compact = get("")
    assert compact["attempts"][0]["prior_key_count"] == 100000
    assert "exact_seal" not in json.dumps(compact)


def test_only_admission_reads_request_ids_and_verifies_payload_identity(console_engine, redis_factory):
    inst = redis_factory()
    with inst.client() as client, console_engine.connect() as conn:
        client.hset(REDIS_IDENTITY_KEY, "unknown", "ignored")
        with pytest.raises(RedisIdentityInvalid):
            read_redis_identity(client)
        client.delete(REDIS_IDENTITY_KEY)
        snap = _snapshot(client)
        snap.update(recovery_mode="consume_only", crawl_run_id="cr", acceptance_rules={})
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        client.zadd(queue.key_ready, {"r": 1})
        client.zadd(queue.key_delayed, {"d": 1})
        client.zadd(queue.key_completed, {"c": time.time()})
        client.mset({queue.key_eviction_baseline: 1, queue.key_tombstone_evictions: 0})
        for key in ("r", "d"):
            client.hset(queue.key_payload, key, _serialized_req("run_id", key))
            client.hset(queue.key_meta, key, json.dumps({"generation": key}))
        before = client.info("commandstats")
        ordinary = _read(inst, snap)
        after = client.info("commandstats")
        changes = {
            k.removeprefix("cmdstat_") for k, v in after.items()
            if v["calls"] > before.get(k, {}).get("calls", 0)
        }
        assert {"zcard", "hlen", "hmget"} <= changes
        # 原生库存前后各读取一次数据集身份，不随请求数量逐项读取。
        assert after["cmdstat_hmget"]["calls"] - before.get("cmdstat_hmget", {}).get("calls", 0) == 2
        assert not changes.intersection({"zrange", "zscan", "hgetall", "hscan", "smembers"})
        assert "pending_keys" not in ordinary["inventory"]["queue"]
        with pytest.raises(Blocked, match="queue_unverified"):
            _validate_business_facts(conn, snap, ordinary, fresh=True)
        exact = _read(inst, snap, admission=True)
        exact["check"] = _fake_storage_check(snap, "main_sink", "items", ["c", "r"])
        assert _validate_business_facts(conn, snap, exact, cursor=3) == {
            "prior_keys": ["c", "r"], "repeatable_keys": ["r"],
        }
        for change in (
            {"completed_keys": []}, {"completed_keys": ["c", "c"]},
            {"completed_keys": ["x"]}, {"pending_keys": ["r", "r"]},
            {"completed": None}, {"tombstone_evictions": 1}, {"tombstone_evictions": None},
        ):
            changed = {**exact["inventory"], "queue": {**exact["inventory"]["queue"], **change}}
            with pytest.raises(Blocked, match="queue_unverified"):
                _validate_business_facts(conn, snap, {**exact, "inventory": changed}, cursor=3)
        client.zadd(queue.key_delayed, {"r": 1})
        duplicate = _read(inst, snap, admission=True)
        assert duplicate["inventory"] is None and duplicate["gaps"] == ["queue_unavailable"]
        duplicate["check"] = exact["check"]
        with pytest.raises(Blocked, match="settlement_unverified"):
            _validate_business_facts(conn, snap, duplicate, cursor=3)
        client.zrem(queue.key_delayed, "r")
        client.hset(queue.key_payload, "d", _serialized_req("wrong_run", "d"))
        assert _read(inst, snap, admission=True)["inventory"] is None
        assert _read(inst, snap) == ordinary
