"""仅在本批隔离副本中制造真实命令、请求、事件死信与在途提交。"""

import fcntl
import json
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import sqlalchemy as sa
from candidate import expected, expected_commit
from catalog.workers import database
from fixture import EXPECTED, PREFIX, connect, logs, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, call, rows, wait_for
from sc208 import seed
from sc210 import read, worker
from strider.control import RedisCommandQueue, RunCommand
from strider.core.events import NotificationEvent, RedisEventOutboxStore, TaskStateEvent
from strider.diagnostics import command_inventory, event_inventory, queue_inventory
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore, SinkExecutionContext
from strider.queue import RedisLeaseQueue
from strider.queue.base import UncertaintyRecord
from strider_console.manifest import CATALOG_TARGETS
from strider_console.models import (
    audit_log,
    crawl_run,
    diagnostic_operation,
    resource_claim,
)
from strider_console.services.resources import original_claims


@contextmanager
def handles(rid):
    with (
        Redis(host="control", decode_responses=True) as control,
        Redis(host="queue", decode_responses=True) as client,
    ):
        ns = "catalog_list:" + rid
        yield (
            RedisCommandQueue(control, f"catalog:test:{RELEASE}:isolated:local"),
            RedisLeaseQueue(ns, redis_client=client),
            RedisEventOutboxStore(ns, redis_client=client),
        )


def hold():
    (SIGNALS / "hold-commands").touch()
    (SIGNALS / "hold-parser").touch()


def commands():
    rid = json.load(sys.stdin)["runtime_run_id"]
    with handles(rid) as (commands, _, box):
        cmd = commands.consume(timeout=8)
        assert cmd.run_id == rid and cmd.action == "start"
        assert commands.nack(cmd.command_id, receipt_token=cmd.receipt_token, requeue=False)
        assert commands.publish(RunCommand(rid, "stop", command_id="cmd_stop_" + rid))
        stop = commands.consume()
        assert commands.nack(stop.command_id, receipt_token=stop.receipt_token, requeue=False)
        assert worker(rid).status.value == "queued"
        events = [
            NotificationEvent("catalog", {"key": "P01"}),
            NotificationEvent("catalog", {"key": "P01"}),
            TaskStateEvent("1", batch_epoch=1, max_attempts=1),
        ]
        bound = [
            event.bind_context(
                run_id=rid,
                request_id=key,
                parser_name="catalog_list",
                scope="catalog",
                logical_index=index,
            )
            for index, (event, key) in enumerate(zip(events, ["P01", "P01", "P02"]))
        ]
        assert box.stage_events(bound)[0] == 3
        for item in box.claim_events(worker_id="probe", limit=3):
            box.nack_event(item.event.event_id, item.lease_token, force_dead=True)
        assert event_inventory(box)["dead"] == 3
        assert command_inventory(commands)["dead"] == 2
        save(
            "queued",
            {
                "run": rid,
                "event_ids": [e.event_id for e in bound],
                "commands": command_inventory(commands),
                "events": event_inventory(box),
                "business": rows(rid),
            },
        )


def requests():
    rid = read("queued")["run"]
    with handles(rid) as (commands, q, box):
        assert command_inventory(commands)["pending"] == 1
        assert command_inventory(commands)["dead"] == 1
        assert event_inventory(box)["dead"] == 3 and not rows(rid)["tables"]["products"]
        (SIGNALS / "hold-commands").unlink()
        wait_for(lambda: (SIGNALS / "paused").exists() and (SIGNALS / "paused").read_text() == rid)
        assert worker(rid).status.value == "running"
        leases = {item.request_id: item for item in q.claim("probe", count=10)}
        assert set(leases) == set(EXPECTED) - set(list(EXPECTED)[:5]), list(leases)
        for key in ("P07", "P08"):
            q.nack(key, leases[key].lease_token, error="SC303-private-error", force_dead=True)
        for key in ("P06", "P10"):
            q.nack(key, leases[key].lease_token)
        lease = leases["P09"]
        assert q.record_uncertainty(
            "P09",
            lease.lease_token,
            UncertaintyRecord(
                run_id=rid,
                request_id="P09",
                pipeline_id="default:catalog.mirror",
                progress_key="catalog.mirror:P09",
                table="product_mirror",
                chunk_digest="catalog-P09",
                reason="SC303-private-error",
            ),
        )
        assert queue_inventory(q)["uncertain"] == 1 and queue_inventory(q)["dead"] == 2
        save(
            "held",
            {
                "run": rid,
                "pid": worker(rid).pid,
                "epoch": worker(rid).owner_epoch,
                "fence": lease.fencing_token,
                "requests": queue_inventory(q),
                "business": rows(rid),
                "events": event_inventory(box),
                "commands": command_inventory(commands),
            },
        )


def expire():
    rid = read("held")["run"]
    with handles(rid) as (commands, q, box):
        assert q.get_request_state("P07") == "ready"
        assert q.get_request_state("P08") == "dead"
        assert q.get_request_state("P09") == "uncertain"
        assert command_inventory(commands)["dead"] == 1 and event_inventory(box)["dead"] == 3
        assert q.purge_expired_dead_letters(max_age_seconds=0.1) == 1
        assert not q.get_dead_letters() and q.get_request_state("P08") != "ready"
        assert rows(rid)["tables"]["products"] == list(EXPECTED.items())[:4]
        save("expired", {"requests": queue_inventory(q), "business": rows(rid)})


def deliver():
    held = read("held")
    rid = held["run"]
    with handles(rid) as (commands, q, box):
        notices = read("queued")["event_ids"]
        assert sorted(
            (box.get_event(e).status.value, box.get_event(e).attempts) for e in notices[:2]
        ) == [("dead", 1), ("succeeded", 2)]
        old = box.get_event(notices[-1])
        assert old.status.value == "dead" and old.attempts == old.event.max_attempts == 1
        assert command_inventory(commands)["dead"] == 1
        assert q.get_request_state("P09") == "uncertain" and not q.get_dead_letters()
        assert json.loads(json.dumps(rows(rid))) == held["business"] == read("expired")["business"]
        # 模拟迟到的原写入：走框架真实事务，管理入口没有到业务库的写连接。
        db = database()
        try:
            store = MysqlReceiptStore(db, commit_table="strider_sink_commits")
            for sink, table in CATALOG_TARGETS.items():
                pipeline = MysqlPipeline(
                    db=db, insert_policy="strict" if table == "products" else "upsert"
                )
                result = pipeline.commit_with_receipts(
                    table,
                    [{"runtime_run_id": rid, "product_key": "P09", "price_cents": 900}],
                    operation="save",
                    execution_context=SinkExecutionContext(rid, "P09", held["fence"]),
                    receipt_store=store,
                    pipeline_name=sink,
                    item_keys=["P09"],
                )
                assert result.ok and result.committed_count == 1
        finally:
            db.close()
        save(
            "delivered",
            {
                "business": rows(rid),
                "events": event_inventory(box),
                "attempts": {"notice": 2, "old-task": 1},
                "requests": queue_inventory(q),
            },
        )


def generation(delta):
    rid = read("held")["run"]
    with ENGINE.begin() as conn:
        snapshot = conn.scalar(
            sa.select(crawl_run.c.snapshot).where(crawl_run.c.runtime_run_id == rid)
        )
        claims = original_claims(conn, snapshot["execution_id"])
        key = next(k for k in claims if json.loads(k)[-2] == "queue")
        c = resource_claim.c
        assert (
            conn.execute(
                resource_claim.update()
                .where(
                    c.resource_key == key,
                    c.crawl_run_id == snapshot["crawl_run_id"],
                    c.generation == claims[key] + int(delta < 0),
                )
                .values(generation=c.generation + delta)
            ).rowcount
            == 1
        )


def move_commit(*, restore):
    # 仅在隔离副本移开一张提交凭证，复用已核对票据，必须因现场变化而拒绝。
    rid = read("held")["run"]
    source, dest = (PREFIX, rid) if restore else (rid, PREFIX)
    with connect() as db, db.cursor() as cursor:
        cursor.execute(
            "UPDATE strider_sink_commits SET run_id=%s WHERE run_id=%s "
            "AND sink_id='default:catalog.mirror' AND request_id='P09'",
            (dest, source),
        )
        assert cursor.rowcount == 1


def finish():
    rid = read("held")["run"]
    with handles(rid) as (_, q, box):
        assert not q.get_uncertainties() and q.get_request_state("P09") != "ready"
        assert json.loads(json.dumps(rows(rid))) == read("delivered")["business"]
        save(
            "marked",
            {"business": rows(rid), "requests": queue_inventory(q), "events": event_inventory(box)},
        )
    # 与真正的 Worker 同持排空读锁，让后台完成核对但暂不能取得写锁。
    # 让原进程自然完成、移除门闩后，再允许后台进入写入边界。
    args = json.load(sys.stdin)
    gate = Path("/publications/live/local") / f"{rid}.{worker(rid).pid}.drain"
    with gate.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        oid = call(
            args["path"],
            {"ticket": args["ticket"], "action": "event.replay"},
            token=args["token"],
            status=202,
        )["id"]

        def state():
            with ENGINE.connect() as conn:
                op = diagnostic_operation.c
                return conn.scalar(sa.select(op.state).where(op.id == oid))

        wait_for(lambda: state() == "SENDING", 6)
        time.sleep(0.5)
        assert state() == "SENDING" and worker(rid).status.value == "running"
        (SIGNALS / "hold-parser").unlink()
        wait_for(lambda: worker(rid).exit_proof, 15)
        assert not gate.exists() and state() == "SENDING"
    wait_for(lambda: state() == "REJECTED", 6)
    with handles(rid) as (_, q, box):
        assert box.get_event(args["event_id"]).status.value == "dead"
        assert box.get_event(args["event_id"]).attempts == 1
        assert event_inventory(box) == read("marked")["events"]
        save(
            "race",
            {
                "operation": oid,
                "event_id": args["event_id"],
                "state": state(),
                "execution": worker(rid).status.value,
                "events": event_inventory(box),
            },
        )
    expected = [(k, v) for k, v in EXPECTED.items() if k != "P08"]
    for value in rows(rid)["tables"].values():
        assert value == expected, value
    gets = [key for r, key, _ in logs(SIGNALS / "requests.jsonl") if r == rid]
    assert sorted(gets) == [k for k, _ in expected if k != "P09"], gets
    trace = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
    assert [e["key"] for e in trace if e["event"] == "notification"] == ["P01"]
    save(
        "final",
        {"business": rows(rid), "gets": gets, "exit_code": worker(rid).exit_proof.exit_code},
    )


def report():
    browser = read("browser")
    inputs = read("inputs")
    assert not browser["errors"] and inputs["strider_commit"] == expected_commit("d19bcedad788f30ed55dbf1597ec820925390e16")
    assert inputs["strider"] == expected("1.0.0a2+st301.1")
    with ENGINE.connect() as conn:
        o = diagnostic_operation.c
        ops = conn.execute(
            sa.select(diagnostic_operation)
            .where(o.crawl_run_id == browser["run"])
            .order_by(o.created_at)
        ).all()
        records = conn.execute(sa.select(audit_log).order_by(audit_log.c.id)).all()
        snapshot = conn.scalar(
            sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == browser["run"])
        )
        claims = original_claims(conn, snapshot["execution_id"])
        assert conn.scalar(sa.text("SELECT version_num FROM alembic_version")) == "0010"
    assert all(not op.session_ref and op.state in ("DONE", "REJECTED") for op in ops)
    assert [op.kind for op in ops if op.ticket and op.state == "DONE"] == [
        "command",
        "request",
        "event",
        "uncertain",
    ]
    actions = [
        {
            "id": r.id,
            "actor": r.account_id,
            "project": r.project_id,
            "environment": r.environment,
            "role": r.role,
            "action": r.action,
            "ticket": r.object_id,
            "decision": r.decision,
            "reason": r.reason,
            "result": r.result,
        }
        for r in records
        if r.action in ("command.replay", "request.requeue", "event.replay", "write.mark_completed")
        or r.decision == "DENY"
    ]
    assert {int(x["audit"]) for x in browser["denials"]} <= {x["id"] for x in actions}
    assert {
        "unauthenticated",
        "role_forbidden",
        "outside_object",
        "command_obsolete",
        "event_not_replayable",
        "action_not_allowed",
        "write_unverified",
        "already_submitted",
        "missing_or_changed",
        "ownership_changed",
        "run_inactive",
    } <= {a["reason"] for a in actions}
    assert {"role_forbidden", "unauthenticated", "run_inactive", "write_unverified"} <= {
        o.reason for o in ops if o.state == "REJECTED"
    }
    for op in ops:
        if not op.ticket:
            continue
        assert any(
            a["ticket"] == op.ticket
            and a["actor"] == op.account_id
            and a["result"] == op.state.lower()
            for a in actions
        )
    native = {i["ticket"]: i["native_id"] for op in ops if op.report for i in op.report["items"]}
    distinct = {native[op.ticket] for op in ops if op.kind == "event" and op.ticket}
    assert distinct == set(read("queued")["event_ids"][:2])
    assert all(native[op.ticket] for op in ops if op.ticket)
    assert not any(
        text in json.dumps([op.report for op in ops] + actions + [browser])
        for text in ("SC303-private-error", "http://127.0.0.1:", "lease_token", "payload")
    )
    save(
        "result",
        dict(
            task="SC-303",
            batch=PREFIX,
            inputs=inputs,
            browser=browser,
            claims=claims,
            audits=actions,
            identity={
                k: snapshot[k]
                for k in (
                    "crawl_run_id",
                    "execution_id",
                    "control_run_id",
                    "runtime_run_id",
                    "job_id",
                    "trigger_id",
                )
            },
            operations=[
                {
                    "id": o.id,
                    "kind": o.kind,
                    "ticket": o.ticket,
                    "scan": o.scan_id,
                    "state": o.state,
                    "reason": o.reason,
                    "report": o.report,
                }
                for o in ops
            ],
            **{
                name: read(name)
                for name in ("queued", "held", "expired", "delivered", "marked", "race", "final")
            },
        ),
    )


if __name__ == "__main__":
    assert PREFIX.startswith("sc303-")
    try:
        {
            "seed": lambda: seed("SC-303"),
            "hold": hold,
            "commands": commands,
            "requests": requests,
            "expire": expire,
            "deliver": deliver,
            "advance": lambda: generation(1),
            "restore": lambda: generation(-1),
            "hide_commit": lambda: move_commit(restore=False),
            "restore_commit": lambda: move_commit(restore=True),
            "finish": finish,
            "report": report,
        }[sys.argv[1]]()
    finally:
        ENGINE.dispose()
