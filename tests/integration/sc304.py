"""SC-304，仅在隔离 Compose 批次中设置中断屏障、读取实物并验证证据链。"""

import itertools
import json
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import sqlalchemy as sa
from candidate import expected, expected_commit
from catalog.recovery import DRILL_TTL_SECONDS
from execution import route_for
from fixture import EXPECTED, HISTORY, PREFIX, compare, connect, logs, read_db, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, rows, wait_for
from sc208 import seed
from sc210 import read, worker
from strider.control import RedisRunStore
from strider.queue import QueueGovernanceConfig, RedisLeaseQueue
from strider_console.adapters.strider.dispatch import Control
from strider_console.dispatcher.recovery import process_pending
from strider_console.models import (
    audit_log,
    crawl_run,
    execution,
    resource_claim,
    run_event,
    run_operation,
)
from strider_console.services import access
from strider_console.services.resources import original_claims

KEYS = list(EXPECTED)


def cut():
    point = json.load(sys.stdin)
    assert point in ("before", "after", "complete")
    (SIGNALS / "cut").write_text(point)


def barrier():
    rid = json.load(sys.stdin)
    wait_for(lambda: (SIGNALS / f"{rid}.waiting").exists())
    rec = worker(rid)
    enqueued = [
        e["key"]
        for e in logs(SIGNALS / "trace.jsonl")
        if e["run_id"] == rid and e["event"] == "enqueue"
    ]
    count = 6 if rec.run_context.plan.mode == "deterministic_reseed" and "P06" in enqueued else 5
    with Redis(host="queue", decode_responses=True) as client:
        reseed = rec.run_context.plan.mode == "deterministic_reseed"
        governance = (
            QueueGovernanceConfig(completed_tombstone_ttl_seconds=DRILL_TTL_SECONDS)
            if reseed
            else None
        )
        q = RedisLeaseQueue("catalog_list:" + rid, redis_client=client, governance=governance)
        wait_for(
            lambda: (
                all(len(val) == count for val in rows(rid)["commits"].values())
                and not q.stats().processing
            )
        )
        if rec.run_context.plan.mode == "consume_only" and q.stats().ready == 5:
            wait_for(lambda: worker(rid).seed_complete)
        data = rows(rid)
        assert all(
            dict(vals) == {k: EXPECTED[k] for k in KEYS[:count]} for vals in data["tables"].values()
        )
        data["ready"] = [k for k in KEYS if q.is_active_or_dead(k)]
        data["cursor"] = worker(rid).seed_cursor
        data["complete"] = worker(rid).seed_complete
        if reseed:
            assert all(q.is_completed(k) for k in KEYS[:count])
            data["live_tombstones"] = KEYS[:count]
        (SIGNALS / f"{rid}.go").touch()
        if reseed:
            wait_for(lambda: all(not q.is_completed(k) for k in KEYS[:count]))
            assert all(q.get_request_state(k) is None for k in KEYS[:count])
            data["expired"] = KEYS[:count]
        save("early-" + rid, data)


def generation():
    run_id, delta = json.load(sys.stdin)
    assert delta in (-1, 1)
    with ENGINE.begin() as conn:
        c = resource_claim.c
        row = conn.execute(
            sa.select(resource_claim)
            .where(c.crawl_run_id == run_id)
            .order_by(c.resource_key)
            .limit(1)
            .with_for_update()
        ).one()
        conn.execute(
            resource_claim.update()
            .where(c.resource_key == row.resource_key)
            .values(generation=c.generation + delta)
        )


def occupy():
    rid = json.load(sys.stdin)
    assert not worker(rid) and not any(rows(rid)["tables"].values())
    with connect() as db, db.cursor() as cur:
        cur.execute(
            "INSERT INTO product_mirror (runtime_run_id, product_key, price_cents) "
            "VALUES (%s,'P03',-1)",
            (rid,),
        )


def price():
    rid, value = json.load(sys.stdin)
    with connect() as db, db.cursor() as cur:
        cur.execute(
            "UPDATE product_mirror SET price_cents=%s WHERE runtime_run_id=%s AND product_key='P03'",
            (value, rid),
        )
        assert cur.rowcount == 1


def lose_cursor():
    rid = json.load(sys.stdin)
    assert worker(rid).exit_proof and not worker(rid).successor_run_id
    with Redis(host="control", decode_responses=True) as client:
        store = RedisRunStore(client, f"catalog:test:{RELEASE}:isolated:local")
        key = store._run_key(rid)
        raw = json.loads(client.get(key))
        assert raw.pop("seed_cursor") == 0
        client.set(key, json.dumps(raw), xx=True, keepttl=True)
        assert worker(rid).seed_cursor is None


def interleave():
    order, oid = json.load(sys.stdin)
    real = Control({"local": route_for("local", RELEASE)})
    db = ENGINE.execution_options(isolation_level="READ COMMITTED")
    with db.connect() as conn:
        row = conn.execute(sa.select(run_operation).where(run_operation.c.id == oid)).one()
        assert row.state == "PENDING" and row.session_ref
        session = access.Session(row.account_id, row.session_ref)
    started = Event()
    connections = []

    def logout(conn):
        access.logout(conn, session)

    def dispatch(conn):
        process_pending(conn, real)

    def concurrent(action):
        with db.begin() as conn:
            connections.append(conn.scalar(sa.text("SELECT CONNECTION_ID()")))
            started.set()
            action(conn)

    first, second = (logout, dispatch) if order == "logout" else (dispatch, logout)
    with ThreadPoolExecutor(1) as pool:
        with db.begin() as conn:
            first(conn)
            future = pool.submit(concurrent, second)
            assert started.wait(5)
            # 只核对本验收账户的另一条连接确实停在指定语句；不读取语句内容。
            waiting = sa.text(
                "SELECT ID FROM information_schema.PROCESSLIST WHERE ID=:cid "
                "AND COMMAND='Query' AND INFO LIKE :statement"
            )
            pattern = (
                "SELECT%login_session%FOR SHARE%"
                if order == "logout"
                else "DELETE FROM login_session%"
            )
            wait_for(
                lambda: conn.scalar(waiting, {"cid": connections[0], "statement": pattern}),
                timeout=5,
            )
            assert not future.done()
        future.result(timeout=5)
    with db.connect() as conn:
        reason = conn.scalar(sa.select(run_operation.c.reason).where(run_operation.c.id == oid))
        assert reason == ("unauthenticated" if order == "logout" else "exit_unverified")
    save("order-" + order, {"first": order, "second_waited": True, "reason": reason})


def report():
    browser = read("browser")
    inputs = read("inputs")
    assert inputs["strider_commit"] == expected_commit("0f78dfc184c62180210e60bf8c58f408de2a3c0f")
    assert inputs["strider"] == expected("1.0.0a2+st302.1") and not browser["errors"]
    assert len(browser["cases"]) == 5
    assert set(browser["blocks"]) == {
        "exit_unverified",
        "resource_busy",
        "resource_changed",
        "target_unverified",
        "unsupported_recovery",
        "seed_incomplete",
        "seed_unknown",
    }
    assert json.loads(json.dumps(read_db(HISTORY))) == inputs["history"]
    reports = []
    trace = logs(SIGNALS / "trace.jsonl")
    traffic = logs(SIGNALS / "requests.jsonl")
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.text("SELECT version_num FROM alembic_version")) == "0010"
        for case in browser["cases"]:
            rid = case["runtime"]
            run, attempts = chain(conn, case["id"])
            assert run.runtime_run_id == rid
            cancelled = (case["mode"], case["cut"]) == ("checkpoint", "after")
            assert len(attempts) == (3 if cancelled else 2)
            if cancelled:
                assert attempts[1].exit_status == "NOT_STARTED" and attempts[1].superseded
                assert worker(attempts[1].control_run_id) is None
            assert run.acceptance_status == "PASSED"
            first, second = attempts[0], attempts[-1]
            assert first.superseded and not second.superseded
            assert first.exit_code == 86 and second.exit_code == 0
            assert second.recovery["previous_execution_id"] == first.id
            assert second.recovery["previous_control_run_id"] == first.control_run_id == rid
            assert run.snapshot["execution_id"] == first.id
            assert (first.namespace, first.control_ref) == (second.namespace, second.control_ref)
            generations = [original_claims(conn, e.id) for e in attempts]
            for prior, after in itertools.pairwise(generations):
                assert after == {k: g + 1 for k, g in prior.items()}
            assert not conn.scalar(
                sa.select(resource_claim.c.resource_key).where(
                    resource_claim.c.crawl_run_id == run.id
                )
            )
            for e in (first, second):
                assert e.exit_status == "VERIFIED" and e.owner_epoch == 1
                assert conn.scalar(
                    sa.select(run_event.c.id).where(
                        run_event.c.execution_id == e.id,
                        run_event.c.source == "exit",
                        run_event.c.owner_epoch == e.owner_epoch,
                    )
                )
            successor = worker(second.control_run_id)
            predecessor = worker(rid)
            assert predecessor.successor_run_id == second.control_run_id
            assert successor.run_context.runtime_run_id == rid
            assert successor.run_context.previous_control_run_id == rid
            assert predecessor.run_context.plan == successor.run_context.plan
            assert predecessor.exit_proof and successor.exit_proof
            early = read("early-" + rid)
            mode, cut = case["mode"], case["cut"]
            n = 6 if (mode, cut) == ("deterministic_reseed", "after") else 5
            assert second.recovery["prior_keys"] == KEYS[:n]
            assert case["succeeded"] == (10 if mode == "deterministic_reseed" else 5)
            assert early["ready"] == (
                KEYS[5:] if cut == "complete" else (["P06"] if cut == "after" and n == 5 else [])
            )
            if mode == "deterministic_reseed":
                assert early["expired"] == early["live_tombstones"] == KEYS[:n]
            if mode == "consume_only":
                assert early["complete"] and early["cursor"] == 10
            if mode == "checkpoint":
                assert early["cursor"] == successor.run_context.resume_from == 5
            actual = rows(rid)
            requests = [key for runtime, key, code in traffic if runtime == rid and code == 200]
            assert Counter(requests) == Counter(
                KEYS + (KEYS[:n] if mode == "deterministic_reseed" else [])
            )
            for sink, commits in actual["commits"].items():
                assert len(set(commits)) == len(commits) == 10
                assert set(early["commits"][sink]) <= set(commits)
                assert actual["receipts"][sink] == KEYS
            assert not any(rows(second.control_run_id)["commits"].values())
            ready = [e for e in trace if e["run_id"] == rid and e["event"] == "ready"]
            assert [e["control"] for e in ready] == [rid, second.control_run_id]
            factories = [
                e["control"] for e in trace if e["run_id"] == rid and e["event"] == "factory"
            ]
            assert factories == [rid, second.control_run_id]
            assert sum(e["event"] == "seed_batch" for e in trace if e["run_id"] == rid) == (
                1 if mode == "consume_only" else 2
            )
            assert all(
                e["strict"] and e["queue"] == e["outbox"] == "catalog_list:" + rid for e in ready
            )
            assert ready[1]["seed"] == (mode != "consume_only")
            enqueued = [
                [
                    e["key"]
                    for e in trace
                    if e["event"] == "enqueue" and e["control"] == a.control_run_id
                ]
                for a in (first, second)
            ]
            assert enqueued[0] == KEYS[: {"before": 5, "after": 6, "complete": 10}[cut]]
            assert (
                enqueued[1]
                == {"checkpoint": KEYS[5:], "deterministic_reseed": KEYS, "consume_only": []}[mode]
            )
            diffs = {name: compare(values) for name, values in actual["tables"].items()}
            assert all(
                dict(diff["rows"]) == EXPECTED and not diff["duplicates"] for diff in diffs.values()
            )
            reports.append(
                dict(
                    **case,
                    trigger=run.trigger_id,
                    first_keys=KEYS[:n],
                    early_commits=early["commits"],
                    ready_at_exit=early["ready"],
                    cursor=early["cursor"],
                    expired=early.get("expired", []),
                    live_tombstones=early.get("live_tombstones", []),
                    factories=factories,
                    enqueued=enqueued,
                    worker=ready,
                    requests=requests,
                    generations=[sorted(g.values()) for g in generations],
                    commits=actual["commits"],
                    receipts=actual["receipts"],
                    diffs=diffs,
                    acceptance=run.acceptance_status,
                )
            )
        collision = browser["collision"]
        blocked, (never,) = chain(conn, collision["crawl_run_id"])
        assert never.exit_status == "NOT_STARTED" and not worker(never.control_run_id)
        conflict = rows(blocked.runtime_run_id)
        assert not any(conflict["commits"].values()) and conflict["tables"]["product_mirror"] == [
            ("P03", -1)
        ]
        browser["collision"].update(phase="REJECTED", reason="target_occupied", preserved_price=-1)
        child, (one,) = chain(conn, browser["child"]["id"])
        parent, _old = chain(conn, child.parent_run_id)
        assert child.parent_run_id == browser["child"]["parent"] and one.attempt == 1
        assert child.acceptance_status == "PASSED" and child.trigger_id != parent.trigger_id
        assert child.runtime_run_id == one.control_run_id != parent.runtime_run_id
        assert child.snapshot["deployment"]["id"] == "local"
        for key in (
            "job_id",
            "job_revision",
            "entry",
            "parameters",
            "acceptance_rules",
            "release",
            "deployment",
            "recovery_plan",
        ):
            assert child.snapshot[key] == parent.snapshot[key]
        before = set(parent.snapshot["resource_keys"])
        after = set(child.snapshot["resource_keys"])
        assert len(before - after) == len(after - before) == 2
        assert all(child.runtime_run_id in k for k in after - before)
        assert all(parent.runtime_run_id in k for k in before - after)
        assert all(
            dict(values) == EXPECTED and len(values) == 10
            for values in rows(child.runtime_run_id)["tables"].values()
        )
        (child_ready,) = [
            e for e in trace if e["run_id"] == child.runtime_run_id and e["event"] == "ready"
        ]
        assert (
            child_ready["queue"] == child_ready["outbox"] == "catalog_list:" + child.runtime_run_id
        )
        assert worker(child.runtime_run_id).run_context.previous_control_run_id is None
        browser["child"].update(
            ready=child_ready,
            execution=one.id,
            trigger=child.trigger_id,
            control=one.control_run_id,
            release=child.snapshot["release"]["id"],
            deployment="local",
            acceptance=child.acceptance_status,
            target_diffs={
                name: compare(values)
                for name, values in rows(child.runtime_run_id)["tables"].items()
            },
            owner_epoch=one.owner_epoch,
        )
        broken, (only,) = chain(conn, browser["incomplete"])
        assert not worker(broken.runtime_run_id).successor_run_id and only.exit_code == 86
        assert not worker(broken.runtime_run_id).seed_complete
        ops = conn.execute(sa.select(run_operation).order_by(run_operation.c.created_at)).all()
        assert all(row.state != "PENDING" and not row.session_ref for row in ops)
        records = conn.execute(
            sa.select(audit_log).where(audit_log.c.action.in_(["run.recover", "run.rerun"]))
        ).all()
        audit = Counter((r.action, r.decision, r.reason) for r in records)
        assert all(
            any(r.decision == "DENY" and r.reason == reason for r in records)
            for reason in browser["blocks"]
        )
    save(
        "result",
        {
            "task": "SC-304",
            "batch": PREFIX,
            "inputs": inputs,
            "deployment": {
                "id": parent.snapshot["deployment"]["id"],
                "config_revision": parent.snapshot["deployment"]["config_revision"],
                "binding_revision": parent.snapshot["deployment"]["binding_revision"],
                "release": parent.snapshot["release"],
            },
            "browser": browser,
            "logout_orders": [read("order-logout"), read("order-dispatch")],
            "audit": [[*k, v] for k, v in sorted(audit.items())],
            "recovery": reports,
            "operations": [
                {
                    "id": o.id,
                    "kind": o.kind,
                    "run": o.crawl_run_id,
                    "state": o.state,
                    "reason": o.reason,
                }
                for o in ops
            ],
        },
    )
    print("PASS: SC-304", PREFIX)


def chain(conn, run_id):
    run = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one()
    attempts = conn.execute(
        sa.select(execution).where(execution.c.crawl_run_id == run_id).order_by(execution.c.attempt)
    ).all()
    return run, attempts


if __name__ == "__main__":
    {
        "seed": lambda: seed("SC-304"),
        "cut": cut,
        "barrier": barrier,
        "report": report,
        "price": price,
        "occupy": occupy,
        "generation": generation,
        "lose_cursor": lose_cursor,
        "interleave": interleave,
    }[sys.argv[1]]()
