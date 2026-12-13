"""G4 固定候选：同一发布版、同一站点、同一数据源和目标，改变受信部署拓扑。"""

import json
import os
from collections import Counter

import sqlalchemy as sa
from fixture import EXPECTED, PREFIX, connect, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, call, wait_for
from sc401 import CONTROL, barrier, configure, ids, snapshot
from strider.control import CooperationPlan, RedisCooperation, RedisRunStore
from strider.core.events import RedisEventOutboxStore
from strider.diagnostics import event_inventory, queue_inventory
from strider.queue import RedisLeaseQueue
from strider_console.manifest import COOPERATION_VERSION, PRIMARY_SINK
from strider_console.models import (
    alert_notification,
    dispatch_outbox,
    execution,
    resource_claim,
    run_event,
)
from strider_console.services.alerts import scan
from strider_console.services.publications import read_file

BUSINESS = Redis(host="queue", decode_responses=True)
META = read_file("artifacts.json")[RELEASE]
REPORT = {
    "task": "SC-402",
    "batch": PREFIX,
    "release": RELEASE,
    "console_base": os.environ["C1_CONSOLE_BASE"],
    "strider_commit": META["git_sha"],
    "strider_version": META["framework_version"],
    "image": META["image_id"],
    "source_digest": META["source_digest"],
    "redis": BUSINESS.info()["redis_version"],
    "site_delay_ms": 200,
    "start_heartbeats": {},
    "runs": {},
}


def api(path, body=None, **options):
    return call(path, body, token=TOKEN, **options)


def nodes():
    return {n["node_id"]: n for n in api("deployments/next/nodes")["nodes"]}


def action(node, op):
    return api(f"deployments/next/nodes/{node}/{op}", {})


def submit(key):
    return api(f"jobs/{JOB}/runs", {}, key=key, status=(200, 202))


def start(key):
    result = submit(key)
    assert result["decision"] == "ACCEPTED", result
    assert submit(key) == result
    return snapshot(result["crawl_run_id"])


def members(snap):
    return snap.get("members") or [
        {
            "execution_id": snap["execution_id"],
            "control_run_id": snap["control_run_id"],
            "role": "worker",
            "slot": 0,
            "node": snap["deployment"]["node"],
        }
    ]


def records(snap):
    base = snap["deployment"]["base_namespace"]
    return [
        RedisRunStore(CONTROL, base + ":node:" + member["node"]["id"]).get(member["control_run_id"])
        for member in members(snap)
    ]


def start_ready(key):
    # 对照两侧均等待同一条件。先设屏障再受理，避免轮询时短任务已退出。
    gate = SIGNALS / "hold-start"
    gate.touch()
    snap = start(key)

    def ready():
        rows = records(snap)
        if all(
            r and r.worker_activated_at and r.worker_heartbeat_at
            and (SIGNALS / ("joined-" + r.run_id)).exists()
            for r in rows
        ):
            return {r.run_id: r.worker_heartbeat_at for r in rows}

    REPORT["start_heartbeats"][key] = wait_for(ready, timeout=25)
    gate.unlink()
    return snap


def coordinator(snap):
    return RedisCooperation(
        BUSINESS, snap["entry"], CooperationPlan.from_dict(snap["cooperation"]), snap["parameters"]
    )


def sql_evidence(snap, group):
    run = snap["crawl_run_id"]
    with ENGINE.connect() as conn:
        rows = conn.execute(
            sa.select(execution, dispatch_outbox.c.phase, dispatch_outbox.c.claim_epoch)
            .join(dispatch_outbox)
            .where(execution.c.crawl_run_id == run)
        ).all()
        events = conn.execute(
            sa.select(run_event.c.source, run_event.c.execution_id, run_event.c.payload).where(
                run_event.c.crawl_run_id == run
            )
        ).all()
    roster = {m["execution_id"]: m for m in members(snap)}
    assert len(rows) == len(roster)
    for row in rows:
        m = roster[row.id]
        assert (row.role, row.slot, row.control_run_id) == (
            m["role"],
            m["slot"],
            m["control_run_id"],
        )
        assert row.namespace == snap["deployment"]["base_namespace"] + ":node:" + m["node"]["id"]
        assert row.attempt == row.owner_epoch == row.claim_epoch == 1 and row.phase == "CONFIRMED"
        assert row.exit_status == "VERIFIED" and row.evidence_status == "CONFIRMED"
    for source in ("receipt", "exit"):
        assert Counter(e.execution_id for e in events if e.source == source) == Counter(
            roster.keys()
        )
    assert not any(e.source in ("conflict", "manual") for e in events)
    global_results = [e.payload for e in events if e.source == "cooperation"]
    assert global_results == ([{"outcome": "settled", "succeeded": 10}] if group else [])
    releases = [e.payload for e in events if e.source == "release"]
    assert len(releases) == 2
    (claimed,) = [e.payload["claims"] for e in events if e.source == "console"]
    released = {k: g for event in releases for k, g in event["released"].items()}
    assert released == claimed and len(released) == len(roster) + 5
    return {"settlements": global_results, "releases": releases, "starts": len(rows)}


def check_rows(runtime, summaries):
    tables, coverage = {}, {}
    assert len(summaries) == 2
    with connect() as db, db.cursor() as cur:
        for table in ("products", "product_mirror"):
            cur.execute(
                f"SELECT product_key,price_cents FROM {table} WHERE runtime_run_id=%s ORDER BY product_key",
                (runtime,),
            )
            rows = list(cur.fetchall())
            assert rows == list(EXPECTED.items()), rows
            tables[table] = dict(rows)
        for item in summaries:
            sink = item["sink_id"]
            assert item["coverage"]["complete"] and item["coverage"]["covered"] == 10
            assert item["committed_count"] == 10
            assert len(set(item["commit_ids"])) == 10
            if sink == PRIMARY_SINK:
                assert item["min_inserted"]["verdict"] == "PASSED"
            coverage[sink] = {
                key: item[key]
                for key in (
                    "target_table",
                    "coverage",
                    "committed_count",
                    "inserted_count",
                    "breakdown_ambiguous",
                    "min_inserted",
                    "revision",
                )
            }
    return tables, coverage


def trace_rows(name):
    return [json.loads(line) for line in (SIGNALS / name).read_text().splitlines()]


def finish(label, snap):
    run, runtime = snap["crawl_run_id"], snap["runtime_run_id"]
    result = wait_for(lambda: d if (d := api(f"runs/{run}"))["settled"] else None, timeout=65)
    assert result["acceptance_status"] == "PASSED" and not result["held"]
    assert result["local_operations"] == []
    if label == "cluster":
        denied = {}
        for action in ("diagnostics", "recover", "rerun"):
            body = {"kind": "command"} if action == "diagnostics" else {
                "execution_id": snap["execution_id"]
            }
            response = api(f"runs/{run}/{action}", body, key=f"deny-{action}", status=409)
            assert response["error"] == "unsupported_release"
            denied[action] = response["error"]
        REPORT["local_operations_denied"] = denied
    assert result["run_result"]["succeeded"] == 10 and result["delivery_status"] == "complete"
    assert snap == snapshot(run) and snap["parameters"] == {"threads": 1}
    assert snap["release"]["id"] == RELEASE
    roster = members(snap)
    group = "cooperation" in snap
    assert len(roster) == len(result["attempts"]) == (3 if group else 1)
    controls = {m["control_run_id"] for m in roster}
    assert len(controls) == len(roster) and (runtime in controls) != group
    ns = "catalog_list:" + runtime
    q = RedisLeaseQueue(ns, redis_client=BUSINESS)
    inventory = queue_inventory(q)
    outbox = event_inventory(RedisEventOutboxStore(ns, redis_client=BUSINESS))
    assert not any(inventory.values()) and not any(outbox[k] for k in ("pending", "leased", "dead"))
    trace = [r for r in trace_rows("trace.jsonl") if r["run_id"] == runtime]
    ready = [r for r in trace if r["event"] == "ready"]
    assert Counter(r["control"] for r in ready) == Counter(controls)
    assert all(r["queue"] == r["outbox"] == ns and r["strict"] and r["threads"] == 1 for r in ready)
    rounds = [r["control"] for r in trace if r["event"] == "seed_batch"]
    assert rounds == [snap["control_run_id"]]
    assert [(r["control"], r["key"]) for r in trace if r["event"] == "seed"] == [
        (rounds[0], key) for key in EXPECTED
    ]
    requests = sorted(
        (k, status) for rid, k, status in trace_rows("requests.jsonl") if rid == runtime
    )
    assert requests == [(key, 200) for key in EXPECTED]
    parsed = [r for r in trace if r["event"] == "parsed"]
    assert sorted(r["key"] for r in parsed) == list(EXPECTED)
    tables, coverage = check_rows(runtime, result["delivery_summaries"])
    proof_rows = []
    for m, rec in zip(roster, records(snap), strict=True):
        ctrl = rec.run_id
        proof = rec.exit_proof
        assert rec.host_id == m["node"]["id"] and rec.owner_epoch == 1
        assert proof.matches(rec) and proof.source == "docker.inspect" and proof.exit_code == 0
        assert rec.worker_activated_at and rec.worker_heartbeat_at
        assert rec.terminal_receipt["owner_epoch"] == 1
        keys = sorted(r["key"] for r in parsed if r["control"] == ctrl)
        assert (len(keys) == 0) == (m["role"] == "seeder")
        assert rec.terminal_receipt["run_result"]["succeeded"] == len(keys)
        other = "nodeb" if rec.host_id == "nodea" else "nodea"
        assert not RedisRunStore(
            CONTROL, snap["deployment"]["base_namespace"] + ":node:" + other
        ).get(ctrl)
        if group:
            assert not list(BUSINESS.scan_iter(match="*catalog_list:" + ctrl + "*"))
        samples = trace_rows(ctrl + ".jsonl")
        assert len(samples) >= 2 and samples[-1][1] > samples[0][1]
        proof_rows.append(
            dict(
                **m,
                keys=keys,
                epoch=rec.owner_epoch,
                activated=rec.worker_activated_at,
                heartbeat=rec.worker_heartbeat_at,
                ref=rec.execution_ref,
                supervisor=proof.supervisor_id,
                finished_at=proof.finished_at,
                source=proof.source,
                exit_code=0,
                receipt=rec.terminal_receipt["status"],
                samples=samples,
            )
        )
    case = dict(
        **ids(snap),
        deployment=snap["deployment"]["id"],
        inputs=snap["parameters"],
        seed_rounds=rounds,
        members=proof_rows,
        tables=tables,
        coverage=coverage,
        queue=inventory,
        outbox=outbox,
        requests=requests,
        acceptance=result["acceptance_status"],
        **sql_evidence(snap, group),
    )
    if group:
        p = coordinator(snap).progress()
        assert p["joined"] == 3 and p["seed_count"] == 10 and not p["aborted"]
        assert p["settlement"]["succeeded"] == 10 and set(p["settlement"]["members"]) == controls
        assert sorted(BUSINESS.smembers(q.key_cooperative_acks)) == list(EXPECTED)
        replay = coordinator(snap).settle(reversed(records(snap)))
        assert replay and replay.succeeded == 10 and not replay.created
        case["group"] = p
        case["replay_created"] = replay.created
    REPORT["runs"][label] = case
    print(label, runtime, [len(m["keys"]) for m in proof_rows], flush=True)


def alerts(run):
    with ENGINE.connect() as conn:
        events = conn.scalars(
            sa.select(alert_notification.c.payload)
            .where(alert_notification.c.reason == "exit_unverified")
            .order_by(alert_notification.c.id)
        )
        return [event["transition"] for event in events if event["crawl_run_id"] == run]


def lost():
    (SIGNALS / "hold-parser").touch()
    snap = start_ready("lost")
    run = snap["crawl_run_id"]
    wait_for(
        lambda: (
            (SIGNALS / "paused").exists()
            and (SIGNALS / "paused").read_text() == snap["runtime_run_id"]
        )
    )
    barrier("suspend-b", "suspended")
    wait_for(lambda: nodes()["nodeb"]["state"] == "STALE")
    assert action("nodeb", "drain")["state"] == "DRAINING"
    assert submit("lost")["crawl_run_id"] == run
    assert submit("replacement")["reason"] == "job_overlap"
    (SIGNALS / "hold-parser").unlink()
    wait_for(lambda: all(r.terminal_receipt for r in records(snap)))
    barrier("reconcile", "restarted")
    wait_for(lambda: any(m["exit_status"] == "UNVERIFIED" for m in api(f"runs/{run}")["attempts"]))
    pending = api(f"runs/{run}")
    assert len(pending["held"]) == 8 and not pending["settled"]
    assert (
        pending["instance"]["role"] == "consumer" and pending["instance"]["node"]["id"] == "nodeb"
    )
    assert pending["actions"]["stop"]["enabled"]
    assert all(
        m["exit_status"] == "VERIFIED" for m in pending["attempts"] if m["node"]["id"] == "nodea"
    )
    running = api("runs?project_id=catalog&environment=test&status=running")["items"]
    assert [item["crawl_run_id"] for item in running] == [run] and running[0]["actions"]["stop"][
        "enabled"
    ]
    assert (
        pending["acceptance_status"] != "PASSED"
        and coordinator(snap).progress()["settlement"] is None
    )
    assert nodes()["nodeb"]["state"] == "DRAINING"
    assert submit("lost")["crawl_run_id"] == run
    assert submit("replacement2")["reason"] == "job_overlap"
    assert all(not r.exit_proof for r in records(snap) if r.host_id == "nodeb")
    REPORT["lost"] = {
        "run": run,
        "node": "nodeb",
        "heartbeat": "STALE",
        "held": pending["held"],
        "attempts": pending["attempts"],
        "pool": nodes(),
        "settlement": None,
        "blocked": ["job_overlap", "job_overlap"],
        "replayed_run": run,
        "representative": pending["instance"],
        "can_stop": pending["actions"]["stop"]["enabled"],
    }
    scan(ENGINE)
    assert alerts(run) == ["firing"]
    barrier("probe-b")
    finish("lost", snap)
    scan(ENGINE)
    REPORT["lost"]["exit_unverified"] = alerts(run)
    assert REPORT["lost"]["exit_unverified"] == ["firing", "resolved"]
    assert nodes()["nodeb"]["state"] == "OFFLINE"
    assert action("nodea", "drain")["state"] == "OFFLINE"


def failed_group():
    # 成功组全部排空后再注入失败：不把负对照的故意保留混入性能读数。
    for node in ("nodea", "nodeb"):
        action(node, "resume")
    gate = SIGNALS / "fail-seeder"
    gate.touch()
    snap = start("failed")
    rid = snap["crawl_run_id"]
    wait_for(
        lambda: all((SIGNALS / ("joined-" + m["control_run_id"])).exists() for m in members(snap))
    )
    gate.unlink()
    result = wait_for(
        lambda: d if (d := api(f"runs/{rid}"))["acceptance_status"] == "FAILED" else None
    )
    state = coordinator(snap).progress()
    assert state["aborted"] and state["settlement"] is None
    assert not result["settled"] and "control.failed" in result["risks"]
    assert "cooperation_aborted" in result["risks"]
    assert sorted(h["kind"] for h in result["held"]) == ["outbox", "queue", "sink", "sink"]
    exits = []
    for m, rec in zip(members(snap), records(snap), strict=True):
        proof = rec.exit_proof
        assert proof.matches(rec) and rec.owner_epoch == 1 and rec.host_id == m["node"]["id"]
        assert rec.status.value in ("failed", "stopped")
        exits.append(
            dict(
                **m,
                ref=rec.execution_ref,
                finished_at=proof.finished_at,
                status=rec.status.value,
                epoch=rec.owner_epoch,
                exit_code=proof.exit_code,
            )
        )
    for node in ("nodea", "nodeb"):
        assert action(node, "drain")["state"] == "OFFLINE"
    REPORT["failed"] = dict(
        **ids(snap),
        members=exits,
        group=state,
        held=result["held"],
        risks=result["risks"],
        acceptance=result["acceptance_status"],
    )


def verify():
    assert REPORT["strider_version"] == COOPERATION_VERSION
    assert META["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT VERSION()")
        REPORT["mysql"] = cur.fetchone()[0]
    assert action("nodea", "register")["capacity"] == 2
    barrier("start-dispatch")
    finish("single", start_ready("single"))
    api("deployments/next/activate", {"expected_revision": 1})
    assert submit("partial-capacity")["reason"] == "node_quota"
    assert nodes()["nodea"]["used"] == 0
    assert action("nodeb", "register")["capacity"] == 1
    barrier("stop-dispatch", "stopped")
    cancelled = start("cancel")
    rid = cancelled["crawl_run_id"]
    api(f"runs/{rid}/stop", {}, status=202)
    assert not any(records(cancelled))
    barrier("resume-dispatch", "resumed")
    wait_for(lambda: not api(f"runs/{rid}")["held"])
    assert all(m["exit_status"] == "NOT_STARTED" for m in api(f"runs/{rid}")["attempts"])
    REPORT["cancelled"] = dict(
        **ids(cancelled), controls=[m["control_run_id"] for m in members(cancelled)]
    )
    finish("cluster", start_ready("cluster"))
    for revision, label in enumerate(("single2", "cluster2", "single3", "cluster3"), start=2):
        target = "local" if label.startswith("single") else "next"
        api(f"deployments/{target}/activate", {"expected_revision": revision})
        finish(label, start_ready(label))
    REPORT["diff"] = {}
    for suffix in ("", "2", "3"):
        left, right = (REPORT["runs"][label + suffix]["tables"] for label in ("single", "cluster"))
        diff = {
            table: sorted(k for k in set(a) | set(right[table]) if a.get(k) != right[table].get(k))
            for table, a in left.items()
        }
        assert not any(diff.values())
        REPORT["diff"]["pair" + (suffix or "1")] = diff
    lost()
    rows = list(REPORT["runs"].values())
    assert len({r["runtime_run_id"] for r in rows}) == 7
    expected = [m["control_run_id"] for r in rows for m in r["members"]]
    assert len(set(expected)) == 15
    assert sorted((SIGNALS / "spawns").read_text().splitlines()) == sorted(expected)
    assert len(trace_rows("requests.jsonl")) == 70
    with connect() as db, db.cursor() as cur:
        for table in ("products", "product_mirror"):
            cur.execute(f"SELECT DISTINCT runtime_run_id FROM {table}")
            assert {r[0] for r in cur} == {r["runtime_run_id"] for r in rows}
    with ENGINE.connect() as conn:
        assert not conn.scalar(
            sa.select(sa.func.count())
            .select_from(resource_claim)
            .where(resource_claim.c.crawl_run_id.is_not(None))
        )
    history = api("runs?project_id=catalog&environment=test")["items"]
    assert len(history) == len({r["crawl_run_id"] for r in history}) == 8
    REPORT["empty"] = nodes()
    assert all(n["state"] == "OFFLINE" and not n["used"] for n in REPORT["empty"].values())
    failed_group()
    assert len(trace_rows("requests.jsonl")) == 70
    save("observations", REPORT)


TOKEN, (JOB, _) = configure()
verify()
