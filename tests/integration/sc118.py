"""同一固定候选的五组跨仓验收。每组只在本批次的新平台库上执行。"""

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

import sc113
import sc114
import sc115
import sc117
import sqlalchemy as sa
from candidate import expected, expected_commit
from catalog.site import serve as website
from check_env import worker_env
from control import wait_until
from fixture import EXPECTED, check_result, check_sample, logs, new_id, observe, read_db, save
from redis import Redis
from sc112 import chain, counts, get, http, post, race, serve, state
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, initialize, platform
from sc118_worker import REGISTRY
from strider import RedisEventOutboxStore
from strider.control import RunIdentityConflictError, get_process_birth_time
from strider.queue import RedisLeaseQueue
from strider_console.api import create_app
from strider_console.manifest import OUTPUT_VERSION
from strider_console.models import deployment, job
from strider_console.services.resources import redis_key
from supervise import service


def client_for(row):
    return Redis(host=ROUTES[row["deployment"]]["redis"]["host"])


def detail(port, row):
    reply = http(port, "runs/" + row["crawl_run_id"])
    assert reply["status"] == 200, reply
    data = reply["json"]
    for field in ("execution_id", "runtime_run_id", "control_run_id", "crawl_run_id"):
        assert data[field] == row[field]
    assert data["deployment_id"] == row["deployment"]
    assert data["release"]["image_digest"] == REPORT["image"]
    assert data["release"]["framework_version"] == expected(OUTPUT_VERSION)
    assert data["release"]["id"] == row["release"]
    return data


@contextmanager
def run(work, case, row, *, slow=False):
    folder = work / case
    folder.mkdir()
    rid = row["runtime_run_id"]
    trace = folder / "trace.jsonl"
    route = ROUTES[row["deployment"]]
    database = route["catalog"]["mysql"]["database"]
    with website(slow=slow, wrong_key=case == "wrong_key") as site, client_for(row) as client:
        svc = service(client, row["namespace"])
        env = worker_env(site, trace) | {
            "CATALOG_MYSQL_DATABASE": database,
            "CONSOLE_LOG_ROOT": os.environ["CONSOLE_LOG_ROOT"],
            "CATALOG_OBSERVE": "1",
        }
        if case == "no_result":
            env["C1_EXIT_BEFORE_RECEIPT"] = "1"
        if case in ("mixed", "missing_stats"):
            env["SC118_RISKS"] = case
        with subprocess.Popen(
            [sys.executable, "-m", "sc118_worker", route["redis"]["host"], row["namespace"]],
            env=env,
        ) as supervisor:
            try:
                if slow:
                    wait_until(site.arrived.is_set, supervisor, 15)
                    assert site.waiting_run == rid
                yield
            finally:
                site.release.set()
                supervisor.wait(timeout=50)
            assert supervisor.returncode == 0 and (folder / "reaped").exists()
        rec = svc.get_run(rid)
        assert rec.request_digest == row["digest"] and rec.parameters == row["parameters"]
        proof = rec.exit_proof
        assert (
            proof.run_id == rid
            and proof.pid == rec.pid
            and proof.owner_epoch == rec.owner_epoch == 1
        )
        assert proof.exit_code == (1 if case in ("mixed", "missing_stats") else 0)
        assert not svc.command_queue.stats().pending
        assert svc.command_queue.get_command_status("cmd_start_" + rid).value == "acked"
        receipt = rec.terminal_receipt or {}
        result = receipt.get("run_result")
        os.environ["CATALOG_MYSQL_DATABASE"] = database
        if case == "missing_stats":
            # 已有真实回执，再撤销本轮注入。平台恢复后看到的空库存不能补造 Runtime 最终读数。
            namespace = "catalog_list:" + rid
            with Redis(host="queue", decode_responses=True) as redis:
                queue = RedisLeaseQueue(namespace, redis_client=redis)
                outbox = RedisEventOutboxStore(namespace, redis_client=redis)
                keys = (queue.key_uncertain, outbox.key_leased)
                assert redis.mget(keys) == [rid, rid]
                assert redis.delete(*keys) == 2
        actual = observe(site, trace, rid)
        actual["result"] = result
        if case not in ("mixed", "wrong_key"):
            check_sample(actual, "normal")
        if case == "no_result":
            assert result is None
            assert any(e["event"] == "exit_before_receipt" for e in actual["log"])
        else:
            assert receipt["run_id"] == rid and receipt["owner_epoch"] == 1
            if case not in ("mixed", "missing_stats"):
                check_result(actual, "normal")
        assert {e["pid"] for e in actual["log"]} == {rec.pid}
        (ready,) = [e for e in actual["log"] if e["event"] == "ready"]
        assert ready["queue"] == ready["outbox"] == actual["queue_id"] and ready["strict"]
        assert ready["threads"] == row["parameters"]["threads"]
        assert len(site.requests) == 10 and {r[0] for r in site.requests} == {rid}
        assert len(actual["db"]["rows"]) == 10 and actual["db"]["receipts"] == list(EXPECTED)
        report = {
            "initial": row,
            "supervisor": supervisor.pid,
            "worker": rec.pid,
            "proof": asdict(proof),
            "control": rec.status.value,
            "receipt": {
                k: receipt.get(k)
                for k in ("run_id", "owner_epoch", "exit_code", "status", "run_result")
            },
            "runtime": ready,
            "requests": site.requests,
            "factory": sum(e["event"] == "factory" for e in actual["log"]),
            "seed_batches": sum(e["event"] == "seed_batch" for e in actual["log"]),
            "queue": actual["stats"],
            "outbox": actual["outbox"],
            "db": actual["db"],
        }
        assert report["factory"] == report["seed_batches"] == 1
        REPORT["workers"][case] = report


def settled(port, case):
    worker = REPORT["workers"][case]
    row = worker["initial"]
    data = detail(port, row)
    assert data["exit_status"] == "VERIFIED" and data["exit_code"] == worker["proof"]["exit_code"]
    assert data["owner_epoch"] == 1 and data["control_status"] == worker["control"]
    assert data["business"]["committed_count"] == 10
    if case in ("normal", "independent", "restored"):
        assert data["acceptance_status"] == "PASSED" and data["settled"] and not data["held"], data
        assert data["delivery_status"] == "complete" and not data["risks"]
    else:
        assert not data["settled"] and {h["kind"] for h in data["held"]} == {
            "queue",
            "outbox",
            "sink",
        }
    log = sc117.page(port, row)
    assert log["closed"] and any(e.get("message") == "catalog.started" for e in log["events"])
    assert [
        e["message"] for e in log["events"] if e.get("message", "").startswith("catalog.product")
    ]
    worker.update(detail=data, log_end=log["next_cursor"])
    return data


def concurrent(engine, port):
    ac02 = race(engine, port, ["active", "active"])
    first, second = ac02["responses"]
    assert first == second
    before = state(engine)
    assert [len(rows) for rows in before.values()] == [1, 1, 1, 1, 4, 1]
    frozen = chain(before, first)
    assert frozen["parameters"] == {"threads": 4} and frozen["job_revision"] == 1
    with engine.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "active").values(parameters={"threads": 8}, revision=2)
        )
        current = conn.scalar(sa.select(job.c.parameters).where(job.c.id == "active"))
    replay = post(port, "active")
    assert current == {"threads": 8} and replay == first
    assert get(port, first) == {"status": 200, "json": first["json"]} and state(engine) == before
    REPORT["ac02"] = ac02 | {
        "replay": replay,
        "after": counts(before),
        "frozen": frozen,
        "defaults": current,
    }
    RUNS["active"] = first
    return platform("active")


def shared_probe(namespace):
    with TemporaryDirectory() as tmp, website() as site:
        trace = Path(tmp) / "trace.jsonl"
        env = worker_env(site, trace) | {
            "CATALOG_MYSQL_DATABASE": "catalog_switch",
            "SC118_SHARED_QUEUE": namespace,
        }
        probe_id = new_id()
        subprocess.run(
            [
                sys.executable,
                "-m",
                "strider.control.worker_entry",
                "--target",
                "sc118_worker:inspect_shared",
                "--run-id",
                probe_id,
                "--params-stdin",
            ],
            env=env,
            input=b'{"threads":8}',
            check=True,
            timeout=10,
        )
        actual = json.loads(trace.with_name("binding.json").read_text())
        assert not site.requests and actual["state"] == "created" and actual["seeded"] == 0
        assert actual["strict"] and actual["runtime_run_id"] == probe_id
        assert actual["queue"] == namespace and actual["P05"] == "leased"
        assert actual["outbox"] == "catalog_list:" + probe_id
        assert actual["strider"] == expected(OUTPUT_VERSION) and actual["threads"] == 8
        return actual


def alias_conflict(port, left, namespace):
    # 在部署绑定边界让另一个发布的队列别名指向正在处理 P05 的实际队列。
    # 只新增占用冲突的修订，不改原预检通过的独立部署；冲突修订不得产生任何 START。
    probe = shared_probe(namespace)
    with ENGINE.begin() as conn:
        split = conn.execute(sa.select(deployment).where(deployment.c.id == "switch_43")).one()
        shared = dict(split._mapping)
        shared.update(
            id="shared_43", namespace=split.namespace + ":shared", binding_revision="occupied"
        )
        cache, sink = probe["bindings"]["catalog_redis"], probe["bindings"]["catalog_mysql"]
        assert split.bindings == {"cache43": cache["instance"], "sink43": sink["instance"]}
        assert sink["db"] == "catalog_switch"
        shared["readiness"] = {
            **split.readiness,
            "resources": {
                "cache43": {
                    "kind": "redis",
                    "db": cache["db"],
                    "queue": probe["queue"],
                    "outbox": "catalog_list:{runtime_run_id}",
                },
                "sink43": {"kind": "mysql", "db": sink["db"], "table": "products"},
            },
        }
        assert redis_key(cache["instance"], cache["db"], "queue", probe["queue"]) in left["claims"]
        assert shared["namespace"] != left["namespace"] and split.release_id != left["release"]
        conn.execute(deployment.insert().values(**shared))
        conn.execute(
            job.update().where(job.c.id == "switch").values(deployment_id=shared["id"], revision=2)
        )
    before = state(ENGINE)
    blocked = post(port, "switch", key="occupied")
    assert blocked["status"] == 200 and blocked["json"]["decision"] == "BLOCKED", blocked
    assert blocked["json"]["reason"] == "resource_busy"
    assert (
        blocked["json"]["blocked_by"] == left["crawl_run_id"]
        and not blocked["json"]["crawl_run_id"]
    )
    after = state(ENGINE)
    assert len(after["trigger_record"]) == len(before["trigger_record"]) + 1
    assert all(after[k] == before[k] for k in before if k != "trigger_record")
    with Redis(host="control43") as redis:
        other = service(redis, shared["namespace"])
        assert not other.list_runs() and not other.command_queue.stats().pending
    with ENGINE.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "switch").values(deployment_id="switch_43", revision=3)
        )
    assert post(port, "switch", key="occupied") == blocked
    REPORT["ac13"] = {
        "blocked": blocked,
        "before": counts(before),
        "after": counts(after),
        "shared": {
            k: shared[k]
            for k in ("id", "release_id", "namespace", "binding_revision", "bindings", "readiness")
        },
        "probe": probe,
        "blocked_commands": 0,
    }


def conflict(port):
    first = post(port, "switch", key="split", body='{"parameters":{"threads":4}}')
    assert first["status"] == 202, first
    RUNS["switch"] = first
    before = state(ENGINE)
    frozen = chain(before, first)
    assert frozen["parameters"] == {"threads": 4} and frozen["deployment"] == "switch_43"
    changed = post(port, "switch", key="split", body='{"parameters":{"threads":8}}')
    assert changed["status"] == 409 and state(ENGINE) == before
    cycle("dispatch_second")
    row = platform("switch")
    before = state(ENGINE)
    rid = row["control_run_id"]
    with client_for(row) as client:
        svc = service(client, row["namespace"])
        original = svc.get_run(rid)
        assert original.request_digest == row["digest"] and original.parameters == {"threads": 4}
        stats = svc.command_queue.stats()
        assert stats.pending == 1
        alternate = "0" * 64
        assert alternate != original.request_digest
        try:
            svc.create_run_once(rid, "catalog_list", original.parameters, alternate)
        except RunIdentityConflictError as exc:
            rejected = type(exc).__name__
        else:
            raise AssertionError("框架接受了同 ID 异摘要")
        assert svc.get_run(rid) == original and svc.command_queue.stats() == stats
        assert len(svc.list_runs()) == 1 and state(ENGINE) == before
    REPORT["ac03"] = {
        "accepted": first,
        "changed": changed,
        "frozen": frozen,
        "original_digest": row["digest"],
        "rejected_digest": alternate,
        "rejection": rejected,
        "pending_before_after": [1, 1],
    }
    return row


def overlap(port, work, engine):
    first = concurrent(engine, port)
    cycle("dispatch_first")
    assert platform("active")["phase"] == "CONFIRMED"
    with run(work, "normal", first, slow=True):
        (ready,) = [e for e in logs(work / "normal/trace.jsonl") if e["event"] == "ready"]
        assert ready["queue"] == "catalog_list:" + first["runtime_run_id"]
        alias_conflict(port, first, ready["queue"])
        second = conflict(port)
        assert not first["claims"].keys() & second["claims"].keys()
        with run(work, "independent", second, slow=True):
            live = []
            for row in (first, second):
                with client_for(row) as client:
                    rec = service(client, row["namespace"]).get_run(row["control_run_id"])
                    assert (
                        rec.status.value == "running"
                        and rec.owner_epoch == 1
                        and not rec.exit_proof
                    )
                    assert get_process_birth_time(rec.pid) == rec.process_birth_time
                    live.append(
                        {"pid": rec.pid, "birth": rec.process_birth_time, "run_id": rec.run_id}
                    )
            assert live[0]["pid"] != live[1]["pid"]
            REPORT["ac13"]["both_at_P05"] = live
    cycle("pair_complete")
    for case, other, db in (
        ("normal", second, "catalog"),
        ("independent", first, "catalog_switch"),
    ):
        settled(port, case)
        os.environ["CATALOG_MYSQL_DATABASE"] = db
        foreign = read_db(other["runtime_run_id"])
        assert not foreign["rows"] and not foreign["receipts"]
        REPORT["workers"][case]["foreign_rows_and_receipts"] = [0, 0]
    assert (
        len(
            [
                c
                for step in REPORT["steps"].values()
                for c in step["calls"]
                if c["event"] == "create_run_once"
            ]
        )
        == 2
    )
    print("AC01/02/03/13：并发单链、两层拒绝、真实在用队列互斥及两版并行交付通过", flush=True)


def negatives(port, work):
    names = {
        "wrong_key": "pending",
        "no_result": "unknown",
        "mixed": "conflict",
        "missing_stats": "quota",
        "restored": "claim",
    }
    rows = {}
    for case, name in names.items():
        reply = post(port, name, key=case, body='{"parameters":{"threads":1}}')
        assert reply["status"] == 202, reply
        RUNS[name] = reply
        rows[case] = platform(name)
    cycle("send_negatives")
    for case, row in rows.items():
        with run(work, case, row):
            pass

    # 数据库可达但不是快照中的目标；即使它有同一套表结构也不得据此结算。
    routes = deepcopy(ROUTES)
    routes["claim_42"]["catalog"]["mysql"]["database"] = "catalog"
    cycle("wrong_catalog", routes=routes)
    gap = detail(port, rows["restored"])
    assert gap["business"] is None and "catalog_binding_mismatch" in gap["risks"]
    assert gap["acceptance_status"] == "UNKNOWN" and not gap["settled"] and len(gap["held"]) == 3
    REPORT["wrong_catalog"] = gap
    cycle("restore_catalog")
    settled(port, "restored")
    bad = settled(port, "wrong_key")
    assert bad["acceptance_status"] == "FAILED" and bad["delivery_status"] == "complete"
    assert bad["business"]["diff"] == {
        "missing": ["P10"],
        "extra": ["P11"],
        "mismatch": [],
        "duplicates": [],
    }
    missing = settled(port, "no_result")
    assert missing["exit_code"] == 0 and missing["run_result"] is None
    assert "missing_run_result" in missing["risks"] and missing["delivery_status"] == "unknown"
    assert missing["acceptance_status"] == "UNKNOWN"
    mixed = settled(port, "mixed")
    assert mixed["acceptance_status"] == "FAILED"
    assert mixed["run_result"]["pending_events"] == mixed["run_result"]["uncertain"] == 1
    assert mixed["inventory"]["queue"]["uncertain"] == mixed["inventory"]["outbox"]["pending"] == 1
    assert {
        "nonzero_exit",
        "pending_events",
        "uncertain",
        "queue.uncertain",
        "outbox.pending",
    } <= set(mixed["risks"])
    assert mixed["evidence_status"] == "CONFIRMED" and not mixed["conflicts"], mixed
    assert mixed["run_result"]["execution_status"] == "succeeded"
    assert mixed["control_status"] == "failed" and mixed["delivery_status"] == "uncertain"
    unavailable = settled(port, "missing_stats")
    raw = REPORT["workers"]["missing_stats"]["receipt"]["run_result"]
    assert set(raw["missing_evidence"]) == {"queue_stats", "event_outbox_stats"}
    assert (
        unavailable["acceptance_status"] == "FAILED" and unavailable["delivery_status"] == "unknown"
    )
    assert {"missing.queue_stats", "missing.event_outbox_stats"} <= set(unavailable["risks"])
    for key in ("dead", "uncertain", "pending_events", "failed_events"):
        assert raw[key] == 0 and unavailable["run_result"][key] is None
    assert not unavailable["conflicts"] and unavailable["inventory"]["queue"]["uncertain"] == 0
    assert unavailable["inventory"]["outbox"]["leased"] == 0
    print(
        "AC01/09：等量错键、退出 0 缺结果、待投递与不确定写入并存、错误目标拒绝及恢复通过",
        flush=True,
    )


def contracts():
    initialize(
        "SC-118",
        framework=expected(OUTPUT_VERSION),
        registry=REGISTRY,
        aliases43={"catalog_redis": "cache43", "catalog_mysql": "sink43"},
    )
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        app = create_app()
        with serve(app) as port:
            overlap(port, work, app.extensions["console_engine"])
            negatives(port, work)
    REPORT["status"] = "PASS"
    save("result", REPORT)


if __name__ == "__main__":
    assert (
        __debug__ and os.environ["C1_STRIDER_COMMIT"] == expected_commit("dc4055164aab6f190a328f3141da62f99e497bcf")
    )
    group = sys.argv[1]
    if group == "contracts":
        contracts()
    elif group == "logs":
        sc117.main()
    else:
        {"recovery": sc113, "stops": sc114, "evidence": sc115}[group].main(expected(OUTPUT_VERSION))
