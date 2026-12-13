"""每一轮有独立的站点和轨迹；业务期望独立于站点输入。"""

import json
import os
import platform
import time
from collections import Counter
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import pymysql
from redis import Redis
from strider import RedisEventOutboxStore
from strider.queue import RedisLeaseQueue

EXPECTED = {f"P{i:02d}": i * 100 for i in range(1, 11)}
PREFIX = os.environ["C1_PREFIX"]
OUTPUT = Path("/evidence")
HISTORY = f"history_{PREFIX}"


def save(name, data):
    print(f"{name} -> {OUTPUT}/{name}.json", flush=True)
    (OUTPUT / f"{name}.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def new_id():
    return f"run_{uuid4().hex}"


def connect():
    return pymysql.connect(
        host="mysql",
        user="crawler",
        database=os.environ.get("CATALOG_MYSQL_DATABASE", "catalog"),
        password=os.environ["CATALOG_MYSQL_PASSWORD"],
        autocommit=True,
    )


def compare(rows):
    counts = Counter(key for key, _ in rows)
    return {
        "rows": rows,
        "missing": sorted(EXPECTED.keys() - counts.keys()),
        "extra": sorted(counts.keys() - EXPECTED.keys()),
        "mismatch": sorted(k for k, v in rows if k in EXPECTED and v != EXPECTED[k]),
        "duplicates": sorted(k for k, n in counts.items() if n > 1),
    }


def read_db(run_id):
    with connect() as db, db.cursor() as cur:
        cur.execute(
            "SELECT product_key, price_cents FROM products "
            "WHERE runtime_run_id=%s ORDER BY product_key",
            (run_id,),
        )
        diff = compare(cur.fetchall())
        cur.execute(
            "SELECT request_id FROM strider_sink_receipts WHERE run_id=%s ORDER BY request_id",
            (run_id,),
        )
        diff["receipts"] = [row[0] for row in cur]
    return diff


def setup(stage, *, source_framework=None):
    from catalog.workers import database
    from strider.pipelines.receipt import MysqlReceiptStore

    runtime_version, commit = source_framework or (
        version("strider"), os.environ["C1_STRIDER_COMMIT"]
    )
    servers = {}
    for host in ("queue", "control"):
        with Redis(host=host, decode_responses=True) as client:
            info = client.info("server")
            servers[host] = {"instance": info["run_id"], "version": info["redis_version"]}
    assert servers["queue"]["instance"] != servers["control"]["instance"]
    db = database()
    try:
        if runtime_version == "1.0.0a2+st402.1":
            MysqlReceiptStore(db, commit_table="strider_sink_commits").ensure_schema()
        else:
            MysqlReceiptStore(db).ensure_schema()
    finally:
        db.close()
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT VERSION()")
        mysql_version = cur.fetchone()[0]
        cur.executemany(
            "INSERT INTO products VALUES (%s,%s,%s)",
            [(HISTORY, k, -v) for k, v in EXPECTED.items()],
        )
        wrong = new_id()
        cur.executemany(
            "INSERT INTO products VALUES (%s,%s,%s)",
            [(wrong, "P11" if k == "P10" else k, v) for k, v in EXPECTED.items()],
        )
    negative = read_db(wrong)
    save(
        "inputs",
        {
            "expected": EXPECTED,
            "mysql": mysql_version,
            "history_id": HISTORY,
            "stage": stage,
            "prefix": PREFIX,
            "sample": "catalog-c1-v2",
            "console_base": os.environ["C1_CONSOLE_BASE"],
            "strider_commit": commit,
            "strider": runtime_version,
            "python": platform.python_version(),
            "os": platform.system(),
            "arch": platform.machine(),
            "redis": servers,
            "history": read_db(HISTORY),
            "negative_id": wrong,
            "negative": negative,
        },
    )
    assert (
        len(negative["rows"]) == 10
        and negative["missing"] == ["P10"]
        and negative["extra"] == ["P11"]
    )


def observe(site, trace, run_id):
    events = logs(trace)
    queue_id = f"catalog_list:{run_id}"
    queue = RedisLeaseQueue(queue_id, host="queue")
    try:
        stats = asdict(queue.stats())
        outbox = RedisEventOutboxStore(
            queue_id, redis_client=queue.get_shared_redis_client()
        ).stats()
        dead = [
            {"key": entry.request_id, "attempts": entry.attempts}
            for entry in queue.get_dead_letters()
        ]
    finally:
        queue.close()
    return {
        "runtime_run_id": run_id,
        "queue_id": queue_id,
        "stats": stats,
        "outbox": outbox,
        "dead": dead,
        "db": read_db(run_id),
        "log": events,
        "requests": site.requests,
    }


def logs(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def check_sample(actual, scenario):
    run_id = actual["runtime_run_id"]
    events = actual["log"]
    assert {e["run_id"] for e in events} == {run_id}
    assert {r[0] for r in actual["requests"]} == {run_id}
    for event in ("factory", "ready", "seed_batch", "end"):
        assert sum(e["event"] == event for e in events) == 1, event
    ready = next(e for e in events if e["event"] == "ready")
    assert ready["strict"] and ready["queue"] == ready["outbox"] == actual["queue_id"]
    assert [e["key"] for e in events if e["event"] == "seed"] == list(EXPECTED)
    end = next(e for e in events if e["event"] == "end")
    assert (end["attempted"], end["inserted"], end["duplicate"]) == (10, 10, 0)
    db = actual["db"]
    assert not db["extra"] and not db["mismatch"] and not db["duplicates"]
    assert db["receipts"] == [key for key, _ in db["rows"]]
    stats = actual["stats"]
    assert not stats["processing"] and not stats["delayed"]
    assert stats["dead"] == len(actual["dead"])
    assert stats["uncertain"] == 0
    assert all(actual["outbox"][key] == 0 for key in ("pending", "leased", "dead"))
    if scenario == "stop":
        assert "P05" in db["receipts"]
        assert stats["ready"] == len(db["missing"]) > 0 and not actual["dead"]
    else:
        missing = ["P07"] if scenario == "fail" else []
        assert db["missing"] == missing and [d["key"] for d in actual["dead"]] == missing
        expected_requests = Counter((k, 200) for k in EXPECTED if k not in missing)
        if missing:
            expected_requests["P07", 503] = 3
            assert actual["dead"][0]["attempts"] == 3
        assert Counter((k, s) for _, k, s in actual["requests"]) == expected_requests
        assert stats["ready"] == 0


def check_result(actual, scenario):
    result = actual["result"]
    assert result is not None, "缺少 RunResult，无法确认交付"
    db = actual["db"]
    assert result["succeeded"] == len(db["rows"])
    assert result["dead"] == len(actual["dead"])
    assert result["uncertain"] == result["pending_events"] == result["failed_events"] == 0
    assert not result.get("missing_evidence") and not result["shutdown_incomplete"]
    assert result["execution_status"] == ("stopped" if scenario == "stop" else "succeeded")
    assert result["delivery_status"] == {
        "stop": "incomplete",
        "fail": "partial_failure",
    }.get(scenario, "complete")


def barrier(site, run_id):
    assert site.arrived.wait(20), "未到达 P05 事务屏障"
    assert site.waiting_run == run_id
    before = read_db(run_id)
    assert "P05" not in before["receipts"] and "P05" in before["missing"]
    return {"blocked_at": time.time(), "before": before}
