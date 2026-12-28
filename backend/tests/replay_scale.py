"""仅由专用 Linux 重放镜像显式运行。子进程分别测量摘要及精确读取，Linux 的 ru_maxrss 单位为 KiB。"""

import hashlib
import json
import resource
import secrets
import subprocess as sp
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch

import pymysql
import pytest
from redis import Connection, Redis
from strider.exact_view import ExactView
from strider_console.dispatcher.recovery import _validate_business_facts
from strider_console.services import resources
from strider_console.services.delivery import assess_observation
from strider_console.services.settlement import uses_native_spider_inventory
from tests.conftest import make_sqlite_engine
from tests.test_c06_mysql import (
    MAIN,
    SOCKET,
    freeze_transaction,
    settlement,
)
from tests.test_c06_mysql import ledger as ledger
from tests.test_inventory_summary import (
    UTC,
    Archive,
    RedisLeaseQueue,
    _make_client,
    _read,
    _seed_run,
    _serialized_req,
    _snapshot,
    access,
    datetime,
    execution,
    run_event,
    sa,
)


def rid(i):
    return f"{i:032x}"


def seed(c, q, n):
    c.mset({q.key_eviction_baseline: 1, q.key_tombstone_evictions: 0})
    marker = "f" * 32
    body = _serialized_req("run_id", marker)
    for start in range(0, n, 500):
        z = {}
        b = {}
        m = {}
        for i in range(start, min(n, start + 500)):
            key = rid(i)
            k = q.key_ready if i < n // 2 else q.key_delayed if i < n * 3 // 4 else q.key_completed
            z.setdefault(k, {})[key] = (
                10 if k == q.key_ready else time.time() + (3600 if k == q.key_delayed else 0)
            )
            if k != q.key_completed:
                b[key] = body.replace(marker, key)
                m[key] = json.dumps(dict(generation=key, priority=10, attempts=0))
        with c.pipeline(transaction=False) as p:
            for k, index in z.items():
                p.zadd(k, index)
            if b:
                p.hset(q.key_payload, mapping=b)
                p.hset(q.key_meta, mapping=m)
            p.execute()


def measure(endpoint, n, mode, route, server, db):
    inst = SimpleNamespace(endpoint=endpoint)
    with Redis(**endpoint, decode_responses=True) as c:
        snap = _snapshot(c)
        assert uses_native_spider_inventory(snap)
        snap.update(crawl_run_id="cr_scale")
        q = RedisLeaseQueue("sample:run_id", redis_client=c)
        e = make_sqlite_engine()
        with e.begin() as conn:
            seeded, eid, _ = _seed_run(
                conn, run_id="cr_scale", created_at=datetime.now(UTC), control_status="running"
            )
            snap.update(trigger_id=seeded["trigger_id"])
            snap["deployment"]["id"] = seeded["deployment"]["id"]
            worker = conn.execute(sa.select(execution)).one()
            pw = secrets.token_urlsafe(20) + "aA1!"
            access.create_account(conn, "reader", pw, [("evp", "prod")])
            token = access.login(conn, "reader", pw)["access_token"]
        client = _make_client(e)
        snap["deployment"]["sink_targets"] = {MAIN: "orders"}
        snap["resource_keys"].append(resources.mysql_key(server, db, "orders"))
        snap.update(acceptance_rules={}, recovery_mode="checkpoint" if mode == "exact" else "none")
        freeze_transaction(snap)
        route["business"]["redis"] = endpoint
        before = c.info("commandstats")
        recv = 0
        sends = 0
        original = Connection.send_packed_command
        connect = Connection._connect

        class Tap:
            def __init__(self, s):
                self.s = s

            def __getattr__(self, key):
                return getattr(self.s, key)

            def recv(self, *a, **kw):
                nonlocal recv
                data = self.s.recv(*a, **kw)
                recv += len(data)
                return data

            def recv_into(self, *a, **kw):
                nonlocal recv
                size = self.s.recv_into(*a, **kw)
                recv += size
                return size

        def send(self, *a, **kw):
            nonlocal sends
            sends += 1
            return original(self, *a, **kw)

        metric = dict(
            mysql_commands=0, mysql_bytes=0, sql_queries=0, verified=0, max_page=0, max_page_bytes=0
        )
        cls = pymysql.connections.Connection
        cmd, read, read_page = cls._execute_command, cls._read_bytes, ExactView.read

        def count(self, code, *a, **kw):
            metric["mysql_commands"] += 1
            if code == 3:
                metric["sql_queries"] += 1
            return cmd(self, code, *a, **kw)

        def wire(self, num):
            data = read(self, num)
            metric["mysql_bytes"] += len(data)
            return data

        def observe(view, cursor, *, budget):
            page = read_page(view, cursor, budget=budget)
            metric["max_page"] = max(metric["max_page"], len(page.rows))
            metric["max_page_bytes"] = max(metric["max_page_bytes"], page.response_bytes)
            assert len(page.rows) <= 500 and page.response_bytes <= 4 * 1024 * 1024
            for row in page.rows:
                i = metric["verified"]
                k = rid(i % n)
                kind = (
                    "ready"
                    if i < n // 2
                    else "delayed"
                    if i < 3 * n // 4
                    else "completed"
                    if i < n
                    else "commit"
                    if i < 2 * n
                    else "receipt"
                )
                assert row["kind"] == kind and row["request_id"] == k, (i, kind)
                if kind == "commit":
                    assert row["commit_id"] == k
                if kind == "receipt":
                    assert row["receipt_id"] == i - 2 * n + 1
                if kind in ("ready", "delayed"):
                    assert (
                        row["generation"] == k
                        and row["payload_sha256"]
                        == hashlib.sha256(body.replace(marker, k).encode()).hexdigest()
                    )
                metric["verified"] += 1
            return page

        marker = "f" * 32
        body = _serialized_req("run_id", marker)
        start = time.monotonic()
        with (
            patch.object(Connection, "_connect", lambda self: Tap(connect(self))),
            patch.object(Connection, "send_packed_command", send),
            patch.object(cls, "_execute_command", count),
            patch.object(cls, "_read_bytes", wire),
            patch.object(ExactView, "read", observe),
        ):
            result = (
                settlement(route, snap, admission=True, batch_limit=500, time_budget_sec=120)
                if mode == "exact"
                else _read(inst, snap)
            )
        inv = result["inventory"]
        assert inv, (result["gaps"], result.get("reason"))
        queue = inv["queue"]
        assert (queue["ready"], queue["delayed"], queue["completed"]) == (n // 2, n // 4, n // 4)
        archive = api = 0
        if mode == "exact":
            proof = result["exact"]
            assert not set(queue) & {"pending_keys", "completed_keys"} and metric["verified"] == 3 * n
            with e.connect() as conn:
                basis = _validate_business_facts(conn, snap, result, cursor=n)
            assert len(basis["exact_seal"]) == 64 and basis["prior_key_count"] == n
            metric.update(
                pages=proof.pages,
                resumes=proof.resumes,
                logical_bytes=proof.response_bytes,
                basis_bytes=len(json.dumps(basis).encode()),
            )
        else:
            assert not {"pending_keys", "completed_keys"} & queue.keys()
            result["check"]["failures"] = []
            verdict, _ = assess_observation(
                worker, snap, None, result["check"], result["gaps"], summaries=[], inventory=inv
            )
            with e.begin() as conn:
                Archive(conn, worker, 1).add("assessment", dict(verdict, inventory=inv))
                raw = conn.scalar(
                    sa.select(sa.cast(run_event.c.payload, sa.Text)).where(run_event.c.source == "assessment")
                )
                archive = len(raw.encode())
            res = client.get("/api/v1/runs/cr_scale", headers={"Authorization": "Bearer " + token})
            assert res.status_code == 200 and res.get_json()["inventory"]["queue"]["ready"] == n // 2
            assert all(
                x not in raw and x.encode() not in res.data
                for x in ["pending_keys", "completed_keys", rid(2)]
            )
            api = len(res.data)
        elapsed = time.monotonic() - start
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        after = c.info("commandstats")
        calls = {
            k[8:]: v["calls"] - before.get(k, {}).get("calls", 0)
            for k, v in after.items()
            if v["calls"] > before.get(k, {}).get("calls", 0)
        }
        calls["info"] -= 1
        if mode == "summary":
            assert not set(calls) & {"zrange", "hscan", "zscan", "hgetall", "smembers"}
        assert recv > 0
        print(
            "F11",
            json.dumps(
                dict(
                    **metric,
                    size=n,
                    mode=mode,
                    seconds=round(elapsed, 4),
                    rss_kib=rss,
                    wire_bytes=recv,
                    sends=sends,
                    commands=sum(calls.values()),
                    by_command=calls,
                    archive=archive,
                    api=api,
                )
            ),
            flush=True,
        )
        e.dispose()


@pytest.mark.parametrize("n", [0, 10000, 100000])
def test_scale(ledger, n, redis_factory):
    inst = redis_factory()
    with inst.client() as client:
        _snapshot(client)
        seed(client, RedisLeaseQueue("sample:run_id", redis_client=client), n)
    result = dict(
        evidence_source="sink_commit",
        status="committed",
        ok=True,
        statement_count=1,
        statement_sizes=[1],
        receipt_reserved_count=1,
        committed_count=1,
        duplicate_count=0,
        warning_count=0,
        failed_count=0,
        inserted_count=1,
        updated_count=0,
        ignored_count=0,
        affected_rows=1,
        breakdown_ambiguous=False,
    )
    with pymysql.connect(unix_socket=SOCKET, user="root", database=ledger.name) as db, db.cursor() as cur:
        for start in range(0, n, 500):
            receipts = []
            commits = []
            for i in range(start, min(n, start + 500)):
                rid = f"{i:032x}"
                receipts.append((i + 1, "run_id", rid, "item", MAIN, 1, 1798400000))
                commits.append(
                    (
                        rid,
                        "run_id",
                        MAIN,
                        rid,
                        "orders",
                        1,
                        "strict",
                        json.dumps(dict(result, first_receipt_id=i + 1)),
                    )
                )
            cur.executemany("INSERT INTO strider_sink_receipts VALUES (%s,%s,%s,%s,%s,%s,%s)", receipts)
            cur.executemany("INSERT INTO strider_sink_commits VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", commits)
            db.commit()

    for mode in ("summary", "exact"):
        sp.run(
            [sys.executable, __file__],
            input=json.dumps([inst.endpoint, n, mode, ledger.route, ledger.server, ledger.name], default=str),
            text=True,
            check=True,
            timeout=220,
        )


if __name__ == "__main__":
    measure(*json.load(sys.stdin))
