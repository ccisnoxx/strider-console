"""SC-205：真实双 Sink 写入、证据缺口、重复核对与冻结新增门槛。"""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa
from candidate import expected
from catalog.site import serve
from catalog.workers import database
from check_env import worker_env
from fixture import EXPECTED, connect, logs, save
from sc112 import listen
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, initialize, platform
from sc201 import HTTP, SECRETS, accounts, call, seed, start
from sc204 import detail
from sc205_worker import REGISTRY
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore, SinkExecutionContext
from strider_console.api import create_app
from strider_console.manifest import COMMIT_VERSION, PRIMARY_SINK
from strider_console.models import delivery_commit, delivery_summary, deployment_default, job

MIRROR = "default:catalog.mirror"
BODY = {
    "project_id": "catalog",
    "environment": "test",
    "expected_default_revision": 1,
    "entry": "catalog_list",
}


def prepare(port, case, limits):
    body = BODY | ({"min_inserted": limits} if limits else {})
    name = call(port, "dev", "jobs", method="POST", body=body, status=201)["job_id"]
    reply = start(port, "ops", name, key=case)
    assert reply["decision"] == "ACCEPTED"
    RUNS[name] = {"json": reply}
    row = platform(name) | {"job_id": name}
    assert len(row["claims"]) == 5
    return row


def ambiguous_batch(row):
    # 同一运行的镜像先写入两件，后续 Worker 的同键 UPSERT 不改价格。
    db = database()
    try:
        run_id = row["runtime_run_id"]
        store = MysqlReceiptStore(db, commit_table="strider_sink_commits")
        pipeline = MysqlPipeline(db=db, insert_policy="upsert")
        result = pipeline.commit_with_receipts(
            "product_mirror",
            [
                {"runtime_run_id": run_id, "product_key": key, "price_cents": EXPECTED[key]}
                for key in ("P01", "P02")
            ],
            operation="save",
            execution_context=SinkExecutionContext(run_id, "P01", 1),
            receipt_store=store,
            pipeline_name=MIRROR,
            item_keys=["batch-P01", "batch-P02"],
        )
        assert result.ok and result.affected_rows == 2 and result.breakdown_ambiguous
        assert result.inserted_count is None and result.commit_id
        return result.commit_id
    finally:
        db.close()


def worker(work, case, row):
    cycle(case + "_send")
    path = work / case
    path.mkdir()
    trace = path / "trace.jsonl"
    with serve() as site:
        env = worker_env(site, trace) | {
            "CONSOLE_LOG_ROOT": os.environ["CONSOLE_LOG_ROOT"],
            "CATALOG_OBSERVE": "1",
        }
        with subprocess.Popen(
            [sys.executable, "-m", "sc205_worker", "control", row["namespace"]],
            env=env,
        ) as supervisor:
            assert supervisor.wait(timeout=45) == 0 and (path / "reaped").exists()
        assert len(site.requests) == 10
    (ready,) = [e for e in logs(trace) if e["event"] == "ready"]
    rid = row["runtime_run_id"]
    assert ready["pid"] != supervisor.pid
    with connect() as db, db.cursor() as cursor:
        for query in (
            "SELECT product_key,price_cents FROM products WHERE runtime_run_id=%s",
            "SELECT product_key,price_cents FROM product_mirror WHERE runtime_run_id=%s",
        ):
            cursor.execute(query, (rid,))
            assert dict(cursor.fetchall()) == EXPECTED
        cursor.execute(
            "SELECT sink_id,commit_id FROM strider_sink_commits WHERE run_id=%s ORDER BY commit_id",
            (rid,),
        )
        ids = cursor.fetchall()
    REPORT["workers"][case] = {
        "worker": ready["pid"],
        "supervisor": supervisor.pid,
        "commit_ids": {
            sink: [cid for name, cid in ids if name == sink] for sink in (PRIMARY_SINK, MIRROR)
        },
        "business_keys_per_table": 10,
    }
    print(case, "两个实际目标各 10 件，提交证据", len(ids), flush=True)


def check(port, row, point, verdict):
    data = detail(port, row)
    REPORT.setdefault("observations", {})[point] = data
    assert data["exit_status"] == "VERIFIED" and data["control_status"] == "succeeded"
    assert data["delivery_status"] == "complete"
    assert data["acceptance_status"] == verdict, (point, data["acceptance_status"], data["risks"])
    assert data["settled"] == (verdict != "UNKNOWN")
    assert len(data["held"]) == (4 if verdict == "UNKNOWN" else 0)
    sinks = {s["sink_id"]: s for s in data["delivery_summaries"]}
    assert set(sinks) == {PRIMARY_SINK, MIRROR}
    if data["business"] is not None:
        assert data["business"]["committed_count"] == 10
    return sinks[PRIMARY_SINK], sinks[MIRROR]


def coverage(port, work):
    row = prepare(port, "coverage", {PRIMARY_SINK: 10, MIRROR: 10})
    worker(work, "coverage", row)
    # 作业已受理后再改当前规则，原运行仍使用 10，不被改成 11。
    with ENGINE.begin() as conn:
        conn.execute(
            job.update()
            .where(job.c.id == row["job_id"])
            .values(
                acceptance_rules={"catalog_revision": 1, "min_inserted": {MIRROR: 11}}, revision=2
            )
        )
    routes = deepcopy(ROUTES)
    routes["active_42"]["catalog"]["mysql"]["database"] = "catalog_claim"
    cycle("wrong_database", routes=routes)
    primary, mirror = check(port, row, "wrong_database", "UNKNOWN")
    assert all(
        s["committed_count"] is None and s["coverage"]["ratio"] is None for s in (primary, mirror)
    )
    with connect() as db, db.cursor() as cursor:
        cursor.execute("RENAME TABLE strider_sink_commits TO offline_commits")
        try:
            cycle("commits_offline")
            missing = check(port, row, "commits_offline", "UNKNOWN")
            for target in missing:
                assert target["coverage"]["receipts"] == 10
                assert target["coverage"]["covered"] is target["coverage"]["ratio"] is None
                assert target["committed_count"] is None
        finally:
            cursor.execute("RENAME TABLE offline_commits TO strider_sink_commits")
        cursor.execute("CREATE TEMPORARY TABLE held_commit LIKE strider_sink_commits")
        cursor.execute(
            "INSERT INTO held_commit SELECT * FROM strider_sink_commits WHERE run_id=%s AND sink_id=%s AND request_id='P05'",
            (row["runtime_run_id"], MIRROR),
        )
        assert cursor.rowcount == 1
        cursor.execute(
            "DELETE c FROM strider_sink_commits c JOIN held_commit h ON c.commit_id=h.commit_id"
        )
        assert cursor.rowcount == 1
        cycle("partial")
        primary, mirror = check(port, row, "partial", "UNKNOWN")
        assert primary["coverage"]["complete"] and primary["inserted_count"] == 10
        assert mirror["coverage"]["ratio"] == 0.9 and mirror["committed_count"] == 9
        assert mirror["min_inserted"]["verdict"] == "UNKNOWN"
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(cycle, ["redelivery_a", "redelivery_b"]))
        assert (primary, mirror) == check(port, row, "redelivery", "UNKNOWN")
        cursor.execute("INSERT INTO strider_sink_commits SELECT * FROM held_commit")
        # 总量已齐，但同一提交编号的原始计数被更改。不能拿变化后的内容覆盖归档。
        cursor.execute(
            "SELECT commit_id, result FROM strider_sink_commits WHERE run_id=%s AND sink_id=%s AND request_id='P01'",
            (row["runtime_run_id"], MIRROR),
        )
        changed, raw = cursor.fetchone()
        warnings = json.loads(raw)["warning_count"]
        cursor.execute(
            "UPDATE strider_sink_commits SET result=JSON_SET(result,'$.warning_count',%s) WHERE commit_id=%s",
            (warnings + 1, changed),
        )
        cycle("conflicting")
        same, conflict = check(port, row, "conflicting", "UNKNOWN")
        assert same == primary and "commit_conflict" in conflict["coverage"]["gaps"]
        assert conflict["min_inserted"]["verdict"] == "UNKNOWN"
        assert conflict["coverage"]["conflicting_ids"] == [changed]
        with ENGINE.connect() as conn:
            original = conn.scalar(
                sa.select(delivery_commit.c.evidence).filter_by(
                    crawl_run_id=row["crawl_run_id"], sink_id=MIRROR, commit_id=changed
                )
            )
            assert original["warning_count"] == warnings
            basis = conn.scalar(
                sa.select(delivery_summary.c.basis).filter_by(
                    crawl_run_id=row["crawl_run_id"], sink_id=MIRROR, revision=conflict["revision"]
                )
            )
            assert basis["conflicts"][changed]["warning_count"] == warnings + 1
            assert len(basis["receipts"]) == 10
        cursor.execute(
            "UPDATE strider_sink_commits SET result=%s WHERE commit_id=%s",
            (raw, changed),
        )
        REPORT["conflict"] = {
            "commit_id": changed,
            "observed_warning_count": warnings + 1,
            "retained_warning_count": warnings,
        }
    cycle("restored")
    a, b = check(port, row, "restored", "PASSED")
    for sink in (a, b):
        assert sink["committed_count"] == sink["inserted_count"] == 10
        assert sink["coverage"]["ratio"] == 1 and sink["coverage"]["complete"]
        assert sink["min_inserted"] == {"minimum": 10, "verdict": "PASSED"}
        assert sink["commit_ids"] == REPORT["workers"]["coverage"]["commit_ids"][sink["sink_id"]]
    assert a["revision"] == 3 and b["revision"] == 5
    for actor in ("books_ops", "stage_ops"):
        detail(port, row, actor, 404)
    with ENGINE.connect() as conn:
        for t, size in ((delivery_commit, 20), (delivery_summary, 8)):
            assert (
                conn.scalar(
                    sa.select(sa.func.count())
                    .select_from(t)
                    .where(t.c.crawl_run_id == row["crawl_run_id"])
                )
                == size
            )
    print("错误绑定、90% 覆盖、并发重送、冻结门槛与修订通过", flush=True)


def main():
    initialize("SC-205", framework=expected(COMMIT_VERSION), registry=REGISTRY)
    seed()
    os.environ["CATALOG_MYSQL_DATABASE"] = "catalog"
    with ENGINE.begin() as conn:
        conn.execute(
            deployment_default.insert().values(
                project_id="catalog", environment="test", deployment_id="active_42", revision=1
            )
        )
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        with listen(create_app()) as port:
            accounts(port)
            for rule in ({MIRROR: True}, {PRIMARY_SINK: -1}, {"other": 1}, {}):
                call(
                    port,
                    "dev",
                    "jobs",
                    method="POST",
                    body=BODY | {"min_inserted": rule},
                    status=400,
                )
            coverage(port, work)
            for case, limit, verdict in (
                ("below", {PRIMARY_SINK: 11}, "FAILED"),
                ("ambiguous", None, "PASSED"),
                ("exact", {MIRROR: 1}, "UNKNOWN"),
            ):
                row = prepare(port, case, limit)
                if case != "below":
                    batch = ambiguous_batch(row)
                worker(work, case, row)
                cycle(case + "_settle")
                primary, mirror = check(port, row, case, verdict)
                if case == "below":
                    assert primary["min_inserted"] == {"minimum": 11, "verdict": "FAILED"}
                    continue
                assert batch in mirror["commit_ids"]
                assert mirror["coverage"]["complete"] and mirror["breakdown_ambiguous"]
                assert mirror["receipt_reserved_count"] == 12 and mirror["committed_count"] == 10
                assert all(
                    mirror[k] is None for k in ("inserted_count", "updated_count", "ignored_count")
                )
                assert primary["inserted_count"] == 10
                if case == "exact":
                    assert mirror["min_inserted"] == {"minimum": 1, "verdict": "UNKNOWN"}
    with ENGINE.connect() as conn:
        REPORT["migration"] = conn.scalar(sa.text("SELECT version_num FROM alembic_version"))
        REPORT["ambiguous_inputs"] = [
            dict(r)
            for r in conn.execute(
                sa.select(delivery_commit).where(
                    delivery_commit.c.evidence["breakdown_ambiguous"].as_boolean().is_(True)
                )
            ).mappings()
        ]
        assert len(REPORT["ambiguous_inputs"]) == 2
        REPORT["revisions"] = [
            dict(r)
            for r in conn.execute(
                sa.select(
                    delivery_summary.c.crawl_run_id,
                    delivery_summary.c.sink_id,
                    delivery_summary.c.revision,
                    delivery_summary.c.summary,
                ).order_by(delivery_summary.c.created_at)
            ).mappings()
        ]
    REPORT.update(task="SC-205", status="PASS", http=HTTP)
    assert all(secret not in json.dumps(REPORT) for secret in SECRETS)
    save("result", REPORT)


if __name__ == "__main__":
    main()
