"""SC-302：只在本批新建的隔离库操作。不开平台后门，不修改控制回执。"""

import json
import sys

import sqlalchemy as sa
from candidate import expected, expected_commit
from catalog.workers import database
from fixture import EXPECTED, OUTPUT, PREFIX, connect, logs, save
from sc207 import ENGINE, SIGNALS, rows, wait_for
from sc208 import seed
from sc210 import hold, read, worker
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider.diagnostics import batch_settlement
from strider_console.manifest import BATCH
from strider_console.models import crawl_run
from strider_console.services.resources import batch_key, mysql_key, original_claims


def handles(db):
    # 独立执行者用零间隔推进下一批，不改服务器时钟或已开批的时间。
    coordinator = MysqlBatchCoordinator(
        BATCH["table"], BATCH["name"], mysqldb=db, batch_interval_days=0
    )
    return coordinator, MysqlTaskSource(BATCH["source"], ["id"], mysqldb=db)


def prepare():
    seed("SC-302")
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM catalog_batches")
        assert cur.fetchone() == (0,)
        # 让序号与代次从第一批起就不同。
        cur.execute("ALTER TABLE catalog_batches AUTO_INCREMENT=41")


def hide():
    rid = json.load(sys.stdin)["runtime_run_id"]
    assert (SIGNALS / "waiting").read_text() == rid
    (SIGNALS / "hold").unlink()
    wait_for(lambda: worker(rid).exit_proof)
    with connect() as db, db.cursor() as cur:
        cur.execute(
            "SELECT origin,batch_id,batch_epoch,closed_by FROM catalog_batch_runs"
        )
        assert cur.fetchall() == (("new", 41, 1, "local"),)
        cur.execute("CREATE TABLE blank_runs LIKE catalog_batch_runs")
        cur.execute(
            "RENAME TABLE catalog_batch_runs TO original_runs, blank_runs TO catalog_batch_runs"
        )


def fixture(mode):
    with connect() as db, db.cursor() as cur:
        if mode == "empty":
            cur.execute("DELETE FROM catalog_batch_tasks")
            assert cur.rowcount == 2
        elif mode == "mismatch":
            # 保留真实开批决定。换入同 ID / 错代、同代 / 错 ID 两条已关批记录。
            cur.execute("CREATE TABLE other_batches LIKE catalog_batches")
            cur.execute("INSERT INTO other_batches SELECT * FROM catalog_batches")
            cur.execute("UPDATE other_batches SET batch_epoch=2")
            cur.execute("CREATE TABLE wrong_id LIKE catalog_batches")
            cur.execute("INSERT INTO wrong_id SELECT * FROM catalog_batches")
            cur.execute("UPDATE wrong_id SET id=42, batch_date='2000-01-01 00:00:00'")
            cur.execute("INSERT INTO other_batches SELECT * FROM wrong_id")
            cur.execute(
                "RENAME TABLE catalog_batches TO original_batches, other_batches TO catalog_batches, "
                "catalog_batch_runs TO blank_runs, original_runs TO catalog_batch_runs"
            )
        elif mode == "restore":
            cur.execute(
                "RENAME TABLE catalog_batches TO other_batches, original_batches TO catalog_batches"
            )


def open_original():
    db = database()
    try:
        coord, source = handles(db)
        opened = coord.open_batch(task_source=source)
        assert opened.is_new and (opened.batch_id, opened.batch_epoch) == ("42", 2)
        hold()
    finally:
        db.close()


def peer():
    rid = json.load(sys.stdin)["runtime_run_id"]
    assert (SIGNALS / "waiting").read_text() == rid
    db = database()
    try:
        coord, source = handles(db)
        original = coord.open_batch(task_source=source)
        assert not original.is_new and (original.batch_id, original.batch_epoch) == (
            "42",
            2,
        )
        # 与框架同库关批采用相同的锁顺序。P05 仍在途时先持有协调行；
        # Worker 可以完成全部写入，但只有本进程能先锁定任务快照并关批。
        with coord.batch_input(original, task_source=source) as cursor:
            (SIGNALS / "hold").unlink()
            wait_for(lambda: source.task_counts(batch_epoch=2)["done"] == 2, 12)
            counts = source.locked_batch_counts(cursor, 2)
            assert counts["total"] == counts["succeeded"] == 2
            assert coord._close_on_cursor(
                cursor,
                original.batch_id,
                counts["total"],
                counts["done"],
                counts["failed"],
                original.batch_epoch,
            )
        assert not coord.close_batch(
            "42", total_count=2, done_count=2, fail_count=0, expected_batch_epoch=2
        )
        wait_for(lambda: worker(rid).exit_proof)
        # 派发器尚未恢复。先开下一批，新增一条非法任务，证明不能用最新库存结算旧批。
        db.execute(
            "INSERT INTO catalog_batch_tasks(id,first_key,last_key) VALUES (3,0,0)"
        )
        new = coord.open_batch(task_source=source)
        assert new.is_new and (new.batch_id, new.batch_epoch) == ("43", 3)
        inventory = source.task_counts(batch_epoch=3)
        assert inventory["todo"] == 3 and not inventory["done"]
        previous = batch_settlement(coord, batch_id="42", batch_epoch=2)
        assert previous.counts["succeeded"] == 2
        assert (
            batch_settlement(coord, batch_id="42", batch_epoch=3).missing
            == "no_matching_close"
        )
        assert (
            batch_settlement(coord, batch_id="43", batch_epoch=3).missing
            == "no_matching_close"
        )
        save(
            "peer",
            {
                "runtime_run_id": rid,
                "original": {
                    "batch_id": "42",
                    "batch_epoch": 2,
                    "counts": previous.counts,
                },
                "next": {"batch_id": "43", "batch_epoch": 3, "stock": inventory},
                "second_close_rejected": True,
            },
        )
    finally:
        db.close()


def verify_run(conn, coord, view, case):
    rid = view["runtime_run_id"]
    snapshot = conn.scalar(
        sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == view["crawl_run_id"])
    )
    assert (
        snapshot["runtime_run_id"] == rid and snapshot["deployment"]["batch"] == BATCH
    )
    server = snapshot["deployment"]["bindings"]["catalog_mysql"]
    assert batch_key(server, "catalog") in snapshot["resource_keys"]
    assert mysql_key(server, "catalog", BATCH["source"]) in snapshot["resource_keys"]
    record = worker(rid)
    assert (
        record.exit_proof.pid == record.pid
        and record.owner_epoch == view["owner_epoch"]
    )
    rr = record.terminal_receipt.get("run_result")
    claims = original_claims(conn, snapshot["execution_id"])
    assert snapshot["execution_id"] == view["execution_id"]
    assert snapshot["control_run_id"] == view["control_run_id"] == rid
    events = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
    (ready,) = [e for e in events if e["event"] == "ready"]
    (cycles,) = [e for e in events if e["event"] == "cycles"]
    assert (
        ready["runner"] == "TaskBatchRunner"
        and ready["pid"] == record.pid == cycles["pid"]
    )
    assert ready["queue"] == ready["outbox"] == "catalog_batch:" + rid
    monitor = view["batch_monitor"]
    assert monitor["batch_name"] == BATCH["name"]
    assert cycles["cycles"] == int(monitor["origin"] != "not_due")
    assert cycles["local_closes"] == int(monitor["closed_by"] == "local")
    counts = None
    if monitor["batch_id"] is not None:
        counts = batch_settlement(
            coord, batch_id=monitor["batch_id"], batch_epoch=monitor["batch_epoch"]
        ).counts
        assert counts is not None
    else:
        assert monitor["origin"] == "not_due"
    expected = EXPECTED if counts and counts["total"] else {}
    if case == "lost":
        assert rr is None and events[-1]["event"] == "exit_before_receipt"
        assert record.exit_proof.exit_code == 0 and counts["succeeded"] == 2
        assert not monitor["confirmed"] and monitor["missing"] == "runner_missing"
    else:
        assert monitor["confirmed"] and counts == monitor["settlement"]
        if counts:
            assert (counts["succeeded"], counts["failed"]) == (
                rr.get("source_succeeded", 0),
                rr.get("source_failed", 0),
            )
        assert rr["succeeded"] == len(expected) == view["requests"]
    seeds = sorted(e["key"] for e in events if e["event"] == "seed")
    trace = SIGNALS / "requests.jsonl"
    requests = sorted([key, status] for run, key, status in logs(trace) if run == rid)
    assert seeds == list(expected) and requests == [[key, 200] for key in expected]
    actual = rows(rid)
    assert all(items == list(expected.items()) for items in actual["tables"].values())
    assert all(keys == list(expected) for keys in actual["receipts"].values())
    assert all(len(cids) == len(expected) for cids in actual["commits"].values())
    return {
        "trigger_id": snapshot["trigger_id"],
        "coordinator_generation": claims[batch_key(server, "catalog")],
        "exit_code": record.exit_proof.exit_code,
        "close": counts,
        "seeds": seeds,
        "requests": requests,
        "worker": ready,
        "cycles": cycles,
        "run_result": rr,
        "products_per_target": len(expected),
    }


def report():
    browser = read("browser")
    case = browser["case"]
    assert len(browser["runs"]) == (4 if case == "cycles" else 1)
    db = database()
    try:
        coord, _ = handles(db)
        with ENGINE.connect() as conn:
            proofs = [verify_run(conn, coord, run, case) for run in browser["runs"]]
    finally:
        db.close()
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id,batch_epoch,total_count,done_count,fail_count FROM catalog_batches "
            "WHERE batch_name='catalog_daily' AND opening_stage='ready' AND is_done=1 ORDER BY id"
        )
        closed = list(cur.fetchall())
        assert (
            closed
            == {
                "empty": [(41, 1, 0, 0, 0)],
                "lost": [(41, 1, 2, 2, 0)],
                "cycles": [(41, 1, 2, 2, 0), (42, 2, 2, 2, 0), (43, 3, 3, 3, 1)],
            }[case]
        )
    inputs = read("inputs")
    assert inputs["strider_commit"] == expected_commit("d19bcedad788f30ed55dbf1597ec820925390e16")
    assert inputs["strider"] == expected("1.0.0a2+st301.1")
    save(
        "result",
        {
            "task": "SC-302",
            "batch": PREFIX,
            "status": "PASS",
            "environment": {
                k: inputs[k]
                for k in (
                    "console_base",
                    "strider_commit",
                    "strider",
                    "python",
                    "os",
                    "arch",
                    "mysql",
                    "redis",
                )
            },
            "containers": (OUTPUT / "containers.txt").read_text().splitlines(),
            "proof": proofs,
            "closed": closed,
            "browser": browser,
            **({"peer": read("peer")} if case == "cycles" else {}),
        },
    )


if __name__ == "__main__":
    assert PREFIX.startswith("sc302-")
    cmd = sys.argv[1]
    if cmd in ("empty", "mismatch", "restore"):
        fixture(cmd)
    else:
        {
            "seed": prepare,
            "hold": hold,
            "hide": hide,
            "open": open_original,
            "peer": peer,
            "report": report,
        }[cmd]()
