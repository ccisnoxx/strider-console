"""只操作本批隔离业务库。暂停后台时替换历史表，绝不改写平台或 Runner 回执。"""

import json
import os
import sys

import sqlalchemy as sa
from candidate import expected, expected_commit
from catalog.workers import database
from fixture import EXPECTED, OUTPUT, PREFIX, connect, logs, save
from sc207 import ENGINE, SIGNALS, rows, wait_for
from sc208 import seed
from sc210 import hold, read, worker
from strider.core.task_runtime import MysqlTaskSource
from strider.diagnostics import run_settlement
from strider_console.adapters.strider.evidence import execution_observation
from strider_console.services.delivery import assess_catalog


def prepare():
    seed("SC-301")
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT id,state,claim_owner FROM catalog_tasks ORDER BY id")
        assert list(cur.fetchall()) == [(1, 0, ""), (2, 0, "")]
        cur.execute("INSERT INTO catalog_tasks(id,state,first_key,last_key) VALUES(3,-1,1,5)")
    hold()


def task_rows(cur):
    cur.execute("SELECT id,state,claim_owner FROM catalog_tasks ORDER BY id")
    return list(cur.fetchall())


def hide():
    rid = json.load(sys.stdin)["runtime_run_id"]
    assert (SIGNALS / "waiting").read_text() == rid
    (SIGNALS / "hold").unlink()
    wait_for(lambda: worker(rid).exit_proof)
    record = worker(rid)
    assert record.status.value == "succeeded", record.status.value
    with connect() as db, db.cursor() as cur:
        original = task_rows(cur)
        assert original == [(1, 1, rid + ":runner"), (2, 1, rid + ":runner"), (3, -1, "")]
        cur.execute("RENAME TABLE strider_task_run_results TO saved_results")
    save("first", {"runtime_run_id": rid, "rows": original})


def change(mode):
    with connect() as db, db.cursor() as cur:
        if mode == "empty":
            # CREATE 而非 IF NOT EXISTS，若诊断隐式建表会立即报错。
            cur.execute("CREATE TABLE empty_history LIKE saved_results")
            cur.execute("CREATE TABLE empty_tasks LIKE catalog_tasks")
            # 同屏对照：源表确实为 0，但历史表空不代表这轮结算了 0 条。
            cur.execute(
                "RENAME TABLE catalog_tasks TO saved_tasks, empty_tasks TO catalog_tasks, "
                "empty_history TO strider_task_run_results"
            )
        elif mode == "partial":
            cur.execute(
                "RENAME TABLE catalog_tasks TO empty_tasks, saved_tasks TO catalog_tasks"
            )
            cur.execute(
                "INSERT INTO strider_task_run_results SELECT * FROM saved_results WHERE task_id='1'"
            )
            assert cur.rowcount == 1
        else:
            cur.execute(
                "RENAME TABLE strider_task_run_results TO partial_results, saved_results TO strider_task_run_results"
            )


def reuse():
    db = database()
    try:
        source = MysqlTaskSource("catalog_tasks", ["id"], mysqldb=db)
        assert source.reset_for_new_batch() == 3
        # 原行 1 改为非法区间，Runner 应拒绝；另两条仍会产生 10 件真实商品。
        db.execute("UPDATE catalog_tasks SET first_key=0 WHERE id=1")
    finally:
        db.close()


def replace_failed():
    """仅验收副本：另一个真实 Runner 复用源行，不经 Console 解锁、补偿或重放。"""
    from catalog.site import serve
    from catalog.tasks import build_task
    from fixture import new_id

    rid = json.load(sys.stdin)["runtime_run_id"]
    assert PREFIX.startswith("sc301-") and worker(rid).exit_proof
    with connect() as conn, conn.cursor() as cur:
        previous = task_rows(cur)
        assert previous == [
            (1, -1, rid + ":runner"),
            (2, 1, rid + ":runner"),
            (3, 1, rid + ":runner"),
        ]
    db = database()
    try:
        source = MysqlTaskSource("catalog_tasks", ["id"], mysqldb=db)
        before = run_settlement(source, rid)
        assert before.counts == {"done": 3, "succeeded": 2, "failed": 1}
        assert source.reset_for_new_batch() == 3
        db.execute("UPDATE catalog_tasks SET first_key=1,last_key=3 WHERE id=1")
        db.execute("UPDATE catalog_tasks SET first_key=4,last_key=5 WHERE id=3")
        replacement = new_id()
        with serve() as site:
            os.environ.update(CATALOG_SITE=site.url, CATALOG_TRACE="/signals/reuse.jsonl")
            runner = build_task(run_id=replacement, parameters={"threads": 1}, stop_event=None)
            runner.run_blocking()
            assert runner.result.source_succeeded == 3 and runner.result.succeeded == 10
            assert runner.result.source_failed == 0
        after = run_settlement(source, rid)
        assert before == after
        current = run_settlement(source, replacement)
        assert current.counts == {"done": 3, "succeeded": 3, "failed": 0}
        with connect() as conn, conn.cursor() as cur:
            observed = task_rows(cur)
            assert observed == [(i, 1, replacement + ":runner") for i in (1, 2, 3)]
        save(
            "reuse",
            {
                "previous": previous,
                "rows": observed,
                "previous_run": rid,
                "runtime_run_id": replacement,
                "ledger": current.counts,
                "old_after_reuse": after.counts,
                "requests": runner.result.succeeded,
            },
        )
    finally:
        db.close()


def receipt_controls(first):
    """真实首轮回执在内存中构造反例，不改原始记录、占用或平台结论。"""
    receipt = execution_observation(worker(first["runtime_run_id"]))["receipt"]
    raw = receipt["run_result"]
    engine = sa.create_engine("mysql+pymysql://", creator=connect)
    controls = {}
    try:
        with ENGINE.connect() as conn:
            cases = {
                "original": receipt,
                "reported_gap": dict(
                    receipt, run_result=dict(raw, missing_evidence=["source_settlement"])
                ),
                "omitted_counts": dict(
                    receipt,
                    run_result={k: v for k, v in raw.items() if not k.startswith("source_")},
                ),
                "wrong_epoch": dict(receipt, owner_epoch=receipt["owner_epoch"] + 1),
            }
            for name, candidate in cases.items():
                check = assess_catalog(
                    conn, first["crawl_run_id"], catalog=engine, terminal_receipt=candidate
                )
                task = check["task_monitor"]
                verdict = check["acceptance_status"]
                if name == "original":
                    assert task["confirmed"] and verdict == "PASSED"
                else:
                    assert verdict == "UNKNOWN" and not task["confirmed"]
                    assert task["settlement"] is None and task["missing"] == "runner_missing"
                    assert task["retained"] == first["task_monitor"]["settlement"]
                controls[name] = {
                    "verdict": verdict,
                    "risks": check["risks"],
                    "missing": task["missing"],
                }
    finally:
        engine.dispose()
    return controls


def report():
    browser = read("browser")
    first = read("first")
    a, b = browser["runs"]
    old, new = a["runtime_run_id"], b["runtime_run_id"]
    assert old == first["runtime_run_id"] and new != old
    reused = read("reuse")
    assert reused["previous_run"] == new
    assert browser["after_reuse"]["task_monitor"]["settlement"] == reused["old_after_reuse"]
    assert browser["after_reuse"]["task_monitor"]["stock"]["failed"] == 0
    with connect() as db, db.cursor() as cur:
        assert task_rows(cur) == [tuple(row) for row in reused["rows"]]
    db = database()
    evidence = []
    try:
        source = MysqlTaskSource("catalog_tasks", ["id"], mysqldb=db)
        for view in (a, b):
            rid = view["runtime_run_id"]
            ledger = run_settlement(source, rid)
            assert ledger.counts == view["task_monitor"]["settlement"]
            record = worker(rid)
            rr = record.terminal_receipt["run_result"]
            assert record.exit_proof.pid == record.pid
            assert record.owner_epoch == view["owner_epoch"] == 1
            assert (rr["source_succeeded"], rr["source_failed"], rr["succeeded"]) == (
                2,
                int(rid == new),
                10,
            )
            events = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
            (ready,) = [e for e in events if e["event"] == "ready"]
            assert ready["runner"] == "TaskBatchRunner" and ready["pid"] == record.pid
            assert ready["queue"] == ready["outbox"] == "catalog_task:" + rid
            actual = rows(rid)
            assert all(items == list(EXPECTED.items()) for items in actual["tables"].values())
            assert all(keys == list(EXPECTED) for keys in actual["receipts"].values())
            assert all(len(cids) == 10 for cids in actual["commits"].values())
            evidence.append(
                {
                    "worker": ready,
                    "ledger_after_reuse": ledger.counts,
                    "requests": rr["succeeded"],
                    "products_per_target": 10,
                    "owner_epoch": record.owner_epoch,
                }
            )
    finally:
        db.close()
    inputs = read("inputs")
    assert inputs["strider_commit"] == expected_commit("d19bcedad788f30ed55dbf1597ec820925390e16")
    assert inputs["strider"] == expected("1.0.0a2+st301.1")
    save(
        "result",
        {
            "task": "SC-301",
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
            "receipt_controls": receipt_controls(a),
            "first_rows": first["rows"],
            "second_rows": reused["previous"],
            "reuse": reused,
            "proof": evidence,
            "browser": browser,
        },
    )


if __name__ == "__main__":
    arg = sys.argv[1]
    if arg in ("partial", "empty", "restore"):
        change(arg)
    else:
        {
            "seed": prepare,
            "hide": hide,
            "reuse": reuse,
            "replace": replace_failed,
            "report": report,
        }[arg]()
