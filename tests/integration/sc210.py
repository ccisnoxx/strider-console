"""SC-210：隔离 P05 屏障、真实写入证据与浏览器 API 对照。"""

import json
import os
import sys

import sqlalchemy as sa
from fixture import EXPECTED, OUTPUT, PREFIX, connect, logs, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, rows, wait_for
from sc208 import seed
from strider.control import RedisRunStore
from strider.queue import RedisLeaseQueue
from strider_console.models import audit_log, crawl_run, dispatch_outbox, execution
from strider_console.services.publications import read_file


def read(name):
    return json.loads((OUTPUT / f"{name}.json").read_text())


def worker(rid):
    with Redis(host="control", decode_responses=True) as client:
        return RedisRunStore(client, f"catalog:test:{RELEASE}:isolated:local").get(rid)


def hold():
    (SIGNALS / "waiting").unlink(missing_ok=True)
    (SIGNALS / "hold").touch()


def barrier():
    data = json.load(sys.stdin)
    rid = data["runtime_run_id"]
    waiting = SIGNALS / "waiting"
    wait_for(lambda: waiting.exists() and waiting.read_text() == rid)
    record = worker(rid)
    assert record.status.value == "running"
    partial = rows(rid)
    assert partial["tables"]["products"] == list(EXPECTED.items())[:4]
    save("held-" + data["case"], {
        "pid": record.pid, "epoch": record.owner_epoch, "runtime_run_id": rid,
        "committed": len(partial["tables"]["products"]),
    })
    if data["case"] == "lost":
        (SIGNALS / "interrupt").write_text(rid)
    if data["case"] == "gap":
        # 仅挪开本批一张已经提交的镜像凭证。商品、收据、回执与平台判断均不改写。
        with connect() as db, db.cursor() as cursor:
            cursor.execute(
                "SELECT commit_id FROM strider_sink_commits WHERE run_id=%s "
                "AND sink_id='default:catalog.mirror' AND request_id='P01'", (rid,)
            )
            ((cid,),) = cursor.fetchall()
            cursor.execute(
                "UPDATE strider_sink_commits SET run_id=%s WHERE commit_id=%s AND run_id=%s",
                (PREFIX, cid, rid),
            )
            assert cursor.rowcount == 1
            save("moved", {"commit_id": cid, "runtime_run_id": rid})
        (SIGNALS / "hold").unlink()


def restore():
    moved = read("moved")
    with connect() as db, db.cursor() as cursor:
        cursor.execute(
            "UPDATE strider_sink_commits SET run_id=%s WHERE commit_id=%s AND run_id=%s",
            (moved["runtime_run_id"], moved["commit_id"], PREFIX),
        )
        assert cursor.rowcount == 1


def release_stop():
    rid = read("held-stop")["runtime_run_id"]
    wait_for(lambda: any(
        e["run_id"] == rid and e["event"] == "stop" and e["graceful"]
        for e in logs(SIGNALS / "trace.jsonl")
    ), 10)
    # 主表事务尚未提交时，等框架把 P05 退回延迟队列（与 SC-114 同一分支）。
    queue = RedisLeaseQueue("catalog_list:" + rid, host="queue")
    try:
        wait_for(lambda: queue.get_request_state("P05") == "delayed", 5)
    finally:
        queue.close()
    assert not worker(rid).exit_proof
    assert len(rows(rid)["tables"]["products"]) == 4
    (SIGNALS / "hold").unlink()


def compare(case, view):
    rid = view["runtime_run_id"]
    assert view["release"]["id"] == RELEASE and view["deployment_id"] == "local"
    assert view["release"]["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    assert view["release"]["image_digest"] == read_file("artifacts.json")[RELEASE]["image_digest"]
    assert view["execution_id"] and view["control_run_id"] == rid
    record = worker(rid)
    assert record.exit_proof.pid == record.pid and record.exit_proof.exit_code == view["exit_code"]
    assert record.owner_epoch == view["owner_epoch"] == 1 and view["exit_status"] == "VERIFIED"
    trace = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
    (ready,) = [e for e in trace if e["event"] == "ready"]
    assert ready["pid"] == record.pid and ready["parent"] != record.pid
    actual = rows(rid)
    keys = list(EXPECTED)
    receipt = record.terminal_receipt.get("run_result")
    if case == "partial":
        keys.remove("P07")
        attempts = [s for r, k, s in logs(SIGNALS / "requests.jsonl") if r == rid and k == "P07"]
        assert len(attempts) > 1 and set(attempts) == {503}
        assert view["delivery_status"] == "partial_failure" and receipt["dead"] == 1
        assert view["business"]["diff"]["missing"] == ["P07"]
        assert view["acceptance_status"] == "FAILED"
    else:
        held = read("held-" + ("gap" if case == "passed" else case))
        assert held["pid"] == ready["pid"] and held["runtime_run_id"] == rid
        if case == "lost":
            keys = keys[:4]
            assert receipt is None and view["run_result"] is None
            assert view["delivery_status"] == "unknown" and view["evidence_status"] == "INCOMPLETE"
            assert view["exit_code"] == -9 and "missing_run_result" in view["risks"]
            assert [c["kind"] for c in view["held"]] == ["sink", "sink"]
        elif case == "stop":
            keys = keys[:5]
            assert receipt["succeeded"] == 4 and view["inventory"]["queue"]["delayed"] == 1
            assert "succeeded_count_conflict" in view["risks"] and not view["settled"]
            assert view["desired_state"] == "STOP" and view["control_status"] == "stopped"
            assert view["delivery_status"] == "incomplete" and view["acceptance_status"] == "FAILED"
            assert len([e for e in trace if e["event"] == "stop" and e["graceful"]]) == 1
        else:
            assert case == "passed" and view["settled"] and not view["held"]
            assert view["acceptance_status"] == "PASSED" and receipt["succeeded"] == 10
    assert view["business"]["committed_count"] == len(keys)
    assert len(view["delivery_summaries"]) == 2
    for summary in view["delivery_summaries"]:
        sink = summary["sink_id"]
        assert summary["commit_ids"] == actual["commits"][sink]
        # P05 停在主表事务内。放行后主表提交，但框架没有发起第二端的写入。
        expected = keys[:4] if case == "stop" and sink == "default:catalog.mirror" else keys
        assert summary["committed_count"] == len(expected)
        assert actual["receipts"][sink] == expected
        assert actual["tables"][summary["target_table"]] == [(k, EXPECTED[k]) for k in expected]
    return {
        "pid": record.pid, "parent": ready["parent"], "epoch": record.owner_epoch,
        "exit_code": record.exit_proof.exit_code, "business": actual,
        **({"attempts_p07": attempts} if case == "partial" else {"before": held}),
    }


def report():
    browser = read("browser")
    scenario = browser["scenario"]
    views = browser["details"]
    cases = ["passed", "stop"] if scenario == "main" else [scenario]
    proof = {case: compare(case, views[case]) for case in cases}
    if scenario == "main":
        gap = views["gap"]
        assert gap["crawl_run_id"] == views["passed"]["crawl_run_id"]
        assert gap["acceptance_status"] == "UNKNOWN" and not gap["settled"]
        mirror = next(s for s in gap["delivery_summaries"] if s["sink_id"].endswith(".mirror"))
        assert mirror["coverage"]["covered"] == 9 and mirror["coverage"]["receipts"] == 10
        assert read("moved")["commit_id"] not in mirror["commit_ids"]
        assert read("moved")["commit_id"] in proof["passed"]["business"]["commits"][mirror["sink_id"]]
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == len(cases)
        assert conn.scalar(sa.select(sa.func.count()).select_from(execution)) == len(cases)
        stops = list(conn.scalars(sa.select(dispatch_outbox.c.execution_id).where(
            dispatch_outbox.c.action == "STOP"
        )))
        assert stops == ([views["stop"]["execution_id"]] if scenario == "main" else [])
        c = audit_log.c
        audit = [dict(row._mapping) for row in conn.execute(
            sa.select(c.id, c.role, c.action, c.decision, c.reason, c.result)
            .where(sa.or_(c.action == "run.stop", c.decision == "DENY")).order_by(c.id)
        )]
    assert {a["id"] for a in audit if a["decision"] == "DENY"} == {
        int(item["audit"]) for item in browser["denials"]
    }
    inputs = read("inputs")
    save("result", {
        "task": "SC-210", "batch": PREFIX, "status": "PASS",
        "environment": {k: inputs[k] for k in (
            "console_base", "strider_commit", "strider", "sample", "mysql", "redis",
            "python", "os", "arch",
        )},
        "containers": (OUTPUT / "containers.txt").read_text().splitlines(),
        "browser": browser, "worker_proof": proof, "stop_executions": stops, "audit": audit,
    })


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能禁用断言")
    {
        "seed": lambda: seed("SC-210"), "hold": hold, "barrier": barrier,
        "restore": restore, "release-stop": release_stop, "report": report,
    }[sys.argv[1]]()
