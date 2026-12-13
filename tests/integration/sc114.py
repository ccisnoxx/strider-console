"""SC-114：用真实 HTTP、派发子进程、独立 Supervisor 和事务屏障控制竞态。"""

import json
import os
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa
from candidate import FINAL_VERSION
from catalog.site import serve
from check_env import worker_env
from control import independent_supervisor, wait_until
from fixture import barrier, check_result, check_sample, logs, observe, save
from redis import Redis
from sc113 import (
    ENGINE,
    REPORT,
    ROUTES,
    RUNS,
    api,
    cycle,
    initialize,
    platform,
    process,
    request,
    schema,
)
from strider.queue import RedisLeaseQueue
from strider_console.manifest import DISPATCH_VERSION, OUTPUT_VERSION
from strider_console.models import (
    dispatch_outbox,
    execution,
    job,
    resource_claim,
    run_event,
)
from strider_console.services.resources import job_slot
from supervise import service


def http(proc, op, **options):
    proc.stdin.write(json.dumps((op, options)) + "\n")
    proc.stdin.flush()
    return json.loads(proc.stdout.readline())


def begin(proc, name, case):
    reply = http(proc, "submit", name=name, key=case, body='{"parameters":{"threads":1}}')
    assert reply["status"] == 202 and reply["json"]["decision"] == "ACCEPTED", reply
    RUNS[name] = reply
    row = platform(name)
    assert row["phase"] == "PENDING" and row["parameters"] == {"threads": 1}
    REPORT[case] = {"initial": row, "job": name, "timeline": []}
    return row


def stop(proc, row, *, pair=False, actor="main", body="{}"):
    path = "runs/" + row["crawl_run_id"] + "/stop"
    return http(proc, "pair" if pair else "stop", path=path, actor=actor, body=body)


def resume(proc):
    proc.stdin.write("continue\n")
    proc.stdin.flush()


def state(case, point, *, released=False, compute_only=False):
    row = REPORT[case]["initial"]
    eid = row["execution_id"]
    rid = row["control_run_id"]
    with ENGINE.connect() as conn:
        worker = conn.execute(sa.select(execution).where(execution.c.id == eid)).one()
        actions = conn.execute(
            sa.select(dispatch_outbox).where(dispatch_outbox.c.execution_id == eid)
        ).all()
        events = dict(
            conn.execute(
                sa.select(run_event.c.event_key, run_event.c.payload).where(
                    run_event.c.execution_id == eid
                )
            ).all()
        )
        claims = platform_by_id(conn, row["crawl_run_id"])
    expected = {} if released else row["claims"].copy()
    if compute_only:
        expected.pop(job_slot(REPORT[case]["job"]))
    assert claims == expected, (case, point, claims, expected)
    assert len(actions) == len({a.action for a in actions}) and all(
        a.request_digest == row["digest"] for a in actions
    )
    with Redis(host="control") as client:
        svc = service(client, row["namespace"])
        record = svc.get_run(rid)
        commands = {}
        for action in ("start", "stop"):
            status = svc.command_queue.get_command_status(f"cmd_{action}_{rid}")
            commands[action] = status.value if status else None
    observed = {
        "point": point,
        "at": time.time(),
        "desired": worker.desired_state,
        "status": worker.control_status,
        "exit": worker.exit_status,
        "epoch": worker.owner_epoch,
        "claims": len(claims),
        "commands": commands,
        "control": record.status.value if record else None,
        "stage": record.activation_stage if record else None,
        "pid": record.pid if record else None,
        "control_epoch": record.owner_epoch if record else None,
        "actions": {
            a.action: {
                "id": a.id,
                "phase": a.phase,
                "epoch": a.claim_epoch,
                "observation": (a.confirmation or {}).get("status"),
                "reason": (a.confirmation or {}).get("reason"),
            }
            for a in actions
        },
    }
    REPORT[case]["timeline"].append(observed)
    REPORT[case]["events"] = events
    return observed


def platform_by_id(conn, run_id):
    return dict(
        conn.execute(
            sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                resource_claim.c.crawl_run_id == run_id
            )
        ).all()
    )


def calls(case, method):
    row = REPORT[case]["initial"]
    return [
        call
        for step in REPORT["steps"].values()
        for call in step["calls"]
        if call["event"] == method and call["run_id"] == row["control_run_id"]
    ]


def accept(proc, case):
    row = REPORT[case]["initial"]
    replies = stop(proc, row, pair=True)
    REPORT[case]["stop"] = replies
    assert all(
        r["status"] == 202
        and r["json"]["desired_state"] == "STOP"
        and r["json"]["exit_status"] == "PENDING"
        for r in replies
    )
    accepted = state(case, "accepted")
    assert accepted["desired"] == "STOP" and accepted["exit"] == "PENDING"
    assert accepted["actions"]["STOP"]["phase"] == "PENDING"
    assert accepted["commands"]["stop"] is None
    return accepted


def ac06_unstarted(proc):
    for case in ("pending", "claimed"):
        row = begin(proc, "active", case)
        if case == "pending":
            denied = {
                str(actor): stop(proc, row, actor=actor)["status"]
                for actor in (None, "other", "project", "stage")
            }
            denied["override"] = stop(proc, row, body='{"control_run_id":"other"}')["status"]
            assert list(denied.values()) == [401, 404, 404, 404, 400]
            assert platform("active") == row
            REPORT[case]["rejected_http"] = denied
            replies = stop(proc, row, pair=True)
        else:
            with process("old_claim", "claim") as sender:
                held = state(case, "held")
                assert held["actions"]["START"]["phase"] == "CLAIMED"
                replies = stop(proc, row, pair=True)
                resume(sender)
        REPORT[case]["stop"] = replies
        assert sorted(r["status"] for r in replies) == [200, 202]
        assert replies[0]["json"] == replies[1]["json"]
        request(proc, "active", replay=True)
        cycle("retry_" + case)
        after = state(case, "after_rescan", released=True)
        assert after["desired"] == "STOP" and after["exit"] == "NOT_STARTED"
        assert list(after["actions"]) == ["START"]
        assert after["actions"]["START"]["phase"] == "CANCELLED"
        assert after["actions"]["START"]["epoch"] == (0 if case == "pending" else 2)
        assert REPORT[case]["events"]["not_started"]["released"] == row["claims"]
        assert not after["control"] and not any(after["commands"].values())
        assert not calls(case, "create_run_once") and not calls(case, "stop_run")
    # 同一业务目标连续复用，只有上一代未曾发送才允许重新受理。
    for key in row["claims"].keys() & REPORT["pending"]["initial"]["claims"].keys():
        assert row["claims"][key] == 2
    print("AC06：未领取、已领取均撤销，旧票据放行后没有启动", flush=True)


def ac06_inflight(proc, *, quota=False):
    case, name = ("quota_cancel", "active") if quota else ("late", "switch")
    row = begin(proc, name, case)
    routes = deepcopy(ROUTES)
    if quota:
        routes["active_42"]["max_active_runs"] = 0
    with process(case, "before", routes=routes) as sender:
        accepted = accept(proc, case)
        assert accepted["actions"]["START"]["phase"] == "SENDING"
        if not quota:
            with ENGINE.begin() as conn:
                conn.execute(
                    job.update()
                    .where(job.c.id == name)
                    .values(deployment_id="switch_43", revision=2)
                )
            routes["switch_42"]["ready"] = False
        cycle(case + "_empty", routes=routes)
        missing = state(case, "not_found")
        assert missing["actions"]["START"]["reason"] == "not_found"
        assert missing["actions"]["STOP"]["phase"] == "UNKNOWN"
        assert not missing["control"] and not any(missing["commands"].values())
        assert stop(proc, row)["status"] == 202
        resume(sender)
    cycle(case + "_restart", routes=routes)
    after = state(case, "after_sender", released=quota)
    assert after["actions"]["STOP"]["id"] == accepted["actions"]["STOP"]["id"]
    assert len(calls(case, "create_run_once")) == 1
    if quota:
        assert after["actions"]["START"]["phase"] == "REJECTED"
        assert after["actions"]["STOP"]["phase"] == "CANCELLED"
        assert after["exit"] == "NOT_STARTED" and not after["control"]
        assert not calls(case, "stop_run")
        return
    assert after["actions"]["START"]["phase"] == after["actions"]["STOP"]["phase"] == "CONFIRMED"
    assert after["control"] == after["status"] == "stopping"
    assert after["commands"] == {"start": "pending", "stop": "pending"}
    assert len(calls(case, "stop_run")) == 1
    assert all(
        c["namespace"] == row["namespace"]
        for method in ("get_run", "stop_run")
        for c in calls(case, method)
    )
    with Redis(host="control43") as client:
        other = service(client, routes["switch_43"]["namespace"])
        assert not other.list_runs() and not other.command_queue.stats().pending
    with supervised(case, name, "queued"):
        pass
    assert not REPORT["workers"][case]["factory"]
    print("AC06：空读保留四项占用，迟到创建只追停原实例；明确配额拒绝可撤销", flush=True)


@contextmanager
def supervised(case, name, scenario):
    row = REPORT[case]["initial"]
    rid = row["control_run_id"]
    os.environ["CATALOG_MYSQL_DATABASE"] = schema(name)
    with TemporaryDirectory() as tmp, serve(slow=scenario in ("grace", "timeout", "race")) as site:
        directory = Path(tmp)
        trace = directory / "worker.jsonl"
        env = worker_env(site, trace) | {"SC114_SCENARIO": scenario}
        with (
            independent_supervisor(row["namespace"], env, directory) as proc,
            Redis(host="control") as client,
        ):
            svc = service(client, row["namespace"])
            try:
                yield proc, site, trace, svc
            finally:
                (directory / "proceed").touch()
                site.release.set()
            wait_until(lambda: svc.get_run(rid).status.is_terminal, proc, 40)
            final = svc.get_run(rid)
            assert final.request_digest == row["digest"]
        outcome = observe(site, trace, rid)
        receipt = final.terminal_receipt or {}
        outcome["result"] = receipt.get("run_result")
        if outcome["result"] is not None:
            assert receipt["run_id"] == rid and receipt["owner_epoch"] == final.owner_epoch
        exits = logs(directory / "exit.jsonl")
        backend = logs(directory / "backend.jsonl")
        if scenario != "queued":
            (exit_event,) = exits
            assert exit_event["verified"] and exit_event["pid"] == final.pid
            assert (
                exit_event["birth"] == final.process_birth_time
                and exit_event["supervisor_pid"] == proc.pid
            )
            assert exit_event["exit_code"] == final.exit_code == exit_event["returncode"]
            assert {e["pid"] for e in backend} == {final.pid}
        else:
            assert not exits and not backend and not final.pid
        save(case, outcome)
        REPORT["workers"][case] = {
            "backend": backend,
            "exit": exits,
            "supervisor": proc.pid,
            "status": final.status.value,
            "exit_code": final.exit_code,
            "owner": final.owner_epoch,
            "factory": sum(e["event"] == "factory" for e in outcome["log"]),
            "seed_batches": sum(e["event"] == "seed_batch" for e in outcome["log"]),
            "stop_events": [e for e in outcome["log"] if e["event"] == "stop"],
            "requests": [k for _, k, _ in site.requests],
            "db": outcome["db"],
            "queue": outcome["stats"],
            "outbox": outcome["outbox"],
            "result": outcome["result"],
        }
        if scenario in ("queued", "handshake"):
            assert final.status.value == "stopped"
            assert not site.requests and not outcome["log"] and not outcome["db"]["rows"]
            assert not any(e["event"] == "activate" for e in backend)
        elif scenario in ("normal", "race"):
            check_sample(outcome, "normal")
            check_result(outcome, "normal")
            assert final.status.value == "succeeded"
    cycle(case + "_final")
    if REPORT["environment"]["strider"] in (OUTPUT_VERSION, FINAL_VERSION):
        complete = scenario in ("normal", "race", "queued")
        after = state(case, "after_reap", released=complete, compute_only=not complete)
        assert after["exit"] == ("NOT_STARTED" if scenario == "queued" else "VERIFIED")
        if scenario != "queued":
            assert final.exit_proof and final.exit_proof.pid == exit_event["pid"]
            assert final.exit_proof.exit_code == exit_event["exit_code"]
            assert final.exit_proof.owner_epoch == after["epoch"]
    else:
        after = state(case, "after_reap")
        assert after["exit"] == "PENDING"
    assert after["control"] == after["status"] == final.status.value
    assert after["commands"]["start"] == "acked"
    if after["desired"] == "STOP":
        assert after["actions"]["STOP"]["phase"] == "CONFIRMED"
        assert after["commands"]["stop"] == (None if scenario == "race" else "acked")


def stop_retry(proc):
    row = begin(proc, "conflict", "retry")
    cycle("retry_start")
    accept(proc, "retry")
    calls_before = cycle("retry_lost", "lost_lookup")
    assert sum(c["event"] == "skip_stop_lookup" for c in calls_before) == 1
    failed = state("retry", "lookup_timeout")
    assert failed["actions"]["STOP"]["phase"] == "UNKNOWN"
    assert failed["actions"]["STOP"]["reason"] == "control_unavailable"
    assert failed["control"] == "queued" and not failed["commands"]["stop"]
    recovered = cycle("retry_recover")
    assert [e["event"] for e in recovered if e.get("run_id") == row["control_run_id"]][:3] == [
        "get_run",
        "get_run",
        "stop_run",
    ]
    after = state("retry", "after_recheck")
    assert after["actions"]["STOP"]["epoch"] == 2
    assert after["control"] == "stopping" and len(calls("retry", "stop_run")) == 1
    with supervised("retry", "conflict", "queued"):
        pass


def ac07(proc):
    case = "handshake"
    row = begin(proc, "claim", case)
    cycle("handshake_start")
    with supervised(case, "claim", case) as (supervisor, _, trace, svc):
        wait_until(lambda: logs(trace.with_name("backend.jsonl")), supervisor, 15)
        ready = state(case, "ready")
        assert ready["control"] == "running" and ready["stage"] == "claimed"
        accept(proc, case)
        cycle("handshake_stop")
        seen = state(case, "before_activation")
        assert seen["control"] == "stopping" and seen["exit"] == "PENDING"
        assert not logs(trace)
        trace.with_name("proceed").touch()
    assert len(calls(case, "stop_run")) == 1
    assert stop(proc, row)["status"] == 200

    case = "completed"
    row = begin(proc, "pending", case)
    cycle("completed_start")
    with supervised(case, "pending", "normal"):
        pass
    settled = REPORT["environment"]["strider"] in (OUTPUT_VERSION, FINAL_VERSION)
    original = state(case, "before_late_stop", released=settled)
    reply = stop(proc, row)
    REPORT[case]["stop"] = reply
    assert reply["status"] == 200 and reply["json"]["control_status"] == "succeeded"
    after = state(case, "late_stop", released=settled)
    assert original["actions"] == after["actions"] and after["desired"] == "RUN"
    assert not calls(case, "stop_run") and "STOP" not in after["actions"]

    # 目标已改为 STOP，但控制端的自然结束先于 stop_run 的条件转换。
    case = "race"
    row = begin(proc, "quota", case)
    cycle("race_start")
    with supervised(case, "quota", case) as (supervisor, site, _, svc):
        barrier(site, row["control_run_id"])
        accept(proc, case)
        with process("race_stop", "before_stop") as pending:
            site.release.set()
            wait_until(
                lambda: svc.get_run(row["control_run_id"]).status.is_terminal, supervisor, 10
            )
            assert state(case, "won_by_success")["control"] == "succeeded"
            resume(pending)
    assert stop(proc, row)["json"]["control_status"] == "succeeded"
    assert len(calls(case, "stop_run")) == 1
    print("AC07：READY 后先停止，工厂与投种均为零；两种迟到停止均保留成功", flush=True)


def ac08(proc, timeout):
    case, name = ("timeout", "active") if timeout else ("grace", "unknown")
    row = begin(proc, name, case)
    cycle(case + "_start")
    rid = row["control_run_id"]
    with supervised(case, name, case) as (supervisor, site, trace, svc):
        info = barrier(site, rid)
        REPORT[case]["barrier"] = info
        accepted = accept(proc, case)
        assert accepted["control"] == "running"
        if timeout:
            cycle("timeout_stop")
        else:
            # STOP 已发布而本地尚未写确认。重启只能查回，不得产生第二条 STOP。
            with process("stop_crash", "after_stop") as sender:
                assert state(case, "after_publish")["actions"]["STOP"]["phase"] == "SENDING"
                sender.kill()
            cycle("recover_stop")
        wait_until(
            lambda: any(e["event"] == "stop" and e["graceful"] for e in logs(trace)), supervisor, 8
        )
        current = svc.get_run(rid)
        assert current.status.value == "stopping" and not current.terminal_receipt
        assert current.exit_code is None
        before = state(case, "blocked_stopping")
        assert before["actions"]["STOP"]["phase"] == "CONFIRMED"
        assert before["status"] == "stopping" and before["exit"] == "PENDING"
        # 停止时事务仍未提交。等队列实际退回 P05，再决定是否放行写入，
        # 不能用 C1 立即放行样本的 succeeded 数代替 MySQL 读回值。
        queue = RedisLeaseQueue(f"catalog_list:{rid}", host="queue")
        try:
            wait_until(lambda: queue.get_request_state("P05") == "delayed", supervisor, 5)
            info["delayed_at"] = time.time()
        finally:
            queue.close()
        if timeout:
            wait_until(lambda: svc.get_run(rid).status.is_terminal, supervisor, 10)
            assert not site.release.is_set()
        info["released_at"] = time.time()
        site.release.set()
    actual = REPORT["workers"][case]
    assert len(calls(case, "stop_run")) == 1
    assert actual["factory"] == actual["seed_batches"] == 1
    assert actual["status"] == "stopped"
    assert actual["stop_events"][0]["at"] >= info["blocked_at"]
    assert info["before"]["receipts"] == ["P01", "P02", "P03", "P04"]
    assert actual["requests"] == ["P01", "P02", "P03", "P04", "P05"]
    assert actual["queue"]["ready"] == 5 and actual["queue"]["delayed"] == 1
    assert not any(actual["queue"][k] for k in ("processing", "dead", "uncertain"))
    db = actual["db"]
    assert not db["extra"] and not db["mismatch"] and not db["duplicates"]
    assert [k for k, _ in db["rows"]] == db["receipts"]
    if timeout:
        assert actual["exit_code"] == -9 and actual["result"] is None
        assert actual["backend"][-1]["reason"] == "sigkill"
        assert actual["exit"][0]["at"] <= info["released_at"]
        assert actual["db"] == info["before"]
        actual["risks"] = ["forced_exit", "missing_run_result", "queue_not_empty"]
    else:
        assert actual["exit_code"] == 0 and actual["backend"][-1]["reason"] == "sigterm"
        assert actual["exit"][0]["at"] >= info["released_at"]
        assert actual["db"]["receipts"] == info["before"]["receipts"] + ["P05"]
        assert actual["result"]["execution_status"] == "stopped"
        assert actual["result"]["delivery_status"] == "incomplete"
        assert actual["result"]["succeeded"] == 4
        actual["risks"] = ["delivery.incomplete", "queue_not_empty", "succeeded_count_conflict"]
    blocked = http(proc, "submit", name=name, key="replacement")
    if REPORT["environment"]["strider"] in (OUTPUT_VERSION, FINAL_VERSION):
        view = http(proc, "detail", path="runs/" + row["crawl_run_id"])["json"]
        assert view["exit_code"] == actual["exit_code"] and view["exit_status"] == "VERIFIED"
        assert view["business"]["committed_count"] == len(db["rows"])
        assert view["acceptance_status"] == "FAILED" and not view["settled"]
        assert {h["kind"] for h in view["held"]} == {"queue", "outbox", "sink"}
        risks = {"queue.delayed", "queue.ready", "control.stopped", "products.missing"}
        if timeout:
            risks.update(("missing_run_result", "nonzero_exit"))
            assert view["delivery_status"] == "unknown"
        else:
            risks.update(("succeeded_count_conflict", "delivery.incomplete"))
        assert risks <= set(view["risks"]), view["risks"]
        REPORT[case]["detail"] = view
        assert blocked["json"]["reason"] == "resource_busy"
    assert (
        blocked["json"]["decision"] == ("BLOCKED" if REPORT["environment"]["strider"] in (OUTPUT_VERSION, FINAL_VERSION) else "SKIPPED")
        and blocked["json"]["blocked_by"] == row["crawl_run_id"]
    )
    REPORT[case]["replacement"] = blocked
    print(
        f"AC08 {case}：退出码 {actual['exit_code']}，已提交 {actual['db']['receipts']}，仍阻止替代运行",
        flush=True,
    )


def main(framework=DISPATCH_VERSION):
    initialize("SC-114", framework=framework)
    with api() as proc:
        ac06_unstarted(proc)
        ac06_inflight(proc, quota=True)
        ac06_inflight(proc)
        stop_retry(proc)
        ac07(proc)
        ac08(proc, False)
        ac08(proc, True)
    REPORT["status"] = "PASS"
    save("result", REPORT)


if __name__ == "__main__":
    from candidate import expected

    main(expected(DISPATCH_VERSION))
