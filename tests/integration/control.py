"""G1a 旧创建接口只供本探针使用。调用者与故障观察者不共享返回值。"""

import os
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from catalog.site import serve
from check_env import FRAMEWORK, MANIFEST, REGISTRY, bindings, worker_env
from fixture import PREFIX, barrier, check_result, check_sample, logs, observe, save
from redis import Redis
from redis.exceptions import TimeoutError as RedisTimeout
from strider.control import AdminRunView, RunStatus
from strider_console.adapters.strider.preflight import preflight
from strider_console.manifest import parse_manifest
from supervise import service


def submit(create, name, parameters):
    try:
        record = create(name, parameters)
    except (TimeoutError, RedisTimeout):
        return {"state": "UNKNOWN", "control_run_id": None}
    return {"state": "CONFIRMED", "control_run_id": record.run_id}


def wait_until(condition, proc, timeout, *, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Supervisor 提前退出：{proc.returncode}")
        if condition():
            return
        time.sleep(interval)
    raise TimeoutError(f"等待 {condition.__name__} 超时")


@contextmanager
def independent_supervisor(namespace, env, directory):
    with subprocess.Popen(
        [sys.executable, "-m", "supervise", namespace], stdin=subprocess.PIPE, env=env
    ) as proc:
        try:
            wait_until((directory / "ready").exists, proc, 15)
            yield proc
        finally:
            proc.stdin.close()
            proc.wait(timeout=40)
    if proc.returncode:
        raise RuntimeError(f"Supervisor 退出异常：{proc.returncode}")


def stop_at_barrier(runs, proc, site, trace, run_id):
    try:
        info = barrier(site, run_id)
        info["requested_at"] = time.time()
        ack = runs.stop_run(run_id)
        info.update(accepted_at=time.time(), status=ack.status.value, exit_code=ack.exit_code)
        assert ack.status == RunStatus.STOPPING and ack.exit_code is None

        def worker_stopped_intake():
            return any(row["event"] == "stop" and row["graceful"] for row in logs(trace))

        # C1/SC-116 验证停止后立即放行的分支；20ms 的采样曾跨过 Sink 退回 P05
        # 的边界。SC-114 另在确认退回后放行，不能混用两种成功计数。
        wait_until(worker_stopped_intake, proc, 10, interval=0.001)
        before_release = runs.get_run(run_id)
        assert before_release.status == RunStatus.STOPPING and not before_release.terminal_receipt
        info["before_release"] = {
            "status": before_release.status.value,
            "receipt": bool(before_release.terminal_receipt),
            "exit_code": before_release.exit_code,
        }
        info["released_at"] = time.time()
        return info
    finally:
        site.release.set()


def trace_run(runs, proc, site, trace, entry, params, scenario):
    calls = []

    def send(name, parameters):
        # 注入点：真实 create_run 已向 Redis 写入并返回，尚未把响应传回调用者。
        call = {"sent_at": time.time()}
        calls.append(call)
        record = runs.create_run(name, parameters)
        call.update(id=record.run_id, returned_at=time.time(), status=record.status.value)
        if scenario == "lost":
            call["fault"] = "drop_after_create_before_client"
            raise TimeoutError("测试边界截断响应")
        return record

    probe = submit(send, entry.name, params)
    # 以下只属于隔离观察者；从注入点拿原始 ID，不从最近一次运行推断。
    run_id = calls[0]["id"]
    timeline = []
    stop = {}
    exit_file = trace.with_name("exit.jsonl")

    def finished():
        record = runs.get_run(run_id)
        view = {
            "status": record.status.value,
            "stage": record.activation_stage,
            "pid": record.pid,
            "epoch": record.owner_epoch,
            "receipt": bool(record.terminal_receipt),
        }
        if not timeline or timeline[-1]["view"] != view:
            timeline.append({"at": time.time(), "view": view})
        if scenario == "stop" and site.arrived.is_set() and not stop:
            stop.update(stop_at_barrier(runs, proc, site, trace, run_id))
        return record.status.is_terminal

    wait_until(finished, proc, 60)
    final = AdminRunView(runs.get_run(run_id))
    actual = observe(site, trace, run_id)
    receipt = final["terminal_receipt"]
    # 7bd66bc 可仅根据退出码补出控制终态，只有同一次 Worker 的回执能证明交付。
    result = None
    if (
        receipt
        and receipt.get("run_id") == run_id
        and receipt.get("owner_epoch") == final["owner_epoch"]
    ):
        result = receipt.get("run_result")
    actual.update(
        control=final,
        timeline=timeline,
        stop=stop,
        probe=probe,
        result=result,
        delivery=result["delivery_status"] if result else "unknown",
        exit_observations=logs(exit_file),
        observer_calls=calls,
        observer_run_ids=[rec.run_id for rec in runs.list_runs()],
        supervisor_pid=proc.pid,
        probe_pid=os.getpid(),
    )
    return actual


def verify(actual, scenario):
    control = actual["control"]
    run_id = control["run_id"]
    receipt = control["terminal_receipt"]
    assert actual["runtime_run_id"] == run_id
    assert actual["observer_run_ids"] == [run_id] and len(actual["observer_calls"]) == 1
    if scenario == "lost":
        assert actual["probe"] == {"state": "UNKNOWN", "control_run_id": None}
        assert actual["observer_calls"][0]["fault"] == "drop_after_create_before_client"
    else:
        assert actual["probe"] == {"state": "CONFIRMED", "control_run_id": run_id}
    assert control["execution_backend"] == "local_process"
    assert not control["termination_unverified"] and not control["launch_pending"]
    assert receipt and receipt["owner_epoch"] == control["owner_epoch"] > 0
    assert control["status"] == receipt["status"]
    assert control["status"] == {"fail": "failed", "stop": "stopped"}.get(scenario, "succeeded")
    (exit_event,) = actual["exit_observations"]
    assert exit_event["verified"] and exit_event["reason"] == "exited"
    assert exit_event["birth"] is not None
    assert (
        exit_event["pid"] == control["pid"] and exit_event["birth"] == control["process_birth_time"]
    )
    assert {e["pid"] for e in actual["log"]} == {control["pid"]}
    assert exit_event["supervisor_pid"] == actual["supervisor_pid"]
    assert len({actual["probe_pid"], actual["supervisor_pid"], control["pid"]}) == 3
    assert (
        exit_event["returncode"]
        == exit_event["exit_code"]
        == control["exit_code"]
        == receipt["exit_code"]
    )
    assert control["exit_code"] == (1 if scenario == "fail" else 0)
    assert any(e["view"]["status"] == "running" for e in actual["timeline"])
    assert control["parameters"]["threads"] == actual["preflight"]["actual"]["threads"]
    assert all(
        e["threads"] == control["parameters"]["threads"]
        for e in actual["log"] if e["event"] in ("factory", "ready")
    )
    check_sample(actual, scenario)
    if scenario == "no_receipt":
        assert actual["log"][-1]["event"] == "exit_before_receipt"
        assert "run_id" not in receipt and "run_result" not in receipt
        assert actual["result"] is None and actual["delivery"] == "unknown"
        return
    assert receipt.get("run_id") == run_id and receipt.get("run_result") == actual["result"]
    check_result(actual, scenario)
    assert actual["delivery"] == actual["result"]["delivery_status"]
    if scenario == "stop":
        stop = actual["stop"]
        worker_stop = next(e["at"] for e in actual["log"] if e["event"] == "stop" and e["graceful"])
        assert stop["blocked_at"] <= stop["requested_at"] <= stop["accepted_at"] <= stop["released_at"]
        assert stop["requested_at"] <= worker_stop <= stop["released_at"] <= exit_event["at"]
        assert stop["before_release"]["exit_code"] is None
        assert sorted(stop["before"]["receipts"] + ["P05"]) == actual["db"]["receipts"]


def run(name, scenario):
    namespace = f"{PREFIX}-{name}"
    entry = parse_manifest(MANIFEST, framework_version=FRAMEWORK).spiders["catalog_list"]
    params = entry.resolve({"threads": 1} if scenario == "stop" else {})
    with (
        TemporaryDirectory() as tmp,
        serve(fail="P07" if scenario == "fail" else None, slow=scenario == "stop") as site,
    ):
        directory = Path(tmp)
        trace = directory / "worker.jsonl"
        env = worker_env(site, trace)
        if scenario == "no_receipt":
            env["C1_EXIT_BEFORE_RECEIPT"] = "1"
        checked = preflight(entry, params, registry=REGISTRY, bindings=bindings(), env=env, framework_version=FRAMEWORK)
        assert not site.requests and checked["actual"]["seeded"] == 0
        trace.rename(directory / "preflight.jsonl")
        with Redis(host="control", decode_responses=True) as client:
            runs = service(client, namespace)
            with independent_supervisor(namespace, env, directory) as proc:
                actual = trace_run(runs, proc, site, trace, entry, params, scenario)
        actual.update(namespace=namespace, preflight=checked)
        save(name, actual)
        verify(actual, scenario)
        print(
            f"{name} PASS | {actual['control']['run_id']} | submit={actual['probe']['state']} "
            f"| observed_delivery={actual['delivery']}", flush=True
        )


def main():
    run("B01", "normal")
    run("B02-fail", "fail")
    run("B02-stop", "stop")
    run("B02-no-receipt", "no_receipt")
    run("B03", "lost")
