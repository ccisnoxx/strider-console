"""AC14：真实 Flask/HTTP、子进程绑定、磁盘滚动、断线续读与观测故障。"""

import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import asdict
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

from candidate import expected, expected_commit
from catalog.site import serve as website
from check_env import worker_env
from control import wait_until
from fixture import check_result, check_sample, observe, read_db, save
from redis import Redis
from sc112 import TOKENS, http, post, serve
from sc113 import REPORT, RUNS, cycle, initialize, platform, schema
from sc117_worker import REGISTRY
from strider.control import get_process_birth_time
from strider_console.api import create_app
from strider_console.manifest import OUTPUT_VERSION
from supervise import service


def log_path(row, **options):
    return f"runs/{row['crawl_run_id']}/logs?" + urlencode(
        {"execution_id": row["execution_id"], **options}
    )


def page(port, row, **options):
    response = http(port, log_path(row, **options))
    assert response["status"] == 200, response
    data = response["json"]
    assert data["owner_epoch"] == 1 and data["execution_id"] == row["execution_id"]
    assert "SC117_INVALID_MARKER" not in json.dumps(data)
    return data


@contextmanager
def sse(port, row, last=None, *, actor="main", status=200, **options):
    headers = {"Accept": "text/event-stream"}
    if actor:
        headers["Authorization"] = "Bearer " + TOKENS[actor]
    if last:
        headers["Last-Event-ID"] = last
    client = HTTPConnection("127.0.0.1", port, timeout=6)
    try:
        client.request("GET", "/api/v1/" + log_path(row, **options), headers=headers)
        with client.getresponse() as response:
            assert response.status == status, (response.status, status)
            if status == 200:
                assert response.getheader("Content-Type").startswith("text/event-stream")
                assert "no-store" in response.getheader("Cache-Control")
            yield response
    finally:
        client.close()


def frame(response):
    fields = {}
    while True:
        line = response.readline()
        assert line, "SSE 提前断开"
        if line.startswith(b":"):
            continue
        if line == b"\n":
            if not fields:
                continue
            data = json.loads(fields["data"])
            assert data["type"] == fields["event"] and data.get("cursor") == fields.get("id")
            assert "SC117_INVALID_MARKER" not in fields["data"]
            return data
        key, value = line.decode().rstrip("\n").split(": ", 1)
        fields[key] = value


def submit(port, name, case):
    reply = post(port, name, key=case, body='{"parameters":{"threads":1}}')
    assert reply["status"] == 202 and reply["json"]["decision"] == "ACCEPTED"
    RUNS[name] = reply
    row = platform(name)
    REPORT[case] = {
        k: row[k]
        for k in (
            "trigger_id",
            "crawl_run_id",
            "execution_id",
            "control_run_id",
            "runtime_run_id",
            "deployment",
            "namespace",
            "release",
            "claims",
        )
    }
    return row


@contextmanager
def running(row, site, work, mode):
    folder = work / mode
    folder.mkdir()
    env = worker_env(site, folder / "trace.jsonl") | {
        "CATALOG_MYSQL_DATABASE": schema("unknown" if mode == "broken" else "active"),
        "CATALOG_OBSERVE": "1",
        "CATALOG_SAMPLE_SECONDS": "0.4",
        "SC117_MODE": mode,
        "CONSOLE_LOG_ROOT": str(work / "logs"),
    }
    with subprocess.Popen([sys.executable, "-m", "sc117_worker", row["namespace"]], env=env) as sup:
        REPORT[mode]["supervisor_pid"] = sup.pid
        try:
            yield sup, folder
            assert sup.wait(timeout=20) == 0
        finally:
            site.release.set()
            for name in (
                "rotate",
                "expire",
                "fault",
                "recover",
                "continue",
                "resume_sampling",
                "writer_released",
            ):
                (folder / name).touch()
            sup.wait(timeout=30)


def record(row):
    with Redis(host="control") as client:
        return service(client, row["namespace"]).get_run(row["control_run_id"])


def verify_business(port, row, mode, site, folder):
    rec = record(row)
    assert rec.exit_proof.exit_code == 0 and rec.owner_epoch == 1
    os.environ["CATALOG_MYSQL_DATABASE"] = "catalog"
    actual = observe(site, folder / "trace.jsonl", row["runtime_run_id"])
    actual["result"] = rec.terminal_receipt["run_result"]
    check_sample(actual, "normal")
    check_result(actual, "normal")
    detail = http(port, "runs/" + row["crawl_run_id"])["json"]
    assert detail["exit_status"] == "VERIFIED" and detail["control_status"] == "succeeded"
    assert detail["acceptance_status"] == "PASSED" and not detail["held"], detail
    REPORT[mode].update(
        proof=asdict(rec.exit_proof),
        result=actual["result"],
        db=actual["db"],
        factory=sum(e["event"] == "factory" for e in actual["log"]),
        seed_batches=sum(e["event"] == "seed_batch" for e in actual["log"]),
        requests=len(actual["requests"]),
        acceptance=detail["acceptance_status"],
        held=detail["held"],
    )


def check_access(port, good, bad, cursor):
    codes = {}
    for actor in (None, "other", "stage", "project"):
        expected = 401 if actor is None else 404
        with sse(port, good, cursor, actor=actor, status=expected) as resp:
            codes[str(actor)] = resp.status
    for label, options, expected in (
        ("wrong_execution", {"execution_id": bad["execution_id"]}, 404),
        ("unknown_epoch", {"owner_epoch": 2}, 400),
        ("invalid_offset", {"cursor": cursor.rsplit(":", 1)[0] + ":1"}, 400),
        ("wrong_epoch", {"cursor": cursor.replace(":1:", ":2:", 1)}, 400),
        ("path", {"cursor": "../../other"}, 400),
    ):
        codes[label] = http(port, log_path(good, **options))["status"]
        assert codes[label] == expected, codes
    with sse(port, bad, cursor, status=400) as resp:
        codes["other_cursor"] = resp.status
    REPORT["access"] = codes


def check_rotation(port, good, bad, proc, folder, directory):
    def initial_frames():
        events = page(port, good)["events"]
        return {e["stream"] for e in events if e.get("message") == "[redacted]"} == {
            "stdout",
            "stderr",
        } and any(e.get("reason") == "line_too_long" for e in events)

    wait_until(initial_frames, proc, 8)
    before = page(port, good)["events"]
    assert b"SC117_INVALID_MARKER" not in (directory / "1.jsonl").read_bytes()
    with sse(port, good, limit=1) as resp:
        assert frame(resp) == before[0]
    first = before[0]["cursor"]
    check_access(port, good, bad, first)
    with sse(port, good, before[-1]["cursor"]) as resp:
        (folder / "rotate").touch()
        live = frame(resp)
    wait_until(
        lambda: any(e.get("message") == "catalog.product P10" for e in page(port, good)["events"]),
        proc,
        6,
    )
    after = page(port, good, cursor=first)["events"]
    assert after == page(port, good)["events"][1:]
    assert len(after) == len(before) - 1 + 18
    assert live == after[len(before) - 1] and live["message"] == "catalog.ready"
    assert len({event["cursor"].split(":")[2] for event in after}) >= 2
    with sse(port, good, first, limit=2, cursor=after[-1]["cursor"]) as resp:
        assert [frame(resp) for _ in after] == after
    REPORT["resume"] = {
        "last_event_id": first,
        "live": live,
        "resumed": [e["cursor"] for e in after],
        "before": before,
        "last": after[-1],
        "equal_to_json": True,
    }
    (folder / "expire").touch()
    wait_until(
        lambda: not (directory / "1.jsonl").exists() and (folder / "expire_sent").exists(),
        proc,
        6,
    )
    wait_until(
        lambda: page(port, good)["events"][-1].get("message") == "catalog.product P09",
        proc,
        6,
    )
    expired = page(port, good, cursor=first, limit=1)
    gap = expired["events"][0]
    assert gap["reason"] == "expired" and gap["cursor"].endswith(":0")
    retained = page(port, good, cursor=gap["cursor"])
    assert not retained["events"][0].get("reason")
    with sse(port, good, first) as resp:
        assert frame(resp) == gap and frame(resp) == retained["events"][0]
    REPORT["expired"] = {"gap": gap, "first_retained": retained["events"][0]}
    print("AC14：真实 SSE 断开跨段续读、过期起点和访问隔离通过", flush=True)


def check_storage(port, row, proc, folder, directory):
    # 使真实磁盘路径在下次轮转时不可达；测试进程不代写日志。
    archived = directory.with_name("temporarily-offline")
    directory.rename(archived)
    try:
        unreadable = page(port, row)
        assert unreadable["gap"] == "unavailable" and not unreadable["closed"]
        with sse(port, row) as resp:
            assert frame(resp)["reason"] == "unavailable"
        (folder / "fault").touch()
        wait_until((folder / "write_failed").exists, proc, 8)
    finally:
        archived.rename(directory)
    (folder / "recover").touch()

    def recovered():
        return any(e.get("reason") == "write_failed" for e in page(port, row)["events"])

    wait_until(recovered, proc, 6)
    rows = page(port, row)["events"]
    REPORT["storage"] = {
        "unreadable": unreadable["gap"],
        "gap": next(e for e in rows if e.get("reason") == "write_failed"),
    }
    assert REPORT["storage"]["gap"]["count"] > 0
    (folder / "continue").touch()


def pair(port, work):
    good = submit(port, "active", "normal")
    bad = submit(port, "unknown", "broken")
    cycle("send_pair")
    directory = work / "logs" / good["control_run_id"] / "1"
    with (
        website(slow=True) as site,
        website() as bad_site,
        running(good, site, work, "normal") as (proc, folder),
    ):
        with running(bad, bad_site, work, "broken") as (failed, other):
            wait_until((folder / "live").exists, proc, 18)
            wait_until((other / "importing").exists, failed, 18)
            cycle("both_live")
            first, second = record(good), record(bad)
            assert first.pid != second.pid and first.host_id == second.host_id
            for rec in (first, second):
                assert (
                    rec.owner_epoch == 1
                    and get_process_birth_time(rec.pid) == rec.process_birth_time
                )
                assert not rec.exit_proof and not rec.terminal_receipt
            REPORT["overlap"] = [
                {
                    "pid": r.pid,
                    "epoch": r.owner_epoch,
                    "run_id": r.run_id,
                    "birth": r.process_birth_time,
                }
                for r in (first, second)
            ]
            check_rotation(port, good, bad, proc, folder, directory)
            (other / "continue").touch()
        cycle("import_failed")
        rec = record(bad)
        assert rec.exit_proof.exit_code == 1 and not bad_site.requests
        os.environ["CATALOG_MYSQL_DATABASE"] = "catalog_unknown"
        assert not read_db(bad["runtime_run_id"])["rows"]
        broken = page(port, bad)
        assert broken["closed"] and any(
            e.get("message") == "Worker fatal error: ImportError" and e["stream"] == "stderr"
            for e in broken["events"]
        ), broken
        assert not any(e.get("message", "").startswith("catalog.product") for e in broken["events"])
        assert not any("fatal" in e.get("message", "") for e in page(port, good)["events"])
        assert get_process_birth_time(first.pid) == first.process_birth_time
        REPORT["broken"].update(proof=asdict(rec.exit_proof), logs=broken, requests=0)
        check_storage(port, good, proc, folder, directory)
        wait_until(site.arrived.is_set, proc, 10)
        wait_until((folder / "sampling_paused").exists, proc, 5)
        start = page(port, good)["events"]
        assert any(e["type"] == "metric" and e["sample"] == 1 for e in start)
        # 暂停第 2 槽的样本，跨过第 3 槽；此时 P05 的真实事务仍停在站点屏障。
        time.sleep(1.1)
        (folder / "resume_sampling").touch()
        wait_until(
            lambda: any(
                e.get("sample", 0) >= 4 and e["type"] == "metric"
                for e in page(port, good)["events"]
            ),
            proc,
            5,
        )
        samples = [
            e
            for e in page(port, good)["events"]
            if e["type"] == "metric" or e.get("reason") == "metrics_missing"
        ]
        lost = next(i for i, e in enumerate(samples) if e.get("reason") == "metrics_missing")
        assert samples[lost - 1]["sample"] == 1
        assert (
            samples[lost]["count"]
            == samples[lost + 1]["sample"] - samples[lost - 1]["sample"] - 1
            >= 2
        )
        assert "succeeded" not in samples[lost]
        REPORT["metrics"] = samples
        site.release.set()
    cycle("normal_complete")
    verify_business(port, good, "normal", site, folder)
    tail = page(port, good)
    assert tail["closed"] and tail["events"][-1]["type"] == "end"
    assert any(e.get("message") == "catalog.finished" for e in tail["events"])
    with sse(port, good, tail["next_cursor"], status=204):
        pass
    REPORT["normal"]["tail"] = tail["events"][-4:]
    files = list(directory.glob("*.jsonl"))
    assert len(files) == 5 and max(p.stat().st_size for p in files) <= 1024
    REPORT["normal"]["retained"] = {p.name: p.stat().st_size for p in files}
    print("AC14：工厂导入错误、存储缺口、采样中断及真实提交通过", flush=True)
    return good, tail


def pressure(port, work):
    row = submit(port, "active", "pressure")
    cycle("send_pressure")
    with website() as site, running(row, site, work, "pressure") as (proc, folder):
        wait_until((folder / "flood_sent").exists, proc, 15)
        wait_until((folder / "reaped").exists, proc, 15)
        assert (folder / "writer_stalled").exists() and not (folder / "writer_released").exists()
        cycle("pressure_complete")
        verify_business(port, row, "pressure", site, folder)
        pending = page(port, row)
        assert not pending["closed"] and not pending["events"] and "gap" not in pending
        (folder / "writer_released").touch()
    events = page(port, row)
    losses = [e for e in events["events"] if e.get("reason") == "backpressure"]
    assert events["closed"] and sum(e["count"] for e in losses) > 1900, events
    assert any(e["metrics_lost"] and e["stream"] == "stdout" for e in losses)
    REPORT["pressure"].update(
        queue_capacity=8,
        burst_lines=2048,
        burst_bytes=2048 * 2049,
        reaped_before_resume=True,
        gaps=losses,
    )
    print("AC14：真实日志积压，磁盘写者恢复前 Worker 已完成且通过业务验收", flush=True)


def main():
    initialize("SC-117", framework=expected(OUTPUT_VERSION), registry=REGISTRY)
    assert REPORT["environment"]["strider_commit"] == expected_commit("dc4055164aab6f190a328f3141da62f99e497bcf")
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        with serve(create_app()) as port:
            row, tail = pair(port, work)
            pressure(port, work)
        with serve(create_app()) as restarted:
            assert page(restarted, row) == tail
        REPORT["web_restart_identical"] = True
        for path in (work / "logs").rglob("*.jsonl"):
            assert b"SC117_INVALID_MARKER" not in path.read_bytes()
        REPORT["status"] = "PASS"
        save("result", REPORT)


if __name__ == "__main__":
    main()
