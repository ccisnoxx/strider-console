"""SC-206：边运行边采样，实际控制/结算失败，对独立 HTTP 接收端核对状态跃迁。"""

import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

import sqlalchemy as sa
from candidate import expected
from catalog.site import serve
from check_env import worker_env
from control import wait_until
from fixture import save
from sc112 import listen
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, initialize, platform, process
from sc118 import run
from sc118_worker import REGISTRY
from sc201 import HTTP, SECRETS, accounts, call, seed, start, submit
from sc204 import detail, pinned
from strider_console.api import create_app
from strider_console.manifest import OUTPUT_VERSION
from strider_console.models import alert_notification, alert_state, audit_log, job
from strider_console.services import alerts


@contextmanager
def receiver():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/alerts" and self.headers["Content-Type"] == "application/json"
            item = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Idempotency-Key"] == item["event_id"]
            # 只有首条交付故障拒签一次，其余原因不能跟着阻塞。
            code = (
                503
                if item["reason"] == "delivery_abnormal"
                and not any(r["http"] == 503 for r in received)
                else 204
            )
            received.append({"http": code, **item})
            self.send_response(code)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}/alerts"
        os.environ["CONSOLE_ALERT_WEBHOOK"] = url
        try:
            yield alerts.Webhook(url), received
        finally:
            del os.environ["CONSOLE_ALERT_WEBHOOK"]
            server.shutdown()
            thread.join()


@contextmanager
def advance(seconds):
    with ENGINE.connect() as conn:
        moment = conn.scalar(sa.select(sa.func.utc_timestamp())) + timedelta(seconds=seconds)
    with pinned(ENGINE, moment.isoformat() + "Z"):
        yield


def parallel(operation):
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(operation, [ENGINE, ENGINE]))


def metrics(port, row, actor="reader", status=200, **opts):
    path = f"runs/{row['crawl_run_id']}/metrics?"
    return call(
        port, actor, path + urlencode({"execution_id": row["execution_id"], **opts}), status=status
    )


def check_samples(port, row, folder, site, supervisor):
    wait_until(site.arrived.is_set, supervisor, 15)
    assert site.waiting_run == row["runtime_run_id"]
    wait_until((folder / "sampling_paused").exists, supervisor, 8)
    cycle("activated")
    assert detail(port, row)["control_status"] == "running"
    first = metrics(port, row)
    assert first["execution_id"] == row["execution_id"] and first["owner_epoch"] == 1
    assert first["events"][0]["sample"] == 1 and first["events"][0]["success_ratio"] is None
    assert not first["closed"]
    for actor, status in ((None, 401), ("stage_ops", 404), ("books_ops", 404)):
        metrics(port, row, actor, status)
    metrics(port, row, status=400, owner_epoch=2)
    metrics(port, row, status=404, execution_id="outside")
    metrics(port, row, status=400, limit=201)
    time.sleep(0.35)
    (folder / "resume_sampling").touch()
    cursor = first["next_cursor"]
    wait_until(
        lambda: any(e["type"] == "metric" for e in metrics(port, row, cursor=cursor)["events"]),
        supervisor,
        5,
    )
    resumed = metrics(port, row, cursor=cursor)
    gap, sample = resumed["events"][:2]
    assert gap["reason"] == "metrics_missing" and gap["count"] >= 3
    assert sample["sample"] == 2 + gap["count"]
    assert sample["succeeded"] == 4 and sample["success_ratio"] == 1.0
    assert sample["processing"] == 1 and sample["ready"] == 5
    assert sample["sinks"] > 0 and sample["sink_circuits"] == sample["sink_failed"] == 0
    assert sample["events_pending"] == sample["events_leased"] == sample["events_dead"] == 0
    assert all(e["type"] in ("metric", "gap") for e in resumed["events"])
    REPORT["metrics"] = {"first": first, "gap": gap, "resumed": sample}
    site.release.set()
    wait_until((folder / "receipt").exists, supervisor, 15)
    cycle("receipt")
    assert detail(port, row)["exit_status"] == "UNVERIFIED"
    cycle("receipt_again")


def active(port, work, hook, received):
    row = submit(port, "ops", "active")
    metrics(port, row, status=409)
    cycle("queue")
    assert not received
    with advance(62):
        parallel(alerts.scan)
        parallel(hook.deliver)
    assert [e["reason"] for e in received] == ["start_overdue"]
    (work / "hold").touch()
    with serve(slow=True) as site:
        env = worker_env(site, work / "trace.jsonl") | {
            "CATALOG_MYSQL_DATABASE": "catalog",
            "CONSOLE_LOG_ROOT": os.environ["CONSOLE_LOG_ROOT"],
            "CATALOG_OBSERVE": "1",
            "CATALOG_SAMPLE_SECONDS": "0.1",
            "SC118_RISKS": "monitor",
        }
        with subprocess.Popen(
            [sys.executable, "-m", "sc118_worker", "control", row["namespace"]],
            env=env,
        ) as supervisor:
            try:
                check_samples(port, row, work, site, supervisor)
            finally:
                site.release.set()
                (work / "resume_sampling").touch()
                (work / "exit").touch()
                supervisor.wait(timeout=45)
            assert supervisor.returncode == 0 and (work / "reaped").exists()
            REPORT["active_supervisor"] = supervisor.pid
    tail = metrics(port, row, cursor=REPORT["metrics"]["resumed"]["cursor"])
    assert tail["closed"] and tail["events"][-1]["type"] == "end"
    routes = deepcopy(ROUTES)
    routes["active_42"]["catalog"]["mysql"]["database"] = "catalog_claim"
    cycle("mismatch", routes=routes)
    wrong = detail(port, row)
    assert wrong["exit_status"] == "VERIFIED" and wrong["acceptance_status"] == "UNKNOWN"
    assert "catalog_binding_mismatch" in wrong["risks"]
    assert received[-1]["http"] == 503
    cycle("still_wrong", routes=routes)
    cycle("restore")
    restored = detail(port, row)
    assert (
        restored["acceptance_status"] == "PASSED" and restored["business"]["committed_count"] == 10
    )
    assert received[-1]["http"] == 503  # 未签收的故障不能被恢复超车
    with advance(32):
        parallel(hook.deliver)
    assert received[-3]["event_id"] == received[-2]["event_id"]
    assert [e["transition"] for e in received[-2:]] == ["firing", "resolved"]
    REPORT["active"] = {"wrong": wrong, "restored": restored}
    print("逾期、激活、缺样、未确认退出、交付未知、恢复、503 有序重试通过", flush=True)


def failed(port, work):
    row = submit(port, "ops", "unknown")
    cycle("fail_send")
    with run(work, "mixed", row):
        pass

    # 实际留下一件不确定写入与一条待投事件，Worker 退出码 1。
    def signed():
        # 等到两个 204 都在平台提交后才结束进程，不把收到请求误当作已确认。
        with ENGINE.connect() as conn:
            return (
                conn.scalar(
                    sa.select(sa.func.count())
                    .select_from(alert_notification)
                    .where(
                        alert_notification.c.job_id == "unknown",
                        alert_notification.c.sent_at.is_not(None),
                    )
                )
                == 2
            )

    with process("watch", "live") as loop:
        try:
            wait_until(signed, loop, 12)
        finally:
            loop.terminate()
    cycle("again")
    failure = detail(port, row)
    assert failure["control_status"] == "failed" and failure["exit_code"] == 1
    assert failure["delivery_status"] == "uncertain" and len(failure["held"]) == 3
    assert failure["run_result"]["uncertain"] == failure["run_result"]["pending_events"] == 1
    # 原目标仍处隔离中；同一作业改用另一个已预检的独立目标。
    with ENGINE.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "unknown").values(deployment_id="claim_42", revision=2)
        )
    reply = start(port, "ops", "unknown", key="recovered")
    assert reply["decision"] == "ACCEPTED"
    RUNS["unknown"] = {"json": reply}
    recovery = platform("unknown")
    cycle("retry_send")
    with run(work, "recovery", recovery):
        pass
    cycle("recovered")
    calls = cycle("late_old_observation")
    assert any(c.get("run_id") == row["control_run_id"] for c in calls)
    healthy = detail(port, recovery)
    assert healthy["acceptance_status"] == "PASSED" and healthy["business"]["committed_count"] == 10
    assert len(detail(port, row)["held"]) == 3
    metrics(port, recovery, status=400, cursor=REPORT["metrics"]["resumed"]["cursor"])
    REPORT["failed"] = {"mixed": failure, "recovery": healthy}
    print("同作业持续失败、再运行恢复、旧目标继续隔离通过", flush=True)


def evidence(received):
    ok = [e for e in received if e["http"] == 204]
    assert len(ok) == len({e["event_id"] for e in ok}) == 10 and len(received) == 11
    expected = {
        "active": ["start_overdue", "exit_unverified", "delivery_abnormal"],
        "unknown": ["run_failed", "delivery_abnormal"],
    }
    for name, reasons in expected.items():
        for reason in reasons:
            events = [e for e in ok if e["reason"] == reason and e["job_id"] == name]
            assert [e["transition"] for e in events] == ["firing", "resolved"]
            assert all(e["project_id"] == "catalog" and e["environment"] == "test" for e in events)
    with ENGINE.connect() as conn:
        REPORT["migration"] = conn.scalar(sa.text("select version_num from alembic_version"))
        notices = conn.execute(
            sa.select(alert_notification).order_by(alert_notification.c.id)
        ).all()
        assert len(notices) == len(ok) and all(n.sent_at for n in notices)
        assert sum(n.attempts for n in notices) == len(received)
        states = {r.job_id: r.conditions for r in conn.execute(sa.select(alert_state))}
        assert all(not c["active"] for s in states.values() for c in s.values())
        assert states["unknown"]["run_failed"]["generation"] == 2
        denied = [r[5] for r in HTTP if "/metrics" in r[2] and r[4] in (401, 403, 404)]
        actions = conn.scalars(
            sa.select(audit_log.c.action).where(audit_log.c.id.in_(denied))
        ).all()
        assert len(denied) == len(actions) == 4 and "metrics.read" in actions
    REPORT["signed"] = [
        {
            "id": n.id,
            "event_id": n.payload["event_id"],
            "attempts": n.attempts,
            "sent_at": n.sent_at.isoformat() + "Z",
        }
        for n in notices
    ]
    assert {n["event_id"] for n in REPORT["signed"]} == {e["event_id"] for e in ok}
    REPORT.update(task="SC-206", status="PASS", received=received, states=states, http=HTTP)
    assert all(secret not in json.dumps(REPORT) for secret in SECRETS)
    save("result", REPORT)


def main():
    initialize("SC-206", framework=expected(OUTPUT_VERSION), registry=REGISTRY)
    seed()
    with TemporaryDirectory() as tmp, receiver() as (hook, received):
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        with listen(create_app()) as port:
            accounts(port)
            active(port, work, hook, received)
            failed(port, work)
        evidence(received)


if __name__ == "__main__":
    main()
