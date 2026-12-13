"""SC-207：从空环境发布同一镜像，分别验证 Redis、内存和丢失现场三个真实运行。"""

import json
import os
import secrets
import time
from http.client import HTTPConnection
from pathlib import Path

import sqlalchemy as sa
from fixture import EXPECTED, OUTPUT, PREFIX, connect, logs, save, setup
from redis import Redis
from strider.control import RedisRunStore
from strider_console.db import platform_engine
from strider_console.manifest import CATALOG_ENTRIES, CATALOG_TARGETS, PRIMARY_SINK
from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    resource_claim,
    run_operation,
)
from strider_console.services.access import create_account
from strider_console.services.publications import read_file

SIGNALS = Path("/signals")
ENGINE = platform_engine()
RELEASE = PREFIX + "-local"
REPORT = {"task": "SC-207", "batch": PREFIX, "runs": {}}


def wait_for(fn, timeout=50):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if result := fn():
            return result
        time.sleep(0.2)
    raise TimeoutError(fn.__name__)


def call(path, body=None, *, status=200, token=None, key=None, method=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    conn = HTTPConnection("web", 5000, timeout=8)
    try:
        conn.request(
            method or ("POST" if body is not None else "GET"),
            "/api/v1/" + path,
            json.dumps(body) if body is not None else None,
            headers,
        )
        with conn.getresponse() as resp:
            assert resp.status in (status if isinstance(status, tuple) else (status,)), (path, resp.status, status)
            raw = resp.read()
            if path != "auth/login" and token:
                assert token.encode() not in raw
            return json.loads(raw) if raw else None
    finally:
        conn.close()


def isolation():
    roles = {}
    for line in (OUTPUT / "isolation.txt").read_text().splitlines():
        service, ports, *bindings = line.split()
        assert ports == "0" and not any("docker.sock" in b for b in bindings)
        roles[service] = sorted(b.removeprefix(PREFIX + "_") for b in bindings)
    assert set(roles) == {
        "web",
        "dispatcher",
        "supervisor",
        "platform",
        "mysql",
        "queue",
        "control",
    }
    assert roles["web"] == ["/logs:false", "/publications:false", "api", "platform"]
    assert roles["dispatcher"] == ["/publications:false", "business", "control", "platform"]
    assert [n for n in roles["supervisor"] if not n.startswith("/")] == ["business", "control"]
    return roles


def configure():
    with ENGINE.begin() as conn:
        assert conn.scalar(sa.text("SELECT version_num FROM alembic_version")) == "0010"
        assert not conn.scalar(sa.select(sa.func.count()).select_from(crawl_run))
        REPORT["platform"] = conn.scalar(sa.text("SELECT VERSION()"))
        admin, operator = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
        create_account(conn, "owner", admin, [("catalog", "test")])
        uid = create_account(conn, "ops", operator)
    owner = call("auth/login", {"username": "owner", "password": admin})["access_token"]
    call(
        f"projects/catalog/environments/test/members/{uid}",
        {"role": "operator"},
        method="PUT",
        token=owner,
        status=204,
    )
    token = call("auth/login", {"username": "ops", "password": operator})["access_token"]
    release = call(
        "projects/catalog/releases",
        {"environment": "test", "artifact_id": RELEASE},
        token=token,
        status=201,
    )
    assert release["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    call(
        "deployments",
        {"environment": "test", "release_id": RELEASE, "target_id": "local"},
        token=token,
        status=201,
    )
    call("deployments/local/activate", {"expected_revision": 0}, token=token)
    view = call("deployments/local", token=token)
    assert view["ready"] and view["checks"]["entries"] == CATALOG_ENTRIES
    assert view["checks"]["sink_targets"] == CATALOG_TARGETS
    # 即使框架具有 Docker 能力，本地部署也不能登记节点。
    refused = call("deployments/local/nodes/nodea/register", {}, token=token, status=409)
    assert refused["error"] == "not_remote_deployment"
    REPORT["node_registration"] = refused["error"]
    checks = read_file("live/local/status.json")["checks"]
    assert checks["air_preflight_pid"] != checks["preflight_pid"]
    assert not checks["air_seeded"] and not checks["seeded"]
    assert [r["event"] for r in logs(SIGNALS / "trace.jsonl")] == ["factory", "ready"] * 2
    assert not logs(SIGNALS / "requests.jsonl")
    REPORT.update(
        artifact=read_file("artifacts.json")[RELEASE],
        checks=checks,
        containers=(OUTPUT / "containers.txt").read_text().splitlines(),
        isolation=isolation(),
        deployment=view,
    )
    jobs = {}
    for entry in CATALOG_ENTRIES:
        body = {
            "project_id": "catalog",
            "environment": "test",
            "expected_default_revision": 1,
            "entry": entry,
            "parameters": {"threads": 1},
            "min_inserted": {PRIMARY_SINK: 10},
        }
        jobs[entry] = call("jobs", body, token=token, status=201)["job_id"]
    print("两个工厂均通过独立子进程预检，未投种；真实登录、登记、激活和作业创建完成", flush=True)
    return token, jobs


def rows(rid):
    with connect() as db, db.cursor() as cursor:
        tables = {}
        for table in ("products", "product_mirror"):
            cursor.execute(
                f"SELECT product_key, price_cents FROM {table} WHERE runtime_run_id=%s ORDER BY product_key",
                (rid,),
            )
            tables[table] = list(cursor.fetchall())
        cursor.execute(
            "SELECT pipeline_name, request_id FROM strider_sink_receipts WHERE run_id=%s ORDER BY request_id",
            (rid,),
        )
        receipts = list(cursor.fetchall())
        cursor.execute(
            "SELECT sink_id, commit_id FROM strider_sink_commits WHERE run_id=%s ORDER BY commit_id",
            (rid,),
        )
        commits = list(cursor.fetchall())
    return {
        "tables": tables,
        "receipts": {s: [k for name, k in receipts if name == s] for s in CATALOG_TARGETS},
        "commits": {s: [cid for name, cid in commits if name == s] for s in CATALOG_TARGETS},
    }


def run(store, token, jobs, entry, *, loss=False):
    air = entry == "catalog_air"
    case = "lost" if loss else entry
    if not air or loss:
        (SIGNALS / "waiting").unlink(missing_ok=True)
        (SIGNALS / "hold").touch()
    path = f"jobs/{jobs[entry]}/runs"
    trigger = call(path, {}, token=token, key=case, status=202)
    assert trigger["decision"] == "ACCEPTED", trigger
    run_id = trigger["crawl_run_id"]
    endpoint = f"runs/{run_id}"
    first = call(endpoint, token=token)
    rid = first["runtime_run_id"]
    assert first["control_run_id"] == rid and first["entry"] == entry
    assert first["spider_kind"] == CATALOG_ENTRIES[entry] and first["recovery_mode"] == "none"
    assert first["queue_backend"] == ("memory" if air else "redis")
    with ENGINE.connect() as conn:
        snapshot = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
    resources = [json.loads(k)[0] for k in snapshot["resource_keys"]]
    assert resources.count("redis") == (0 if air else 2)
    assert resources.count("mysql") == 2 and resources.count("job") == 1
    assert ("catalog_redis" in snapshot["deployment"]["bindings"]) != air
    if loss or not air:
        waiting = SIGNALS / "waiting"
        wait_for(lambda: waiting.exists() and waiting.read_text() == rid)
        before = store.get(rid)
        assert before.status.value == "running"
        partial = rows(rid)
        assert dict(partial["tables"]["products"]) == dict(list(EXPECTED.items())[:4])
        if loss:
            (SIGNALS / "interrupt").write_text(rid)
        else:
            blocked = call(f"jobs/{jobs['catalog_air']}/runs", {}, token=token, key="during-spider")
            assert blocked["decision"] == "BLOCKED" and blocked["blocked_by"] == run_id
            REPORT["shared_table_conflict"] = blocked
            (SIGNALS / "stop-console").write_text(rid)
            wait_for((SIGNALS / "stopped").exists, 12)
            assert store.get(rid).status.value == "running"
            (SIGNALS / "hold").unlink()
        wait_for(lambda: store.get(rid).exit_proof)
        after = store.get(rid)
        assert after.pid == before.pid and after.owner_epoch == before.owner_epoch
        if not loss:
            assert after.terminal_receipt["run_result"]["succeeded"] == 10
            REPORT["console_offline"] = {
                "before": before.status.value,
                "after": after.status.value,
                "worker_pid": after.pid,
                "committed_before": len(partial["tables"]["products"]),
                "committed_offline": len(rows(rid)["tables"]["products"]),
            }
            assert REPORT["console_offline"]["committed_offline"] == 10
            (SIGNALS / "start-console").write_text(rid)
            wait_for((SIGNALS / "started").exists)

    def finished():
        detail = call(endpoint, token=token)
        return detail if detail["exit_status"] == "VERIFIED" else None

    detail = wait_for(finished)
    record = store.get(rid)
    assert record.exit_proof.pid == record.pid and record.owner_epoch == detail["owner_epoch"] == 1
    assert record.spider_name == entry and record.exit_proof.exit_code == detail["exit_code"]
    assert detail["release"]["id"] == RELEASE
    assert detail["release"]["image_digest"] == REPORT["artifact"]["image_digest"]
    assert detail["actions"] == {"stop": {"enabled": False, "disabled_reason": "already_finished"}}
    if air:
        assert detail["inventory"] is None
        with Redis(host="queue") as queue:
            assert not list(queue.scan_iter(match="*" + rid + "*"))
    else:
        assert not detail["inventory"]["queue"]["ready"]
    if loss:
        # Supervisor 回收后仍会保存退出摘要。它没有 Worker 的交付结果。
        receipt = record.terminal_receipt
        assert receipt["owner_epoch"] == record.owner_epoch and receipt["status"] == "failed"
        assert receipt["exit_code"] == record.exit_proof.exit_code == -9
        assert receipt.get("run_result") is None and detail["run_result"] is None
        assert detail["control_status"] == "failed" and detail["evidence_status"] == "INCOMPLETE"
        assert detail["acceptance_status"] == "FAILED" and detail["delivery_status"] == "unknown"
        assert "missing_run_result" in detail["risks"] and not detail["settled"]
        assert [item["kind"] for item in detail["held"]] == ["sink", "sink"]
        (SIGNALS / "restart").write_text(rid)
        wait_for((SIGNALS / "restarted").exists)
        wait_for(lambda: call(endpoint, token=token)["observed_at"] != detail["observed_at"])
        assert call(path, {}, token=token, key=case, status=202) == trigger
        # P3 已注册恢复接口；用合法请求验证丢失的内存现场不允许接续或重跑。
        assert not detail["local_operations"]
        for action in ("recover", "rerun"):
            denied = call(
                endpoint + "/" + action, {"execution_id": detail["execution_id"]},
                token=token, key=case + "-" + action, status=409,
            )
            assert denied["error"] == "unsupported_release"
        with ENGINE.connect() as conn:
            assert conn.scalar(sa.select(sa.func.count()).select_from(run_operation)) == 0
        assert (
            call(path, {"parameters": {"run_id": rid}}, token=token, key="override", status=400)[
                "error"
            ]
            == "invalid_request"
        )
        retry = call(path, {}, token=token, key="new")
        assert retry["decision"] == "BLOCKED" and retry["blocked_by"] == run_id
        REPORT["after_loss"] = {
            "intent_replayed": True,
            "recover_http": 409,
            "rerun_http": 409,
            "reason": "unsupported_release",
            "operations": 0,
            "override_http": 400,
            "new_trigger": retry,
        }
        detail = call(endpoint, token=token)
        assert detail["instance"]["attempt"] == 1 and set(detail["actions"]) == {"stop"}
        assert detail["evidence_status"] == "INCOMPLETE" and detail["delivery_status"] == "unknown"
        assert detail["acceptance_status"] == "FAILED" and not detail["settled"]
        assert detail["execution_id"] == first["execution_id"] and store.get(rid).owner_epoch == 1
    else:
        receipt = record.terminal_receipt
        assert receipt["owner_epoch"] == record.owner_epoch
        assert (
            receipt["run_result"]["succeeded"] == 10
            and receipt["run_result"]["delivery_status"] == "complete"
        )
        assert detail["control_status"] == "succeeded" and detail["evidence_status"] == "CONFIRMED"
        assert detail["acceptance_status"] == "PASSED" and detail["settled"] and not detail["held"]
    data = rows(rid)
    expected = list(EXPECTED.items())[: 4 if loss else 10]
    assert all(actual == expected for actual in data["tables"].values()), data["tables"]
    assert len(detail["delivery_summaries"]) == 2
    for summary in detail["delivery_summaries"]:
        sink = summary["sink_id"]
        assert data["receipts"][sink] == [key for key, _ in expected]
        assert summary["commit_ids"] == data["commits"][sink] and len(summary["commit_ids"]) == len(
            expected
        )
        assert summary["coverage"]["complete"] == (not loss)
    trace = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
    (ready,) = [e for e in trace if e["event"] == "ready"]
    assert {e["pid"] for e in trace} == {record.pid} and ready["parent"] != record.pid
    for event in ("factory", "seed_batch"):
        assert sum(e["event"] == event for e in trace) == 1
    assert [e["key"] for e in trace if e["event"] == "seed"] == list(EXPECTED)
    assert ready["queue_type"] == ("InMemoryLeaseQueue" if air else "RedisLeaseQueue")
    assert ready["outbox_type"] == ("InMemoryEventOutboxStore" if air else "RedisEventOutboxStore")
    requests = [row for row in logs(SIGNALS / "requests.jsonl") if row[0] == rid]
    assert sorted(requests) == [[rid, k, 200] for k in list(EXPECTED)[: 5 if loss else 10]]
    events = call(endpoint + "/logs?execution_id=" + detail["execution_id"], token=token)
    assert events["closed"] and any(e.get("message") == "catalog.started" for e in events["events"])
    assert any(e.get("message") == "catalog.finished" for e in events["events"]) != loss
    REPORT["runs"][case] = {
        "detail": detail,
        "actual": data,
        "worker": ready,
        "requests": requests,
        "resources": resources,
        "log_events": len(events["events"]),
        "seeds": 10,
        "factory_calls": 1,
    }
    print(
        case,
        rid,
        record.pid,
        detail["control_status"],
        detail["acceptance_status"],
        len(expected),
        flush=True,
    )


def main():
    if not __debug__:
        raise RuntimeError("验收不能禁用断言")
    setup("SC-207")
    REPORT["environment"] = json.loads((OUTPUT / "inputs.json").read_text())
    token, jobs = configure()
    with Redis(host="control", decode_responses=True) as client:
        store = RedisRunStore(client, f"catalog:test:{RELEASE}:isolated:local")
        run(store, token, jobs, "catalog_list")
        run(store, token, jobs, "catalog_air")
        run(store, token, jobs, "catalog_air", loss=True)
    workers = [r["worker"] for r in REPORT["runs"].values()]
    assert len({w["parent"] for w in workers}) == 1 and len({w["pid"] for w in workers}) == 3
    with ENGINE.connect() as conn:
        for table in (crawl_run, execution, dispatch_outbox):
            assert conn.scalar(sa.select(sa.func.count()).select_from(table)) == 3
        assert (
            conn.scalar(
                sa.select(sa.func.count())
                .select_from(resource_claim)
                .where(resource_claim.c.crawl_run_id.is_not(None))
            )
            == 2
        )
    REPORT["status"] = "PASS"
    save("result", REPORT)


if __name__ == "__main__":
    main()
