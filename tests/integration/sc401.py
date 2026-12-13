"""真实 Docker 双节点门禁。只有宿主脚本能暂停 Supervisor 或检查引擎现场。"""

import json
import os
import secrets
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import sqlalchemy as sa
from fixture import EXPECTED, PREFIX, connect, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, call, wait_for
from strider.control import RedisRunStore
from strider_console.manifest import PRIMARY_SINK
from strider_console.models import (
    audit_log,
    crawl_run,
    dispatch_outbox,
    resource_claim,
    run_event,
)
from strider_console.services.access import create_account
from strider_console.services.publications import read_file
from strider_console.services.resources import original_claims, release_claims

REPORT = {
    "task": "SC-401",
    "batch": PREFIX,
    "strider_commit": os.environ["C1_STRIDER_COMMIT"],
    "console_base": os.environ["C1_CONSOLE_BASE"],
    "release": RELEASE,
    "strider_version": read_file("live/local/nodes/nodea/status.json")["checks"]["strider"],
    "image": read_file("running.json")["nodea"],
    "runs": {},
    "pool": {},
}
CONTROL = Redis(host="control", decode_responses=True)


def barrier(name, reply=None):
    (SIGNALS / name).write_text("ready")
    if reply:
        wait_for((SIGNALS / reply).exists)


def configure():
    admin, operator = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    with ENGINE.begin() as conn:
        assert conn.scalar(sa.text("SELECT version_num FROM alembic_version")) == "0010"
        REPORT["mysql"] = conn.scalar(sa.text("SELECT VERSION()"))
        create_account(conn, "owner", admin, [("catalog", "test")])
        uid = create_account(conn, "ops", operator)
    REPORT["redis"] = CONTROL.info("server")["redis_version"]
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
    assert release["git_sha"] == REPORT["strider_commit"]
    for name in ("local", "next"):
        call(
            "deployments",
            {"environment": "test", "release_id": RELEASE, "target_id": name},
            token=token,
            status=201,
        )
        assert call(f"deployments/{name}", token=token)["ready"]
    call("deployments/local/activate", {"expected_revision": 0}, token=token)
    jobs = []
    for _ in range(2):
        job = call(
            "jobs",
            {
                "project_id": "catalog",
                "environment": "test",
                "expected_default_revision": 1,
                "entry": "catalog_list",
                "parameters": {"threads": 1},
                "min_inserted": {PRIMARY_SINK: 10},
            },
            token=token,
            status=201,
        )
        jobs.append(job["job_id"])
    path = "deployments/local/nodes/nodea/register"
    call(path, {}, token=owner, status=403)
    call(path, {"capacity": 100}, token=token, status=400)
    call("deployments/local/nodes/absent/register", {}, token=token, status=409)
    return token, jobs


def snapshot(run):
    with ENGINE.connect() as conn:
        return conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run))


def record(snap):
    return RedisRunStore(CONTROL, snap["deployment"]["namespace"]).get(snap["control_run_id"])


def pool(label=None):
    data = call("deployments/next/nodes", token=TOKEN)
    nodes = {n["node_id"]: n for n in data["nodes"]}
    if label:
        REPORT["pool"][label] = nodes
    return nodes


def action(node, operation, *, target="local", status=200):
    return call(f"deployments/{target}/nodes/{node}/{operation}", {}, token=TOKEN, status=status)


def submit(job, key):
    return call(f"jobs/{job}/runs", {}, key=key, token=TOKEN, status=(200, 202))


def detail(run):
    return call(f"runs/{run}", token=TOKEN)


def ids(snap):
    return {
        k: snap[k]
        for k in ("trigger_id", "crawl_run_id", "runtime_run_id", "execution_id", "control_run_id")
    }


def unstarted():
    assert submit(JOBS[0], "empty")["reason"] == "node_unavailable"
    assert action("nodea", "register")["available"] == 1
    run = submit(JOBS[0], "cancel")["crawl_run_id"]
    snap = snapshot(run)
    assert action("nodea", "drain")["state"] == "DRAINING"
    assert action("nodea", "register", target="next")["state"] == "DRAINING"
    barrier("start-dispatch")

    def refused():
        with ENGINE.connect() as conn:
            return conn.scalar(
                sa.select(dispatch_outbox.c.confirmation).where(
                    dispatch_outbox.c.execution_id == snap["execution_id"]
                )
            ) == {"reason": "node_not_ready"}

    wait_for(refused)
    assert not record(snap) and pool("held_before_send")["nodea"]["used"] == 1
    result = call(f"runs/{run}/stop", {}, token=TOKEN, status=202)
    assert result["exit_status"] == "NOT_STARTED" and not record(snap)
    assert pool("cancelled")["nodea"]["state"] == "OFFLINE"
    assert action("nodea", "resume")["available"] == 1
    REPORT["before_send"] = {**ids(snap), "reason": "node_not_ready", "exit": result["exit_status"]}
    print("停收阻断尚未发送的 START；重复登记不复收，取消后无控制记录")


def compete():
    sync = Barrier(2)
    (SIGNALS / "hold-parser").touch()

    def start(job):
        sync.wait()
        return submit(job, "first")

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(start, JOBS))
    (win,) = [r for r in results if r["decision"] == "ACCEPTED"]
    (lose,) = [r for r in results if r["decision"] == "BLOCKED"]
    assert lose["reason"] == "node_quota" and not lose["crawl_run_id"]
    a = win["crawl_run_id"]
    snap = snapshot(a)
    assert snap["deployment"]["node"] == {"id": "nodea", "slot": 0, "capacity": 1}
    assert snap["deployment"]["id"] == "local"
    wait_for(
        lambda: (
            (SIGNALS / "paused").exists()
            and (SIGNALS / "paused").read_text() == snap["runtime_run_id"]
        )
    )
    assert record(snap).status.value == "running"
    call("deployments/next/activate", {"expected_revision": 1}, token=TOKEN)
    assert submit(lose["job_id"], "next-quota")["reason"] == "node_quota"
    assert submit(win["job_id"], "overlap")["reason"] == "job_overlap"
    assert pool("cross_deployment")["nodea"]["occupied"] == [
        {"crawl_run_id": a, "generation": 2, "slot": 0}
    ]
    REPORT["competition"] = results
    print("并发二选一；换部署仍占用 A 的同一槽，P05 屏障已到达")
    return win, lose["job_id"]


def finish(run, node, schema):
    snap = snapshot(run)
    result = wait_for(lambda: d if (d := detail(run))["exit_status"] == "VERIFIED" else None)
    rec = record(snap)
    proof = rec.exit_proof
    assert rec.host_id == node and rec.owner_epoch == 1 and rec.execution_backend == "docker"
    assert proof.matches(rec) and proof.source == "docker.inspect" and proof.exit_code == 0
    assert result["instance"]["node"]["id"] == node and result["evidence_status"] == "CONFIRMED"
    assert result["settled"] and not result["held"] and result["acceptance_status"] == "PASSED"
    assert rec.terminal_receipt["run_result"]["succeeded"] == 10
    dep = snap["deployment"]
    other = "nodeb" if node == "nodea" else "nodea"
    assert dep["namespace"] == dep["base_namespace"] + ":node:" + node
    assert not RedisRunStore(CONTROL, dep["base_namespace"] + ":node:" + other).get(rec.run_id)
    with connect() as db, db.cursor() as cur:
        db.select_db(schema)
        for table in ("products", "product_mirror"):
            cur.execute(
                f"SELECT product_key, price_cents FROM {table} WHERE runtime_run_id=%s "
                "ORDER BY product_key",
                (rec.run_id,),
            )
            assert list(cur.fetchall()) == list(EXPECTED.items())
    with ENGINE.connect() as conn:
        releases = conn.scalars(
            sa.select(run_event.c.payload).where(
                run_event.c.execution_id == snap["execution_id"], run_event.c.source == "release"
            )
        ).all()
    (compute,) = [r["released"] for r in releases if r["kind"] == "compute"]
    assert sorted(json.loads(k)[0] for k in compute) == ["job", "node"]
    REPORT["runs"][node] = {
        **ids(snap),
        "namespace": dep["namespace"],
        "epoch": rec.owner_epoch,
        "config": dep["config_revision"],
        "binding": dep["binding_revision"],
        "ref": rec.execution_ref,
        "proof": proof.source,
        "supervisor": proof.supervisor_id,
        "finished_at": proof.finished_at,
        "exit": proof.exit_code,
        "acceptance": result["acceptance_status"],
        "schema": schema,
        "products": EXPECTED,
        "mirror": EXPECTED,
        "releases": releases,
    }


def stop_before_create(job, previous):
    hold = SIGNALS / "hold-intent"
    hold.touch()
    run = submit(job, "before-create")["crawl_run_id"]
    snap = snapshot(run)
    claimed = SIGNALS / "claimed"
    wait_for(lambda: claimed.exists() and claimed.read_text() == snap["control_run_id"])
    rec = record(snap)
    assert rec.owner_epoch == 1 and rec.activation_stage == "claimed" and rec.host_id == "nodeb"
    assert action("nodeb", "drain")["state"] == "DRAINING"
    # 对上一位持有者重放释放单，不能释放 B 已换代的计算槽或表。
    old = snapshot(previous)
    with ENGINE.begin() as conn:
        prior = original_claims(conn, old["execution_id"])
        assert not release_claims(conn, previous, prior)
    assert pool("claimed_before_create")["nodeb"]["occupied"] == [
        {"slot": 0, "crawl_run_id": run, "generation": 2}
    ]
    call(f"runs/{run}/stop", {}, token=TOKEN, status=202)
    wait_for(lambda: record(snap).status.value == "stopping", 20)
    hold.unlink()
    wait_for(lambda: record(snap).status.value == "stopped")
    rec = record(snap)
    assert rec.activation_stage == "spawned" and not rec.execution_ref and not rec.launch_pending
    assert not rec.termination_unverified and not rec.terminal_receipt and not rec.exit_proof
    wait_for(lambda: detail(run)["exit_status"] == "NOT_STARTED", 25)
    assert detail(run)["activation_stage"] == "spawned" and not detail(run)["held"]
    spawns = (SIGNALS / "spawns").read_text().splitlines()
    assert sorted(spawns) == sorted(r["control_run_id"] for r in REPORT["runs"].values())
    assert rec.run_id not in (SIGNALS / "trace.jsonl").read_text()
    with ENGINE.connect() as conn:
        release = conn.execute(
            sa.select(run_event.c.payload).where(
                run_event.c.execution_id == snap["execution_id"], run_event.c.source == "release"
            )
        ).scalar_one()
    assert release["reason"] == "stopped_before_docker_create" and len(release["released"]) == 6
    REPORT["before_create"] = {
        **ids(snap),
        "epoch": rec.owner_epoch,
        "node": rec.host_id,
        "supervisor": rec.supervisor_id,
        "status": rec.status.value,
        "stage": rec.activation_stage,
        "exit": "NOT_STARTED",
        "spawns": spawns.count(rec.run_id),
        "stale_releases": 0,
        "release": release,
    }
    print("已认领、未发起 Docker 创建即停止：无 spawn、无业务启动，按原代次结清")


def drain(win, job):
    a = win["crawl_run_id"]
    snap = snapshot(a)
    barrier("suspend-a", "suspended")
    wait_for(lambda: pool()["nodea"]["state"] == "STALE", 25)
    assert submit(job, "stale")["reason"] == "node_unavailable"
    assert action("nodea", "drain", target="next")["state"] == "DRAINING"
    assert action("nodea", "resume", status=409)["error"] == "node_not_ready"
    assert action("nodeb", "register", target="next")["available"] == 1
    b = submit(job, "routed")["crawl_run_id"]
    assert snapshot(b)["deployment"]["node"]["id"] == "nodeb"
    assert submit(win["job_id"], "first") == win
    both = pool("both_occupied")
    assert both["nodea"]["state"] == "DRAINING" and both["nodeb"]["used"] == 1
    assert all(n["available"] == 0 for n in both.values())
    with ENGINE.connect() as conn:
        owners = conn.scalars(
            sa.select(resource_claim.c.crawl_run_id).where(
                resource_claim.c.crawl_run_id.is_not(None)
            )
        ).all()
        assert sorted(owners) == sorted([a, b] * 6)
    finish(b, "nodeb", "catalog_next")
    assert pool("b_finished")["nodea"]["used"] == 1
    print("A 心跳过期且停收，B 完成新部署；A 原运行仍保有槽")
    (SIGNALS / "hold-parser").unlink()
    wait_for(lambda: record(snap).terminal_receipt)
    observed = detail(a)["observed_at"]
    barrier("reconcile", "restarted")
    wait_for(lambda: detail(a)["observed_at"] != observed)
    rec = record(snap)
    assert rec.terminal_receipt and not rec.exit_proof
    pending = detail(a)
    assert pending["exit_status"] != "VERIFIED" and len(pending["held"]) == 6
    assert pool("receipt_without_proof")["nodea"]["state"] == "DRAINING"
    REPORT["pending"] = {
        "receipt": rec.terminal_receipt["status"],
        "proof": None,
        "exit": pending["exit_status"],
        "held": pending["held"],
    }
    barrier("probe-a")
    finish(a, "nodea", "catalog")
    assert snapshot(a) == snap
    assert action("nodea", "register")["state"] == "OFFLINE"
    stop_before_create(job, b)
    assert pool()["nodeb"]["state"] == "OFFLINE"
    assert submit(job, "offline")["reason"] == "node_unavailable"
    assert all(n["used"] == n["available"] == 0 for n in pool("empty").values())
    with ENGINE.connect() as conn:
        assert not conn.scalar(
            sa.select(sa.func.count())
            .select_from(resource_claim)
            .where(resource_claim.c.crawl_run_id.is_not(None))
        )
        logs = (
            conn.execute(
                sa.select(
                    audit_log.c.action,
                    audit_log.c.decision,
                    audit_log.c.result,
                    audit_log.c.object_id,
                    audit_log.c.pool,
                )
                .where(audit_log.c.action.in_(["node.register", "node.drain", "node.resume"]))
                .order_by(audit_log.c.id)
            )
            .mappings()
            .all()
        )
    assert any(row.decision == "DENY" for row in logs)
    assert any(row.action == "node.drain" and row.result == "DRAINING" for row in logs)
    REPORT["audit"] = [dict(row) for row in logs]
    print("回执先到未释放；原节点按容器 ID 补证，双节点排空，资源账归零")


if __name__ == "__main__":
    TOKEN, JOBS = configure()
    unstarted()
    drain(*compete())
    save("result", REPORT)
