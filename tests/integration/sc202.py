"""SC-202：外部构建、真实容器预检、HTTP 选择与在途换版。"""

import json
import os
import secrets
import sys
import time
from pathlib import Path

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from candidate import FINAL
from check_env import bindings
from fixture import EXPECTED, OUTPUT, PREFIX, check_result, logs, read_db, save, setup
from redis import Redis
from sc112 import listen
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, platform
from sc201 import HTTP, SECRETS, USERS, bind, call, login
from strider.queue import RedisLeaseQueue
from strider_console.api import create_app
from strider_console.models import (
    audit_log,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    job,
    metadata,
    project,
    release,
)
from strider_console.services.access import create_account
from strider_console.services.publications import TTL, read_file
from supervise import REGISTRY, service

ROOT = Path(os.environ["CONSOLE_PUBLICATIONS"])
SIGNALS = Path("/signals")
ENV = "test"
OLD = PREFIX + "-old"
NEW = PREFIX + "-new"
BAD = PREFIX + "-bad"
MARKER = "SC202_INVALID_METADATA"


def prepare():
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.text("SELECT DATABASE()")) == "console"
        assert not sa.inspect(conn).get_table_names()
    setup("SC-202")
    command.upgrade(Config("backend/alembic.ini"), "head")
    with ENGINE.begin() as conn:
        conn.execute(
            project.insert(),
            [
                {"id": "catalog", "repository": "strider-local"},
                {"id": "books", "repository": "other"},
            ],
        )
    plans = {}
    for name in ("old", "new", "wrongdb", "wrongimage"):
        expected = bindings()
        if name == "wrongdb":
            expected["catalog_mysql"]["db"] = "catalog_pending"
        plans[name] = {
            "project_id": "catalog",
            "environment": ENV,
            "release_id": OLD if name == "old" else NEW,
            "pool": "isolated",
            **({"backend": "local"} if FINAL else {}),
            "control_ref": "control" if name == "old" else "control43",
            "config_revision": "config-" + name,
            "binding_revision": "binding-" + name,
            "bindings": expected,
        }
    save("targets", plans)


def wait_for(condition, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := condition():
            return result
        time.sleep(0.1)
    raise TimeoutError(f"等待 {condition.__name__} 超时")


def configure(port):
    with ENGINE.begin() as conn:
        for actor in ("owner", "ops", "reader", "other"):
            password = secrets.token_urlsafe(24)
            SECRETS.append(password)
            scopes = (("catalog", ENV), ("books", ENV)) if actor == "owner" else ()
            USERS[actor] = (create_account(conn, actor, password, scopes), password)
    for name in USERS:
        login(port, name)
    bind(port, "ops", "operator")
    bind(port, "reader", "viewer")
    bind(port, "other", "operator", project_id="books")


def register(port, artifact, status=201, actor="ops", **fields):
    return call(
        port,
        actor,
        "projects/catalog/releases",
        method="POST",
        status=status,
        body={"artifact_id": artifact, "environment": ENV, **fields},
    )


def deploy(port, name, build, status=201, actor="ops"):
    return call(
        port,
        actor,
        "deployments",
        method="POST",
        status=status,
        body={"target_id": name, "release_id": build, "environment": ENV},
    )


def switch(port, name, revision, status=200, actor="ops"):
    return call(
        port,
        actor,
        f"deployments/{name}/activate",
        method="POST",
        status=status,
        body={"expected_revision": revision},
    )


def default():
    with ENGINE.connect() as conn:
        row = conn.execute(sa.select(deployment_default)).one()
        current = conn.execute(sa.select(job)).one()
        return [row.deployment_id, row.revision, current.deployment_id, current.revision]


def issue(port, key, status=202):
    return call(port, "ops", "jobs/main/runs", method="POST", body={}, key=key, status=status)


def record(name):
    row = platform(name)
    with Redis(host=ROUTES[name]["redis"]["host"]) as client:
        return service(client, row["namespace"]).get_run(row["control_run_id"])


def routes():
    with ENGINE.connect() as conn:
        for row in conn.execute(sa.select(deployment)):
            image = conn.scalar(
                sa.select(release.c.image_digest).where(release.c.id == row.release_id)
            )
            ROUTES[row.id] = {
                "control_ref": row.control_ref,
                **({"backend": "local"} if FINAL else {}),
                "namespace": row.namespace,
                "registry": REGISTRY,
                "redis": {"host": row.control_ref},
                "ready": True,
                "release_id": row.release_id,
                "config_revision": row.config_revision,
                "binding_revision": row.binding_revision,
                "image_digest": image,
                "catalog": {
                    "redis": {"host": "queue", "db": 0},
                    "mysql": {
                        "host": "mysql",
                        "database": "catalog",
                        "username": "crawler",
                        "password": os.environ["CATALOG_MYSQL_PASSWORD"],
                    },
                },
            }


def revisions(port):
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(release)) == 0
    old = register(port, OLD)
    assert register(port, OLD, 200) == old
    deploy(port, "old", OLD)
    deploy(port, "old", OLD, 200)
    assert switch(port, "old", 0) == {"deployment_id": "old", "revision": 1, "updated_jobs": 0}
    # SC-202 使用已绑定初始默认修订的固定作业，不代替后续作业编辑服务。
    with ENGINE.begin() as conn:
        conn.execute(
            job.insert().values(
                id="main",
                project_id="catalog",
                deployment_id="old",
                revision=1,
                entry="catalog_list",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={"catalog_revision": 1},
                recovery_mode="none",
            )
        )
    for actor, status in (("reader", 403), ("other", 404)):
        register(port, NEW, status, actor)
        deploy(port, "new", OLD, status, actor)
        switch(port, "old", 1, status, actor)
    assert register(port, NEW, 400, registry={"catalog_list": MARKER}) == {
        "error": "invalid_request"
    }
    assert register(port, BAD, 422) == {"error": "build_unverified"}
    assert register(port, PREFIX + "-mismatch", 422) == {"error": "registry_mismatch"}
    switch(port, "wrongdb", 1, 404)
    assert default() == ["old", 1, "old", 1]
    new = register(port, NEW)
    assert old["git_sha"] == new["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    assert old["lock_digest"] == new["lock_digest"]
    assert old["image_digest"] != new["image_digest"]
    failures = {}
    for name, reason in (("wrongdb", "binding_mismatch"), ("wrongimage", "image_mismatch")):
        failures[name] = deploy(port, name, NEW, 422)
        assert failures[name] == {"error": reason}
        assert default() == ["old", 1, "old", 1]
    assert deploy(port, "new", OLD, 422) == {"error": "target_mismatch"}
    deploy(port, "new", NEW)
    routes()
    assert ROUTES.keys() == {"old", "new"}
    view = call(port, "reader", "deployments/new")
    assert (
        view["ready"] and view["default_revision"] == 1 and view["default_deployment_id"] == "old"
    )
    assert view["release_id"] == NEW and view["image_digest"] == new["image_digest"]
    call(port, "other", "deployments/new", status=404)
    assert default() == ["old", 1, "old", 1]
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(release)) == 2
    REPORT["registrations"] = {
        "old": old,
        "new": new,
        "bad": "build_unverified",
        "failed_deployments": failures,
        "after_failures": default(),
    }
    print("CI 两次重建可区分；注册表、镜像与连接失败均未改变默认修订", flush=True)


def pause(port):
    # 让两条心跳真实过期，旧修订此时已有未发意图。保留 Supervisor 与控制库。
    RUNS["old"] = {"json": issue(port, "old")}
    initial = platform("old")
    for name in ("old", "new"):
        (SIGNALS / (name + ".pause")).touch()

    def expired():
        return all(
            time.time() - read_file(f"live/{name}/status.json")["observed_at"] >= TTL
            for name in ROUTES
        )

    wait_for(expired)
    assert switch(port, "new", 1, 409) == {"error": "deployment_not_ready"}
    expired_view = call(port, "reader", "deployments/new")
    assert not expired_view["ready"] and expired_view["default_deployment_id"] == "old"
    blocked = issue(port, "paused", 200)
    assert blocked["decision"] == "BLOCKED" and blocked["reason"] == "deployment_not_ready"
    cycle("not_ready")
    pending = platform("old")
    assert pending["phase"] == "PENDING" and pending["confirmation"] == {
        "reason": "route_not_ready"
    }
    assert record("old") is None and default() == ["old", 1, "old", 1]
    for name in ("old", "new"):
        (SIGNALS / (name + ".pause")).unlink()
    wait_for(
        lambda: all(
            time.time() - read_file(f"live/{name}/status.json")["observed_at"] < TTL
            for name in ROUTES
        )
    )
    # 仅推进本轮 START 重试时间。
    with ENGINE.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.id == initial["intent"])
            .values(retry_at=sa.text("UTC_TIMESTAMP(6)"))
        )
    REPORT["expiry"] = {
        "ttl": TTL,
        "activation": 409,
        "trigger": blocked,
        "dispatch": pending["confirmation"],
        "not_created": True,
        "after": default(),
    }
    print("心跳真实过期：禁止切换、阻断新触发，已有 START 不发送", flush=True)


def snapshot(name):
    with ENGINE.connect() as conn:
        return conn.scalar(
            sa.select(crawl_run.c.snapshot).where(
                crawl_run.c.id == RUNS[name]["json"]["crawl_run_id"]
            )
        )


def finish(port, name):
    row = platform(name)

    def exited():
        rec = record(name)
        return rec if rec and rec.exit_proof else None

    rec = wait_for(exited)
    assert (
        rec.exit_proof.pid == rec.pid
        and rec.exit_proof.exit_code == 0
        and rec.status.value == "succeeded"
    )
    assert (
        rec.request_digest == row["digest"]
        and rec.owner_epoch == 1
        and rec.parameters == row["parameters"]
    )
    cycle("finish_" + name)
    rid = row["runtime_run_id"]
    lane = ROOT / "live" / name
    trace = [e for e in logs(lane / "trace.jsonl") if e["run_id"] == rid]
    assert {e["pid"] for e in trace} == {rec.pid}
    assert [e["event"] for e in trace].count("seed_batch") == 1
    (ready,) = [e for e in trace if e["event"] == "ready"]
    assert ready["strict"] and ready["queue"] == ready["outbox"] == "catalog_list:" + rid
    requests = json.loads((lane / "requests.json").read_text())
    assert sorted(requests) == [[rid, key, 200] for key in EXPECTED]
    actual = read_db(rid)
    assert actual["receipts"] == list(EXPECTED) and dict(actual["rows"]) == EXPECTED
    queue = RedisLeaseQueue(ready["queue"], host="queue")
    try:
        dead = queue.get_dead_letters()
        assert not dead
    finally:
        queue.close()
    check_result(
        {"db": actual, "dead": dead, "result": rec.terminal_receipt["run_result"]}, "normal"
    )
    detail = call(port, "reader", "runs/" + row["crawl_run_id"])
    assert detail["acceptance_status"] == "PASSED" and detail["settled"] and not detail["held"]
    assert detail["exit_status"] == "VERIFIED" and detail["deployment_id"] == name
    assert (
        detail["release"]["id"] == row["release"]
        and detail["release"]["image_digest"] == ROUTES[name]["image_digest"]
    )
    assert detail["release"]["git_ref"] == ("refs/heads/codex/st-402" if FINAL else "refs/heads/codex/st-103")
    assert (
        read_file("running.json")[name] == read_file("artifacts.json")[row["release"]]["image_id"]
    )
    with Redis(host="control43" if name == "old" else "control") as client:
        assert (
            service(client, ROUTES["new" if name == "old" else "old"]["namespace"]).get_run(rid)
            is None
        )
    REPORT.setdefault("runs", {})[name] = {
        "initial": row,
        "worker_pid": rec.pid,
        "owner": rec.owner_epoch,
        "actual_image_id": read_file("running.json")[name],
        "release": detail["release"],
        "job_revision": detail["job_revision"],
        "acceptance": detail["acceptance_status"],
        "exit_code": rec.exit_proof.exit_code,
        "requests": len(requests),
        "db": actual,
        "execution": ready,
        "other_route_absent": True,
    }
    return detail


def execute(port):
    cycle("send_old")
    wait_for(lambda: (ROOT / "live/old/waiting").exists())
    try:
        old = snapshot("old")
        assert record("old").status.value == "running"
        assert switch(port, "new", 1) == {"deployment_id": "new", "revision": 2, "updated_jobs": 1}
        assert switch(port, "old", 1, 409) == {"error": "default_changed"}
        assert default() == ["new", 2, "new", 2]
        view = call(port, "reader", "deployments/new")
        assert view["default_revision"] == 2 and view["default_deployment_id"] == "new"
        assert old["deployment"]["identity"] == REPORT["checks"]["old"]["identity"]
        assert issue(port, "old") == RUNS["old"]["json"] and snapshot("old") == old
    finally:
        (SIGNALS / "release").touch()
    first = finish(port, "old")
    RUNS["new"] = {"json": issue(port, "new")}
    cycle("send_new")
    second = finish(port, "new")
    assert first["job_revision"] == 1 and second["job_revision"] == 2
    assert old == snapshot("old")
    assert call(port, "reader", "runs/" + first["crawl_run_id"]) == first
    assert first["execution_id"] != second["execution_id"]
    REPORT["current"] = view
    REPORT["after_switch"] = {
        "default": default(),
        "switched_while": "P05",
        "old_snapshot_unchanged": True,
        "same_key_original": True,
        "stale_revision": 409,
    }
    print("P05 在途切换：旧版按原路由完成，新版真实运行，历史不变", flush=True)


def verify():
    inputs = json.loads((OUTPUT / "inputs.json").read_text())
    REPORT["environment"] = {
        k: inputs[k]
        for k in ("console_base", "strider_commit", "strider", "redis", "mysql", "sample", "python")
    }
    with Redis(host="control43") as client:
        info = client.info("server")
        REPORT["environment"]["redis"]["control43"] = {
            "instance": info["run_id"],
            "version": info["redis_version"],
        }
    REPORT["ci"] = {
        k: {field: value for field, value in v.items() if field != "manifest"}
        for k, v in read_file("artifacts.json").items()
    }
    assert REPORT["ci"][BAD]["passed"] is False
    REPORT["running"] = read_file("running.json")
    REPORT["checks"] = {}
    for name in REPORT["running"]:
        wait_for((ROOT / f"live/{name}/status.json").exists)
        REPORT["checks"][name] = read_file(f"live/{name}/status.json")
    app = create_app()
    with listen(app) as port:
        configure(port)
        revisions(port)
        pause(port)
        execute(port)
    with ENGINE.connect() as conn:
        for table in metadata.tables.values():
            for row in conn.execute(sa.select(table)):
                data = json.dumps(dict(row._mapping), default=str)
                assert all(v not in data for v in [*SECRETS, MARKER])
        REPORT["platform"] = conn.scalar(sa.text("SELECT VERSION()"))
        REPORT["audit"] = [
            list(row)
            for row in conn.execute(
                sa.select(
                    audit_log.c.id,
                    audit_log.c.action,
                    audit_log.c.object_id,
                    audit_log.c.decision,
                    audit_log.c.reason,
                    audit_log.c.result,
                )
                .where(
                    audit_log.c.action.in_(
                        [
                            "release.create",
                            "deployment.create",
                            "deployment.activate",
                            "deployment.read",
                        ]
                    )
                )
                .order_by(audit_log.c.id)
            )
        ]
        for name in ROUTES:
            row = conn.execute(sa.select(deployment).where(deployment.c.id == name)).one()
            REPORT["deployments"][name] = {
                "namespace": row.namespace,
                "control": row.control_ref,
                "config": row.config_revision,
                "binding": row.binding_revision,
                "readiness": row.readiness,
            }
    assert {r[0] for r in REPORT["audit"] if r[3] == "DENY"} == {
        r[5] for r in HTTP if r[4] in (403, 404) and r[0] in ("reader", "other")
    }
    REPORT["http"] = [h for h in HTTP if "/members/" not in h[2]]
    REPORT.pop("workers")
    REPORT.update(task="SC-202", status="PASS")
    assert all(v not in json.dumps(REPORT) for v in [*SECRETS, MARKER])
    save("result", REPORT)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能关闭断言")
    {"prepare": prepare, "verify": verify}[sys.argv[1]]()
