"""SC-208：仅用于隔离环境的开户、浏览器运行核对与结果归档。"""

import json
import os
import secrets
import sys
from pathlib import Path

import sqlalchemy as sa
from fixture import EXPECTED, OUTPUT, PREFIX, logs, save, setup
from redis import Redis
from sc207 import ENGINE, call, rows
from strider.control import RedisRunStore
from strider_console.models import audit_log, deployment_default, job, project
from strider_console.services.access import create_account
from strider_console.services.publications import read_file


def seed(stage="SC-208"):
    setup(stage)
    passwords = json.load(sys.stdin)
    owner = passwords.get("owner") or secrets.token_urlsafe(24)
    grants = {
        ("catalog", "test"): "operator",
        ("catalog", "uat"): "viewer",
        ("news", "test"): "viewer",
        ("reviews", "test"): "viewer",
    }
    with ENGINE.begin() as conn:
        for key in ("news", "reviews", "private"):
            conn.execute(project.insert().values(id=key, repository=f"{key}-local"))
        create_account(conn, "owner", owner, [*grants, ("private", "test"), ("catalog", "prod")])
        uid = create_account(conn, "operator", passwords["operator"])
        viewer = create_account(conn, "reader", passwords["reader"])
    token = call("auth/login", {"username": "owner", "password": owner})["access_token"]
    for (key, env), role in grants.items():
        call(
            f"projects/{key}/environments/{env}/members/{uid}",
            {"role": role},
            token=token,
            method="PUT",
            status=204,
        )
    call(
        f"projects/catalog/environments/test/members/{viewer}",
        {"role": "viewer"},
        token=token,
        method="PUT",
        status=204,
    )
    call("auth/logout", {}, token=token, status=204)


def verify_run(name=None):
    view = json.load(sys.stdin)
    target, rid = view["deployment_id"], view["runtime_run_id"]
    revision = {"local": 1, "next": 2}[target]
    release = f"{PREFIX}-{target}"
    build = read_file("artifacts.json")[release]
    assert view["release"]["id"] == release
    assert view["release"]["image_digest"] == build["image_digest"]
    assert view["release"]["git_sha"] == build["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    assert read_file("running.json")[target] == build["image_id"]
    assert view["acceptance_status"] == "PASSED" and view["exit_status"] == "VERIFIED"
    assert view["job_revision"] == revision and view["settled"]
    with ENGINE.connect() as conn:
        current = conn.execute(sa.select(deployment_default)).one()
        query = sa.select(job)
        if name is not None:
            query = query.where(job.c.id == view["job_id"])
        linked = conn.execute(query).one()
        assert linked.id == view["job_id"]
        assert current.deployment_id == linked.deployment_id == target
        assert current.revision == linked.revision == revision
    with Redis(host="control", decode_responses=True) as client:
        store = RedisRunStore(client, f"catalog:test:{release}:isolated:{target}")
        worker = store.get(rid)
        assert worker.exit_proof.pid == worker.pid and worker.exit_proof.exit_code == 0
        assert worker.terminal_receipt["run_result"]["succeeded"] == 10
    trace = Path("/signals" if target == "local" else "/next-signals") / "trace.jsonl"
    events = [e for e in logs(trace) if e["run_id"] == rid]
    (ready,) = [e for e in events if e["event"] == "ready"]
    assert {e["pid"] for e in events} == {worker.pid} and ready["parent"] != worker.pid
    assert [e["key"] for e in events if e["event"] == "seed"] == list(EXPECTED)
    actual = rows(rid)
    assert all(items == list(EXPECTED.items()) for items in actual["tables"].values())
    assert all(receipts == list(EXPECTED) for receipts in actual["receipts"].values())
    assert len(view["delivery_summaries"]) == 2
    for summary in view["delivery_summaries"]:
        commits = actual["commits"][summary["sink_id"]]
        assert summary["commit_ids"] == commits and len(commits) == 10
    save(
        name or target,
        {
            "revision": revision,
            "image_id": build["image_id"],
            "worker": ready,
            "released": [item for e in view["events"] for item in e.get("released", [])],
            "run": {
                key: view[key]
                for key in (
                    "trigger_id",
                    "job_id",
                    "job_revision",
                    "crawl_run_id",
                    "entry",
                    "execution_id",
                    "control_run_id",
                    "runtime_run_id",
                    "owner_epoch",
                    "deployment_id",
                    "release",
                    "exit_status",
                    "acceptance_status",
                )
            },
            "business": actual,
        },
    )


def report():
    def read(name):
        return json.loads((OUTPUT / f"{name}.json").read_text())

    local, next_run = read("local"), read("next")
    assert local["image_id"] != next_run["image_id"]
    assert local["run"]["job_id"] == next_run["run"]["job_id"]
    with ENGINE.connect() as conn:
        c = audit_log.c
        records = conn.execute(
            sa.select(c.id, c.action, c.role, c.decision, c.reason, c.result)
            .where(sa.or_(
                c.action == "deployment.activate", c.result == "rejected", c.decision == "DENY"
            ))
            .order_by(c.id)
        )
        audit = [dict(row._mapping) for row in records]
    assert [
        e["result"]
        for e in audit
        if e["action"] == "deployment.activate" and e["decision"] == "ALLOW"
    ] == ["activated", "rejected", "activated", "rejected"]
    assert any(e["reason"] == "registry_mismatch" and e["result"] == "rejected" for e in audit)
    inputs = read("inputs")
    save(
        "result",
        {
            "task": "SC-208",
            "batch": PREFIX,
            "status": "PASS",
            "environment": {
                key: inputs[key]
                for key in (
                    "console_base", "strider_commit", "strider", "sample", "mysql",
                    "redis", "python", "os", "arch",
                )
            },
            "containers": (OUTPUT / "containers.txt").read_text().splitlines(),
            "browser": read("browser"),
            "before": local,
            "after": next_run,
            "audit": audit,
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能禁用断言")
    {"seed": seed, "run": verify_run, "report": report}[sys.argv[1]]()
