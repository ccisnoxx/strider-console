"""G2：把同批浏览器、数据库、控制面、业务凭证和通知按运行编号连接起来。"""

import json
import os
import sys
from pathlib import Path

import sqlalchemy as sa
from fixture import EXPECTED, OUTPUT, PREFIX, logs, save, setup
from sc207 import ENGINE, RELEASE, SIGNALS, call, rows, wait_for
from sc208 import verify_run
from sc210 import barrier, compare, hold, read, release_stop, restore, worker
from sc211_clock import calendar, paused, race
from strider_console.manifest import CATALOG_ENTRIES, CATALOG_TARGETS
from strider_console.models import (
    alert_notification,
    audit_log,
    crawl_run,
    dispatch_outbox,
    execution,
    project,
    trigger_record,
)
from strider_console.services.access import create_account
from strider_console.services.publications import read_file

RECEIPTS = OUTPUT / "hook" / "requests.jsonl"


def seed():
    setup("SC-211")
    passwords = json.load(sys.stdin)
    with ENGINE.begin() as conn:
        assert conn.scalar(sa.text("SELECT version_num FROM alembic_version")) == "0010"
        conn.execute(project.insert().values(id="private", repository="private-local"))
        create_account(conn, "owner", passwords["owner"], [("catalog", "test")])
        create_account(conn, "outside", passwords["outside"], [("private", "test")])
        users = {
            role: create_account(conn, name, passwords[name])
            for name, role in (("operator", "operator"), ("reader", "viewer"))
        }
    token = call("auth/login", {"username": "owner", "password": passwords["owner"]})[
        "access_token"
    ]
    for role, uid in users.items():
        call(
            f"projects/catalog/environments/test/members/{uid}",
            {"role": role},
            token=token,
            method="PUT",
            status=204,
        )
    call("auth/logout", {}, token=token, status=204)
    wait_for((OUTPUT / "hook" / "ready").exists, 8)
    deployments = {}
    for target, image in read_file("running.json").items():
        build = read_file("artifacts.json")[PREFIX + "-" + target]
        checks = read_file(f"live/{target}/status.json")["checks"]
        assert image == build["image_id"] == checks["image_id"]
        assert (
            checks["entries"] == CATALOG_ENTRIES
            and checks["sink_targets"] == CATALOG_TARGETS
        )
        assert checks["bindings"] == read_file("targets.json")[target]["bindings"]
        assert checks["air_preflight_pid"] != checks["preflight_pid"]
        deployments[target] = {
            **{
                key: checks[key]
                for key in ("image_id", "entries", "preflight_pid", "air_preflight_pid")
            },
            "connections_verified": sorted(checks["bindings"]),
            "image_digest": build["image_digest"],
        }
    save("deployments", deployments)


def ambiguous():
    from sc205 import ambiguous_batch

    save("ambiguous", {"commit_id": ambiguous_batch(json.load(sys.stdin))})


def air():
    view = json.load(sys.stdin)
    rid = view["runtime_run_id"]
    record = worker(rid)
    assert view["release"]["id"] == RELEASE and view["job_revision"] == 1
    assert (
        view["release"]["image_digest"] == read("deployments")["local"]["image_digest"]
    )
    assert view["release"]["git_sha"] == os.environ["C1_STRIDER_COMMIT"]
    assert view["spider_kind"] == "AirSpider" and view["queue_backend"] == "memory"
    assert record.terminal_receipt["run_result"]["succeeded"] == 10
    assert record.owner_epoch == view["owner_epoch"] == 1
    assert record.exit_proof.exit_code == view["exit_code"] == 0
    trace = [e for e in logs(SIGNALS / "trace.jsonl") if e["run_id"] == rid]
    (ready,) = [e for e in trace if e["event"] == "ready"]
    assert ready["queue_type"] == "InMemoryLeaseQueue"
    assert ready["parent"] != ready["pid"] == record.pid == record.exit_proof.pid
    assert [e["key"] for e in trace if e["event"] == "seed"] == list(EXPECTED)
    actual = rows(rid)
    assert all(items == list(EXPECTED.items()) for items in actual["tables"].values())
    assert len(view["delivery_summaries"]) == 2
    for summary in view["delivery_summaries"]:
        sink = summary["sink_id"]
        assert summary["commit_ids"] == actual["commits"][sink]
        assert summary["coverage"]["complete"] and summary["committed_count"] == 10
        if sink == "default:catalog.mirror":
            assert (
                summary["breakdown_ambiguous"]
                and summary["receipt_reserved_count"] == 12
            )
            assert all(
                summary[k] is None
                for k in ("inserted_count", "updated_count", "ignored_count")
            )
            assert read("ambiguous")["commit_id"] in summary["commit_ids"]
            assert actual["receipts"][sink] == ["P01", "P01", *EXPECTED]
        else:
            assert summary["inserted_count"] == 10 and actual["receipts"][sink] == list(
                EXPECTED
            )
    save("air", {"worker": ready, "business": actual, **read("ambiguous")})


def finished():
    rid = read("held-gap")["runtime_run_id"]
    wait_for(lambda: worker(rid).exit_proof, 20)


def notifications():
    run_id = read("race")["id"]

    def received():
        return [
            e
            for e in logs(RECEIPTS)
            if e["crawl_run_id"] == run_id and e["reason"] == "delivery_abnormal"
        ]

    wait_for(lambda: len(received()) >= 3)
    fired, retry, resolved = received()
    assert [e["http"] for e in (fired, retry, resolved)] == [503, 204, 204]
    assert fired == dict(retry, http=503) and fired["transition"] == "firing"
    assert (
        resolved["transition"] == "resolved"
        and retry["event_id"] != resolved["event_id"]
    )
    assert (
        fired["acceptance_status"] == "UNKNOWN"
        and resolved["acceptance_status"] == "PASSED"
    )
    with ENGINE.connect() as conn:
        rows = conn.execute(
            sa.select(alert_notification).order_by(alert_notification.c.id)
        )
        notices = [
            {
                "event_id": r.payload["event_id"],
                "attempts": r.attempts,
                "sent_at": r.sent_at.isoformat() + "Z",
            }
            for r in rows
            if r.payload["crawl_run_id"] == run_id and r.reason == "delivery_abnormal"
        ]
    assert [r["attempts"] for r in notices] == [2, 1]
    assert [r["event_id"] for r in notices] == [fired["event_id"], resolved["event_id"]]
    save("notifications", {"requests": received(), "signed": notices})


def report():
    browser = read("browser")
    views = browser["details"]
    proof = compare("stop", views["stop"])
    assert (
        read("race")["id"]
        == views["spider"]["crawl_run_id"]
        == views["gap"]["crawl_run_id"]
    )
    assert read("spider")["worker"]["queue_type"] == "RedisLeaseQueue"
    window = json.loads((SIGNALS / "window.json").read_text())
    assert window["pid"] == read("spider")["worker"]["pid"]
    assert window["runtime_run_id"] == views["spider"]["runtime_run_id"]
    assert read("next")["run"]["job_id"] == views["air"]["job_id"]
    assert (
        len(
            [
                r
                for r in logs(RECEIPTS)
                if r["crawl_run_id"] == read("race")["id"]
                and r["reason"] == "delivery_abnormal"
            ]
        )
        == 3
    )
    marker = os.environ["SC211_INVALID"]
    with ENGINE.connect() as conn:
        c = audit_log.c
        audit = [
            dict(row._mapping)
            for row in conn.execute(
                sa.select(c.id, c.action, c.role, c.decision, c.reason, c.result)
                .where(
                    sa.or_(
                        c.decision == "DENY",
                        c.action.in_(["deployment.activate", "run.stop"]),
                        c.result == "rejected",
                    )
                )
                .order_by(c.id)
            )
        ]
        assert {r["id"] for r in audit if r["decision"] == "DENY"} == {
            int(d["audit"]) for d in browser["denials"]
        }
        assert any(r["reason"] == "registry_mismatch" for r in audit)
        assert list(
            conn.scalars(
                sa.select(dispatch_outbox.c.execution_id).where(
                    dispatch_outbox.c.action == "STOP"
                )
            )
        ) == [views["stop"]["execution_id"]]
        snapshots = list(conn.scalars(sa.select(crawl_run.c.snapshot)))
        decisions = list(conn.scalars(sa.select(trigger_record.c.response)))
        assert len(snapshots) == 15 and len(decisions) == 24
        assert (
            conn.scalar(
                sa.select(sa.func.count())
                .select_from(execution)
                .where(execution.c.exit_status == "NOT_STARTED")
            )
            == 11
        )
        assert marker not in json.dumps([snapshots, decisions])
        assert all(marker not in str(row) for row in conn.execute(sa.select(audit_log)))
    files = list(Path("/logs").rglob("*.jsonl"))
    assert files and all(
        marker.encode() not in p.read_bytes() for p in [*files, RECEIPTS]
    )
    inputs = read("inputs")
    result = {
        "task": "SC-211",
        "gate": "G2",
        "batch": PREFIX,
        "status": "PASS",
        "environment": {
            key: inputs[key]
            for key in (
                "console_base",
                "strider_commit",
                "strider",
                "sample",
                "mysql",
                "redis",
                "python",
                "os",
                "arch",
            )
        },
        "containers": (OUTPUT / "containers.txt").read_text().splitlines(),
        "browser": browser,
        "audit": audit,
        "stop": proof,
        "invalid_marker_check": {
            "worker": window,
            "snapshots": len(snapshots),
            "decisions": len(decisions),
            "log_files": len(files),
            "marker_hits": 0,
        },
        **{
            key: read(key)
            for key in (
                "deployments",
                "calendar",
                "race",
                "air",
                "spider",
                "next",
                "notifications",
                "moved",
            )
        },
    }
    assert marker not in json.dumps(result)
    save("result", result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能禁用断言")
    {
        "seed": seed,
        "calendar": calendar,
        "ambiguous": ambiguous,
        "air": air,
        "race": race,
        "paused": paused,
        "hold": hold,
        "barrier": barrier,
        "finished": finished,
        "restore": restore,
        "spider": lambda: verify_run("spider"),
        "notify": notifications,
        "next": lambda: verify_run("next"),
        "release-stop": release_stop,
        "report": report,
    }[sys.argv[1]]()
