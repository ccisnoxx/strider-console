"""SC-204：同刻跨页、冻结范围、重新登录和独立控制 Redis 停启。"""

import json
import os
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

import sqlalchemy as sa
from candidate import expected
from fixture import OUTPUT, save
from redis import Redis
from sc112 import listen, state
from sc113 import ENGINE, REPORT, cycle, initialize, platform, process
from sc114 import resume
from sc118 import run
from sc118_worker import REGISTRY
from sc201 import HTTP, SECRETS, accounts, bind, call, login, seed, start, submit
from sc203 import Clock, cancel, lookup, put
from strider_console.api import create_app
from strider_console.manifest import OUTPUT_VERSION
from strider_console.models import audit_log, job
from strider_console.scheduler import tick


def page(port, actor="reader", *, expected=200, **filters):
    params = {"project_id": "catalog", "environment": "test"} | filters
    return call(port, actor, "runs?" + urlencode(params), status=expected)


def detail(port, row, actor="reader", expected=200):
    return call(port, actor, "runs/" + row["crawl_run_id"], status=expected)


@contextmanager
def pinned(engine, moment):
    clock = Clock(engine).at(moment)
    try:
        yield clock
    finally:
        sa.event.remove(engine, "checkout", clock.pin)
        engine.dispose()


def pagination(port, engine):
    when = "2025-11-04T11:00:00Z"
    end = "2025-11-04T11:00:01Z"
    with pinned(engine, "2025-11-04T10:59:00Z") as clock:
        put(port, "pending", 0, cron="* * * * *", timezone="UTC")
        (scheduled,) = tick(clock.at(when).engine)
        cancel(port, scheduled)
        put(port, "pending", 1, enabled=False)
        lookup(port, scheduled)
        record = detail(port, scheduled)
        assert record["schedule"] == scheduled["schedule"]
        assert record["trigger"]["source"] == "schedule"
        assert record["trigger"]["scheduled_at"] == "2025-11-04T11:00:00+00:00"
        accepted = [scheduled]
        for i in range(6):
            decision = start(port, "ops", "pending", key=f"page-{i}")
            cancel(port, decision)
            accepted.append(decision)
        others = []
        for name, actor in (("stage", "stage_ops"), ("books", "books_ops")):
            other = start(port, actor, name)
            detail(port, other, expected=404)
            call(port, actor, "runs/" + other["crawl_run_id"] + "/stop", method="POST", status=202)
            others.append(other)
        filters = {"from": "2025-11-04T19:00:00+08:00", "limit": 3}
        first = page(port, **filters)
        cursor = first["next_cursor"]
        assert cursor
        bind(port, "reader", None)
        page(port, cursor=cursor, expected=404, **filters)
        bind(port, "reader", "viewer")
        clock.at(end)
        newer = start(port, "ops", "pending", key="insert-while-paging")
        cancel(port, newer)
    # 变更当前作业归属，历史仍只能出现在受理时的环境。
    with ENGINE.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "pending").values(deployment_id="stage_42", revision=2)
        )
    before = state(ENGINE)
    pages = [first]
    while pages[-1]["next_cursor"]:
        assert len(pages) < 4
        pages.append(page(port, **filters, cursor=pages[-1]["next_cursor"]))
    expected = sorted([d["crawl_run_id"] for d in accepted], reverse=True)
    items = [item for result in pages for item in result["items"]]
    assert [len(p["items"]) for p in pages] == [3, 3, 1]
    assert [item["crawl_run_id"] for item in items] == expected
    assert all(item["created_at"] == record["created_at"] for item in items)
    assert all(item["freshness"] == "terminal" and not item["stale"] for item in items)
    assert detail(port, scheduled) == record
    detail(port, scheduled, "stage_ops", 404)
    scoped = page(port, **{"from": when, "to": end}, acceptance_status="NOT_APPLICABLE")
    assert scoped["items"] == items and not scoped["next_cursor"]
    assert page(port, **{"from": end})["items"][0]["crawl_run_id"] == newer["crawl_run_id"]
    for other in others:
        scope = {k: other[k] for k in ("project_id", "environment")}
        page(port, expected=404, **scope)
        (one,) = page(port, "owner", **scope)["items"]
        assert one["crawl_run_id"] == other["crawl_run_id"]
        page(port, "owner", expected=400, cursor=cursor, **filters, **scope)
    page(port, None, expected=401)
    for invalid in (
        {"limit": 0},
        {"limit": 101},
        {"cursor": "!"},
        {"cursor": cursor},
        {"from": when, "to": when},
        {"to": "2025-11-04T11:00:00"},
        {"status": "unknown"},
        {"cursor": cursor, "status": "running", **filters},
        {"sort": "id"},
    ):
        page(port, expected=400, **invalid)
    call(port, "reader", "runs?project_id=catalog&environment=test&limit=1&limit=2", status=400)
    assert before == state(ENGINE)
    REPORT["pagination"] = {
        "pages": pages,
        "expected_ids": expected,
        "inserted": newer,
        "other_scopes": others,
        "bounds": scoped["scope"],
        "scheduled": record,
    }


def triggers(port, active):
    with ENGINE.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "claim").values(deployment_id="active_42", revision=2)
        )
    responses = []
    for name, decision, reason in (
        ("active", "SKIPPED", "job_overlap"),
        ("claim", "BLOCKED", "resource_busy"),
    ):
        reply = start(port, "ops", name, 200, key="overlap")
        assert (reply["decision"], reply["reason"]) == (decision, reason)
        assert reply["blocked_by"] == active["crawl_run_id"] and reply["crawl_run_id"] is None
        lookup(port, reply)
        call(port, "books_ops", "triggers/" + reply["trigger_id"], status=404)
        responses.append(reply)
    REPORT["decisions"] = responses


def wait_for(name):
    deadline = time.monotonic() + 20
    while not (OUTPUT / name).exists():
        assert time.monotonic() < deadline, name
        time.sleep(0.05)


def offline_queries(port, active, past, current, history):
    # A 已从 Redis 读到 running，但在平台落库前暂停。B 在断联后先提交失败。
    os.environ["BARRIER_RUN"] = active["control_run_id"]
    with process("delayed_success", "old_read") as old:
        save("disconnect", {"observed_at": current["observed_at"]})
        wait_for("offline")
        cycle("offline")
        failed = detail(port, active, "ops")
        assert failed["stale_reason"] == "observation_failed"
        resume(old)
    assert detail(port, active, "ops") == failed, "迟到的旧观察覆盖了更新的断联记录"
    before = state(ENGINE)
    call(port, "reader", "auth/logout", method="POST", status=204)
    page(port, expected=401)
    login(port, "reader")
    offline_history = page(port, status="succeeded", acceptance_status="PASSED")
    assert offline_history == history and detail(port, past) == REPORT["past"]
    stale = detail(port, active, "ops")
    assert stale["observation_failed_at"] > current["observed_at"]
    assert stale == current | {
        "freshness": "stale",
        "stale": True,
        "stale_reason": "observation_failed",
        "observation_failed_at": stale["observation_failed_at"],
    }
    active_page = page(port, "ops", status="running")
    (item,) = active_page["items"]
    assert item == {k: stale[k] for k in item}
    assert before == state(ENGINE)
    return {"history": offline_history, "running": active_page, "offline": stale}


def outage(port, engine, active, past, history):
    cycle("running")
    current = detail(port, active, "ops")
    assert current["control_status"] == "running" and current["freshness"] == "fresh"
    assert current["actions"]["stop"]["enabled"]
    later = datetime.fromisoformat(current["observed_at"]) + timedelta(seconds=31)
    with pinned(engine, later.strftime("%Y-%m-%dT%H:%M:%SZ")):
        aged = detail(port, active, "ops")
        assert aged == current | {
            "freshness": "stale",
            "stale": True,
            "stale_reason": "observation_expired",
        }
    # 反向交错：C 在断联时已读到错误，等 D 在重连后取得新观察并落库才恢复 C。
    offline = offline_queries(port, active, past, current, history)
    stale = offline["offline"]
    with process("delayed_failure", "failed_read") as delayed:
        save("reconnect", {"failed_at": stale["observation_failed_at"]})
        wait_for("online")
        with Redis(host="control") as client:
            instance = client.info("server")["run_id"]
            assert instance != REPORT["environment"]["redis"]["control"]["instance"]
        cycle("reconnected")
        recovered = detail(port, active, "ops")
        assert recovered["observed_at"] > stale["observation_failed_at"]
        assert recovered == current | {"observed_at": recovered["observed_at"]}
        resume(delayed)
    assert detail(port, active, "ops") == recovered, "迟到的旧失败覆盖了重连后的成功观察"
    REPORT["outage"] = {
        "before": current,
        "expired": aged,
        **offline,
        "new_instance": instance,
        "recovered": recovered,
    }


def live(port, work, engine):
    past = submit(port, "ops", "unknown")
    cycle("past_start")
    with run(work, "past", past):
        pass
    cycle("past_settle")
    REPORT["past"] = detail(port, past)
    history = page(port, status="succeeded", acceptance_status="PASSED")
    (one,) = history["items"]
    assert one["crawl_run_id"] == past["crawl_run_id"] and one["freshness"] == "terminal"
    assert one["exit_status"] == "VERIFIED" and one["evidence_status"] == "CONFIRMED"
    assert detail(port, past, "ops")["actions"]["stop"]["disabled_reason"] == "already_finished"
    active = submit(port, "ops", "active")
    triggers(port, active)
    (waiting,) = page(port, status="unobserved", acceptance_status="PENDING")["items"]
    assert waiting["freshness"] == "unobserved" and waiting["observed_at"] is None
    assert waiting["trigger"]["source"] == "manual"
    actions = {
        actor: detail(port, active, actor)["actions"]["stop"]
        for actor in ("reader", "owner", "ops", "dev")
    }
    assert all(
        actions[a] == {"enabled": False, "disabled_reason": "forbidden"}
        for a in ("reader", "owner")
    )
    assert all(actions[a]["enabled"] for a in ("ops", "dev"))
    REPORT["actions"] = actions
    assert len(page(port)["items"]) == 10
    cycle("live_start")
    with run(work, "live", active, slow=True):
        outage(port, engine, active, past, history)
    cycle("live_settle")
    final = detail(port, active)
    assert final["acceptance_status"] == "PASSED" and final["exit_status"] == "VERIFIED"
    assert final["freshness"] == "terminal" and not final["held"]
    platform("active", released=True)
    REPORT["final"] = final


def main():
    initialize("SC-204", framework=expected(OUTPUT_VERSION), registry=REGISTRY)
    seed()
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        app = create_app()
        with listen(app) as port:
            accounts(port)
            engine = app.extensions["console_engine"]
            pagination(port, engine)
            live(port, work, engine)
    with ENGINE.connect() as conn:
        REPORT["migration"] = conn.scalar(sa.text("select version_num from alembic_version"))
        denials = [r[5] for r in HTTP if r[1] == "GET" and r[4] in (401, 403, 404)]
        recorded = conn.scalars(
            sa.select(audit_log.c.id).where(
                audit_log.c.decision == "DENY", audit_log.c.id.in_(denials)
            )
        ).all()
        assert len(denials) == len(recorded)
        REPORT["denial_audit_ids"] = sorted(recorded)
    REPORT.update(task="SC-204", status="PASS", http=HTTP)
    assert all(secret not in json.dumps(REPORT) for secret in SECRETS)
    save("result", REPORT)


if __name__ == "__main__":
    main()
