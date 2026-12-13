"""SC-203：真实 HTTP、会话级 MySQL 时钟、独立后台竞争及 P05 运行屏障。"""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

import sqlalchemy as sa
from candidate import expected as expected_version
from clock_db import Clock
from fixture import save
from redis import Redis
from sc112 import counts, listen, state
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, initialize, platform
from sc118 import run
from sc118_worker import REGISTRY
from sc201 import HTTP, SECRETS, accounts, call, seed
from strider_console.adapters.strider.dispatch import Control
from strider_console.api import create_app
from strider_console.db import platform_engine
from strider_console.dispatcher import cycle as background
from strider_console.manifest import OUTPUT_VERSION
from strider_console.models import (
    audit_log,
    crawl_run,
    deployment_default,
    dispatch_outbox,
    schedule,
    trigger_record,
)
from strider_console.scheduler import tick
from strider_console.services.snapshots import read_snapshot
from supervise import service

CTX = get_context("spawn")
DAY = "2025-11-04T"


def child(moment, results, *, routes=None, locked=None, release=None):
    engine = platform_engine()
    Clock(engine).at(moment)
    report = {"pid": os.getpid(), "at": moment}
    try:
        if not routes:
            report["decisions"] = tick(engine)
        else:
            stages = []

            @sa.event.listens_for(engine, "after_cursor_execute")
            def observe(conn, cursor, sql, params, context, many):
                if "FROM dispatch_outbox" in sql and "FOR UPDATE" not in sql and not stages:
                    stages.append("reconcile")
                if "FROM schedule" in sql and "FOR UPDATE" not in sql:
                    stages.append("due")
                if "FROM job " in sql and "SKIP LOCKED" in sql:
                    stages.append("claim_job")
                    report["mysql_session"] = conn.connection.driver_connection.thread_id()
                    report["locked"] = cursor.rowcount
                    if locked is not None:
                        locked.set()
                        assert release.wait(25)
                if sql.startswith("INSERT INTO trigger_record"):
                    stages.append("decision")
                if sql.startswith("INSERT INTO dispatch_outbox"):
                    stages.append("start")

            background(engine, Control(routes), startup=True)
            report["stages"] = stages
        results.put(report)
    finally:
        engine.dispose()


def restart(moment):
    q = CTX.Queue()
    proc = CTX.Process(target=child, args=(moment, q))
    try:
        proc.start()
        proc.join(30)
        assert proc.exitcode == 0
        return q.get(timeout=3)
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join(5)
        proc.close()


def compete(moment):
    locked, release = CTX.Event(), CTX.Event()
    q = CTX.Queue()
    winner = CTX.Process(
        target=child,
        args=(moment, q),
        kwargs={"routes": ROUTES, "locked": locked, "release": release},
    )
    other = CTX.Process(target=child, args=(moment, q), kwargs={"routes": ROUTES})
    try:
        winner.start()
        assert locked.wait(20)
        other.start()
        other.join(20)
        assert other.exitcode == 0
        b = q.get(timeout=3)
        release.set()
        winner.join(25)
        assert winner.exitcode == 0
        a = q.get(timeout=3)
    finally:
        release.set()
        for proc in (winner, other):
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
            proc.close()
    assert a["pid"] != b["pid"] and a["mysql_session"] != b["mysql_session"]
    assert a["locked"] == 1 and b["locked"] == 0
    assert a["stages"] == ["reconcile", "due", "claim_job", "decision", "start"], a
    assert b["stages"] == ["reconcile", "due", "claim_job"], b
    return [a, b]


def put(port, job, rev, *, actor="ops", status=200, **fields):
    return call(
        port,
        actor,
        f"jobs/{job}/schedule",
        method="PUT",
        body={"expected_revision": rev, **fields},
        status=status,
    )


def read(port, job):
    return call(port, "reader", f"jobs/{job}/schedule")


def preview(port, job, cron, timezone="UTC"):
    data = call(
        port,
        "ops",
        f"jobs/{job}/schedule/preview",
        method="POST",
        body={"cron": cron, "timezone": timezone},
    )
    assert len(data["times"]) == 5
    return data


def cancel(port, decision):
    assert decision["decision"] == "ACCEPTED"
    data = call(
        port, "ops", "runs/" + decision["crawl_run_id"] + "/stop", method="POST", status=202
    )
    assert data["exit_status"] == "NOT_STARTED"


def lookup(port, decision):
    assert call(port, "reader", "triggers/" + decision["trigger_id"]) == decision


def job_and_permissions(port):
    body = {
        "project_id": "catalog",
        "environment": "test",
        "entry": "catalog_list",
        "expected_default_revision": 1,
        "parameters": {"threads": 4},
    }
    for actor, extra, status in (
        ("reader", {}, 403),
        ("books_ops", {}, 404),
        ("dev", {"environment": "stage"}, 403),
        ("dev", {"parameters": {"threads": 17}}, 400),
        ("ops", {"expected_default_revision": 0}, 409),
        ("ops", {"entry": "missing"}, 409),
    ):
        call(port, actor, "jobs", method="POST", body=body | extra, status=status)
    created = call(port, "dev", "jobs", method="POST", body=body, status=201)
    assert created["deployment_id"] == "active_42" and created["revision"] == 1
    job = created["job_id"]
    for actor, status in [("reader", 403), ("books_ops", 404), ("owner", 403)]:
        put(port, job, 0, actor=actor, status=status, cron="* * * * *", timezone="UTC")
    put(port, "stage", 0, actor="dev", status=403, cron="* * * * *", timezone="UTC")
    for params in (
        {"cron": "@daily"},
        {"timezone": "Mars/Base"},
        {"catch_up_minutes": False},
        {"enabled": 1},
        {"overlap": "QUEUE"},
        {"now": "2025-01-01"},
    ):
        put(port, job, 0, status=400, **({"cron": "* * * * *", "timezone": "UTC"} | params))
    with ENGINE.connect() as conn:
        assert not conn.scalar(sa.select(sa.func.count()).select_from(schedule))
    REPORT["job"] = created
    return job


def dst(port, clock):
    zone = "America/New_York"
    for i, (label, now, cron, expected, excluded) in enumerate(
        (
            (
                "spring",
                "2025-03-07T00:00:00Z",
                "30 2 * * *",
                ["03-07T07:30", "03-08T07:30", "03-10T06:30", "03-11T06:30", "03-12T06:30"],
                "2025-03-09T07:30:00Z",
            ),
            (
                "fall",
                "2025-10-31T00:00:00Z",
                "30 1 * * *",
                ["10-31T05:30", "11-01T05:30", "11-02T05:30", "11-03T06:30", "11-04T06:30"],
                "2025-11-02T06:30:00Z",
            ),
        )
    ):
        clock.at(now)
        forecast = preview(port, "pending", cron, zone)
        times = [f"2025-{when}:00Z" for when in expected]
        assert forecast["as_of"] == now and [x["utc"] for x in forecast["times"]] == times, forecast
        saved = put(port, "pending", i, cron=cron, timezone=zone)
        assert saved["next_at"] == times[0] and saved == read(port, "pending")
        observed = []
        for when in sorted(times + [excluded]):
            decisions = tick(clock.at(when).engine)
            if when == excluded:
                assert not decisions
                continue
            (decision,) = decisions
            assert decision["schedule"]["scheduled_at"] == when
            assert decision["schedule"]["revision"] == i + 1
            observed.append(decision["trigger_id"])
            cancel(port, decision)
        REPORT[label] = {"preview": forecast, "trigger_ids": observed, "no_decision_at": excluded}
    put(port, "pending", 2, enabled=False)
    print("SC203 春季缺失时间与秋季第二次时刻不触发，两组五次与预览一致", flush=True)


def rollback(port, clock):
    clock.at(DAY + "10:00:00Z")
    original = put(port, "claim", 0, cron="*/10 * * * *", timezone="UTC")
    assert original["catch_up_minutes"] == 30
    before = state(ENGINE)
    with ENGINE.begin() as conn:
        conn.exec_driver_sql("""
        CREATE TRIGGER sc203_fail BEFORE UPDATE ON schedule FOR EACH ROW
        BEGIN
          IF (SELECT COUNT(*) FROM dispatch_outbox WHERE action='START' AND phase='PENDING')=1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='sc203_before_cursor';
          END IF;
        END""")
    try:
        tick(clock.at(DAY + "10:10:00Z").engine)
    except sa.exc.OperationalError as exc:
        error = exc.orig.args
        assert error == (1644, "sc203_before_cursor")
    else:
        raise AssertionError("未触发推进时故障")
    finally:
        with ENGINE.begin() as conn:
            conn.exec_driver_sql("DROP TRIGGER sc203_fail")
    assert before == state(ENGINE) and read(port, "claim") == original
    REPORT["rollback"] = {
        "mysql_error": error,
        "unchanged": counts(before),
        "next_at": original["next_at"],
    }
    return original


def pause_after_scan(port, clock):
    # 扫描已返回到期候选；编辑连接先提交暂停，再让扫描者真正取得作业锁。
    moment = DAY + "11:27:00Z"
    db = clock.at(moment).engine
    waiting, proceed = Event(), Event()
    sessions = []

    def before_lock(conn, cursor, sql, params, context, many):
        if "FROM job " in sql and "SKIP LOCKED" in sql:
            sessions.append(conn.connection.driver_connection.thread_id())
            waiting.set()
            assert proceed.wait(10)
        elif sql.startswith("UPDATE schedule"):
            sessions.append(conn.connection.driver_connection.thread_id())

    before = state(ENGINE)
    sa.event.listen(db, "before_cursor_execute", before_lock)
    try:
        with ThreadPoolExecutor(1) as worker:
            batch = worker.submit(tick, db)
            try:
                assert waiting.wait(10)
                paused = put(port, "claim", 2, enabled=False)
            finally:
                proceed.set()
            assert batch.result() == []
    finally:
        sa.event.remove(db, "before_cursor_execute", before_lock)
    assert len(set(sessions)) == len(sessions) == 2 and state(ENGINE) == before
    REPORT["pause_after_scan"] = {"due": moment, "mysql_sessions": sessions, "decisions": []}
    return paused


def catch_up(port, clock):
    original = rollback(port, clock)
    restart_preview = preview(port, "claim", original["cron"])
    assert put(port, "claim", 1, enabled=True) == original
    now = DAY + "11:05:00Z"
    clock.at(now)
    result = restart(now)
    items = result["decisions"]
    expected = [DAY + f"10:{m}:00Z" for m in range(10, 60, 10)] + [DAY + "11:00:00Z"]
    assert [original["next_at"], *[t["utc"] for t in restart_preview["times"]]] == expected
    assert [item["schedule"]["scheduled_at"] for item in items] == expected
    assert [item.get("reason") for item in items] == ["misfire_expired"] * 3 + [
        "misfire_superseded"
    ] * 2 + [None]
    assert all(x["decision"] == "SKIPPED" and x["crawl_run_id"] is None for x in items[:-1])
    assert items[-1]["decision"] == "ACCEPTED"
    assert read(port, "claim")["next_at"] == DAY + "11:10:00Z"
    second = restart(now)
    assert second["decisions"] == [] and second["pid"] != result["pid"]
    lookup(port, items[0])
    with ENGINE.connect() as conn:
        snap = read_snapshot(conn, items[-1]["crawl_run_id"])
    assert snap["schedule"] == items[-1]["schedule"]
    forecast = preview(port, "claim", "7,17,27,37,47,57 * * * *")
    revised = put(
        port, "claim", 1, cron="7,17,27,37,47,57 * * * *", timezone="UTC", catch_up_minutes=5
    )
    assert revised["id"] == original["id"] and revised["revision"] == 2
    assert revised["next_at"] == forecast["times"][0]["utc"] == DAY + "11:07:00Z"
    assert put(port, "claim", 1, enabled=False, status=409) == {"error": "schedule_changed"}
    assert read(port, "claim") == revised
    with ENGINE.connect() as conn:
        assert read_snapshot(conn, items[-1]["crawl_run_id"]) == snap
    lookup(port, items[-1])
    cancel(port, items[-1])
    (included,) = tick(clock.at(DAY + "11:12:00Z").engine)
    assert included["schedule"]["scheduled_at"] == revised["next_at"]
    cancel(port, included)
    (excluded,) = tick(clock.at(DAY + "11:22:01Z").engine)
    assert (
        excluded["reason"] == "misfire_expired"
        and excluded["schedule"]["scheduled_at"] == DAY + "11:17:00Z"
    )
    paused = pause_after_scan(port, clock)
    assert not paused["enabled"] and paused["next_at"] is None
    assert not tick(clock.at(DAY + "11:45:00Z").engine)
    resumed = put(port, "claim", 3, enabled=True)
    assert resumed["next_at"] == DAY + "11:47:00Z" and resumed["catch_up_minutes"] == 5
    assert not tick(clock.engine)
    (due,) = tick(clock.at(resumed["next_at"]).engine)
    assert (
        due["schedule"]["revision"] == 4 and due["schedule"]["scheduled_at"] == resumed["next_at"]
    )
    cancel(port, due)
    put(port, "claim", 4, enabled=False)
    REPORT["restart"] = {"preview": restart_preview, "first": result, "second": second}
    REPORT["edit"] = {
        "preview": forecast,
        "revised": revised,
        "stale_revision": 409,
        "snapshot_unchanged": True,
        "at_5m": included["trigger_id"],
        "at_5m1s": excluded["trigger_id"],
        "paused": paused,
        "resumed": resumed,
        "resumed_trigger": due["trigger_id"],
    }
    print("SC203 游标故障完整回滚，跨进程重启、窗口、修改与暂停恢复通过", flush=True)


def race(port, clock, job, work):
    clock.at(DAY + "12:00:00Z")
    forecast = preview(port, job, "*/5 * * * *", "Asia/Shanghai")
    saved = put(port, job, 0, actor="dev", cron="*/5 * * * *", timezone="Asia/Shanghai")
    assert forecast["times"][0] == {"utc": DAY + "12:05:00Z", "local": "2025-11-04T20:05:00+08:00"}
    assert saved["next_at"] == forecast["times"][0]["utc"]
    assert not tick(clock.at(DAY + "12:04:59Z").engine)
    before = state(ENGINE)
    clock.at(saved["next_at"])
    contenders = compete(saved["next_at"])
    after = state(ENGINE)
    delta = {name: len(rows) - len(before[name]) for name, rows in after.items()}
    assert all(
        delta[name] == 1 for name in ("trigger_record", "crawl_run", "execution", "dispatch_outbox")
    ), delta
    previous = {r.id for r in before["run_event"]}
    events = [r for r in after["run_event"] if r.id not in previous]
    assert sorted(r.source for r in events) == ["assessment", "console", "control"], delta
    assert [r.event_key for r in events if r.source == "console"] == ["intent:START"]
    with ENGINE.connect() as conn:
        trigger = conn.execute(
            sa.select(trigger_record).where(trigger_record.c.job_id == job)
        ).one()
        assert (
            trigger.caller == "scheduler"
            and trigger.trigger_key == f"schedule:{saved['id']}:{saved['next_at']}"
        )
        assert (
            trigger.decision == "ACCEPTED"
            and trigger.scheduled_at.isoformat() + "Z" == saved["next_at"]
        )
        assert (
            read_snapshot(conn, trigger.response["crawl_run_id"])["schedule"]
            == trigger.response["schedule"]
        )
    assert {e.crawl_run_id for e in events} == {trigger.response["crawl_run_id"]}
    lookup(port, trigger.response)
    call(port, "books_ops", "triggers/" + trigger.id, status=404)
    RUNS["active"] = {"json": trigger.response}
    row = platform("active")
    assert row["phase"] == "CONFIRMED" and row["epoch"] == 1
    assert read(port, job)["next_at"] == forecast["times"][1]["utc"]
    assert read(port, job)["last_trigger_id"] == trigger.id
    assert not tick(clock.engine)
    # 第二个作业与本次使用同一套业务表；应为资源冲突而非同作业重叠。
    put(port, "active", 0, cron="*/5 * * * *", timezone="UTC", catch_up_minutes=2147483647)
    with run(work, "scheduled", row, slow=True):
        overlap_at = forecast["times"][1]["utc"]
        blocked = {x["job_id"]: x for x in tick(clock.at(overlap_at).engine)}
        assert set(blocked) == {job, "active"}
        assert blocked[job]["decision"] == "SKIPPED" and blocked[job]["reason"] == "job_overlap"
        assert (
            blocked["active"]["decision"] == "BLOCKED"
            and blocked["active"]["reason"] == "resource_busy"
        )
        for item in blocked.values():
            assert item["blocked_by"] == row["crawl_run_id"] and item["crawl_run_id"] is None
            assert read(port, item["job_id"])["last_trigger_id"] == item["trigger_id"]
            lookup(port, item)
        assert not tick(clock.engine)
        paused = put(port, job, 1, enabled=False)
        put(port, "active", 1, enabled=False)
        assert not tick(clock.at(DAY + "12:30:00Z").engine)
        with Redis(host="control") as client:
            svc = service(client, row["namespace"])
            assert [r.run_id for r in svc.list_runs()] == [row["control_run_id"]]
            live = svc.get_run(row["control_run_id"])
            assert live.status.value == "running" and live.owner_epoch == 1
    cycle("settle")
    detail = call(port, "reader", "runs/" + row["crawl_run_id"])
    assert detail["exit_status"] == "VERIFIED" and detail["acceptance_status"] == "PASSED"
    assert detail["settled"] and not detail["held"] and detail["business"]["committed_count"] == 10
    platform("active", released=True)
    lookup(port, blocked[job])
    REPORT["race"] = {
        "preview": forecast,
        "saved": saved,
        "contenders": contenders,
        "row_delta": delta,
        "event_sources": sorted(r.source for r in events),
        "trigger_key": trigger.trigger_key,
        "accepted": trigger.response,
        "overlap": blocked[job],
        "conflict": blocked["active"],
        "paused_at_P05": paused,
        "while_paused": live.status.value,
        "exit": detail["exit_status"],
        "acceptance": detail["acceptance_status"],
    }
    print(
        "SC203 双后台争抢仅一个 START；P05 重叠跳过、跨作业阻塞、暂停不终止、10 条真实写入通过",
        flush=True,
    )


def record():
    with ENGINE.connect() as conn:
        rows = conn.execute(
            sa.select(trigger_record).order_by(
                trigger_record.c.scheduled_at, trigger_record.c.job_id
            )
        ).all()
        assert len(rows) == 22, len(rows)
        assert len({r.trigger_key for r in rows}) == len(rows)
        assert all(
            r.source == "schedule"
            and r.scheduled_at.isoformat() + "Z" == r.response["schedule"]["scheduled_at"]
            for r in rows
        )
        REPORT["triggers"] = [
            {
                "id": r.id,
                "key": r.trigger_key,
                "job_id": r.job_id,
                "scheduled_at": r.scheduled_at.isoformat() + "Z",
                "revision": r.response["schedule"]["revision"],
                "decision": r.decision,
                "reason": r.reason,
                "blocked_by": r.blocked_by,
                "crawl_run_id": r.response["crawl_run_id"],
            }
            for r in rows
        ]
        phases = conn.execute(
            sa.select(dispatch_outbox.c.phase, sa.func.count()).group_by(dispatch_outbox.c.phase)
        ).all()
        assert dict(phases) == {"CANCELLED": 13, "CONFIRMED": 1}, phases
        assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == 14
        assert not conn.scalar(sa.select(sa.func.count()).where(schedule.c.enabled.is_(True)))
        REPORT["start_phases"] = dict(phases)
        cols = [
            audit_log.c.id,
            audit_log.c.action,
            audit_log.c.role,
            audit_log.c.decision,
            audit_log.c.reason,
            audit_log.c.result,
        ]
        events = [
            list(r)
            for r in conn.execute(
                sa.select(*cols)
                .where(
                    audit_log.c.action.in_(
                        [
                            "job.create",
                            "schedule.write",
                            "schedule.read",
                            "schedule.preview",
                            "trigger.read",
                        ]
                    )
                )
                .order_by(audit_log.c.id)
            )
        ]
        requests = [x for x in HTTP if x[2].startswith(("jobs", "triggers")) and x[0]]
        assert {x[5] for x in requests if x[4] in (403, 404)} == {
            x[0] for x in events if x[3] == "DENY"
        }
        REPORT["audit"] = {"columns": [c.name for c in cols], "events": events}
        REPORT["http"] = {
            "columns": ["actor", "method", "path", "transport", "status", "denial_audit_id"],
            "requests": requests,
        }
        REPORT["migration"] = conn.scalar(sa.text("select version_num from alembic_version"))
    REPORT["packages"] = {k: version(k) for k in ("croniter", "tzdata", "Flask", "SQLAlchemy")}
    REPORT.update(task="SC-203", status="PASS")
    assert all(secret not in json.dumps(REPORT) for secret in SECRETS)
    save("result", REPORT)


def main():
    if not __debug__:
        raise RuntimeError("验收不能关闭断言")
    initialize("SC-203", framework=expected_version(OUTPUT_VERSION), registry=REGISTRY)
    seed()
    with ENGINE.begin() as conn:
        conn.execute(
            deployment_default.insert().values(
                project_id="catalog", environment="test", deployment_id="active_42", revision=1
            )
        )
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        app = create_app()
        with listen(app) as port:
            accounts(port)
            job = job_and_permissions(port)
            clock = Clock(app.extensions["console_engine"])
            dst(port, clock)
            catch_up(port, clock)
            race(port, clock, job, work)
    record()


if __name__ == "__main__":
    main()
