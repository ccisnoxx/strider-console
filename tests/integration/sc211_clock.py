"""SC-211：在浏览器创建的作业上执行实际调度。只固定独立 MySQL 会话的时间。"""

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier

import sqlalchemy as sa
from clock_db import Clock
from fixture import save
from sc207 import ENGINE, wait_for
from strider_console.db import platform_engine
from strider_console.models import schedule
from strider_console.scheduler import tick
from strider_console.services import access, schedules, stops


def calendar():
    request = json.load(sys.stdin)
    with ENGINE.begin() as conn:
        token = access.login(conn, "operator", request["password"])["access_token"]
        actor = access.authenticate(conn, "Bearer " + token, "schedule.write")
    engine = platform_engine()
    clock = Clock(engine)
    report = {}

    def manage(action, **body):
        with engine.begin() as conn:
            result, status = schedules.manage(conn, actor, action, request["job"], body)
            assert status == 200, result
            return result

    def cancel(decision):
        assert decision["decision"] == "ACCEPTED"
        response, status = stops.submit(engine, actor, decision["crawl_run_id"])
        assert status == 202 and response["desired_state"] == "STOP"
        assert response["exit_status"] == "NOT_STARTED"

    cases = (
        (
            "spring",
            "03-07",
            "30 2 * * *",
            "03-09T07:30",
            ["03-07T07:30", "03-08T07:30", "03-10T06:30", "03-11T06:30", "03-12T06:30"],
        ),
        (
            "fall",
            "10-31",
            "30 1 * * *",
            "11-02T06:30",
            ["10-31T05:30", "11-01T05:30", "11-02T05:30", "11-03T06:30", "11-04T06:30"],
        ),
    )
    for revision, (label, day, cron, skip, expected) in enumerate(cases):
        clock.at(f"2025-{day}T00:00:00Z")
        params = {"cron": cron, "timezone": "America/New_York"}
        preview = manage("schedule.preview", **params)
        times = [f"2025-{t}:00Z" for t in expected]
        assert [t["utc"] for t in preview["times"]] == times
        plan = manage("schedule.write", expected_revision=revision, **params)
        assert plan["next_at"] == times[0]
        excluded = f"2025-{skip}:00Z"
        observed = []
        for when in sorted(times + [excluded]):
            decisions = tick(clock.at(when).engine)
            if when == excluded:
                assert decisions == []
            else:
                (decision,) = decisions
                assert decision["schedule"]["scheduled_at"] == when
                assert decision["schedule"]["revision"] == revision + 1
                cancel(decision)
                observed.append(decision["trigger_id"])
        report[label] = {
            "preview": preview,
            "trigger_ids": observed,
            "no_decision_at": excluded,
        }

    clock.at("2025-11-05T10:00:00Z")
    manage(
        "schedule.write",
        expected_revision=2,
        cron="*/10 * * * *",
        timezone="UTC",
        catch_up_minutes=30,
    )
    items = tick(clock.at("2025-11-05T11:05:00Z").engine)
    assert [r.get("reason") for r in items] == [
        "misfire_expired",
        "misfire_expired",
        "misfire_expired",
        "misfire_superseded",
        "misfire_superseded",
        None,
    ]
    cancel(items[-1])
    assert not tick(engine)
    paused = manage("schedule.write", expected_revision=3, enabled=False)
    assert not paused["enabled"] and not tick(clock.at("2025-11-05T11:45:00Z").engine)
    with ENGINE.begin() as conn:
        access.logout(conn, actor)
    save("calendar", dict(report, paused=paused, catch_up=items))


def race():
    times = json.load(sys.stdin)
    clock = Clock(platform_engine())
    # 首次触发必须真的到期，随后未结束的四个时刻用会话时钟推进。
    wait_for(lambda: datetime.now(UTC) >= datetime.fromisoformat(times[0]), 70)
    claimed = Barrier(2, timeout=12)

    def contend():
        engine = platform_engine()
        Clock(engine).at(times[0])
        report = {}

        @sa.event.listens_for(engine, "after_cursor_execute")
        def observe(conn, cursor, sql, params, context, many):
            if "FROM job " in sql and "SKIP LOCKED" in sql:
                report["mysql_session"] = conn.connection.driver_connection.thread_id()
                report["locked"] = cursor.rowcount
                claimed.wait()

        report["decisions"] = tick(engine)
        engine.dispose()
        return report

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(contend) for _ in range(2)]
        contenders = [f.result() for f in futures]
    assert len({c["mysql_session"] for c in contenders}) == 2
    assert sorted(c["locked"] for c in contenders) == [0, 1]
    (first,) = [d for c in contenders for d in c["decisions"]]
    assert (
        first["decision"] == "ACCEPTED"
        and first["schedule"]["scheduled_at"] == times[0]
    )
    skipped = []
    for when in times[1:]:
        (item,) = tick(clock.at(when).engine)
        assert item["decision"] == "SKIPPED" and item["reason"] == "job_overlap"
        assert item["blocked_by"] == first["crawl_run_id"]
        assert item["schedule"]["scheduled_at"] == when
        skipped.append(item)
    save(
        "race",
        {"sessions": contenders, "id": first["crawl_run_id"], "skipped": skipped},
    )


def paused():
    with ENGINE.connect() as conn:
        plans = conn.execute(sa.select(schedule)).all()
        assert len(plans) == 2 and all(not s.enabled and not s.next_at for s in plans)
    assert tick(Clock(platform_engine()).at(json.load(sys.stdin)).engine) == []
