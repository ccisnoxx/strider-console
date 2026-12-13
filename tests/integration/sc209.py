"""SC-209：从浏览器已提交的计划出发，核对真实触发、在途 Worker 和两次交付。"""

import json
import sys
from datetime import datetime, timedelta

import sqlalchemy as sa
from clock_db import Clock
from fixture import EXPECTED, OUTPUT, PREFIX, save
from redis import Redis
from sc207 import ENGINE, RELEASE, SIGNALS, rows, wait_for
from sc208 import seed, verify_run
from strider.control import RedisRunStore
from strider_console.db import platform_engine
from strider_console.manifest import PRIMARY_SINK
from strider_console.models import audit_log, crawl_run, job, schedule, trigger_record
from strider_console.scheduler import tick


def read(name):
    return json.loads((OUTPUT / f"{name}.json").read_text())


def observe_worker():
    rid = (SIGNALS / "waiting").read_text()
    with Redis(host="control", decode_responses=True) as client:
        worker = RedisRunStore(client, f"catalog:test:{RELEASE}:isolated:local").get(rid)
        assert worker.status.value == "running" and not worker.exit_proof
    partial = dict(rows(rid)["tables"]["products"])
    assert partial == dict(list(EXPECTED.items())[:4])
    return {
        "runtime_run_id": rid,
        "owner_epoch": worker.owner_epoch,
        "pid": worker.pid,
        "status": worker.status.value,
        "products": partial,
    }


def manual():
    verify_run("manual")
    (SIGNALS / "hold").touch()


def barrier():
    times = json.load(sys.stdin)
    assert len(times) == 5
    # 第一次由独立调度器自然到期；P05 挂起后用 SC-203 的局部时钟推进另外四次。
    wait_for(lambda: (SIGNALS / "waiting").exists(), 85)
    before = observe_worker()
    with ENGINE.connect() as conn:
        first = conn.scalars(
            sa.select(trigger_record.c.response).where(trigger_record.c.source == "schedule")
        ).one()
    assert first["decision"] == "ACCEPTED"
    assert first["schedule"]["scheduled_at"] == times[0]
    decisions = [first]
    engine = platform_engine()
    try:
        clock = Clock(engine)
        for moment in times[1:]:
            clock.at(moment)
            (result,) = tick(engine)
            assert result["schedule"]["scheduled_at"] == moment
            assert result["decision"] == "SKIPPED" and result["reason"] == "job_overlap"
            assert result["blocked_by"] == first["crawl_run_id"] and not result["crawl_run_id"]
            decisions.append(result)
    finally:
        engine.dispose()
    save("barrier", {"worker": before, "decisions": decisions})


def paused():
    try:
        held = read("barrier")
        with ENGINE.connect() as conn:
            plan = conn.execute(sa.select(schedule)).one()
            assert plan.revision == 2 and not plan.enabled and plan.next_at is None
        after = observe_worker()
        assert after == held["worker"]
        last = held["decisions"][-1]["schedule"]["scheduled_at"]
        sixth = datetime.fromisoformat(last) + timedelta(minutes=1)
        moment = sixth.isoformat().replace("+00:00", "Z")
        Clock(ENGINE).at(moment)
        assert tick(ENGINE) == []
        save("pause", {"worker": after, "revision": plan.revision, "no_trigger_at": moment})
    finally:
        (SIGNALS / "hold").unlink()


def report():
    browser = read("browser")
    manual_run, scheduled = read("manual"), read("scheduled")
    held, pause = read("barrier"), read("pause")
    assert scheduled["worker"]["pid"] == held["worker"]["pid"]
    assert scheduled["run"]["owner_epoch"] == held["worker"]["owner_epoch"]
    assert scheduled["run"]["runtime_run_id"] == held["worker"]["runtime_run_id"]
    assert scheduled["run"]["trigger_id"] == held["decisions"][0]["trigger_id"]
    assert manual_run["run"]["trigger_id"] == browser["replay"]["trigger_id"]
    assert manual_run["run"]["job_id"] == scheduled["run"]["job_id"] == browser["job_id"]
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(job)) == 2
        states = conn.scalars(sa.select(crawl_run.c.snapshot)).all()
        assert len(states) == 2
        for state in states:
            assert state["parameters"] == {"threads": 1}
            assert state["acceptance_rules"]["min_inserted"] == {PRIMARY_SINK: 10}
        t = trigger_record.c
        triggers = conn.execute(sa.select(t.id, t.source, t.decision, t.scheduled_at)).all()
        assert len(triggers) == 6
        assert [row.id for row in triggers if row.source == "manual"] == [
            browser["replay"]["trigger_id"]
        ]
        assert {row.id: row.scheduled_at.isoformat() + "Z" for row in triggers if row.scheduled_at} == {
            item["trigger_id"]: time["utc"]
            for item, time in zip(held["decisions"], browser["preview"]["times"], strict=True)
        }
        c = audit_log.c
        records = conn.execute(
            sa.select(c.id, c.action, c.role, c.decision, c.reason, c.result)
            .where(sa.or_(
                c.action.in_(("job.create", "run.start", "schedule.write")),
                c.result == "rejected",
            ))
            .order_by(c.id)
        )
        audit = [dict(row._mapping) for row in records]
    assert {e["id"] for e in audit if e["decision"] == "DENY"} == {
        int(e["audit"]) for e in browser["denials"]
    }
    assert [e["result"] for e in audit if e["action"] == "run.start" and e["decision"] == "ALLOW"] == [
        "ACCEPTED", "replayed"
    ]
    assert [e["result"] for e in audit if e["action"] == "schedule.write" and e["decision"] == "ALLOW"] == [
        "saved", "paused", "rejected", "paused", "saved"
    ]
    inputs = read("inputs")
    save("result", {
        "task": "SC-209",
        "status": "PASS",
        "batch": PREFIX,
        "environment": {key: inputs[key] for key in (
            "console_base", "strider_commit", "strider", "sample", "mysql", "redis",
            "python", "os", "arch",
        )},
        "containers": (OUTPUT / "containers.txt").read_text().splitlines(),
        "browser": browser,
        "manual": manual_run,
        "clock": {"dispatcher": [1], "mysql_session": [2, 3, 4, 5, 6]},
        "before_pause": held,
        "after_pause": pause,
        "scheduled": scheduled,
        "audit": audit,
    })


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能禁用断言")
    {
        "seed": lambda: seed("SC-209"),
        "manual": manual,
        "barrier": barrier,
        "paused": paused,
        "scheduled": lambda: verify_run("scheduled"),
        "report": report,
    }[sys.argv[1]]()
