"""SC-112：两个 HTTP 客户端、独立数据库会话、真实 InnoDB 争用和迟发故障。"""

import json
import logging
import os
import platform
import secrets
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection
from importlib.metadata import version
from pathlib import Path
from threading import Barrier, Thread

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from flask import g, request
from strider_console.api import create_app
from strider_console.manifest import STRIDER_VERSION, parse_manifest
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_event,
    trigger_record,
)
from strider_console.services.snapshots import request_digest
from strider_console.services.triggers import Operator
from werkzeug.serving import make_server

MANIFEST = Path("strider.yaml").read_text()
TABLES = (trigger_record, crawl_run, execution, dispatch_outbox, resource_claim, run_event)
ACTORS = {
    "main": Operator("operator", "catalog", "test"),
    "other": Operator("other", "catalog", "test"),
    "project": Operator("operator", "other", "test"),
    "stage": Operator("operator", "catalog", "stage"),
}
TOKENS = {name: secrets.token_urlsafe() for name in ACTORS}


def register(
    conn,
    name,
    *,
    queue="catalog_list:{runtime_run_id}",
    outbox="catalog_list:{runtime_run_id}",
    db=0,
    table=None,
    ready=True,
    env="test",
    verified=True,
):
    # 单项验收的固定部署证据，非 ST 制品。每个发布均使用不同别名和控制空间。
    manifest = MANIFEST.replace("catalog_redis", f"cache_{name}").replace(
        "catalog_mysql", f"sink_{name}"
    )
    entry = parse_manifest(manifest).spiders["catalog_list"]
    cache, sink = entry.connections
    conn.execute(
        release.insert().values(
            id=f"rel_{name}",
            project_id="catalog",
            git_sha="a" * 40,
            image_digest="sha256:" + "b" * 64,
            lock_digest="sha256:" + "c" * 64,
            manifest=manifest,
            registry={entry.name: entry.factory},
            framework_version=STRIDER_VERSION,
            validation={"kind": "admission_fixture", "verified": verified},
        )
    )
    conn.execute(
        deployment.insert().values(
            id=f"dep_{name}",
            project_id="catalog",
            release_id=f"rel_{name}",
            environment=env,
            pool="catalog-pool",
            control_ref="control",
            namespace=f"catalog:{name}:{env}",
            config_revision=f"config_{name}",
            binding_revision=f"bindings_{name}",
            bindings={cache: "business-redis", sink: "business-mysql"},
            readiness={
                "ready": ready,
                "resources": {
                    cache: {"kind": "redis", "db": db, "queue": queue, "outbox": outbox},
                    sink: {"kind": "mysql", "db": "catalog", "table": table or name},
                },
            },
        )
    )
    conn.execute(
        job.insert().values(
            id=name,
            project_id="catalog",
            deployment_id=f"dep_{name}",
            revision=1,
            entry=entry.name,
            parameters={"threads": 4},
            mutex_rules={"overlap": "SKIP"},
            recovery_mode="none",
            acceptance_rules={"catalog_revision": 1},
        )
    )


def setup(engine):
    with engine.connect() as conn:
        assert conn.scalar(sa.text("SELECT DATABASE()")) == "console"
        assert not sa.inspect(conn).get_table_names(), "仅允许空库"
    command.upgrade(Config("alembic.ini"), "head")
    with engine.begin() as conn:
        head = MigrationContext.configure(conn).get_current_revision()
        assert head == "0010"
        conn.execute(project.insert().values(id="catalog", repository="fixture"))
        register(conn, "defaulted")
        register(conn, "explicit", outbox="events")
        register(conn, "left", queue="shared")
        register(conn, "right", queue="shared")
        register(conn, "split", queue="shared", db=1)
        register(conn, "private")
        register(conn, "same_events", outbox="events")
        register(conn, "same_table", table="explicit")
        register(conn, "external", env="stage", queue="shared")
        register(conn, "offline", ready=False)
        register(conn, "unverified", verified=False)
        register(conn, "incomplete", outbox=None)
        register(conn, "retry")
        return {"mysql": conn.scalar(sa.text("SELECT VERSION()")), "head": head}


@contextmanager
def serve(app):
    # 仅在这个回环进程认证一次性 Bearer，不把测试凭据、身份开关带到产品入口。
    principals = {f"Bearer {TOKENS[name]}": actor for name, actor in ACTORS.items()}

    @app.before_request
    def authenticate():
        g.operator = principals.get(request.headers.get("Authorization"))

    with listen(app) as port:
        yield port


@contextmanager
def listen(app):
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    with make_server("127.0.0.1", 0, app, threaded=True) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def http(port, path, *, actor="main", key=None, body=None):
    headers = {"X-Caller": "operator", "Content-Type": "application/json"}
    if actor:
        headers["Authorization"] = f"Bearer {TOKENS[actor]}"
    if key:
        headers["Idempotency-Key"] = key
    client = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        client.request("GET" if body is None else "POST", "/api/v1/" + path, body, headers)
        response = client.getresponse()
        return {"status": response.status, "json": json.load(response)}
    finally:
        client.close()


def post(port, name, key="same", body="{}", actor="main"):
    return http(port, f"jobs/{name}/runs", actor=actor, key=key, body=body)


def get(port, reply, actor="main"):
    return http(port, "triggers/" + reply["json"]["trigger_id"], actor=actor)


def race(engine, port, jobs, *, shared_queue=False):
    # 第一个连接已抵达争用 SQL 后，等第二个连接到达同一位置再放行，不用 sleep。
    gate = Barrier(2, timeout=8)
    sessions = []

    def rendezvous(conn, cursor, statement, parameters, context, many):
        if shared_queue:
            if (
                not statement.startswith("INSERT INTO resource_claim")
                or '"shared"' not in parameters["resource_key"]
            ):
                return
        elif "FROM job" not in statement or "FOR UPDATE" not in statement:
            return
        sessions.append(conn.connection.driver_connection.thread_id())
        gate.wait()

    sa.event.listen(engine, "before_cursor_execute", rendezvous)
    try:
        with ThreadPoolExecutor(2) as clients:
            replies = list(clients.map(lambda name: post(port, name), jobs))
    finally:
        sa.event.remove(engine, "before_cursor_execute", rendezvous)
    assert len(set(sessions)) == len(sessions) == 2, sessions
    return {"mysql_sessions": sessions, "responses": replies}


def state(engine):
    with engine.connect() as conn:
        return {
            table.name: conn.execute(sa.select(table).order_by(*table.primary_key)).all()
            for table in TABLES
        }


def counts(rows):
    return {table: len(values) for table, values in rows.items()}


def chain(rows, reply):
    data = reply["json"]
    assert reply["status"] == 202 and data["decision"] == "ACCEPTED"
    (trigger,) = (t for t in rows["trigger_record"] if t.id == data["trigger_id"])
    assert trigger.response == data
    (run,) = (r for r in rows["crawl_run"] if r.trigger_id == trigger.id)
    (worker,) = (e for e in rows["execution"] if e.crawl_run_id == run.id)
    (intent,) = (i for i in rows["dispatch_outbox"] if i.execution_id == worker.id)
    (event,) = (e for e in rows["run_event"] if e.crawl_run_id == run.id)
    claims = {
        c.resource_key: c.generation for c in rows["resource_claim"] if c.crawl_run_id == run.id
    }
    snap = run.snapshot
    assert data["crawl_run_id"] == run.id and worker.id == event.execution_id
    assert worker.control_run_id == run.runtime_run_id and worker.owner_epoch is None
    assert intent.phase == "PENDING" and intent.action == "START"
    assert intent.request_digest == request_digest(snap)
    assert len(claims) == 4 and sorted(claims) == snap["resource_keys"]
    assert event.payload == {"claims": claims}
    return {
        "trigger_id": trigger.id,
        "job_revision": snap["job_revision"],
        "parameters": snap["parameters"],
        "crawl_run_id": run.id,
        "execution_id": worker.id,
        "control_run_id": worker.control_run_id,
        "runtime_run_id": run.runtime_run_id,
        "owner_epoch": worker.owner_epoch,
        "deployment": snap["deployment"]["id"],
        "release": snap["release"]["id"],
        "namespace": worker.namespace,
        "bindings": snap["deployment"]["bindings"],
        "start_id": intent.id,
        "phase": intent.phase,
        "claims": claims,
    }


def idempotency(engine, port):
    ac02 = race(engine, port, ["defaulted", "defaulted"])
    first, second = ac02["responses"]
    assert first == second
    before = state(engine)
    assert [len(rows) for rows in before.values()] == [1, 1, 1, 1, 4, 1]
    original = chain(before, first)
    assert original["parameters"] == {"threads": 4} and original["job_revision"] == 1
    assert all(original["runtime_run_id"] in key for key in original["claims"] if '"redis"' in key)
    with engine.begin() as conn:
        conn.execute(
            job.update()
            .where(job.c.id == "defaulted")
            .values(parameters={"threads": 8}, revision=2)
        )
    with engine.connect() as conn:
        current = conn.scalar(sa.select(job.c.parameters).where(job.c.id == "defaulted"))
    replay = post(port, "defaulted")
    assert current == {"threads": 8} and replay == first
    assert get(port, first) == {"status": 200, "json": first["json"]}
    assert state(engine) == before
    ac02.update(current_defaults=current, replay=replay, after=counts(before), frozen=original)

    first = post(port, "explicit", body='{"parameters":{"threads":4}}')
    before = state(engine)
    original = chain(before, first)
    assert original["parameters"] == {"threads": 4}
    assert post(port, "explicit", body='{ "parameters": { "threads": 4 } }') == first
    changed = post(port, "explicit", body='{"parameters":{"threads":8}}')
    assert changed["status"] == 409 and state(engine) == before
    print("AC02 同键并发、变更默认值后重放；AC03 API 拒绝内容冲突通过", flush=True)
    return ac02, {
        "accepted": first,
        "changed": changed,
        "unchanged": original,
        "after": counts(before),
    }


def contention(engine, port):
    before = state(engine)
    race_result = race(engine, port, ["left", "right"], shared_queue=True)
    blocked, accepted = sorted(race_result["responses"], key=lambda r: r["status"])
    rows = state(engine)
    winner = chain(rows, accepted)
    loser = blocked["json"]["job_id"]
    assert blocked["status"] == 200 and blocked["json"]["decision"] == "BLOCKED"
    assert blocked["json"]["reason"] == "resource_busy" and blocked["json"]["crawl_run_id"] is None
    assert blocked["json"]["blocked_by"] == winner["crawl_run_id"]
    assert get(port, blocked) == blocked
    assert [len(rows[k]) - len(before[k]) for k in rows] == [2, 1, 1, 1, 4, 1]
    assert all(c.crawl_run_id for c in rows["resource_claim"])
    with engine.begin() as conn:
        targets = conn.execute(
            sa.select(deployment).where(deployment.c.id.in_(["dep_left", "dep_right"]))
        ).all()
        routes = {
            d.id: {
                "release": d.release_id,
                "namespace": d.namespace,
                "bindings": d.bindings,
                "resources": d.readiness["resources"],
            }
            for d in targets
        }
        conn.execute(
            job.update().where(job.c.id == loser).values(deployment_id="dep_split", revision=2)
        )
    assert post(port, loser) == blocked and state(engine) == rows
    # 原受理仍持有 DB 0 的 shared；改用 DB 1 和独立目标后，用新键发起。
    independent = post(port, loser, key="after-switch")
    after = state(engine)
    split = chain(after, independent)
    assert (
        split["deployment"] == "dep_split" and not split["claims"].keys() & winner["claims"].keys()
    )
    assert chain(after, accepted) == winner
    assert get(port, blocked) == blocked
    print("AC13 同队列不同别名阻塞；换独立 DB 与目标后可同时持有", flush=True)
    return {
        "routes": routes,
        **race_result,
        "winner": winner,
        "after_race": counts(rows),
        "blocked_replay_after_switch": blocked,
        "independent": independent,
        "new_chain": split,
        "after_switch": counts(after),
    }


def boundaries(engine, port, first):
    before = state(engine)
    errors = {
        "no_identity": post(port, "private", actor=None),
        "other_project": post(port, "private", actor="project"),
        "other_environment": post(port, "private", actor="stage"),
        "read_as_other": get(port, first, actor="other"),
        "read_other_environment": get(port, first, actor="stage"),
        "missing_key": post(port, "private", key=None),
        "duplicate_key": post(port, "private", key="a,b"),
        "unknown_field": post(port, "private", body='{"namespace":"override"}'),
        "identity_param": post(port, "private", body='{"parameters":{"run_id":"override"}}'),
        "duplicate_field": post(port, "private", body='{"parameters":{},"parameters":{}}'),
        "boolean": post(port, "private", body='{"parameters":{"threads":true}}'),
        "range": post(port, "private", body='{"parameters":{"threads":17}}'),
    }
    statuses = {name: r["status"] for name, r in errors.items()}
    assert list(statuses.values()) == [
        401,
        404,
        404,
        404,
        404,
        400,
        400,
        400,
        400,
        400,
        400,
        400,
    ], statuses
    path = "runs?project_id=catalog&environment=test"
    own = http(port, path)
    assert own["status"] == 200
    assert first["json"]["crawl_run_id"] in {r["crawl_run_id"] for r in own["json"]["items"]}
    assert http(port, path, actor="other")["json"]["items"] == []
    assert http(port, path, actor="stage")["status"] == 404
    assert state(engine) == before
    skipped = post(port, "defaulted", actor="other")
    assert skipped["status"] == 200 and skipped["json"]["decision"] == "SKIPPED"
    assert skipped["json"]["blocked_by"] == first["json"]["crawl_run_id"]
    assert post(port, "defaulted", actor="other") == get(port, skipped, actor="other") == skipped
    assert post(port, "defaulted", actor="other", body='{"parameters":{}}')["status"] == 409
    external = post(port, "external", actor="stage")
    assert external["json"]["reason"] == "resource_busy" and "blocked_by" not in external["json"]
    denied = {}
    for name in ("same_events", "same_table", "offline", "unverified", "incomplete"):
        reply = post(port, name)
        assert reply["status"] == 200 and reply["json"]["decision"] == "BLOCKED"
        reason = "resource_busy" if name.startswith("same_") else "deployment_not_ready"
        assert reply["json"]["reason"] == reason and get(port, reply) == reply
        denied[name] = reason
    after = state(engine)
    assert len(after.pop("trigger_record")) == len(before.pop("trigger_record")) + 7
    assert after == before
    print("授权、参数上界、不可伪造身份、重叠、Outbox、目标表与未就绪验证通过", flush=True)
    return {"rejected": statuses, "skipped": skipped, "cross_scope": external, "blocked": denied}


def rollback(engine, port):
    key = '["job","retry"]'
    with engine.begin() as conn:
        conn.execute(resource_claim.insert().values(resource_key=key, generation=7))
        # 必须在本事务已经写完 START 和四个持有者后才制造 SQL 故障。
        conn.exec_driver_sql("""
            CREATE TRIGGER sc112_fail BEFORE INSERT ON run_event FOR EACH ROW
            BEGIN
              IF EXISTS (SELECT 1 FROM dispatch_outbox
                         WHERE execution_id=NEW.execution_id AND action='START')
                AND (SELECT COUNT(*) FROM resource_claim WHERE crawl_run_id=NEW.crawl_run_id)=4 THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='sc112_after_start';
              END IF;
            END
        """)
    failures = []

    def observed(context):
        failures.append(context.original_exception.args)

    before = state(engine)
    sa.event.listen(engine, "handle_error", observed)
    try:
        failure = post(port, "retry")
    finally:
        sa.event.remove(engine, "handle_error", observed)
        with engine.begin() as conn:
            conn.exec_driver_sql("DROP TRIGGER sc112_fail")
    after = state(engine)
    assert failure == {"status": 500, "json": {"error": "storage_error"}}
    assert failures == [(1644, "sc112_after_start")], failures
    assert before == after
    retry = post(port, "retry")
    recovered = state(engine)
    saved = chain(recovered, retry)
    assert saved["claims"][key] == 8
    assert [len(recovered[k]) - len(after[k]) for k in after] == [1, 1, 1, 1, 3, 1]
    print("START 和四项占用落行后故障 1644：六表逐行不变，同键重试成功", flush=True)
    return {
        "mysql_error": failures[0],
        "response": failure,
        "before": counts(before),
        "after": counts(after),
        "rows_unchanged": before == after,
        "free_generation_before": 7,
        "retry": retry,
        "recovered": saved,
        "after_retry": counts(recovered),
    }


def main():
    app = create_app()
    engine = app.extensions["console_engine"]
    report = {
        "task": "SC-112",
        "prefix": os.environ["SC111_PREFIX"],
        "console_base": os.environ["CONSOLE_BASE"],
        "python": platform.python_version(),
        "flask": version("flask"),
        "sqlalchemy": version("sqlalchemy"),
        "fixture": "catalog-crawler / admission only",
        "migration": setup(engine),
    }
    with serve(app) as port:
        report["ac02"], report["ac03_api"] = idempotency(engine, port)
        report["ac13_admission"] = contention(engine, port)
        report["boundaries"] = boundaries(engine, port, report["ac02"]["responses"][0])
        report["rollback"] = rollback(engine, port)
    Path("/evidence/result.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    )


if __name__ == "__main__":
    main()
