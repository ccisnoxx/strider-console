"""SC-201：回环 HTTP 登录、两项目两环境、真实实例日志与事务内撤权。"""

import json
import os
import secrets
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

import sqlalchemy as sa
from candidate import expected, expected_commit
from fixture import OUTPUT, save
from sc112 import counts, listen, state
from sc113 import ENGINE, REPORT, ROUTES, RUNS, cycle, initialize, platform
from sc117 import frame, log_path
from sc118 import run
from sc118_worker import REGISTRY
from strider_console.api import create_app
from strider_console.manifest import OUTPUT_VERSION
from strider_console.models import (
    account,
    audit_log,
    deployment,
    job,
    login_session,
    member,
    metadata,
    project,
    release,
)
from strider_console.services.access import create_account

MARKER = "SC201_INVALID_FIELD"
SECRETS = [MARKER]
USERS = {}
TOKENS = {}
HTTP = []


def seed():
    # B 复用预检过的独立库和同一个样本工厂，另建发布、部署与控制空间。
    with ENGINE.begin() as conn:
        conn.execute(project.insert().values(id="books", repository="sample-books"))
        rel = conn.execute(sa.select(release).where(release.c.id == "rel42")).one()
        conn.execute(
            release.insert().values(
                {
                    **rel._mapping,
                    "id": "books42",
                    "project_id": "books",
                    "manifest": rel.manifest.replace("project: catalog", "project: books"),
                }
            )
        )
        for src, name, project_id, env, revision in (
            ("unknown", "books", "books", "test", "books42"),
            ("pending", "stage", "catalog", "stage", "rel42"),
        ):
            base = src + "_42"
            dep_id = name + "_42"
            dep = conn.execute(sa.select(deployment).where(deployment.c.id == base)).one()
            namespace = dep.namespace.replace(base, dep_id)
            ROUTES[dep_id] = ROUTES[base] | {"namespace": namespace, "release_id": revision}
            conn.execute(
                deployment.insert().values(
                    {
                        **dep._mapping,
                        "id": dep_id,
                        "project_id": project_id,
                        "environment": env,
                        "namespace": namespace,
                        "release_id": revision,
                    }
                )
            )
            original = conn.execute(sa.select(job).where(job.c.id == src)).one()
            conn.execute(
                job.insert().values(
                    {
                        **original._mapping,
                        "id": name,
                        "project_id": project_id,
                        "deployment_id": dep_id,
                    }
                )
            )
        for name in ("ops", "reader", "dev", "books_ops", "stage_ops"):
            password = secrets.token_urlsafe(24)
            USERS[name] = (create_account(conn, name, password), password)
            SECRETS.append(password)

    # 与维护者相同的 CLI，口令仅经标准输入发送，输出只采信开户 ID。
    password = secrets.token_urlsafe(24)
    SECRETS.append(password)
    process = subprocess.run(
        [
            sys.executable,
            "-m",
            "flask",
            "--app",
            "strider_console.api",
            "create-account",
            "owner",
            "--admin",
            "catalog",
            "test",
            "--admin",
            "catalog",
            "stage",
            "--admin",
            "books",
            "test",
        ],
        input=f"{password}\n{password}\n",
        text=True,
        capture_output=True,
        check=True,
    )
    uid = process.stdout.splitlines()[-1].split()[-1]
    assert uid.startswith("usr_") and password not in process.stdout + process.stderr
    USERS["owner"] = (uid, password)


@contextmanager
def request(
    port, actor, path, *, status=200, method="GET", body=None, key=None, stream=False, last=None
):
    headers = {"Content-Type": "application/json", "X-Caller": MARKER}
    if actor:
        headers["Authorization"] = "Bearer " + TOKENS[actor]
    if key:
        headers["Idempotency-Key"] = key
    if stream:
        headers["Accept"] = "text/event-stream"
    if last:
        headers["Last-Event-ID"] = last
    client = HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        data = json.dumps(body) if body is not None else None
        client.request(method, "/api/v1/" + path, body=data, headers=headers)
        with client.getresponse() as response:
            assert response.status == status, (actor, method, path, response.status, status)
            assert "no-store" in response.getheader("Cache-Control", "")
            ref = response.getheader("X-Audit-ID")
            HTTP.append(
                [
                    actor,
                    method,
                    path.split("?")[0],
                    "SSE" if stream else "HTTP",
                    response.status,
                    int(ref) if ref else None,
                ]
            )
            if stream and status == 200:
                assert response.getheader("Content-Type").startswith("text/event-stream")
            yield response
    finally:
        client.close()


def call(*args, **kwargs):
    with request(*args, **kwargs) as response:
        raw = response.read().decode()
        assert all(item not in raw for item in SECRETS)
        data = json.loads(raw) if raw else None
        if response.status in (401, 403, 404):
            assert data == {
                "error": {401: "unauthorized", 403: "forbidden", 404: "not_found"}[response.status]
            }
        return data


def login(port, name):
    uid, password = USERS[name]
    reply = call(
        port, None, "auth/login", method="POST", body={"username": name, "password": password}
    )
    assert (
        reply["account_id"] == uid
        and reply["token_type"] == "Bearer"
        and reply["expires_in"] == 28800
    )
    TOKENS[name] = reply["access_token"]
    SECRETS.append(TOKENS[name])


def bind(port, target, role, *, project_id="catalog", env="test", actor="owner", status=204):
    user_id = USERS[target][0]
    path = f"projects/{project_id}/environments/{env}/members/{user_id}"
    call(
        port,
        actor,
        path,
        method="PUT" if role else "DELETE",
        body={"role": role} if role else None,
        status=status,
    )


def start(port, actor, name, status=202, key=MARKER):
    return call(
        port,
        actor,
        f"jobs/{name}/runs",
        method="POST",
        key=key,
        body={"parameters": {"threads": 1}},
        status=status,
    )


def submit(port, actor, name):
    reply = start(port, actor, name)
    assert reply["decision"] == "ACCEPTED"
    RUNS[name] = {"json": reply}
    return platform(name)


def publish(port, actor, project_id, status, env="test"):
    body = {"environment": env, "artifact_id": "unconfigured"}
    reply = call(
        port, actor, f"projects/{project_id}/releases", method="POST", body=body, status=status
    )
    revision = "rel42" if project_id == "catalog" else "books42"
    dep = call(
        port,
        actor,
        "deployments",
        method="POST",
        body={"environment": env, "release_id": revision, "target_id": "unconfigured"},
        status=status,
    )
    if status == 503:
        assert reply == dep == {"error": "publication_unavailable"}


def accounts(port):
    call(
        port,
        None,
        "auth/login",
        method="POST",
        body={"username": "reader", "password": MARKER},
        status=401,
    )
    start(port, None, "active", 401)
    for name in USERS:
        login(port, name)
    bind(port, "ops", "operator")
    bind(port, "reader", "viewer")
    bind(port, "dev", "developer")
    bind(port, "dev", "developer", env="stage")
    bind(port, "stage_ops", "operator", env="stage")
    bind(port, "books_ops", "operator", project_id="books")
    bind(port, "ops", "admin", actor="ops", status=403)
    bind(port, "reader", None, actor="books_ops", status=404)
    bind(port, "reader", "unknown", status=400)
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(member)) == 9
    print("开户、真实登录、两项目两环境授权及非管理员拒绝通过", flush=True)


def revoke_in_flight(port, engine):
    # 保持真实 SQL 不变；在 HTTP 身份已解析、业务作业即将加锁时暂停这次请求。
    entered, proceed = Event(), Event()

    def barrier(conn, cursor, statement, parameters, context, executemany):
        if "FROM job " in statement and "FOR UPDATE" in statement:
            entered.set()
            assert proceed.wait(8)

    before = state(ENGINE)
    sa.event.listen(engine, "before_cursor_execute", barrier)
    try:
        with ThreadPoolExecutor(1) as pool:
            blocked = pool.submit(start, port, "dev", "pending", 403)
            try:
                assert entered.wait(5)
                bind(port, "dev", "viewer")
            finally:
                proceed.set()
            blocked.result()
    finally:
        sa.event.remove(engine, "before_cursor_execute", barrier)
    assert state(ENGINE) == before
    bind(port, "dev", "developer")
    # 反向交错：写方已经取得授权，提交前另一连接不能抢先修改这条绑定。
    locked = []

    def before_commit(conn):
        with ENGINE.connect() as other:
            try:
                other.execute(
                    sa.select(member)
                    .where(
                        member.c.project_id == "catalog",
                        member.c.environment == "test",
                        member.c.account_id == USERS["dev"][0],
                    )
                    .with_for_update(nowait=True)
                )
            except sa.exc.DBAPIError as exc:
                assert exc.orig.args[0] == 3572
                locked.append(exc.orig.args[0])

    sa.event.listen(engine, "commit", before_commit)
    try:
        row = submit(port, "dev", "pending")
    finally:
        sa.event.remove(engine, "commit", before_commit)
    assert locked == [3572]
    path = "runs/" + row["crawl_run_id"]
    reply = call(port, "ops", path + "/stop", method="POST", status=202)
    assert reply["exit_status"] == "NOT_STARTED" and reply["desired_state"] == "STOP"
    assert platform("pending", released=True)["phase"] == "CANCELLED"
    # 作业切换环境后，已生成的决定和运行仍按原范围授权。
    with ENGINE.begin() as conn:
        conn.execute(job.update().where(job.c.id == "pending").values(deployment_id="stage_42"))
    assert start(port, "dev", "pending") == RUNS["pending"]["json"]
    start(port, "dev", "pending", 403, key="new")
    call(port, "stage_ops", path, status=404)
    assert call(port, "reader", path)["deployment_id"] == "pending_42"
    bind(port, "dev", "viewer")
    start(port, "dev", "pending", 403)
    bind(port, "dev", "developer")
    REPORT["revocation"] = {
        "barrier": "before job lock",
        "member_lock_before_start_commit": locked[0],
        "after_downgrade": 403,
        "unchanged": counts(before),
        "same_key_after_restore": row["trigger_id"],
        "stop": reply,
        "moved_job": "stage_42",
        "frozen": "pending_42",
        "replay_after_downgrade": 403,
    }
    print("已登录在途写降权后拒绝、同键重试、跨调用方停止与换环境历史权限通过", flush=True)


def matrix(port, a, b):
    before = state(ENGINE)
    for actor, name, scope, row in (
        ("books_ops", "active", "catalog", a),
        ("ops", "books", "books", b),
        ("stage_ops", "active", "catalog", a),
    ):
        path = "runs/" + row["crawl_run_id"]
        call(port, actor, path, status=404)
        call(port, actor, "triggers/" + row["trigger_id"], status=404)
        call(port, actor, log_path(row), status=404)
        call(port, actor, log_path(row), stream=True, status=404)
        start(port, actor, name, 404)
        call(port, actor, path + "/stop", method="POST", status=404)
        publish(port, actor, scope, 404)
    path = "runs/" + a["crawl_run_id"]
    call(
        port,
        "ops",
        log_path(a, owner_epoch=1).replace(a["execution_id"], b["execution_id"]),
        status=404,
    )
    for actor in ("reader", "owner"):
        start(port, actor, "active", 403)
        call(port, actor, path + "/stop", method="POST", status=403)
        publish(port, actor, "catalog", 403)
    start(port, "dev", "stage", 403)
    start(port, "ops", "stage", 404)
    publish(port, "dev", "catalog", 403)
    publish(port, "ops", "catalog", 503)
    publish(port, "stage_ops", "catalog", 503, env="stage")
    assert state(ENGINE) == before
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(release)) == 3
        assert conn.scalar(sa.select(sa.func.count()).select_from(deployment)) == 10
    REPORT["no_side_effects"] = {"unchanged": counts(before), "releases": 3, "deployments": 10}
    print("双向跨项目、跨环境、只读写入和发布权限对照：业务状态逐行不变", flush=True)


def live(port, row):
    path = "runs/" + row["crawl_run_id"]
    detail = call(port, "reader", path)
    assert detail["owner_epoch"] == 1 and detail["control_status"] == "running"
    assert detail["actions"]["stop"] == {"enabled": False, "disabled_reason": "forbidden"}
    before = state(ENGINE)
    call(port, "reader", path + "/stop", method="POST", status=403)
    call(port, "books_ops", path + "/stop", method="POST", status=404)
    assert before == state(ENGINE)
    assert call(port, "ops", path)["actions"]["stop"]["enabled"]
    assert call(port, "reader", "triggers/" + row["trigger_id"]) == RUNS["active"]["json"]
    page = call(port, "reader", log_path(row))
    assert page["events"] and not page["closed"]
    with request(port, "reader", log_path(row), stream=True) as response:
        first = frame(response)
        assert first == page["events"][0]
        bind(port, "reader", None)
        # 流的下一批读取必须自行结束；不由客户端主动断开代替服务端收口。
        tail = response.read()
        assert all(item.encode() not in tail for item in SECRETS)
    call(port, "reader", log_path(row), stream=True, last=first["cursor"], status=404)
    call(port, "reader", path, status=404)
    bind(port, "reader", "viewer")
    REPORT["subscription"] = {
        "initial": 200,
        "cursor": first["cursor"],
        "server_eof": True,
        "reconnect": 404,
        "detail": 404,
        "role_restored": "viewer",
    }
    print("P05 真实实例：只读查询、SSE、撤权断流和带游标重连拒绝通过", flush=True)


def exercise(port, work, engine):
    accounts(port)
    revoke_in_flight(port, engine)
    a = submit(port, "ops", "active")
    b = submit(port, "books_ops", "books")
    skipped = start(port, "ops", "active", 200, key="overlap")
    assert skipped["decision"] == "SKIPPED"
    assert start(port, "ops", "active") == RUNS["active"]["json"]
    REPORT["overlap_trigger"] = skipped["trigger_id"]
    cycle("send")
    with run(work, "catalog", a, slow=True):
        cycle("live")
        live(port, a)
    with run(work, "books", b):
        pass
    cycle("finished")
    for actor, name, row in (("reader", "catalog", a), ("books_ops", "books", b)):
        detail = call(port, actor, "runs/" + row["crawl_run_id"])
        assert detail["exit_status"] == "VERIFIED" and detail["exit_code"] == 0
        assert detail["control_status"] == "succeeded"
        if name == "catalog":
            assert detail["acceptance_status"] == "PASSED" and detail["settled"]
        else:
            assert "unsupported_settlement" in detail["risks"] and not detail["settled"]
        page = call(port, actor, log_path(row, limit=200))
        assert page["closed"] and page["events"]
        worker = REPORT["workers"][name]
        REPORT.setdefault("runs", {})[name] = {
            "initial": row,
            "owner": detail["owner_epoch"],
            "exit_status": detail["exit_status"],
            "control": detail["control_status"],
            "acceptance": detail["acceptance_status"],
            "risks": detail["risks"],
            "worker": worker["worker"],
            "supervisor": worker["supervisor"],
            "rows": len(worker["db"]["rows"]),
            "receipts": len(worker["db"]["receipts"]),
            "log_events": len(page["events"]),
        }
    matrix(port, a, b)
    bind(port, "reader", None)
    call(
        port, "reader", log_path(a), stream=True, last=REPORT["subscription"]["cursor"], status=404
    )
    bind(port, "reader", "viewer")
    call(port, "reader", "auth/logout", method="POST", status=204)
    call(port, "reader", "runs/" + a["crawl_run_id"], status=401)
    login(port, "reader")
    assert call(port, "reader", "runs/" + a["crawl_run_id"])["settled"]
    with ENGINE.begin() as conn:
        conn.execute(
            login_session.update()
            .where(login_session.c.account_id == USERS["stage_ops"][0])
            .values(expires_at=sa.text("UTC_TIMESTAMP(6) - INTERVAL 1 SECOND"))
        )
    start(port, "stage_ops", "stage", 401)
    print("真实 Worker 与业务写入、历史查询、退出、重登录和会话过期通过", flush=True)


def evidence(work):
    with ENGINE.connect() as conn:
        for table in metadata.tables.values():
            for row in conn.execute(sa.select(table)):
                actual = json.dumps(dict(row._mapping), default=str)
                assert all(value not in actual for value in SECRETS), table.name
        rows = conn.execute(sa.select(audit_log).order_by(audit_log.c.id)).all()
        assert all(
            h.startswith("scrypt:") for h in conn.scalars(sa.select(account.c.password_hash))
        )
        for stmt in (audit_log.update().values(reason="change"), audit_log.delete()):
            try:
                conn.execute(stmt.where(audit_log.c.id == rows[0].id))
            except sa.exc.DBAPIError as exc:
                assert exc.orig.args[0] == 1644
            else:
                raise AssertionError("审计记录可被覆盖")
        conn.rollback()
    denials = {r.id: r for r in rows if r.decision == "DENY"}
    rejected = [h for h in HTTP if h[4] in (401, 403, 404)]
    assert len({h[5] for h in rejected}) == len(rejected)
    for actor, method, path, transport, status, ref in rejected:
        event = denials[ref]
        assert event.reason and event.result == "rejected"
        if status != 401:
            assert event.account_id == USERS[actor][0]
    for actor, scope in (("books_ops", "catalog"), ("ops", "books"), ("stage_ops", "catalog")):
        actions = {
            r.action
            for r in denials.values()
            if r.account_id == USERS[actor][0]
            and r.project_id == scope
            and r.environment == "test"
            and r.object_id
        }
        assert actions >= {
            "trigger.read",
            "run.read",
            "logs.read",
            "logs.subscribe",
            "run.start",
            "run.stop",
            "release.create",
            "deployment.create",
        }, actions
    assert any(
        r.action == "member.revoke" and r.previous_role == "viewer" and not r.new_role for r in rows
    )
    assert any(
        r.reason == "execution_mismatch" and r.object_id == RUNS["active"]["json"]["crawl_run_id"]
        for r in denials.values()
    )
    assert [
        (r.result, r.trigger_id, r.reason)
        for r in rows
        if r.action == "run.start" and r.object_id == "active" and r.decision == "ALLOW"
    ] == [
        ("ACCEPTED", RUNS["active"]["json"]["trigger_id"], "role_permits"),
        ("SKIPPED", REPORT["overlap_trigger"], "job_overlap"),
        ("replayed", RUNS["active"]["json"]["trigger_id"], "role_permits"),
    ]
    assert any(r.result == "cancelled_before_send" and r.role == "operator" for r in rows)
    assert [
        (r.reason, r.result)
        for r in rows
        if r.action in ("release.create", "deployment.create") and r.decision == "ALLOW"
    ] == [("publication_unavailable", "rejected")] * 4
    assert {r.trigger_id for r in rows if r.result == "ACCEPTED"} == {
        reply["json"]["trigger_id"] for reply in RUNS.values()
    }
    other = set(denials) - {h[5] for h in rejected}
    assert len(other) == 1 and denials[other.pop()].action == "logs.subscribe"
    for directory in (work, OUTPUT):
        for path in directory.rglob("*"):
            if path.is_file():
                raw = path.read_bytes()
                assert all(item.encode() not in raw for item in SECRETS)
    aliases = {uid: name for name, (uid, _) in USERS.items()}
    REPORT["audit"] = {
        "total": len(rows),
        "denied": len(denials),
        "http_denied": len(rejected),
        "server_stream_closed": 1,
        "immutable": True,
        "columns": [
            "id",
            "actor",
            "action",
            "project",
            "environment",
            "target",
            "role",
            "decision",
            "reason",
            "result",
            "trigger",
            "before",
            "after",
            "time_utc",
        ],
        "events": [
            [
                r.id,
                aliases.get(r.account_id),
                r.action,
                r.project_id,
                r.environment,
                aliases.get(r.object_id, r.object_id),
                r.role,
                r.decision,
                r.reason,
                r.result,
                r.trigger_id,
                r.previous_role,
                r.new_role,
                r.created_at.isoformat() + "Z",
            ]
            for r in rows
        ],
    }
    REPORT["http"] = {
        "columns": ["actor", "method", "resource", "transport", "status", "denial_audit_id"],
        "requests": HTTP,
    }
    REPORT["redaction"] = {
        "platform_tables": len(metadata.tables),
        "http": True,
        "child_argv": True,
        "worker_and_probe_files": True,
        "raw_matches": 0,
    }
    REPORT["packages"] = {
        key: version(key) for key in ("Flask", "Werkzeug", "SQLAlchemy", "alembic")
    }
    REPORT["status"] = "PASS"
    REPORT["task"] = "SC-201"
    for key in ("workers", "deployments"):
        del REPORT[key]
    assert all(value not in json.dumps(REPORT) for value in SECRETS)
    save("result", REPORT)


def main():
    assert (
        __debug__ and os.environ["C1_STRIDER_COMMIT"] == expected_commit("dc4055164aab6f190a328f3141da62f99e497bcf")
    )

    # 只检查本演练启动的子进程参数，不记录命令或环境。
    def check_argv(event, args):
        if event == "subprocess.Popen":
            assert all(value not in str(args[1]) for value in SECRETS)

    sys.addaudithook(check_argv)
    initialize("SC-201", framework=expected(OUTPUT_VERSION), registry=REGISTRY)
    seed()
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        os.environ["CONSOLE_LOG_ROOT"] = str(work / "logs")
        app = create_app()
        with listen(app) as port:
            exercise(port, work, app.extensions["console_engine"])
        evidence(work)


if __name__ == "__main__":
    main()
