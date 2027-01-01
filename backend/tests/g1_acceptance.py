"""仅在 G1 一次性内部网络执行。每次创建独立的两个库，禁止复用在用数据。"""

import hashlib
import json
import multiprocessing
import os
import platform
import runpy
import secrets
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from http.client import HTTPConnection
from pathlib import Path
from threading import Thread

import pymysql
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from redis import Redis
from werkzeug.serving import make_server

from strider import control
from strider.db.mysqldb import MysqlDB
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue
from strider_console.adapters.strider import readiness
from strider_console.adapters.strider.output import LoggingBackend
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.api import create_app
from strider_console.db import platform_engine
from strider_console.models import crawl_run, dispatch_outbox, execution, project, resource_claim, run_event
from strider_console.release_manifest import probe_installed_strider
from strider_console.services import access, publications, resources
from strider_console.services.snapshots import request_digest

ROOT = Path("/tmp/g1-publications")
CASES = {"success": 0, "nonzero": 1, "dead": 2, "stop": 3, "missing": 0, "unavailable": 0, "baseline": 0,
         "proof": 0, "mysql": 0, "prior_failures": 0, "pending_root_acks": 0}
REGISTRY = {"orders": "g1_worker:build_orders"}
SINK = "default:main"
MANIFEST = """apiVersion: strider.console/v1
project: g1
framework: {name: strider, version: 1.0.0a7}
spiders:
  - name: orders
    kind: Spider
    factory: g1_worker:build_orders
    execution: {mode: oneshot, replicas: 1}
    queue: {scope: run}
    recovery: {mode: none}
    connections: [biz, events]
    parameters:
      type: object
      additionalProperties: false
      properties:
        scenario: {type: integer, minimum: 0, maximum: 3, default: 0}
"""


def setup_stores(case):
    password = os.environ["G1_PASSWORD"]
    business = "orders_" + case
    platform_db = "platform_" + case
    for _ in range(200):
        try:
            db = pymysql.connect(host="g1db", user="root", password=password, connect_timeout=1)
            break
        except pymysql.err.OperationalError:
            time.sleep(0.2)
    else:
        raise RuntimeError("私有 MySQL 未就绪")
    with closing(db), db.cursor() as cursor:
        cursor.execute("SELECT VERSION(), @@server_uuid")
        version, server = cursor.fetchone()
        assert version == "8.4.6"
        # case 仅取本文件中列出的固定场景，建库遇同名即拒绝。
        for name in (business, platform_db):
            assert name.isidentifier() and name.isascii()
            cursor.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4")
    os.environ.update(CONSOLE_MYSQL_USER="root", CONSOLE_MYSQL_PASSWORD=password, CONSOLE_MYSQL_HOST="g1db",
                      CONSOLE_MYSQL_DATABASE=platform_db, CONSOLE_PUBLICATIONS=str(ROOT),
                      CONSOLE_LOG_ROOT="/tmp/g1-logs", G1_BUSINESS=business)
    command.upgrade(Config("backend/alembic.ini"), "head")
    with closing(MysqlDB(ip="g1db", user_name="root", user_pass=password, db=business)) as writer:
        writer.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount INT NOT NULL) ENGINE=InnoDB")
        MysqlReceiptStore(writer).ensure_schema()
    with Redis(host="g1biz", decode_responses=True) as client:
        assert client.info("server")["redis_version"] == "7.4.5"
        ident = ensure_redis_identity(client)
    return {"biz": {"kind": "mysql", "instance": server, "db": business},
            "events": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": ident.generation}}


@contextmanager
def http(app, *, threaded=False):
    with make_server("127.0.0.1", 0, app, threaded=threaded) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def orders(environ, start_response):
    assert environ["PATH_INFO"] in {"/orders/1", "/orders/2"}
    start_response("200 OK", [("Content-Type", "text/plain; charset=utf-8")])
    return [environ["PATH_INFO"][-1].encode()]


class Api:
    def __init__(self, port):
        self.port = port
        self.headers = {}

    def call(self, path, data=None, code=200, **headers):
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=15)) as conn:
            url = path if path == "/healthz" else "/api/v1" + path
            conn.request("GET" if data is None else "POST", url, None if data is None else json.dumps(data),
                         {"Content-Type": "application/json", **self.headers, **headers})
            response = conn.getresponse()
            payload = json.loads(response.read())
            assert response.status == code, (path, response.status, payload.get("error"))
            return payload

    def login(self, engine):
        assert self.call("/healthz") == {"revision": "0021", "database": "ok"}
        admin, user = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
        with engine.begin() as conn:
            conn.execute(project.insert().values(id="g1", repository="local_g1"))
            access.create_account(conn, "g1_admin", admin, [("g1", "test")])
            uid = access.create_account(conn, "g1_user", user)
            token = access.login(conn, "g1_admin", admin)["access_token"]
            account = access.authenticate(conn, f"Bearer {token}", "member.grant")
            access.set_role(conn, account, "g1", "test", uid, "operator")
        auth = self.call("/auth/login", {"username": "g1_user", "password": user})
        self.headers["Authorization"] = "Bearer " + auth["access_token"]


def prepare(api, bindings, env):
    source = "sha256:" + hashlib.sha256(Path("g1_worker.py").read_bytes()).hexdigest()
    assert source == os.environ["G1_SOURCE"]
    base = os.environ["G1_BASE"]
    meta = dict(repository="local_g1", git_sha=base, git_ref=base, source_digest=source,
                image_digest=os.environ["G1_DIGEST"], image_id=os.environ["G1_ID"],
                lock_digest=readiness.installed_lock(), python_version=platform.python_version(),
                framework_version="1.0.0a7", manifest=MANIFEST, registry=REGISTRY, passed=True)
    spec = dict(project_id="g1", environment="test", release_id="build", pool="private", backend="local",
                control_ref="control", config_revision="cfg1", binding_revision="bind1", bindings=bindings)
    ROOT.mkdir()
    (ROOT / "artifacts.json").write_text(json.dumps({"build": meta}))
    (ROOT / "targets.json").write_text(json.dumps({"local": spec}))
    build = publications.artifact("build", "g1", "local_g1")
    plan = publications.target("local", build, "test")
    baked = json.loads(Path("g1_build.json").read_text())
    checks = readiness.inspect(plan, build, image_id=meta["image_id"], baked=baked,
                               registry=baked["registry"], env=env)
    assert checks["bindings"] == bindings and checks["sink_targets"] == {SINK: "orders"}
    assert checks["preflight_pids"]["orders"] != os.getpid()
    assert checks["delivery"] == ["transactional"] and checks["entries"] == {"orders": "Spider"}
    print("PREFLIGHT", json.dumps(checks))
    reporter = readiness.Reporter(ROOT / "live/local", plan, build)
    reporter.publish(checks, capacity=1)
    api.call("/projects/g1/releases", {"environment": "test", "artifact_id": "build"}, 201)
    api.call("/deployments", {"target_id": "local", "environment": "test", "release_id": "build"}, 201)
    active = api.call("/deployments/local/activate", {"expected_revision": 0})
    job = api.call("/jobs", {"project_id": "g1", "environment": "test", "entry": "orders",
                              "min_inserted": {SINK: 2}, "expected_default_revision": active["revision"]}, 201)
    route = {k: plan[k] for k in ("namespace", "control_ref", "release_id", "config_revision", "binding_revision")}
    route.update(backend="local", ready=True, image_digest=meta["image_digest"], registry=REGISTRY,
                 redis={"host": "g1ctrl"}, business={"redis": {"host": "g1biz", "db": 0}, "mysql": {
                     "host": "g1db", "username": "root", "password": env["G1_PASSWORD"],
                     "database": env["G1_BUSINESS"]}})
    os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps({"local": route})
    return job["job_id"], route["namespace"], reporter, checks


def _dispatch_once(environ):
    # forkserver 不继承控制器后续的环境变更。每次都用当前的路由和凭据执行模块入口。
    os.environ.clear()
    os.environ.update(environ)
    sys.argv = ["strider_console.dispatcher", "--once"]
    runpy.run_module("strider_console.dispatcher", run_name="__main__", alter_sys=True)


def dispatch():
    command = [sys.executable, "-m", "strider_console.dispatcher", "--once"]
    if os.environ.get("REPLAY_DISPATCH") != "forkserver":
        subprocess.run(command, check=True, timeout=30)
        return

    # 控制器已有 HTTP 和节点线程。独立的单线程进程只预导入模块，不继承客户端或复用执行进程。
    ctx = multiprocessing.get_context("forkserver")
    ctx.set_forkserver_preload(["strider_console.dispatcher", "g1_acceptance"])
    child = ctx.Process(target=_dispatch_once, args=(dict(os.environ),))
    deadline = time.monotonic() + 30
    child.start()
    try:
        child.join(max(0, deadline - time.monotonic()))
        if child.exitcode is None:
            raise subprocess.TimeoutExpired(command, 30)
        if child.exitcode:
            raise subprocess.CalledProcessError(child.exitcode, command)
    finally:
        if child.is_alive():
            child.kill()
            child.join()
        child.close()


def main(case):
    if not __debug__ or case not in CASES or Path.cwd() != Path("/app"):
        raise RuntimeError("仅支持在 G1 验收容器开启断言执行指定场景")
    assert not {"sitecustomize", "strider_console.control_compat"} & sys.modules.keys()
    assert platform.python_version() == "3.12.11"
    probe = probe_installed_strider()
    assert probe["compatible"] and len(probe["capabilities"]) == 9 and all(probe["capabilities"].values())
    print("PROBE", json.dumps(probe))
    bindings = setup_stores(case)
    app = create_app()
    engine = platform_engine()
    with http(app) as port, http(orders) as origin, Redis(host="g1ctrl") as client:
        assert client.info("server")["redis_version"] == "7.4.5"
        api = Api(port)
        api.login(engine)
        env = {name: os.environ[name] for name in ("PYTHONPATH", "PYTHONDONTWRITEBYTECODE", "G1_PASSWORD", "G1_BUSINESS")}
        env["G1_HTTP"] = str(origin)
        job, ns, reporter, checks = prepare(api, bindings, env)
        supervisor = control.WorkerSupervisor(
            control.RedisRunStore(client, ns), control.RedisCommandQueue(client, ns), REGISTRY, env=env,
            execution_backend=LoggingBackend(os.environ["CONSOLE_LOG_ROOT"], python_executable=sys.executable),
            host_id="g1local")
        try:
            reporter.publish(checks, capacity=1)
            execute(case, api, engine, job, supervisor)
        finally:
            supervisor.stop()
            engine.dispose()
            app.extensions["console_engine"].dispose()


def execute(case, api, engine, job, supervisor):
    path = f"/jobs/{job}/runs"
    params = {"parameters": {"scenario": CASES[case]}}
    headers = {"Idempotency-Key": "g1-" + case}
    accepted = api.call(path, params, 202, **headers)
    assert accepted["decision"] == "ACCEPTED"
    assert api.call(path, params, 202, **headers) == accepted
    rid = accepted["crawl_run_id"]
    with engine.connect() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
        assert snap["settlement"]["version"] == "2"
        assert snap["spider_kind"] == "Spider" and snap["deployment"]["backend"] == "local"
        assert conn.scalars(sa.select(dispatch_outbox.c.phase)).all() == ["PENDING"]
    dispatch()
    cid = snap["control_run_id"]
    start = supervisor.store.get(cid)
    assert start and start.status == control.RunStatus.QUEUED
    assert start.request_digest == request_digest(snap) and start.run_id == snap["runtime_run_id"] == cid
    assert start.parameters == params["parameters"]
    assert supervisor.process_once()
    current = supervisor.store.get(cid)
    print("START", current.status.value, current.owner_epoch)
    assert current.status == control.RunStatus.RUNNING
    dispatch()
    live = api.call(f"/runs/{rid}")
    assert live["control_status"] == "running" and live["exit_status"] != "VERIFIED"
    assert len(live["held"]) == 4 and live["owner_epoch"] == current.owner_epoch
    assert not live["settled"]
    if case == "stop":
        until = time.monotonic() + 10
        while not Path("/tmp/g1-started").is_file():
            assert time.monotonic() < until
            time.sleep(0.03)
        api.call(f"/runs/{rid}/stop", {}, 202)
        dispatch()
        stopping = api.call(f"/runs/{rid}")
        assert stopping["desired_state"] == "STOP" and len(stopping["held"]) == 4
        assert stopping["exit_status"] != "VERIFIED"
        supervisor.process_once()
    until = time.monotonic() + 25
    while not supervisor.store.get(cid).status.is_terminal:
        assert time.monotonic() < until
        supervisor.process_once()
    end = supervisor.store.get(cid)
    if case == "stop":
        assert end.terminal_receipt["status"] == end.terminal_receipt["run_result"]["execution_status"] == "stopped"
    proof = end.exit_proof
    assert proof.matches(end) and proof.source == "local_process.poll"
    assert proof.execution_ref == current.execution_ref == f"pid:{current.pid}"
    assert proof.process_birth_time == current.process_birth_time
    assert proof.owner_epoch == current.owner_epoch == end.terminal_receipt["owner_epoch"] == 1
    assert proof.supervisor_id == current.supervisor_id and end.owner_lease_expires_at is None
    assert not supervisor.store.count_active_runs() and not supervisor._executions
    with pymysql.connect(host="g1db", user="root", password=os.environ["G1_PASSWORD"],
                         database=os.environ["G1_BUSINESS"], autocommit=True) as db, db.cursor() as sql, \
            Redis(host="g1biz", decode_responses=True) as client:
        queue = RedisLeaseQueue("orders:" + cid, redis_client=client)
        actual = business_rows(sql, client, queue, cid, case)
        if case == "missing":
            assert sql.execute("DELETE FROM strider_sink_commits WHERE run_id=%s ORDER BY commit_id LIMIT 1",
                               (cid,)) == 1
        elif case == "baseline":
            assert client.delete(queue.key_eviction_baseline) == 1
        elif case == "unavailable":
            assert client.set(queue.key_staged, "g1_wrong_type", nx=True)
        elif case == "mysql":
            sql.execute("RENAME TABLE strider_sink_commits TO offline_commits")
        elif case == "proof":
            supervisor.store.save(replace(end, exit_proof=None))
        elif case in ("prior_failures", "pending_root_acks"):
            assert client.hset(getattr(queue, "key_" + case), "unfinished", "1") == 1

        dispatch()
        verify(api, engine, snap, proof, case, actual)
        if case == "unavailable":
            assert client.get(queue.key_staged) == "g1_wrong_type"
            client.delete(queue.key_staged)
        elif case == "mysql":
            sql.execute("RENAME TABLE offline_commits TO strider_sink_commits")
        elif case == "proof":
            supervisor.store.save(end)
        dispatch()
        recovered = case in ("proof", "unavailable", "mysql")
        verify(api, engine, snap, proof, "success" if recovered else case, actual, repeat=True)
        if case == "missing":
            sql.execute("SELECT id,amount FROM orders ORDER BY id")
            assert sql.fetchall() == ((1, 100), (2, 200))
            sql.execute("SELECT request_id FROM strider_sink_receipts WHERE run_id=%s", (cid,))
            assert sorted(r[0] for r in sql.fetchall()) == sorted(actual.values())
            sql.execute("SELECT commit_id,request_id FROM strider_sink_commits WHERE run_id=%s", (cid,))
            assert sql.fetchall() == ((max(actual), actual[max(actual)]),)
        else:
            assert business_rows(sql, client, queue, cid, case) == actual


def business_rows(sql, client, queue, cid, case):
    expected = 0 if case in {"nonzero", "stop"} else 1 if case == "dead" else 2
    sql.execute("SELECT id,amount FROM orders ORDER BY id")
    assert list(sql.fetchall()) == [(1, 100), (2, 200)][:expected]
    sql.execute("SELECT request_id,pipeline_name,fencing_token FROM strider_sink_receipts WHERE run_id=%s", (cid,))
    receipts = list(sql.fetchall())
    sql.execute("SELECT request_id,sink_id,fencing_token,commit_id,result FROM strider_sink_commits WHERE run_id=%s",
                (cid,))
    commits = list(sql.fetchall())
    assert len(commits) == len(receipts) == expected
    assert sorted(receipts) == sorted(row[:3] for row in commits)
    assert set(client.zrange(queue.key_completed, 0, -1)) == {row[0] for row in receipts}
    assert client.zcard(queue.key_dead) == int(case == "dead")
    for request, sink, fence, _, encoded in commits:
        result = json.loads(encoded)
        assert result["ok"] and result["status"] == "committed"
        assert result["inserted_count"] == result["committed_count"] == result["receipt_reserved_count"] == 1
        assert sink == SINK and fence > 0
        sql.execute("SELECT fencing_token FROM strider_task_fences WHERE run_id=%s AND request_id=%s", (cid, request))
        assert sql.fetchall() == ((fence,),)
    return {row[3]: row[0] for row in commits}


def verify(api, engine, snap, proof, case, actual, *, repeat=False):
    rid, cid = snap["crawl_run_id"], snap["control_run_id"]
    detail = api.call(f"/runs/{rid}")
    page = api.call(f"/runs/{rid}/commits")
    if case == "proof":
        assert not detail["delivery_summaries"] and not page["items"]
        assert detail["evidence_status"] == "INCOMPLETE"
    else:
        summary, = detail["delivery_summaries"]
    print("RESULT", case, detail["acceptance_status"], detail["risks"], detail["held"])
    assert detail["control_run_id"] == cid and detail["runtime_run_id"] == cid
    assert detail["execution_id"] == snap["execution_id"] and detail["trigger_id"] == snap["trigger_id"]
    assert detail["dispatch_phase"] == "CONFIRMED" and detail["owner_epoch"] == proof.owner_epoch
    assert detail["release"]["image_digest"] == os.environ["G1_DIGEST"]
    assert detail["exit_status"] == ("UNVERIFIED" if case == "proof" else "VERIFIED")
    assert detail["exit_code"] == (None if case == "proof" else proof.exit_code)
    assert len(detail["attempts"]) == 1 and detail["attempts"][0]["owner_epoch"] == proof.owner_epoch
    assert detail["settled"] == (case == "success")
    assert not detail["conflicts"] and not detail["manual_review"]
    expected = {"nonzero": ("FAILED", "nonzero_exit"), "dead": ("FAILED", "queue.dead"),
                "stop": ("FAILED", "control.stopped"), "missing": ("UNKNOWN", "sink.default:main.coverage"),
                "unavailable": ("UNKNOWN", "queue_unavailable"), "baseline": ("UNKNOWN", "queue_evidence_lost"),
                "proof": ("UNKNOWN", "exit_unverified"), "mysql": ("UNKNOWN", "sink.default:main.coverage"),
                "pending_root_acks": ("UNKNOWN", "queue.pending_root_acks"),
                "prior_failures": ("UNKNOWN", "queue.prior_failures")}
    if case == "success":
        assert detail["acceptance_status"] == "PASSED" and not detail["risks"]
        assert detail["evidence_status"] == "CONFIRMED" and detail["delivery_status"] == "complete"
        assert summary["coverage"] == dict(complete=True, covered=2, receipts=2, gaps=[], ratio=1.0)
        assert summary["committed_count"] == summary["inserted_count"] == summary["commit_count"] == 2
        assert summary["watermark"]["sealed"] and summary["min_inserted"]["verdict"] == "PASSED"
        assert {x["commit_id"]: x["request_id"] for x in page["items"]} == actual
        assert page["total_count"] == 2 and not page["has_more"]
        inv = detail["inventory"]
        assert inv["queue"]["completed"] == 2 and inv["queue"]["tombstone_evictions"] == 0
        assert not any(v for k, v in inv["queue"].items() if k != "completed") and not any(inv["outbox"].values())
    else:
        verdict, reason = expected[case]
        assert detail["acceptance_status"] == verdict and reason in detail["risks"]
        if case == "unavailable":
            assert detail["inventory"] is None
        elif case == "missing":
            # v2 遇到孤立收据会提前终止，不能把已读前缀当作全量统计。
            coverage = summary["coverage"]
            assert "receipt_mismatch" in coverage["gaps"] and not coverage["complete"], coverage
            assert coverage["receipts"] is coverage["covered"] is coverage["ratio"] is None, coverage
            assert summary["commit_count"] == page["total_count"] == 1
            assert [(x["commit_id"], x["request_id"]) for x in page["items"]] == [(max(actual), actual[max(actual)])]
        elif case == "mysql":
            assert not summary["coverage"]["complete"] and not page["items"]
        elif case == "baseline":
            assert "tombstone_evictions" not in detail["inventory"]["queue"]
        elif case in {"prior_failures", "pending_root_acks", "dead"}:
            assert detail["inventory"]["queue"][case] == 1
    assert proof.exit_code == int(case in ("nonzero", "dead"))
    assert detail["control_status"] == {"nonzero": "failed", "dead": "failed", "stop": "stopped"}.get(case, "succeeded")
    with engine.connect() as conn:
        row = conn.execute(sa.select(execution)).one()
        run = conn.execute(sa.select(crawl_run)).one()
        assert row.control_run_id == cid and row.owner_epoch == proof.owner_epoch
        assert row.exit_status == detail["exit_status"] and run.acceptance_status == detail["acceptance_status"]
        assert run.snapshot == snap and not row.superseded
        original = resources.original_claims(conn, row.id)
        assert sorted(original) == sorted(snap["resource_keys"]) and len(original) == 4
        held = conn.execute(sa.select(resource_claim).where(resource_claim.c.crawl_run_id.is_not(None))).all()
        expected_keys = set() if case == "success" else set(original)
        if case != "proof":
            expected_keys.discard(resources.job_slot(snap["job_id"]))
        assert {r.resource_key for r in held} == expected_keys
        assert all(r.crawl_run_id == rid and r.generation == original[r.resource_key] for r in held)
        assert sorted((r.generation, r.reason) for r in held) == sorted(
            (h["generation"], h["reason"]) for h in detail["held"])
        assert all(h["reason"] in detail["risks"] for h in detail["held"])
        events = conn.execute(sa.select(run_event).where(run_event.c.execution_id == row.id)).all()
        exits = [e.payload for e in events if e.source == "exit"]
        assert exits == ([] if case == "proof" else [{k: v for k, v in asdict(proof).items() if k != "observed_at"}])
        releases = [e.payload for e in events if e.source == "release"]
        assert sorted(r["kind"] for r in releases) == (
            ["business", "compute"] if case == "success" else [] if case == "proof" else ["compute"])
        assert {k: gen for r in releases for k, gen in r["released"].items()} == {
            k: original[k] for k in original.keys() - expected_keys}
        assert any(e.source == "receipt" and e.owner_epoch == proof.owner_epoch for e in events)
        assert any(e.source == "assessment" and e.payload["acceptance_status"] == run.acceptance_status for e in events)
        assert sum(e["source"] == "exit" for e in detail["events"]) == len(exits)
    result = {k: detail[k] for k in ("crawl_run_id", "trigger_id", "runtime_run_id", "control_run_id",
              "execution_id", "owner_epoch", "control_status", "dispatch_phase", "exit_status", "evidence_status",
              "exit_code", "acceptance_status", "settled", "risks", "held", "inventory", "run_result", "delivery_summaries")}
    print("G1", json.dumps(dict(scenario=sys.argv[1], check=case, repeat=repeat, detail=result, business=actual,
                                commits=page, release=[r["kind"] for r in releases], exit_proof=exits)))


if __name__ == "__main__":
    main(sys.argv[1])
