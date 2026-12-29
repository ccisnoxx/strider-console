"""a4 C10。只限一次性 C10 Docker 网络和专属控制、业务、平台存储。"""
from contextlib import closing, ExitStack
from dataclasses import replace
from pathlib import Path
import hashlib
import json
import os
import secrets
import subprocess
import sys
import time

import pymysql
from redis import Redis
import sqlalchemy as sa
from strider import Request, control
from strider.core.serialization import serialize_request_v2
from strider.diagnostics import event_inventory
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider_console.adapters.strider.dispatch import Control
from strider_console.adapters.strider.evidence import settlement
from strider_console.services import resources
from strider_console.models import crawl_run, execution, resource_claim, run_event
from strider_console.node_agent import NodeAgent, NodeConfig

import c10_worker
import g1_acceptance as g1
import g2_acceptance as g2


def prepare(kind, stack, api, bindings, origin):
    root = g1.ROOT
    baked = json.loads(Path("c10_build.json").read_text())[kind]
    assert baked["source_digest"] == os.environ["G1_SOURCE"] and baked["git_sha"] == os.environ["G1_BASE"]
    assert baked["source_digest"] == "sha256:" + hashlib.sha256(Path("c10_worker.py").read_bytes()).hexdigest()
    meta = dict(repository="local_g1", git_sha=baked["git_sha"], git_ref=baked["git_sha"],
                source_digest=baked["source_digest"], image_digest=os.environ["G1_DIGEST"],
                image_id=os.environ["G1_ID"], lock_digest=g1.readiness.installed_lock(),
                python_version=g1.platform.python_version(), framework_version="1.0.0a5",
                manifest=baked["manifest"], registry=baked["registry"], passed=True)
    spec = dict(project_id="g1", environment="test", release_id="build", pool="private", backend="docker",
                control_ref="control", config_revision="cfg1", binding_revision="bind1", bindings=bindings)
    root.mkdir()
    (root / "artifacts.json").write_text(json.dumps({"build": meta}))
    (root / "targets.json").write_text(json.dumps({"local": spec}))
    build = g1.publications.artifact("build", "g1", "local_g1")
    plan = g1.publications.target("local", build, "test")
    node = "node-a"
    cfg = NodeConfig(
        node_id=node, deployment_id="local", publications_root=str(root), log_root="/tmp/logs/" + node,
        control_redis={"host": "g1ctrl"}, capacity=1, verify_docker=True,
        log_proxy_host="127.0.0.1", log_proxy_port=0, log_proxy_token=secrets.token_hex(24),
        live_inspect=dict(image_id=meta["image_id"], baked=baked, registry=baked["registry"]),
        extra_run_args=("--network", os.environ["G2_NETWORK"], "-e", "G1_PASSWORD"),
        worker_env={"G1_HTTP": str(origin), "G1_BUSINESS": os.environ["G1_BUSINESS"]},
    )
    agent = NodeAgent(cfg)
    agent.start(start_supervisor=False)
    stack.callback(agent.stop)
    checks = agent._checks
    assert checks["bindings"] == bindings and checks["sink_targets"] == {g1.SINK: "orders"}
    assert checks["preflight_pids"]["orders"] != os.getpid() and checks["delivery"] == ["transactional"]
    if kind == "TaskSpider":
        assert checks["task_tables"] == {"orders": "jobs"}
    else:
        assert checks["batches"]["orders"]["source"] == "jobs"
    print("PREFLIGHT", node, kind, checks["entries"], flush=True)
    api.call("/projects/g1/releases", {"environment": "test", "artifact_id": "build"}, 201)
    api.call("/deployments", {"target_id": "local", "environment": "test", "release_id": "build"}, 201)
    api.call(f"/deployments/local/nodes/{node}/register", {})
    active = api.call("/deployments/local/activate", {"expected_revision": 0})
    job = api.call("/jobs", {"project_id": "g1", "environment": "test", "entry": "orders",
                              **({} if os.environ["G1_BUSINESS"] in ("orders_taskempty", "orders_batchdue",
                                                                  "orders_taskexpired", "orders_batchexpired")
                                 else {"min_inserted": {g1.SINK: 1}}), "expected_default_revision": active["revision"],
                              "recovery_mode": "none"}, 201)
    route = {k: plan[k] for k in ("namespace", "control_ref", "release_id", "config_revision", "binding_revision")}
    route.update(backend="docker", ready=True, image_digest=meta["image_digest"], registry=baked["registry"],
                 redis={"host": "g1ctrl"}, business={"redis": {"host": "g1biz", "db": 0}, "mysql": {
                     "host": "g1db", "username": "root", "password": os.environ["G1_PASSWORD"],
                     "database": os.environ["G1_BUSINESS"]}})
    os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps({"local": route})
    return job["job_id"], agent, Control({"local": route})


def setup(db, case):
    db.execute("CREATE TABLE jobs(id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
    source = MysqlTaskSource("jobs", ["id"], mysqldb=db, auto_migrate_schema=True)
    source.ensure_schema()
    source.prepare_run_results()
    source.create_default_dispatch_store()
    coord = MysqlBatchCoordinator("calendar", "daily", mysqldb=db)
    coord.ensure_schema()
    db.execute("CREATE TABLE dml_audit(seq BIGINT AUTO_INCREMENT PRIMARY KEY, action VARCHAR(10), target INT) ENGINE=InnoDB")
    for action in ("INSERT", "UPDATE", "DELETE"):
        row = "OLD" if action == "DELETE" else "NEW"
        db.execute(f"CREATE TRIGGER c10_{action} AFTER {action} ON orders FOR EACH ROW "
                   f"INSERT INTO dml_audit(action,target) VALUES ('{action}',{row}.id)")
    if case not in ("taskempty", "batchdue", "taskexpired", "batchexpired"):
        db.execute("INSERT INTO jobs(id) VALUES (1)")
    if case.endswith("partial"):
        db.execute("INSERT INTO jobs(id) VALUES (13)")
    if case in ("batchdue", "batchexpired"):
        first = coord.open_batch(task_source=source, runtime_run_id="Earlier")
        assert coord.close_batch(first.batch_id, expected_batch_epoch=first.batch_epoch,
                                 runtime_run_id="Earlier")
    return source, coord


def read(cur, query, *args):
    cur.execute(query, args or None)
    return cur.fetchall()


def fact(what, **values):
    print("FACT", json.dumps({"check": what, **values}, sort_keys=True, default=str), flush=True)


def docker(*args):
    return subprocess.check_output(["docker", *args], timeout=25, text=True).strip()


class Prior:
    """已有的原生工作者在调用实际写端前被冻结，平台不为它伪造第二套占用。"""

    def __init__(self, batch, client, sql, stack):
        self.client = client
        self.sql = sql
        self.batch = batch
        self.run = "PreviousBatch" if batch else "PreviousTask"
        self.key = f"c10:{self.run}:writing"
        code = ("import c10_worker,sys; "
                "worker=c10_worker.build(sys.argv[1]=='batch',sys.argv[2]); worker.run_blocking()")
        self.ident = docker("create", "--pull=never", "--network", os.environ["G2_NETWORK"],
                            "-e", "G1_PASSWORD", "-e", "G1_BUSINESS", os.environ["G1_ID"],
                            "python", "-B", "-c", code, "batch" if batch else "task", self.run)
        self.paused = False
        stack.callback(self.close)
        docker("start", self.ident)
        g2.wait_for(lambda: client.get(self.key))
        docker("pause", self.ident)
        self.paused = True
        assert self.stage() == ("PUBLISHING", 0, int(batch))
        g2.wait_for(lambda: read(sql, "SELECT 1 FROM jobs WHERE state=2 AND claim_expires_at<=UNIX_TIMESTAMP(NOW(6))"))
        assert not read(sql, "SELECT 1 FROM dml_audit")
        fact("old", status=self.stage(), lease_expired=True, dml=0)

    def stage(self):
        row, = read(self.sql, "SELECT status,seed_items_committed,batch_epoch FROM strider_task_dispatches WHERE run_id=%s", self.run)
        return row[0], row[1], row[2] or 0

    def resume(self):
        self.client.rpush(self.key + ":release", "1")
        docker("unpause", self.ident)
        self.paused = False
        g2.wait_for(lambda: self.client.get(f"c10:{self.run}:return"))
        result = self.client.get(f"c10:{self.run}:error")
        assert result == "_TaskLeaseUnavailable"
        g2.wait_for(lambda: self.stage()[0] == "ABORTED")
        fact("late", stale_error=result, stage=self.stage(), audit=read(self.sql, "SELECT action,target FROM dml_audit"))
        assert not read(self.sql, "SELECT 1 FROM strider_sink_receipts WHERE run_id=%s", self.run)
        assert not read(self.sql, "SELECT 1 FROM strider_sink_commits WHERE run_id=%s", self.run)

    def close(self):
        if self.paused:
            docker("unpause", self.ident)
        if docker("inspect", "--format", "{{.State.Running}}", self.ident) == "true":
            docker("stop", "-t", "3", self.ident)
        docker("rm", self.ident)


IDLE = dict(active=0, unsettled=0, pending_nodes=0)
FAULTS = {"taskack": "pending_root_acks", "batchprior": "prior_failures", "tasklost": "baseline"}


def observe_pause(case, run, client, sql, coord, source, route, snap, detail, held, ident):
    stage = {
        "taskpending": "written", "batchpending": "written",
        "taskunsettled": "settling", "batchunsettled": "settling",
        "tasknodes": "node", "tasklost": "node", "batchpeer": "drained",
    }.get(case)
    if not stage:
        return
    gate = f"c10:{run}:{stage}"
    g2.wait_for(lambda: client.get(gate))
    expected = dict(active=int(stage in ("written", "node")), unsettled=int(stage == "settling"),
                    pending_nodes=int(stage == "node"))
    original = held()
    facts = settlement(route, snap)
    tasks = facts["check"]["tasks"]
    assert tasks["dispatch"]["counts"] == expected == facts["inventory"]["task_dispatch"]
    assert settlement(route, snap, tasks_only=True)["check"]["tasks"] == tasks
    committed = read(sql, "SELECT commit_id FROM strider_sink_commits WHERE run_id=%s", run)
    assert len(committed) == int(stage != "node")
    g1.dispatch()
    interim = detail()
    assert not interim["settled"] and interim["acceptance_status"] != "PASSED"
    assert interim["inventory"]["task_dispatch"] == expected
    assert held() == original
    fact("paused", stage=stage, dispatch=expected, committed=len(committed), locks=len(original),
         state=interim["acceptance_status"], settled=interim["settled"])
    if stage == "drained":
        peer = coord.open_batch(task_source=source, runtime_run_id="Other")
        assert peer.batch_epoch == 1
        assert coord.close_batch(peer.batch_id, expected_batch_epoch=1, total_count=1, done_count=1,
                                 runtime_run_id="Other")
        assert not read(sql, "SELECT 1 FROM strider_sink_commits WHERE run_id='Other'")
        assert read(sql, "SELECT closed_by FROM strider_batch_runs WHERE runtime_run_id='Other'") == (("local",),)
    if stage == "written":
        subprocess.run(["docker", "kill", ident], timeout=12, check=True)
    else:
        client.rpush(gate + ":release", "1")


def check_business(case, epoch, sql, api, detail):
    run = detail["runtime_run_id"]
    expected = int(case not in ("taskempty", "batchdue", "taskexpired", "batchexpired"))
    targets = [100 * i + 1 for i in range(1, epoch + 1)] if case.startswith("batch") else [1]
    if case == "taskrerun":
        targets = [1, 2]
    if not expected:
        targets = []
    audit = read(sql, "SELECT action,target FROM dml_audit ORDER BY seq")
    assert list(audit) == [("INSERT", target) for target in targets]
    amounts = [(1, 100), (2, 200)] if case == "taskrerun" else [(target, 100) for target in targets]
    assert list(read(sql, "SELECT id,amount FROM orders ORDER BY id")) == amounts
    receipts = read(sql, "SELECT request_id,pipeline_name,fencing_token FROM strider_sink_receipts WHERE run_id=%s", run)
    commits = read(sql, "SELECT request_id,sink_id,fencing_token,commit_id,result FROM strider_sink_commits "
                   "WHERE run_id=%s", run)
    assert len(receipts) == len(commits) == expected
    assert list(receipts) == [row[:3] for row in commits]
    for request, sink, token, _, raw in commits:
        result = json.loads(raw)
        assert result["ok"] and result["status"] == "committed" and sink == g1.SINK
        assert result["committed_count"] == result["inserted_count"] == result["receipt_reserved_count"] == 1
        assert read(sql, "SELECT fencing_token FROM strider_task_fences WHERE run_id=%s AND request_id=%s",
                    run, request) == ((token,),)
    page = api.call("/runs/" + detail["crawl_run_id"] + "/commits")
    assert page["total_count"] == expected and not page["has_more"]
    assert [(i["commit_id"], i["request_id"]) for i in page["items"]] == [(c[3], c[0]) for c in commits]
    if case in ("batchdue", "batchexpired"):
        assert not detail["delivery_summaries"]
        fact("business", run=run, audit=audit, receipts=0, commits=[], rows=[])
        return
    summary, = detail["delivery_summaries"]
    assert summary["sink_id"] == g1.SINK and summary["target_table"] == "orders"
    assert summary["commit_count"] == expected
    if expected:
        assert summary["coverage"]["complete"] and summary["coverage"]["receipts"] == 1
        assert summary["inserted_count"] == summary["committed_count"] == 1
        assert summary["min_inserted"]["verdict"] == "PASSED"
    fact("business", run=run, audit=audit, commits=[c[3] for c in commits], receipts=len(receipts),
         coverage=summary["coverage"], rows=read(sql, "SELECT id,state,claim_attempt,batch_epoch FROM jobs"))


def check_result(case, epoch, detail, record, claims):
    batch = case.startswith("batch")
    pending, partial = case.endswith("pending"), case.endswith("partial")
    blocked = pending or partial or case in FAULTS or case.endswith("expired")
    assert detail["exit_status"] == "VERIFIED" and detail["owner_epoch"] == 2
    assert detail["exit_code"] == record.exit_proof.exit_code == (137 if pending else int(partial))
    assert detail["evidence_status"] == ("INCOMPLETE" if pending else "CONFIRMED")
    assert detail["dispatch_phase"] == "CONFIRMED" and len(detail["attempts"]) == 1
    assert detail["settled"] == (not blocked)
    kinds = {"task_source", "queue", "outbox", "sink"}
    if batch:
        kinds.add("coordinator")
    assert {r["kind"] for r in detail["held"]} == (kinds if blocked else set())
    assert len(detail["held"]) == len(claims) == (len(kinds) if blocked else 0)
    inv = detail["inventory"]
    assert inv["task_dispatch"] == (dict(IDLE, active=1) if pending else IDLE)
    assert not any(inv["outbox"].values())
    monitor = detail["batch_monitor" if batch else "task_monitor"]
    assert monitor["confirmed"] == (not pending and case != "batchexpired")
    if pending:
        assert "task.dispatch_pending" in detail["risks"] and monitor["settlement"] is None
    elif case in ("batchdue", "batchexpired"):
        assert monitor["origin"] == "not_due" and monitor["settlement"] is None
    else:
        counts = monitor["settlement"]
        assert counts["succeeded"] == int(case not in ("taskempty", "taskexpired")) and counts["failed"] == int(partial)
        assert counts["done"] == counts["succeeded"] + counts["failed"]
        if batch:
            assert monitor["origin"] == ("takeover" if case == "batchtakeover" else "new")
            assert monitor["batch_epoch"] == epoch and monitor["batch_id"] == str(epoch)
            assert monitor["closed_by"] == ("peer" if case == "batchpeer" else "local")
        else:
            assert monitor["stock"]["doing"] == 0 and monitor["stock"]["done"] == counts["done"] + int(case == "taskrerun")
    if pending or partial:
        assert detail["acceptance_status"] == "FAILED"
        if partial:
            assert "source_failed" in detail["risks"]
    elif case.endswith("expired"):
        assert detail["acceptance_status"] == "UNKNOWN"
        assert inv["queue"]["tombstone_evictions"] == inv["queue"]["completed"] == 0
        assert "queue_evidence_lost" in detail["risks"]
    elif case in FAULTS:
        assert detail["acceptance_status"] == "UNKNOWN"
        if case == "tasklost":
            assert "queue_evidence_lost" in detail["risks"] and "tombstone_evictions" not in inv["queue"]
        else:
            field = FAULTS[case]
            assert "queue." + field in detail["risks"] and inv["queue"][field] == 1
    else:
        assert detail["acceptance_status"] == ("NOT_APPLICABLE" if case == "batchdue" else "PASSED")
        assert not detail["risks"]
        if case == "tasknodes":
            assert inv["queue"]["completed"] == 1 and inv["queue"]["tombstone_evictions"] == 0
        else:
            assert inv["before_first_claim"] and "tombstone_evictions" not in inv["queue"]


def rerun_on_peer(case, api, engine, rid, agent, stack):
    def snapshot(rid):
        with engine.connect() as conn:
            return conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))

    def redis_keys(snap):
        keys = [json.loads(key) for key in snap["resource_keys"]]
        spaces = [key[-2:] for key in keys if key[0] == "redis"]
        name = "orders:" + snap["runtime_run_id"]
        assert sorted(spaces) == [["outbox", name], ["queue", name]]

    parent = snapshot(rid)
    assert parent["deployment"]["node"]["id"] == "node-a"
    path = "/runs/" + rid
    assert api.call(path)["exit_status"] == "VERIFIED"
    peer = NodeAgent(replace(agent.config, node_id="node-b", log_root="/tmp/logs/node-b"))
    peer.start(start_supervisor=False)
    stack.callback(peer.stop)
    assert peer._checks["task_tables"] == {"orders": "jobs"}
    api.call("/deployments/local/nodes/node-b/register", {})
    api.call("/deployments/local/nodes/node-a/drain", {})
    op = api.call(path + "/rerun", {"execution_id": parent["execution_id"]}, 202,
                  **{"Idempotency-Key": case})
    g1.dispatch()
    result = api.call(path + "/operations/" + op["id"])
    assert result["state"] == "ACCEPTED", result.get("reason")
    child = snapshot(result["result"]["crawl_run_id"])
    assert child["parent_run_id"] == rid and child["deployment"]["node"]["id"] == "node-b"
    for field in ("crawl_run_id", "runtime_run_id", "control_run_id"):
        assert child[field] != parent[field]
    redis_keys(parent)
    redis_keys(child)
    fact("rerun", parent=parent["runtime_run_id"], child=child["runtime_run_id"], nodes=["node-a", "node-b"])
    return peer, child


def check_drift(api, agent, child, client, sql):
    # 两节点均已通过 jobs 预检，只在实际 Worker 构建时切换任务源。
    sql.execute("CREATE TABLE other_jobs LIKE jobs")
    sql.execute("INSERT INTO other_jobs(id) VALUES (3)")
    client.set("c10:drift", "1")
    before = set(client.scan_iter())
    cid = child["control_run_id"]
    g1.dispatch()
    assert set(client.scan_iter()) == before
    g2.launch(agent, cid)
    end = g2.finish(agent, cid, 1)
    assert "worker_sink_binding_mismatch" in end.terminal_receipt["error"]
    assert client.get("c10:closed") == cid, client.get("c10:closed")
    # RuntimeContext 装配时为该运行建空事件索引，只允许初始化标记，不能出现事件或队列数据。
    box = c10_worker.RedisEventOutboxStore("orders:" + child["runtime_run_id"], redis_client=client)
    assert set(client.scan_iter()) == before | {"c10:closed", box.key_run_index}
    events = event_inventory(box, runtime_run_id=child["runtime_run_id"])
    assert all(events.require(field) == 0 for field in ("pending", "leased", "succeeded", "dead"))
    assert read(sql, "SELECT state,claim_attempt FROM jobs WHERE id=2") == ((0, 0),)
    assert read(sql, "SELECT state,claim_attempt FROM other_jobs") == ((0, 0),)
    assert read(sql, "SELECT action,target FROM dml_audit") == (("INSERT", 1),)
    assert read(sql, "SELECT id,amount FROM orders") == ((1, 100),)
    for table in ("strider_task_dispatches", "strider_sink_receipts", "strider_sink_commits"):
        assert not read(sql, "SELECT 1 FROM " + table + " WHERE run_id=%s", cid)
    g1.dispatch()
    detail = api.call("/runs/" + child["crawl_run_id"])
    assert detail["control_status"] == "failed" and detail["exit_status"] == "VERIFIED"
    assert detail["acceptance_status"] != "PASSED"
    fact("drift", source="other_jobs", claims=0, dml=0, closed=True, status=detail["acceptance_status"])


def execute(case, api, engine, job, agent, ctrl, client, sql, source, coord, prior=None, epoch=1, previous=None, rid=None):
    if rid is None:
        path = f"/jobs/{job}/runs"
        headers = {"Idempotency-Key": f"c10-{case}-{epoch}"}
        body = {"parameters": {"scenario": 0}}
        accepted = api.call(path, body, 202, **headers)
        assert accepted["decision"] == "ACCEPTED" and api.call(path, body, 202, **headers) == accepted
        rid = accepted["crawl_run_id"]
    with engine.connect() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
    run = snap["runtime_run_id"]
    cid = snap["control_run_id"]
    store = agent.supervisor.store

    def held():
        with engine.connect() as conn:
            return dict(conn.execute(sa.select(resource_claim.c.resource_key, resource_claim.c.generation)
                                     .where(resource_claim.c.crawl_run_id == rid)).all())

    def detail():
        return api.call("/runs/" + rid)

    initial = held()
    assert set(initial) == set(snap["resource_keys"]) and len(initial) == (7 if case.startswith("batch") else 6)
    assert run == cid and snap["recovery_mode"] == "none"
    fact("accepted", run=run, kind=snap["spider_kind"], held=sorted(initial.values()))
    if previous:
        first_id, original, first_monitor = previous
        assert api.call("/runs/" + first_id)["batch_monitor"] == first_monitor
        common = initial.keys() & original.keys()
        assert len(common) >= 3 and all(initial[k] > original[k] for k in common)
        with engine.begin() as conn:
            assert resources.release_claims(conn, first_id, original) == {}
        assert held() == initial
        fact("generations", shared=len(common), newer=True, released_by_old=0)
    g1.dispatch()
    assert detail()["dispatch_phase"] == "CONFIRMED"
    assert store.get(cid) and store.get(cid).status == control.RunStatus.QUEUED
    assert store.claim_owner(cid, "old", agent.config.node_id, 0.1, activation_token="old", execution_backend="docker")[1]
    g2.wait_for(lambda: store.get(cid).owner_lease_expires_at < time.time())
    current = g2.launch(agent, cid, takeover=True)
    assert current.owner_epoch == 2
    assert not store.record_worker_heartbeat(cid, owner_epoch=1, activation_token="old", execution_ref=current.execution_ref)
    assert not store.record_worker_terminal(cid, owner_epoch=1, activation_token="old", execution_ref=current.execution_ref,
                                            status=control.RunStatus.SUCCEEDED, exit_code=0)[1]
    ident = current.execution_ref[7:]
    if prior:
        gate = f"c10:{run}:writing"
        g2.wait_for(lambda: client.get(gate))
        owner, attempt, actual = read(sql, "SELECT claim_owner,claim_attempt,batch_epoch FROM jobs")[0]
        fact("takeover", epoch=actual, attempt=attempt, owner=owner, current=run, prior=prior.stage())
        assert owner == run + ":runner" and actual == (epoch if prior.batch else 0)
        assert attempt == (2 if epoch == 1 else 1)
        assert not read(sql, "SELECT 1 FROM strider_sink_commits WHERE run_id=%s", run)
        if not prior.batch or epoch == 2:
            prior.resume()
            assert read(sql, "SELECT count(*) FROM dml_audit")[0][0] == epoch - 1
        client.rpush(gate + ":release", "1")
    observe_pause(case, run, client, sql, coord, source, ctrl.routes["local"], snap, detail, held, ident)
    code = int(subprocess.check_output(["docker", "wait", ident], timeout=40))
    if case.endswith("pending"):
        assert code == 137
        # 强制旧租约失效，换独立连接认领退出观测，旧句柄随后不能覆写证明。
        store.transition(cid, expected_statuses=None, updater=lambda rec: setattr(rec, "owner_lease_expires_at", 1))
        with Redis(host="g1ctrl") as other:
            ns = agent.context.node_namespace
            peer = control.WorkerSupervisor(
                control.RedisRunStore(other, ns), control.RedisCommandQueue(other, ns),
                agent.supervisor.spider_registry, host_id=agent.config.node_id, execution_backend=agent.backend,
            )
            assert peer.reconcile_runs() == 1 and peer.reconcile_runs() == 0
            proof = peer.store.get(cid).exit_proof
        agent.supervisor.reap_finished()
        assert store.get(cid).exit_proof == proof
        assert not store.get(cid).terminal_receipt
    else:
        assert agent.supervisor.reap_finished() == 1
        assert store.get(cid).terminal_receipt["owner_epoch"] == 2
    record = store.get(cid)
    assert record.exit_proof.matches(record) and record.exit_proof.source == "docker.inspect"
    assert record.exit_proof.execution_ref == current.execution_ref and record.owner_epoch == 2
    assert not record.owner_lease_expires_at and not store.count_active_runs()
    assert not docker("ps", "-aq", "--filter", "id=" + ident)
    fact("exit", proof=record.exit_proof.source, epoch=record.owner_epoch, code=code,
         result=(record.terminal_receipt or {}).get("run_result"), stale_rejected=True,
         takeover_reap=case.endswith("pending"))
    if case.endswith("expired"):
        # 模拟迟到领取。只淘汰已完成墓碑，保留真实领取生成的基线、计数与 fence。
        queue = c10_worker.RedisLeaseQueue("orders:" + run, redis_client=client)
        queue.enqueue("other", serialize_request_v2(Request(url="http://127.0.0.1/"), run_id=run, request_id="other"))
        claim, = queue.claim("other", lease_seconds=30, count=1)
        assert queue.ack(claim.request_id, claim.lease_token)
        assert client.zrem(queue.key_completed, claim.request_id) == 1
        assert client.get(queue.key_eviction_baseline) == "1"
    if case == "tasklost":
        queue = c10_worker.RedisLeaseQueue("orders:" + run, redis_client=client)
        assert client.delete(queue.key_eviction_baseline) == 1
    if case in ("taskack", "batchprior"):
        queue = c10_worker.RedisLeaseQueue("orders:" + run, redis_client=client)
        field = FAULTS[case]
        assert client.hset(getattr(queue, "key_" + field), "unfinished", "1") == 1
        assert client.hlen(getattr(queue, "key_" + field)) == 1
    g1.dispatch()
    final = detail()
    g1.dispatch()
    repeated = detail()
    fields = ("control_status", "acceptance_status", "settled", "held", "risks", "inventory",
              "exit_status", "evidence_status", "task_monitor", "batch_monitor", "delivery_summaries")
    # 待核销时平台可追加审计修订。核对业务事实、提交集合与占用，不要求修订号停滞。
    for k in fields:
        if k == "delivery_summaries":
            assert [dict(row, revision=None) for row in repeated[k]] == [dict(row, revision=None) for row in final[k]]
        else:
            assert repeated.get(k) == final.get(k), k
    with engine.connect() as conn:
        row = conn.execute(sa.select(execution).where(execution.c.id == snap["execution_id"])).one()
        assert row.control_run_id == cid and row.owner_epoch == 2 and not row.superseded
        assert conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid)) == snap
        events = conn.execute(sa.select(run_event).where(run_event.c.execution_id == row.id)).all()
        assert [e.owner_epoch for e in events if e.source == "exit"] == [2]
        assert any(e.source == "assessment" and e.payload["acceptance_status"] == final["acceptance_status"]
                   for e in events)
    fact("detail", **{k: final.get(k) for k in fields if k != "delivery_summaries"})
    check_result(case, epoch, final, record, held())
    check_business(case, epoch, sql, api, final)
    if case.endswith("expired"):
        # 清除本场景的领取痕迹，历史已见过真实基线，复读仍不得升级成功。
        assert client.delete(queue.key_eviction_baseline, queue.key_fence, queue.key_tombstone_evictions) == 3
        g1.dispatch()
        lost = detail()
        assert lost["inventory"]["before_first_claim"]
        assert lost["acceptance_status"] == "UNKNOWN" and "queue_evidence_lost" in lost["risks"]
        assert not lost["settled"] and lost["held"] == final["held"]
        fact("lost", gaps=lost["risks"], held=len(held()))
    return rid, initial, final.get("batch_monitor")


def main(case):
    assert __debug__ and Path.cwd() == Path("/app") and os.environ["G2_NETWORK"].startswith("container:isolated-c04-")
    assert case in ("task", "batch", "taskrerun", "taskdrift", "taskpending", "batchpending", "batchpeer", "tasknodes",
                    "taskunsettled", "batchunsettled", "taskpartial", "batchpartial", "taskempty",
                    "batchdue", "taskexpired", "batchexpired", "tasklost", "taskack", "batchprior", "tasktakeover", "batchtakeover")
    kind = "BatchSpider" if case.startswith("batch") else "TaskSpider"
    assert g1.probe_installed_strider()["compatible"]
    bindings = g1.setup_stores(case)
    app, engine = g1.create_app(), g1.platform_engine()
    with ExitStack() as stack:
        stack.callback(engine.dispose)
        stack.callback(app.extensions["console_engine"].dispose)
        origin = stack.enter_context(g1.http(g1.orders))
        api = g1.Api(stack.enter_context(g1.http(app)))
        api.login(engine)
        db = stack.enter_context(closing(c10_worker.database()))
        source, coord = setup(db, case)
        job, agent, ctrl = prepare(kind, stack, api, bindings, origin)
        client = stack.enter_context(Redis(host="g1biz", decode_responses=True))
        conn = stack.enter_context(pymysql.connect(host="g1db", user="root", password=os.environ["G1_PASSWORD"],
                                                   database=os.environ["G1_BUSINESS"], autocommit=True))
        sql = stack.enter_context(conn.cursor())
        rid = None
        if case in ("taskrerun", "taskdrift"):
            parent, _, _ = execute("task", api, engine, job, agent, ctrl, client, sql, source, coord)
            sql.execute("INSERT INTO jobs(id) VALUES (2)")
            agent, child = rerun_on_peer(case, api, engine, parent, agent, stack)
            rid = child["crawl_run_id"]
        prior = Prior(kind == "BatchSpider", client, sql, stack) if case.endswith("takeover") else None
        if case == "taskdrift":
            check_drift(api, agent, child, client, sql)
        else:
            first = execute(case, api, engine, job, agent, ctrl, client, sql, source, coord, prior, rid=rid)
        if case == "batchtakeover":
            next_batch = coord.open_batch(task_source=source, runtime_run_id="Next", now=time.time() + 90000)
            assert next_batch.batch_epoch == 2
            execute(case, api, engine, job, agent, ctrl, client, sql, source, coord, prior, epoch=2, previous=first)
    print("PASS", case, flush=True)


if __name__ == "__main__":
    main(sys.argv[1])
