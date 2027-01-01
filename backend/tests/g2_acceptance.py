"""用私有 Docker 引擎、两个独立控制命名空间及真实业务存储验收节点运行。"""

import json
import os
import secrets
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from dataclasses import replace

import pymysql
import sqlalchemy as sa
from redis import Redis
from strider import control
from strider.diagnostics import queue_inventory
from strider.queue import RedisLeaseQueue
from strider_console.adapters.strider.dispatch import Control
from strider_console.models import crawl_run, execution, resource_claim, run_event
from strider_console.node_agent import NodeAgent, NodeConfig, NodeConfigError
from strider_console.release_manifest import PROTOCOL_VERSIONS
from strider_console.services.run_directives import frozen_sink_directive

import g1_acceptance as g1

GROUPS = ("retry", "drain_before", "drain_after")
CASES = {**dict.fromkeys(GROUPS, 0), "none": 0, "conflict": 2, "checkpoint": 1, "consume_only": 2, "deterministic_reseed": 3}
REGISTRY = {"orders": "g2_worker:orders"}


def declaration(cooperative):
    manifest = g1.MANIFEST.replace(g1.REGISTRY["orders"], REGISTRY["orders"])
    if cooperative:
        return manifest.replace("replicas: 1", "replicas: 1, cooperative_consumers: 1")
    return manifest.replace("mode: none", "modes: [checkpoint, consume_only, deterministic_reseed]")


def prepare(case, stack, api, bindings, origin):
    coop = case in GROUPS
    root = g1.ROOT
    baked = json.loads(Path("g2_build.json").read_text())["coop" if coop else "recovery"]
    assert baked["manifest"] == declaration(coop) and baked["registry"] == REGISTRY
    assert baked["source_digest"] == os.environ["G1_SOURCE"] and baked["git_sha"] == os.environ["G1_BASE"]
    meta = dict(repository="local_g1", git_sha=baked["git_sha"], git_ref=baked["git_sha"],
                source_digest=baked["source_digest"], image_digest=os.environ["G1_DIGEST"],
                image_id=os.environ["G1_ID"], lock_digest=g1.readiness.installed_lock(),
                python_version=g1.platform.python_version(), framework_version="1.0.0a7",
                manifest=baked["manifest"], registry=REGISTRY, passed=True)
    spec = dict(project_id="g1", environment="test", release_id="build", pool="private", backend="docker",
                control_ref="control", config_revision="cfg1", binding_revision="bind1", bindings=bindings)
    if coop:
        spec["cooperation"] = "orders"
    root.mkdir()
    (root / "artifacts.json").write_text(json.dumps({"build": meta}))
    (root / "targets.json").write_text(json.dumps({"local": spec}))
    build = g1.publications.artifact("build", "g1", "local_g1")
    plan = g1.publications.target("local", build, "test")
    agents = {}
    for node in (["node-a", "node-b"] if coop else ["node-a"]):
        cfg = NodeConfig(
            node_id=node, deployment_id="local", publications_root=str(root), log_root="/tmp/logs/" + node,
            control_redis={"host": "g1ctrl"}, capacity=1, verify_docker=True,
            log_proxy_host="127.0.0.1", log_proxy_port=0, log_proxy_token=secrets.token_hex(24),
            live_inspect=dict(image_id=meta["image_id"], baked=baked, registry=REGISTRY),
            extra_run_args=("--network", os.environ["G2_NETWORK"], "-e", "G1_PASSWORD"),
            worker_env={"G1_HTTP": str(origin), "G1_BUSINESS": os.environ["G1_BUSINESS"]},
        )
        agent = agents[node] = NodeAgent(cfg)
        agent.start(start_supervisor=False)
        stack.callback(agent.stop)
        checks = agent._checks
        assert checks["bindings"] == bindings and checks["sink_targets"] == {g1.SINK: "orders"}
        assert checks["preflight_pids"]["orders"] != os.getpid() and checks["delivery"] == ["transactional"]
        assert checks["docker_seed_protocol"] == PROTOCOL_VERSIONS
        print("PREFLIGHT", node, agent.context.node_namespace, json.dumps(checks))
    api.call("/projects/g1/releases", {"environment": "test", "artifact_id": "build"}, 201)
    api.call("/deployments", {"target_id": "local", "environment": "test", "release_id": "build"}, 201)
    for node in agents:
        api.call(f"/deployments/local/nodes/{node}/register", {})
    active = api.call("/deployments/local/activate", {"expected_revision": 0})
    job = api.call("/jobs", {"project_id": "g1", "environment": "test", "entry": "orders",
                              "min_inserted": {g1.SINK: 2}, "expected_default_revision": active["revision"],
                              "recovery_mode": "none" if coop else ("consume_only" if case == "conflict" else case)}, 201)
    route = {k: plan[k] for k in ("namespace", "control_ref", "release_id", "config_revision", "binding_revision")}
    route.update(backend="docker", ready=True, image_digest=meta["image_digest"], registry=REGISTRY,
                 redis={"host": "g1ctrl"}, business={"redis": {"host": "g1biz", "db": 0}, "mysql": {
                     "host": "g1db", "username": "root", "password": os.environ["G1_PASSWORD"],
                     "database": os.environ["G1_BUSINESS"]}})
    os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps({"local": route})
    return job["job_id"], agents, Control({"local": route})


def wait_for(read, timeout=18):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if value := read():
            return value
        time.sleep(0.05)
    raise AssertionError("等待执行事实超时")


def execute(case, api, engine, job, agents, ctrl, client, sql):
    path = f"/jobs/{job}/dry-run" if case == "drain_after" else f"/jobs/{job}/runs"
    params = {"parameters": {"scenario": CASES[case]}}
    headers = {"Idempotency-Key": "g2-" + case}
    accepted = api.call(path, params, 202, **headers)
    assert accepted["decision"] == "ACCEPTED" and api.call(path, params, 202, **headers) == accepted
    rid = accepted["crawl_run_id"]
    with engine.connect() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == rid))
    if case == "none":
        assert snap["recovery_mode"] == "none" and snap["retain_output_proof"] is False
        assert "cooperation" not in snap and "recovery_plan" not in snap
    else:
        assert snap["deployment"]["docker_seed_protocol"] == PROTOCOL_VERSIONS
    runtime = snap["runtime_run_id"]
    queue = RedisLeaseQueue("orders:" + runtime, redis_client=client)
    print("ACCEPT", case, rid, runtime, snap.get("cooperation"), snap.get("recovery_plan"))
    if case in ("drain_before", "drain_after"):
        check_drain(case, api, engine, snap, ctrl, agents, client)
        return
    g1.dispatch()
    if case == "none":
        agent = agents[snap["deployment"]["node"]["id"]]
        cid = snap["control_run_id"]
        launch(agent, cid)
        finish(agent, cid, seeded=False)
        results = client.hgetall(queue.key_run_results)
        assert client.get(queue.key_eviction_baseline) == "1"
        assert len(results) == 2 and not any(key.startswith("output:") for key in results)
        for raw in results.values():
            record = json.loads(raw)
            assert record["state"] == "succeeded" and record["lease_token"] and "output" not in record
        print("ACK", case, len(results), "baseline=1 without output proofs or indexes")
    elif case == "retry":
        seal = run_group(snap, agents, ctrl, client, queue, sql)
        # 故意丢掉已经封存的一条成功明细，平台必须保留占用，不能按成员成功数补齐。
        missing = client.spop(queue.key_cooperative_acks)
        assert missing and "cooperative_acks" in queue_inventory(queue, expected_cooperation_seal=seal).missing
        g1.dispatch()
        partial = api.call(f"/runs/{rid}")
        assert partial["acceptance_status"] != "PASSED" and partial["held"] and not partial["settled"]
        print("INCOMPLETE", rid, partial["acceptance_status"], len(partial["held"]))
        assert client.sadd(queue.key_cooperative_acks, missing) == 1
    else:
        recover(case, api, snap, agents, client, queue)
        if case == "conflict":
            return
    commits = g1.business_rows(sql, client, queue, runtime, case)
    for observation in range(3):
        g1.dispatch()
        detail = api.call(f"/runs/{rid}")
        print("SETTLE", {k: detail.get(k) for k in ("acceptance_status", "risks", "held", "exit_status",
                                                    "control_status", "dispatch_phase", "evidence_status")})
        summary, = detail["delivery_summaries"]
        print("COVERAGE", summary["coverage"])
        if observation == 0 and detail["acceptance_status"] == "UNKNOWN":
            assert detail["held"] and "evidence_scan_incomplete" in summary["coverage"]["gaps"]
            continue
        assert detail["acceptance_status"] == "PASSED" and not detail["held"]
        assert detail["settled"] and detail["exit_status"] == "VERIFIED" and not detail["risks"]
        assert detail["evidence_status"] == "CONFIRMED" and detail["delivery_status"] == "complete"
        assert summary["coverage"] == dict(complete=True, covered=2, receipts=2, ratio=1.0, gaps=[])
        assert summary["inserted_count"] == summary["commit_count"] == summary["committed_count"] == 2
        page = api.call(f"/runs/{rid}/commits")
        assert {item["commit_id"]: item["request_id"] for item in page["items"]} == commits
        assert page["total_count"] == 2 and not page["has_more"]
        assert detail["inventory"]["queue"]["completed"] == 2
        if case == "retry":
            assert detail["inventory"]["queue"]["cooperative_acks"] == 2
        with engine.connect() as conn:
            assert not conn.scalar(sa.select(sa.func.count()).select_from(resource_claim).where(
                resource_claim.c.crawl_run_id == rid
            ))
            attempts = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == rid)).all()
            assert len(attempts) == (1 if case == "none" else 2)
            assert all(row.exit_status == "VERIFIED" for row in attempts)
            for row in attempts:
                proof, = conn.scalars(sa.select(run_event.c.payload).where(
                    run_event.c.execution_id == row.id, run_event.c.owner_epoch == row.owner_epoch,
                    run_event.c.source == "exit",
                )).all()
                assert proof["source"] == "docker.inspect" and proof["run_id"] == row.control_run_id
                assert proof["exit_code"] == row.exit_code and proof["owner_epoch"] == row.owner_epoch
        assert g1.business_rows(sql, client, queue, runtime, case) == commits
    print("PASS", case, commits)


def check_drain(case, api, engine, snap, ctrl, agents, client):
    from strider_console.dispatcher import claim, send

    first, second = snap["members"]
    rid, runtime = snap["crawl_run_id"], snap["runtime_run_id"]
    agent = agents[first["node"]["id"]]
    other = agents[second["node"]["id"]]
    cid = first["control_run_id"]
    store = agent.supervisor.store
    if case == "drain_before":
        # 保留真实两节点、组准备、占用和控制端。仅把同伴的报告在资源复核后改为报错。
        from unittest.mock import patch
        from strider_console.profiles import profile_redis_key
        from strider_console.services import resources
        from strider_console.services.run_directives import run_directive_redis_key

        ns = agent.context.node_namespace
        keys = (profile_redis_key(ns, cid), run_directive_redis_key(ns, cid))
        ticket = claim(engine, route=(snap["deployment"]["control_ref"], ns))
        assert ticket and not store.get(cid) and not store.redis_client.exists(*keys)
        held = api.call(f"/runs/{rid}")["held"]
        owns, read = resources.owns_claims, g1.publications.read_file
        checks = 0

        def after_lock(*args):
            nonlocal checks
            assert owns(*args)
            checks += 1
            return True

        def report(path):
            data = read(path)
            if checks == 2 and path.endswith(f"/nodes/{other.config.node_id}/status.json"):
                return dict(data, error="node_error")
            return data

        with patch.object(resources, "owns_claims", after_lock), patch.object(g1.publications, "read_file", report):
            send(engine, ctrl, ticket)
        with engine.connect() as conn:
            start = conn.execute(sa.select(g1.dispatch_outbox).where(g1.dispatch_outbox.c.id == ticket.intent_id)).one()
        assert checks == 2 and start.phase == "PENDING" and start.confirmation["reason"] == "node_not_ready"
        assert not store.get(cid) and not store.redis_client.exists(*keys)
        assert held and api.call(f"/runs/{rid}")["held"] == held
        print("A06 GROUP", ticket.epoch, start.phase, start.confirmation, len(held))
    if case == "drain_after":
        ticket = claim(engine, route=(snap["deployment"]["control_ref"], agent.context.node_namespace))
        assert ticket
        send(engine, ctrl, ticket)
        assert snap["dry_run"] and agent._resolve_run_directives(cid) == {
            "dry_run": True, **frozen_sink_directive(snap),
        }
        started = launch(agent, cid)
        marker = subprocess.check_output([
            "docker", "exec", started.execution_ref[7:], "python", "-c",
            "import os; print(os.environ['STRIDER_DRY_RUN'])",
        ], timeout=10, text=True)
        assert marker.strip() == "1"
        print("DRY_RUN", cid, marker.strip())
        wait_for(lambda: store.get(cid).seed_dataset)
    api.call(f"/deployments/local/nodes/{other.config.node_id}/drain", {})
    g1.dispatch()
    assert not other.supervisor.store.get(second["control_run_id"])
    if case == "drain_before":
        assert not store.get(cid)
        with engine.connect() as conn:
            assert conn.scalars(sa.select(g1.dispatch_outbox.c.phase)).all() == ["PENDING", "PENDING"]
        api.call(f"/runs/{rid}/stop", {}, 202)
    else:
        # 成员已发，未发同伴不能再入组。组对账应自动派送 STOP。
        g1.dispatch()
        for _ in range(60):
            agent.supervisor.process_once()
            if store.get(cid).exit_proof:
                break
            time.sleep(0.1)
        end = store.get(cid)
        assert end.exit_proof and end.exit_proof.matches(end) and not end.owner_lease_expires_at
    g1.dispatch()
    detail = api.call(f"/runs/{rid}")
    assert not client.exists(runtime + ":generators") and detail["acceptance_status"] != "PASSED"
    with engine.connect() as conn:
        exits = sorted(conn.scalars(sa.select(execution.c.exit_status)).all())
    if case == "drain_before":
        assert exits == ["NOT_STARTED", "NOT_STARTED"] and not detail["held"]
    else:
        assert exits == ["NOT_STARTED", "VERIFIED"]
        assert {item["kind"] for item in detail["held"]} == {"sink", "queue", "outbox"}
    print("PASS", case, exits, detail["acceptance_status"], len(detail["held"]))


def main(case):
    if not __debug__ or case not in CASES or Path.cwd() != Path("/app"):
        raise RuntimeError("只允许在私有验收容器中开启断言执行指定场景")
    assert not {"sitecustomize", "strider_console.control_compat"} & sys.modules.keys()
    bindings = g1.setup_stores(case)
    app, engine = g1.create_app(), g1.platform_engine()
    with ExitStack() as stack:
        stack.callback(engine.dispose)
        stack.callback(app.extensions["console_engine"].dispose)
        port = stack.enter_context(g1.http(app))
        origin = stack.enter_context(g1.http(g1.orders))
        api = g1.Api(port)
        api.login(engine)
        job, agents, ctrl = prepare(case, stack, api, bindings, origin)
        client = stack.enter_context(Redis(host="g1biz", decode_responses=True))
        conn = stack.enter_context(pymysql.connect(host="g1db", user="root", password=os.environ["G1_PASSWORD"],
                                                   database=os.environ["G1_BUSINESS"], autocommit=True))
        execute(case, api, engine, job, agents, ctrl, client, stack.enter_context(conn.cursor()))


def launch(agent, cid, *, takeover=False):
    sup = agent.supervisor
    start = sup.store.get(cid)
    assert start and start.status == (control.RunStatus.RUNNING if takeover else control.RunStatus.QUEUED), cid
    assert sup.process_once()
    current = sup.store.get(cid)
    print("START", cid, current.status.value, current.owner_epoch, current.execution_ref)
    assert current.execution_backend == "docker" and not current.launch_pending
    assert current.execution_ref.startswith("docker:") and len(current.execution_ref) == 71
    assert current.status == control.RunStatus.RUNNING
    wait_for(lambda: sup.store.get(cid).worker_heartbeat_at)
    ident = current.execution_ref[7:]
    image = subprocess.check_output(["docker", "inspect", "--format", "{{.Config.Image}}", ident], text=True)
    assert image.strip() == os.environ["G1_ID"]
    if start.run_context and start.run_context.previous_control_run_id is not None:
        # 短任务可在 process_once 返回前结束。按本次控制 ID 握手，不能用终态代替运行态。
        key = "g2:resume:" + cid
        with Redis(host="g1biz", decode_responses=True) as client:
            ready = client.blpop(key + ":ready", timeout=18)
            assert ready and ready[1] == cid
            active = sup.store.get(cid)
            assert active.status == control.RunStatus.RUNNING and active.worker_heartbeat_at
            assert active.owner_epoch == current.owner_epoch and active.execution_ref == current.execution_ref
            assert client.rpush(key + ":go", cid) == 1
    return current


def finish(agent, cid, code=0, *, seeded=True):
    sup = agent.supervisor
    ident = sup.store.get(cid).execution_ref[7:]
    result = subprocess.check_output(["docker", "wait", ident], text=True, timeout=40)
    print("EXIT", cid, result.strip())
    assert int(result) == code
    previous = sup.store.get(cid)
    assert previous.exit_proof is None and previous.owner_lease_expires_at
    if code == 137:
        # 原 Supervisor 在 inspect 前丢失租约。新连接对账原容器，不重启 Worker。
        sup.store.transition(cid, expected_statuses=None, updater=lambda rec: setattr(rec, "owner_lease_expires_at", 1))
        with Redis(host="g1ctrl") as peer_client:
            ns = agent.context.node_namespace
            peer = control.WorkerSupervisor(
                control.RedisRunStore(peer_client, ns), control.RedisCommandQueue(peer_client, ns),
                REGISTRY, host_id=agent.config.node_id, execution_backend=agent.backend,
            )
            assert peer.reconcile_runs() == 1 and peer.reconcile_runs() == 0
            proof = peer.store.get(cid).exit_proof
        sup.reap_finished()
        assert sup.store.get(cid).exit_proof == proof
        assert not subprocess.check_output(["docker", "ps", "-aq", "--filter", "id=" + ident], timeout=10).strip()
        print("TAKEOVER_REAP", cid, "proof_stable", "no_container")
    else:
        assert sup.reap_finished() == 1
    end = sup.store.get(cid)
    assert end.exit_proof.matches(end) and end.exit_proof.source == "docker.inspect"
    assert end.exit_proof.execution_ref == "docker:" + ident and end.exit_proof.exit_code == code
    assert not end.owner_lease_expires_at and not sup.store.count_active_runs()
    if code == 137:
        assert not end.terminal_receipt and end.status == control.RunStatus.FAILED
        print("ABRUPT", cid, end.exit_proof.source, code, end.seed_cursor, end.seed_complete)
        return end
    assert end.terminal_receipt["owner_epoch"] == end.owner_epoch
    assert control.AdminRunView(end)["terminal_receipt"] == end.terminal_receipt
    if not code:
        assert end.status == control.RunStatus.SUCCEEDED
        assert end.seed_complete if seeded else not end.has_seed_plan
        assert end.terminal_receipt["run_result"]["delivery_status"] == "complete"
    else:
        assert end.status == control.RunStatus.FAILED
    print("PROOF", cid, end.owner_epoch, end.exit_proof.source, end.seed_cursor, end.seed_complete)
    return end


def run_group(snap, agents, ctrl, client, queue, sql):
    from strider.control.recovery import CooperationMember

    rid = snap["runtime_run_id"]
    group = ctrl.group(snap, client)
    plan = control.CooperationPlan.from_dict(snap["cooperation"])
    nodes = {m["control_run_id"]: agents[m["node"]["id"]] for m in snap["members"]}
    assert len(set(nodes.values())) == 2 and list(nodes) == list(plan.members)
    seeder, consumer = plan.members
    store = nodes[consumer].supervisor.store
    if not all(node.supervisor.store.get(key) for key, node in nodes.items()):
        g1.dispatch()
    # START 已在控制队列。替换为同节点但未实装验包的 Agent 不得领取。
    original = nodes[consumer]
    assert store.get(consumer).status == control.RunStatus.QUEUED
    replacement = NodeAgent(replace(original.config, verify_docker=False, worker_image="unverified:local"))
    try:
        replacement.start(start_supervisor=False)
    except NodeConfigError as exc:
        assert "核验实际 Worker 镜像" in str(exc) and replacement.supervisor is None
    else:
        replacement.stop()
        raise AssertionError("未验镜像可以接管已入队的投种命令")
    assert not client.exists(rid + ":calls") and store.get(consumer).owner_epoch == 0
    original.publish_heartbeat()
    print("UNVERIFIED_REPLACEMENT_REJECTED", consumer)
    assert store.claim_owner(consumer, "old", original.config.node_id, 10, activation_token="old", execution_backend="docker")[1]
    store.transition(consumer, expected_statuses=None, updater=lambda r: setattr(r, "owner_lease_expires_at", 1))
    first = launch(nodes[consumer], consumer, takeover=True)
    assert first.owner_epoch == 2
    wait_for(lambda: store.get(consumer).seed_dataset)
    group.prepare()
    assert not client.exists(rid + ":generators") and not store.get(consumer).seed_complete
    assert "cooperative_acks" in queue_inventory(queue).missing
    other = launch(nodes[seeder], seeder)
    wait_for(lambda: client.llen(rid + ":generators"))
    assert other.execution_ref != first.execution_ref
    current = store.get(consumer)
    assert current.worker_heartbeat_at
    assert not store.record_worker_heartbeat(consumer, owner_epoch=1, activation_token="old",
                                             execution_ref=current.execution_ref)
    assert not store.record_worker_terminal(consumer, owner_epoch=1, activation_token="old",
                                             execution_ref=current.execution_ref, status=control.RunStatus.SUCCEEDED,
                                             exit_code=0)[1]
    for epoch, ref in ((1, current.execution_ref), (2, other.execution_ref)):
        try:
            store._report_seed_progress(
                CooperationMember(consumer, plan), member=current, check_member=True, cursor=0, complete=False,
                dataset=current.seed_dataset, execution_ref=ref, owner_epoch=epoch, activation_token=current.activation_token,
            )
        except control.RecoveryRejectedError:
            continue
        raise AssertionError("接受了旧代或其他成员的进度")
    group.prepare()
    assert group.settle([node.supervisor.store.get(k) for k, node in nodes.items()]) is None
    client.rpush(rid + ":go", "yes")
    records = [finish(node, k) for k, node in nodes.items()]
    assert client.lrange(rid + ":generators", 0, -1) == [seeder]
    assert client.smembers(rid + ":participants") == set(plan.members)
    assert sorted(client.lrange(rid + ":calls", 0, -1)) == sorted(plan.members)
    assert all(r.seed_cursor == 2 and r.cooperation == plan for r in records)
    seal, = {r.terminal_receipt["run_result"]["cooperation_seal"] for r in records}
    decision = group.settle(records, expected_cooperation_seal=seal)
    assert decision.succeeded == 2 and group.settle(reversed(records), expected_cooperation_seal=seal) == decision
    assert group.settle(records, expected_cooperation_seal="stale") is None
    assert queue_inventory(queue, expected_cooperation_seal=seal).require("cooperative_acks") == 2
    attempts = sorted(client.lrange(rid + ":requests", 0, -1))
    assert attempts == ["1", "1", "2"]
    acks = {}
    assert {r.seed_generation for r in records} == {client.hget(queue.key_cooperative_ack_header, "generation")}
    for ref in client.smembers(queue.key_cooperative_acks):
        length, runtime, gen, key = ref.split(":", 3)
        assert (int(length), runtime) == (len(rid.encode()), rid) and gen
        outcome = json.loads(client.hget(queue.key_run_results, ref))
        assert outcome["state"] == "succeeded" and key not in acks
        assert outcome["cooperation"]["attempt"] == attempts.count(key)
        acks[key] = outcome["cooperation"]["fence"]
    sql.execute("SELECT request_id,fencing_token FROM strider_sink_commits WHERE run_id=%s", (rid,))
    assert sorted(acks.items()) == sorted(sql.fetchall())
    print("GROUP", rid, seal, attempts, acks)
    return seal


def recover(case, api, snap, agents, client, queue):
    rid, run, cid = snap["crawl_run_id"], snap["runtime_run_id"], snap["control_run_id"]
    agent = agents[snap["deployment"]["node"]["id"]]
    store = agent.supervisor.store
    first = launch(agent, cid)
    consumed = case in ("consume_only", "conflict")
    if consumed:
        wait_for(lambda: client.get(run + ":drained") == cid)
    else:
        wait_for(lambda: client.zscore(queue.key_completed, "1") is not None, 10)
        assert store.get(cid).seed_cursor == 1 and not store.get(cid).seed_complete
    if case == "conflict":
        client.rpush(run + ":interrupt", "yes")
        end = finish(agent, cid, 1)
    else:
        ident = first.execution_ref[7:]
        assert subprocess.check_output(["docker", "kill", ident], text=True, timeout=10).strip() == ident
        end = finish(agent, cid, 137)
    assert end.seed_complete == consumed and end.seed_cursor == (2 if end.seed_complete else 1)
    g1.dispatch()
    detail = api.call(f"/runs/{rid}")
    print("FIRST", detail["control_status"], detail["exit_status"], detail["risks"], detail["held"])
    assert detail["exit_status"] == "VERIFIED" and detail["control_status"] == "failed"
    path, body = f"/runs/{rid}/recover", {"execution_id": snap["execution_id"]}
    headers = {"Idempotency-Key": "recover-" + case}
    op = api.call(path, body, 202, **headers)
    assert api.call(path, body, 202, **headers)["id"] == op["id"]
    g1.dispatch()
    status = api.call(f"/runs/{rid}/operations/{op['id']}")
    print("OPERATION", status)
    if case == "conflict":
        assert "receipt_conflict" in detail["risks"] and detail["held"]
        assert status["state"] == "REJECTED" and status["reason"] == "exit_unverified"
        assert not store.get(cid).successor_run_id
        print("PASS", case, status["reason"])
        return
    assert status["state"] == "ACCEPTED" and status == api.call(path, body, 200, **headers)
    nxt = status["result"]["control_run_id"]
    if not store.get(nxt):
        g1.dispatch()
    assert nxt != cid and store.get(cid).successor_run_id == nxt
    assert store.get(nxt).run_context == control.RunContext(
        nxt, run, first.run_context.recovery_plan, cid, int(case == "checkpoint"),
    )
    launch(agent, nxt)
    done = finish(agent, nxt)
    assert done.seed_cursor == 2 and done.seed_generation == end.seed_generation and done.seed_dataset == end.seed_dataset
    assert [json.loads(s) for s in client.lrange(run + ":contexts", 0, -1)] == [
        end.run_context.to_dict(), done.run_context.to_dict(),
    ]
    generated = client.lrange(run + ":generated", 0, -1)
    assert generated == (["1", "1", "2"] if case == "deterministic_reseed" else ["1", "2"])
    assert sorted(client.lrange(run + ":requests", 0, -1)) == ["1", "2"]
    print("RECOVERY", case, cid, nxt, done.run_context.resume_from, generated)


if __name__ == "__main__":
    main(sys.argv[1])
