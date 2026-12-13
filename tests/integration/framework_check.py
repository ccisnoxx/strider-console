"""固定 wheel 的两项独立 Docker 验收。驱动只操作带本批标签的容器。"""

import json
import os
import secrets
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from threading import Barrier, Event

from candidate import FINAL, FINAL_VERSION
from fixture import EXPECTED, PREFIX, logs, new_id, read_db, save, setup
from redis import Redis
from strider.control import (
    CooperationPlan,
    DockerExecutionBackend,
    QuotaExceededError,
    RedisCommandQueue,
    RedisCooperation,
    RedisRunStore,
    RunService,
    WorkerSupervisor,
)
from strider.core.events import RedisEventOutboxStore
from strider.diagnostics import event_inventory, queue_inventory
from strider.queue import RedisLeaseQueue

ROOT = Path("/signals")
IMAGE = os.environ["FW_IMAGE"]
BUILD = os.environ["FW_BUILD"]
CONTROL = Redis(host="control", decode_responses=True)
BUSINESS = Redis(host="queue", decode_responses=True)
STORE = RedisRunStore(CONTROL, PREFIX)
COMMANDS = RedisCommandQueue(CONTROL, PREFIX)
REGISTRY = {"catalog_list": "catalog.framework_worker:build"}
SERVICE = RunService(STORE, COMMANDS, allowed_spiders=REGISTRY)
PARAMS = {"threads": 1}
PROOFS = []
RETAINED = []


def wait_for(check, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError(check.__name__)


def backend(cls=DockerExecutionBackend, runner=None):
    return cls(
        IMAGE,
        worker_url="https://events:8443",
        command_runner=runner,
        extra_run_args=(
            "--network",
            PREFIX + "_business",
            "--label",
            "framework.batch=" + PREFIX,
            "-v",
            BUILD + "/cert:/cert:ro",
            "-e",
            "SSL_CERT_FILE=/cert/tls.crt",
            "-v",
            BUILD + "/signals:/signals",
        ),
    )


def supervisor(name, engine=None, *, lease=30, missing=False):
    env = {
        k: os.environ[k]
        for k in ("CATALOG_MYSQL_HOST", "CATALOG_MYSQL_PASSWORD", "CATALOG_REDIS_HOST", "LOG_LEVEL")
    }
    env.update(CATALOG_SITE="http://events:8080", CATALOG_TRACE="/signals/trace.jsonl")
    if missing:
        env["C1_EXIT_BEFORE_RECEIPT"] = "1"
    return WorkerSupervisor(
        STORE,
        COMMANDS,
        REGISTRY,
        host_id=PREFIX,
        supervisor_id=name,
        env=env,
        execution_backend=engine or backend(),
        owner_lease_seconds=lease,
        worker_heartbeat_interval_seconds=0.4,
        activation_timeout_seconds=25,
        grace_period_seconds=1,
    )


def create():
    return SERVICE.create_run("catalog_list", PARAMS).run_id


def retain(rid, reason):
    rec = STORE.get(rid)
    assert not rec.exit_proof and STORE.count_active_runs() == 1
    try:
        RunService(STORE, COMMANDS, max_active_runs=1).create_run("catalog_list", PARAMS)
    except QuotaExceededError:
        RETAINED.append({"reason": reason, "run_id": rid, "status": rec.status.value, "active": 1})
    else:
        raise AssertionError("配额在取得退出证明前被释放")


def finish(sup, rid, *, expired=False):
    def closed():
        if expired:
            sup.reconcile_runs()
        else:
            sup.reap_finished()
        return STORE.get(rid).exit_proof

    proof = wait_for(closed)
    rec = STORE.get(rid)
    assert proof.matches(rec) and proof.source == "docker.inspect"
    fields = (
        "{{.Id}} {{.State.Status}} {{.State.ExitCode}} {{.State.FinishedAt}} "
        '{{.RestartCount}} {{.Image}} {{index .Config.Labels "framework.batch"}}'
    )
    cid = proof.execution_ref.removeprefix("docker:")
    actual = subprocess.check_output(["docker", "inspect", "-f", fields, cid], text=True).split()
    assert actual == [cid, "exited", str(proof.exit_code), proof.finished_at, "0", IMAGE, PREFIX]
    PROOFS.append(asdict(proof))
    print(rid, rec.status.value, proof.exit_code, flush=True)
    return rec


def check_business(rid, *, started=True, wrong=False):
    trace = [e for e in logs(ROOT / "trace.jsonl") if e["run_id"] == rid]
    requests = [r[1] for r in logs(ROOT / "requests.jsonl") if r[0] == rid]
    db = read_db(rid)
    factories = sum(e["event"] == "factory" for e in trace)
    seeds = [e["control"] for e in trace if e["event"] == "seed_batch"]
    assert factories == (3 if PREFIX.startswith("cooperation") else int(started))
    assert len(seeds) == int(started)
    assert sorted(requests) == (list(EXPECTED) if started else [])
    if started:
        assert len(db["rows"]) == 10 and db["receipts"] == list(EXPECTED)
        assert not db["duplicates"] and not db["mismatch"]
        assert db["missing"] == (["P10"] if wrong else [])
        assert db["extra"] == (["P11"] if wrong else [])
    else:
        assert not db["rows"] and not db["receipts"]
    return {"runtime": rid, "factories": factories, "seeds": seeds, "requests": requests, "db": db}


def cooperation(seeder_first):
    plan = CooperationPlan(new_id(), new_id(), (new_id(), new_id()), 10, "catalog-v1", "P01-P10-v1")
    group = RedisCooperation(BUSINESS, "catalog_list", plan, PARAMS)
    queue = RedisLeaseQueue(group.namespace, redis_client=BUSINESS)
    assert group.prepare() and not group.prepare()
    order = plan.members if seeder_first else (*plan.consumer_ids, plan.seeder_id)
    sup = supervisor("group")
    (ROOT / "hold-seal").touch()
    (ROOT / "hold-requests").touch()
    for member in order:
        assert SERVICE.create_run_once(
            member, "catalog_list", PARAMS, "fixed", cooperation=plan
        ).created
        assert sup.process_once(timeout=0.1)
        if member != plan.seeder_id:
            wait_for(lambda member=member: STORE.get(member).worker_heartbeat_at)
        else:
            wait_for((ROOT / "enqueued").exists)
        if member == order[-2] and not seeder_first:
            assert group.progress()["joined"] == 2 and not BUSINESS.scard(
                queue.key_cooperative_acks
            )
        if member == order[0] and seeder_first:
            assert group.progress()["joined"] == 1 and queue.stats().ready == 10
    wait_for(lambda: BUSINESS.hlen(queue.key_lease) == 2)
    owners = {
        key: json.loads(value)["worker_id"].removesuffix("-worker-0")
        for key, value in BUSINESS.hgetall(queue.key_lease).items()
    }
    assert set(owners.values()) == set(plan.consumer_ids)
    parallel = queue_inventory(queue)
    assert parallel["ready"] == 8 and parallel["processing"] == 2
    (ROOT / "hold-requests").unlink()
    wait_for(lambda: BUSINESS.scard(queue.key_cooperative_acks) == 10)
    assert sorted(BUSINESS.smembers(queue.key_cooperative_acks)) == list(EXPECTED)
    empty = group.progress()
    assert empty["joined"] == 3 and empty["seed_count"] is None and empty["settlement"] is None
    wait_for(lambda: not any(queue_inventory(queue).values()))
    for member in order:
        rec = STORE.get(member)
        probe = backend().probe(rec)
        assert not rec.terminal_receipt and not rec.exit_proof and probe.verified and probe.alive
    (ROOT / "hold-seal").unlink()
    (ROOT / "enqueued").unlink()
    records = [finish(sup, rid) for rid in order]
    assert all(r.status.value == "succeeded" and r.terminal_receipt for r in records)
    business = check_business(plan.runtime_run_id)
    assert business["seeds"] == [plan.seeder_id]
    parsed = {m: [] for m in plan.members}
    for event in logs(ROOT / "trace.jsonl"):
        if event["run_id"] == plan.runtime_run_id and event["event"] == "parsed":
            parsed[event["control"]].append(event["key"])
    assert not parsed[plan.seeder_id] and all(parsed[c] for c in plan.consumer_ids)
    assert sorted(key for keys in parsed.values() for key in keys) == list(EXPECTED)
    assert all(key in parsed[owner] for key, owner in owners.items())
    assert not any(read_db(member)["rows"] for member in order)
    assert group.settle(records[:-1]) is None
    # 退出证明齐全但缺一条业务 ACK 时，仍不能写全局成功。
    assert BUSINESS.srem(queue.key_cooperative_acks, "P10") == 1
    assert group.settle(records) is None and group.progress()["settlement"] is None
    assert BUSINESS.sadd(queue.key_cooperative_acks, "P10") == 1
    race = Barrier(6)

    def settle(index):
        race.wait(timeout=10)
        result = group.settle(records if index % 2 else reversed(records))
        assert result and result.succeeded == 10
        return result.created

    with ThreadPoolExecutor(max_workers=6) as pool:
        created = list(pool.map(settle, range(6)))
    replay = RedisCooperation(BUSINESS, "catalog_list", plan, PARAMS)
    assert sum(created) == 1 and not replay.settle(reversed(records)).created
    for member in order:
        assert not SERVICE.create_run_once(
            member, "catalog_list", PARAMS, "fixed", cooperation=plan
        ).created
    final = queue_inventory(queue)
    outbox = event_inventory(RedisEventOutboxStore(group.namespace, redis_client=BUSINESS))
    assert not any(final.values()) and not BUSINESS.hlen(queue.key_lease)
    assert not any(outbox[key] for key in ("pending", "leased", "dead"))
    return {
        "runtime": plan.runtime_run_id,
        "order": order,
        "parallel": parallel,
        "lease_owners": owners,
        "empty_before_seal": empty,
        "queue": final,
        "outbox": outbox,
        "missing_ack_blocked": True,
        "business": business,
        "parsed": parsed,
        "settle_created": created,
        "terminal": group.progress(),
    }


def rejected_event(rec, event, sequence, *, test_auth=None, **fields):
    """向本批内网 HTTPS 入口发送无效事件，只保存拒绝码，不落盘授权报文。"""
    import ssl
    from http.client import HTTPSConnection

    body = {
        "run_id": rec.run_id,
        "owner_epoch": rec.owner_epoch,
        "execution_ref": rec.execution_ref,
        "event": event,
        "sequence": sequence,
    }
    body.update(fields)
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer " + (test_auth or rec.activation_token),
    }
    conn = HTTPSConnection(
        "events", 8443, timeout=5, context=ssl.create_default_context(cafile="/cert/tls.crt")
    )
    try:
        conn.request("POST", "/v1/worker", json.dumps(body), headers)
        status = conn.getresponse().status
        assert status == 403, (event, status)
        return status
    finally:
        conn.close()


class StopBeforeHandoff(DockerExecutionBackend):
    def activate(self, execution, **kwargs):
        rid = execution.metadata["run_id"]
        rec = STORE.get(rid)
        assert rec.execution_ref == execution.execution_ref and not rec.worker_activated_at
        retain(rid, "before_activation")
        self.denials = {
            "bad_bearer": rejected_event(rec, "activate", 0, test_auth="0" * 32),
            "other_container": rejected_event(
                rec, "activate", 0, execution_ref="docker:" + "0" * 64
            ),
            "early_heartbeat": rejected_event(rec, "heartbeat", 1),
        }
        assert SERVICE.stop_run(rid).status.value == "stopping"
        super().activate(execution, **kwargs)


def late_creation():
    # 调用方先超时，原请求在两个真实查空结果之后才到达引擎。只投递一次。
    release = Event()
    pending = []
    misses = []

    def command(cmd, data, timeout):
        if cmd[1] != "run":
            result = subprocess.run(
                cmd, input=data, capture_output=True, timeout=timeout, check=False
            )
            if cmd[1] == "inspect" and result.returncode and b"no such" in result.stderr.lower():
                misses.append(cmd[-1])
            return result

        def deliver():
            assert release.wait(25)
            return subprocess.check_output(cmd, timeout=timeout, text=True).strip()

        pending.append(pool.submit(deliver))
        try:
            return pending[0].result(timeout=0.2)
        except TimeoutError as error:
            raise subprocess.TimeoutExpired("docker run", 0.2) from error

    rid = create()
    engine = backend(runner=command)
    sup = supervisor("delayed", engine, lease=1)
    with ThreadPoolExecutor(1) as pool:
        try:
            assert sup.process_once()
            rec = STORE.get(rid)
            assert rec.launch_pending and rec.termination_unverified and len(pending) == 1
            wait_for(lambda: not STORE.check_owner_lease_active(rid)[1])
            for attempt in (1, 2):
                sup.reconcile_runs()
                assert misses == [rec.execution_ref[7:]] * attempt
                retain(rid, f"creation_not_found_{attempt}")
        finally:
            release.set()
        cid = pending[0].result(timeout=30)
    wait_for(lambda: engine.probe(rec).verified)
    final = finish(sup, rid, expired=True)
    assert final.execution_ref == "docker:" + cid and not final.worker_activated_at
    assert final.status.value == "failed" and not final.terminal_receipt and final.exit_code == 143
    return {
        "run": rid,
        "planned": rec.execution_ref,
        "misses": len(misses),
        "business": check_business(rid, started=False),
    }


def reconnect():
    # 第一代只认领。接管进程完成真实 Docker 启动后退出；回执由另一个服务接收。
    rid = create()
    old_auth = secrets.token_hex(16)
    _, claimed = STORE.claim_owner(
        rid, "first", PREFIX, 1, activation_token=old_auth, execution_backend="docker"
    )
    assert claimed
    wait_for(lambda: not STORE.check_owner_lease_active(rid)[1])
    for marker in ("hold", "hold-exit", "drop-ack"):
        (ROOT / marker).touch()
    subprocess.run([sys.executable, "-m", "framework_check", "takeover"], check=True, timeout=40)
    wait_for((ROOT / "waiting").exists)
    wait_for(lambda: STORE.get(rid).worker_heartbeat_at)
    rec = STORE.get(rid)
    assert rec.worker_activated_at and rec.owner_epoch == 2 and rec.supervisor_id == "takeover"
    denials = {
        "replayed_activate": rejected_event(rec, "activate", 0),
        "replayed_heartbeat": rejected_event(rec, "heartbeat", rec.docker_sequence),
        "stale_epoch": rejected_event(rec, "heartbeat", rec.docker_sequence + 1, owner_epoch=1),
    }
    (ROOT / "offline").touch()
    wait_for((ROOT / "missed").exists)
    before = STORE.get(rid).worker_heartbeat_at
    retain(rid, "heartbeat_offline")
    (ROOT / "offline").unlink()
    wait_for(lambda: STORE.get(rid).worker_heartbeat_at > before)
    after = STORE.get(rid).worker_heartbeat_at
    (ROOT / "hold").unlink()
    wait_for((ROOT / "accepted").exists)
    first = json.loads((ROOT / "first.json").read_text())
    wait_for((ROOT / "duplicate").exists)
    replay = STORE.get(rid)
    assert first == replay.terminal_receipt and first["run_result"]["succeeded"] == 10
    fields = {k: first[k] for k in ("status", "exit_code", "error", "run_result")}
    seq = replay.docker_sequence
    denials["old_owner_receipt"] = rejected_event(
        rec, "terminal", seq, test_auth=old_auth, **fields
    )
    for name, number, changes in [
        ("conflict", seq, {"error": "conflict"}),
        ("wrong_epoch_receipt", seq, {"owner_epoch": 1}),
        ("stale_receipt", seq - 1, {}),
    ]:
        denials[name] = rejected_event(rec, "terminal", number, **(fields | changes))
    wait_for(lambda: not STORE.check_owner_lease_active(rid)[1])
    hide = Event()

    def inspect(cmd, data, timeout):
        if hide.is_set() and cmd[1] == "inspect":
            # 丢失一次退出读数，改为同一引擎对本批不存在名称的实际应答。
            cmd = [*cmd[:-1], PREFIX + "-absent"]
            hide.clear()
        return subprocess.run(cmd, input=data, capture_output=True, timeout=timeout, check=False)

    sup = supervisor("reconciler", backend(runner=inspect))
    for attempt in (1, 2):
        assert backend().probe(replay).alive
        sup.reconcile_runs()
        retain(rid, f"receipt_while_alive_{attempt}")
    (ROOT / "hold-exit").unlink()
    wait_for(lambda: not backend().probe(replay).alive)
    hide.set()
    sup.reconcile_runs()
    assert not hide.is_set()
    retain(rid, "exit_not_found")
    final = finish(sup, rid, expired=True)
    assert final.terminal_receipt == first and final.status.value == "succeeded"
    denials["expired_receipt"] = rejected_event(rec, "terminal", seq, **fields)
    return {
        "run": rid,
        "auth": denials,
        "heartbeat": [before, after],
        "first_write": 204,
        "lost_response": 503,
        "retry": 200,
        "unchanged": True,
        "business": check_business(rid),
    }


def lifecycle():
    (ROOT / "hold").touch()
    sup = supervisor("drain")
    normal = create()
    assert sup.process_once()
    wait_for((ROOT / "waiting").exists)
    retain(normal, "P05_before_commit")
    queued = create()
    (ROOT / "hold").unlink()
    first = finish(sup, normal)
    assert (
        first.status.value == "succeeded"
        and first.terminal_receipt["run_result"]["succeeded"] == 10
    )
    assert STORE.get(queued).status.value == "queued" and not STORE.get(queued).execution_ref
    (ROOT / "waiting").unlink()
    (ROOT / "wrong").touch()
    assert sup.process_once()
    wrong = finish(sup, queued)
    assert wrong.status.value == "succeeded" and wrong.exit_code == 0
    (ROOT / "wrong").unlink()
    rid = create()
    sup = supervisor("missing", missing=True)
    assert sup.process_once()
    missing = finish(sup, rid)
    assert (
        missing.exit_code == 0 and not missing.terminal_receipt and missing.status.value == "failed"
    )
    engine = backend(StopBeforeHandoff)
    sup = supervisor("stop", engine)
    stopped = create()
    assert sup.process_once()
    rec = finish(sup, stopped)
    assert rec.status.value == "stopped" and rec.exit_code == 2 and not rec.worker_activated_at
    assert sup.process_once()  # 消费已停止的那条 STOP，不得启动下一组。
    result = {
        "normal": check_business(normal),
        "wrong_key": check_business(queued, wrong=True),
        "no_receipt": check_business(rid),
        "preactivation": check_business(stopped, started=False),
        "auth": engine.denials,
        "late": late_creation(),
        "reconnected": reconnect(),
        "retained": RETAINED,
    }
    # 同时核对激活之前的窗口；每个检查点都实际尝试新建运行，必须被配额拒绝。
    assert [item["reason"] for item in RETAINED] == [
        "P05_before_commit",
        "before_activation",
        "creation_not_found_1",
        "creation_not_found_2",
        "heartbeat_offline",
        "receipt_while_alive_1",
        "receipt_while_alive_2",
        "exit_not_found",
    ]
    return result


def run():
    assert FINAL and version("strider") == FINAL_VERSION
    setup(PREFIX.split("-")[0])
    if PREFIX.startswith("cooperation-"):
        result = {"cases": [cooperation(first) for first in (False, True)]}
    else:
        result = lifecycle()
    assert STORE.count_active_runs() == 0
    ids = subprocess.check_output(
        ["docker", "ps", "-aq", "--no-trunc", "--filter", "label=framework.batch=" + PREFIX],
        text=True,
    ).split()
    assert len(PROOFS) == len(ids) == 6
    assert set(ids) == {p["execution_ref"][7:] for p in PROOFS}
    save("result", dict(status="PASS", batch=PREFIX, image=IMAGE, proofs=PROOFS, **result))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收不能关闭断言")
    if sys.argv[1:] == ["takeover"]:
        assert supervisor("takeover", lease=3).process_once()
    else:
        run()
