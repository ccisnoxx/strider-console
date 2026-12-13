"""SC-113：在一次性 MySQL 和真实 Redis 上杀进程、丢响应、切换默认发布。"""

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from importlib.metadata import distributions, version
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from candidate import FINAL_VERSION
from catalog.site import serve
from catalog.workers import database
from check_env import bindings, worker_env
from control import independent_supervisor, wait_until
from fixture import (
    OUTPUT,
    PREFIX,
    check_result,
    check_sample,
    logs,
    observe,
    save,
    setup,
)
from redis import Redis
from strider.control import CommandStatus, RunStatus
from strider.pipelines.receipt import MysqlReceiptStore
from strider_console.adapters.strider.preflight import preflight
from strider_console.db import platform_engine
from strider_console.dispatcher import Claim
from strider_console.manifest import (
    COMMIT_VERSION,
    DISPATCH_VERSION,
    OUTPUT_VERSION,
    STRIDER_VERSION,
    parse_manifest,
)
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
)
from strider_console.services.snapshots import request_digest
from supervise import REGISTRY, service

ENGINE = platform_engine()
ROUTES = {}
RUNS = {}
LANES = ("active", "unknown", "switch", "claim", "pending")
REPORT = {"batch": PREFIX, "steps": {}, "deployments": {}, "workers": {}}


def schema(name):
    return "catalog" if name == "active" else "catalog_" + name


def dep_id(name, rev=42):
    return f"{name}_{rev}"


def initialize(stage="SC-113", *, framework=DISPATCH_VERSION, registry=REGISTRY, aliases43=None):
    if not __debug__:
        raise RuntimeError("验收入口不能禁用断言")
    assert version("strider") == framework
    setup(stage)
    inputs = json.loads((OUTPUT / "inputs.json").read_text())
    with ENGINE.connect() as conn:
        assert conn.scalar(sa.text("SELECT DATABASE()")) == "console"
        assert not sa.inspect(conn).get_table_names(), "仅允许空平台库"
        REPORT["platform"] = conn.scalar(sa.text("SELECT VERSION()"))
    command.upgrade(Config("backend/alembic.ini"), "head")
    with Redis(host="control43") as other:
        info = other.info("server")
        inputs["redis"]["control43"] = {
            "version": info["redis_version"],
            "instance": info["run_id"],
        }
    assert len({r["instance"] for r in inputs["redis"].values()}) == 3
    REPORT["environment"] = {
        k: inputs[k]
        for k in ("console_base", "strider_commit", "strider", "redis", "mysql", "sample", "python")
    }
    REPORT["image"] = os.environ["SC113_IMAGE"]
    with ENGINE.begin() as conn:
        conn.execute(project.insert().values(id="catalog", repository="sample"))
    lock_digest = request_digest({d.name: d.version for d in distributions()})
    for rev in (42, 43):
        text = Path("strider.yaml").read_text().replace(STRIDER_VERSION, framework)
        text = text.replace(REGISTRY["catalog_list"], registry["catalog_list"])
        if rev == 43:
            text = text.replace("default: 4", "default: 8")
            for role, alias in (aliases43 or {}).items():
                text = text.replace(role, alias)
        entry = parse_manifest(text, framework_version=framework).spiders["catalog_list"]
        with ENGINE.begin() as conn:
            conn.execute(
                release.insert().values(
                    id=f"rel{rev}",
                    project_id="catalog",
                    git_sha=inputs["console_base"],
                    image_digest=REPORT["image"],
                    manifest=text,
                    registry=registry,
                    lock_digest=lock_digest,
                    framework_version=version("strider"),
                    validation={"verified": True, "kind": stage},
                )
            )
        for name in (*LANES, "quota", "conflict") if rev == 42 else ["switch"]:
            register(name, rev, entry, framework, registry, aliases43 if rev == 43 else None)
    print("就绪：空平台库、独立业务库、两版入口和真实 Worker 预检", flush=True)


def register(name, rev, entry, framework, registry, aliases=None):
    os.environ["CATALOG_MYSQL_DATABASE"] = schema(name)
    db = database()
    try:
        if framework in (COMMIT_VERSION, FINAL_VERSION):
            db.execute("CREATE TABLE IF NOT EXISTS product_mirror LIKE products")
            MysqlReceiptStore(db, commit_table="strider_sink_commits").ensure_schema()
        else:
            MysqlReceiptStore(db).ensure_schema()
    finally:
        db.close()
    actual_bindings = bindings()
    assert actual_bindings["catalog_mysql"]["db"] == schema(name)
    # 部署层将发布别名解析到样本的固定连接角色。预检仍须从真实 Worker 读回同一实例、库。
    aliases = aliases or {key: key for key in actual_bindings}
    assert aliases.keys() == actual_bindings.keys()
    assert set(aliases.values()) == set(entry.connections)
    with TemporaryDirectory() as tmp, serve() as site:
        checked = preflight(
            replace(entry, connections=tuple(aliases)),
            {},
            registry=registry,
            bindings=actual_bindings,
            env=worker_env(site, Path(tmp) / "preflight.jsonl"),
            framework_version=framework,
        )
        assert not site.requests and checked["actual"]["seeded"] == 0
    dep = dep_id(name, rev)
    namespace = f"{PREFIX}:{dep}"
    host = "control" if rev == 42 else "control43"
    route = {
        "release_id": f"rel{rev}",
        "control_ref": f"ctrl-{rev}",
        "namespace": namespace,
        "registry": registry,
        "redis": {"host": host},
        "ready": True,
    }
    ROUTES[dep] = route
    if framework == FINAL_VERSION:
        route["backend"] = "local"
    if framework in (OUTPUT_VERSION, COMMIT_VERSION, FINAL_VERSION):
        route["catalog"] = {
            "redis": {"host": "queue", "db": 0},
            "mysql": {
                "host": "mysql",
                "database": schema(name),
                "username": "crawler",
                "password": os.environ["CATALOG_MYSQL_PASSWORD"],
            },
        }
    actual = checked["actual"]
    resolved = {aliases[k]: v for k, v in actual["bindings"].items()}
    REPORT["deployments"][dep] = {
        "release": route["release_id"],
        "namespace": namespace,
        "control": host,
        "framework": actual["strider"],
        "threads": actual["threads"],
        "bindings": resolved,
        "preflight_pid": checked["pid"],
    }
    with ENGINE.begin() as conn:
        conn.execute(
            deployment.insert().values(
                id=dep,
                project_id="catalog",
                environment="test",
                pool="isolated",
                release_id=route["release_id"],
                control_ref=route["control_ref"],
                namespace=namespace,
                config_revision=f"cfg{rev}",
                binding_revision=f"bind_{dep}",
                bindings={k: v["instance"] for k, v in resolved.items()},
                readiness={
                    "ready": True,
                    **({"sink_targets": actual["sink_targets"]} if framework in (COMMIT_VERSION, FINAL_VERSION) else {}),
                    **({"backend": "local", "strider": framework} if framework == FINAL_VERSION else {}),
                    "resources": {
                        aliases["catalog_redis"]: {
                            "kind": "redis",
                            "db": 0,
                            "queue": "catalog_list:{runtime_run_id}",
                            "outbox": "catalog_list:{runtime_run_id}",
                        },
                        aliases["catalog_mysql"]: {"kind": "mysql", "db": schema(name), "table": "products"},
                    },
                },
            )
        )
        if rev == 42:
            conn.execute(
                job.insert().values(
                    id=name,
                    project_id="catalog",
                    deployment_id=dep,
                    revision=1,
                    entry=entry.name,
                    parameters={},
                    mutex_rules={"overlap": "SKIP"},
                    recovery_mode="none",
                    acceptance_rules={"catalog_revision": 1},
                )
            )


def platform(name, *, released=False):
    with ENGINE.connect() as conn:
        row = conn.execute(
            sa.select(
                dispatch_outbox,
                execution.c.control_run_id,
                execution.c.desired_state,
                execution.c.namespace,
                execution.c.control_ref,
                crawl_run.c.snapshot,
            )
            .select_from(dispatch_outbox.join(execution).join(crawl_run))
            .where(
                crawl_run.c.id == RUNS[name]["json"]["crawl_run_id"],
                dispatch_outbox.c.action == "START",
            )
        ).one()
        snap = row.snapshot
        assert request_digest(snap) == row.request_digest
        assert row.control_run_id == snap["runtime_run_id"] == snap["control_run_id"]
        route = ROUTES[snap["deployment"]["id"]]
        assert row.namespace == snap["deployment"]["namespace"] == route["namespace"]
        assert row.control_ref == snap["deployment"]["control_ref"] == route["control_ref"]
        assert snap["release"]["id"] == route["release_id"]
        claims = dict(
            conn.execute(
                sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                    resource_claim.c.crawl_run_id == snap["crawl_run_id"]
                )
            ).all()
        )
        if released:
            assert not claims
        else:
            expected = 3 + len(snap["deployment"].get("sink_targets", {"primary": "products"}))
            assert len(claims) == expected and sorted(claims) == snap["resource_keys"]
        return {
            **{
                k: snap[k]
                for k in (
                    "trigger_id",
                    "crawl_run_id",
                    "control_run_id",
                    "runtime_run_id",
                    "execution_id",
                    "parameters",
                )
            },
            "intent": row.id,
            "phase": row.phase,
            "epoch": row.claim_epoch,
            "confirmation": row.confirmation,
            "desired": row.desired_state,
            "digest": row.request_digest,
            "namespace": row.namespace,
            "control_ref": row.control_ref,
            "deployment": snap["deployment"]["id"],
            "release": snap["release"]["id"],
            "claims": claims,
        }


def control(name, rev=42, *, released=False):
    route = ROUTES[dep_id(name, rev)]
    state = platform(name, released=released)
    rid = state["control_run_id"]
    with Redis(host=route["redis"]["host"]) as client:
        svc = service(client, route["namespace"])
        record = svc.get_run(rid)
        cmd = svc.command_queue.get_command_status(f"cmd_start_{rid}")
        assert [r.run_id for r in svc.list_runs()] == ([rid] if record else [])
        if record:
            assert (
                record.request_digest == state["digest"]
                and record.parameters == state["parameters"]
            )
        return {
            "namespace": route["namespace"],
            "run_id": record.run_id if record else None,
            "status": record.status.value if record else None,
            "owner_epoch": record.owner_epoch if record else None,
            "pid": record.pid if record else None,
            "digest": record.request_digest if record else None,
            "command": cmd.value if cmd else None,
            "pending": svc.command_queue.stats().pending,
        }


def child_env():
    return {
        k: v
        for k, v in os.environ.items()
        if k.startswith("CONSOLE_MYSQL_")
        or k
        in {
            "PATH",
            "PYTHONPATH",
            "PYTHONDONTWRITEBYTECODE",
            "CONSOLE_PUBLICATIONS",
            "CONSOLE_ALERT_WEBHOOK",
            "LOG_LEVEL",
        }
    }


@contextmanager
def api():
    with subprocess.Popen(
        [sys.executable, "-m", "sc113_process", "api"],
        env=child_env(),
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as proc:
        try:
            assert json.loads(proc.stdout.readline())["port"]
            yield proc
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def request(proc, name, *, replay=False):
    proc.stdin.write(json.dumps(("get", RUNS[name]) if replay else ("post", name)) + "\n")
    proc.stdin.flush()
    reply = json.loads(proc.stdout.readline())
    if replay:
        assert reply["status"] == 200 and reply["json"] == RUNS[name]["json"]
    else:
        assert reply["status"] == 202 and reply["json"]["decision"] == "ACCEPTED", reply
        RUNS[name] = reply
        assert platform(name)["phase"] == "PENDING"


@contextmanager
def process(step, fault="", routes=None, ticket=None):
    env = child_env() | {
        "FAULT": fault,
        "STEP": step,
        "CONSOLE_CONTROL_ROUTES": json.dumps(ROUTES if routes is None else routes),
    }
    path = OUTPUT / f"{step}.jsonl"
    if fault in ("old_read", "settlement_read"):
        env["BARRIER_RUN"] = os.environ["BARRIER_RUN"]
    if ticket:
        env["STALE_CLAIM"] = json.dumps(vars(ticket))
    cmd = [sys.executable, "-m", "sc113_process"]
    if fault != "live":
        cmd.append("--once")
    with subprocess.Popen(cmd, env=env, stdin=subprocess.PIPE, text=True) as proc:
        try:
            if fault in (
                "before", "after", "claim", "before_stop", "after_stop",
                "old_read", "settlement_read", "failed_read",
            ):
                wait_until(lambda: any(e["event"] == "paused" for e in logs(path)), proc, 20)
            yield proc
            expected = -9 if step in ("before", "after", "old", "stop_crash") else -15 if fault == "live" else 0
            assert proc.wait(timeout=25) == expected
            REPORT["steps"][step] = {"pid": proc.pid, "exit": proc.returncode, "calls": logs(path)}
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def cycle(step, fault="", routes=None):
    with process(step, fault, routes):
        pass
    return REPORT["steps"][step]["calls"]


def crash(api_proc, name, fault):
    request(api_proc, name)
    with process(fault, fault) as proc:
        row = platform(name)
        assert row["phase"] == "SENDING"
        observed = control(name)
        if fault == "after":
            assert observed["pending"] == 1 and observed["status"] == "queued"
        else:
            assert not observed["run_id"] and observed["pending"] == 0
        proc.kill()
    return {"platform": row, "control": observed}


def ac04(api_proc):
    after = crash(api_proc, "active", "after")
    calls = cycle("recover_after")
    active = platform("active")
    assert active["phase"] == "CONFIRMED" and active["confirmation"]["source"] == "lookup"
    assert active["claims"] == after["platform"]["claims"]
    assert [c["event"] for c in calls] == ["get_run"]
    before = crash(api_proc, "unknown", "before")
    cycle("recover_before")
    unknown = platform("unknown")
    assert unknown["phase"] == "UNKNOWN" and unknown["confirmation"]["reason"] == "not_found"
    assert before["platform"]["claims"] == unknown["claims"]
    REPORT["ac04"] = {
        "after_create": after,
        "recovered": active,
        "before_create": before,
        "unknown": unknown,
    }
    print("AC04：发送前后分别 SIGKILL，查回已入队记录，空结果保持未知", flush=True)


def ac05(api_proc):
    request(api_proc, "switch")
    calls = cycle("lost", "lost")
    lost = platform("switch")
    assert lost["confirmation"]["reason"] == "creation_unconfirmed"
    assert lost["phase"] == "UNKNOWN" and sum(e["event"] == "evalsha" for e in calls) == 1
    assert control("switch")["pending"] == 1
    with ENGINE.begin() as conn:
        conn.execute(
            job.update().where(job.c.id == "switch").values(deployment_id="switch_43", revision=2)
        )
    routes = deepcopy(ROUTES)
    routes["switch_42"]["redis"]["port"] = 1
    with Redis(host="control43") as other:

        def counts():
            stats = other.info("commandstats")
            return {
                cmd: stats.get("cmdstat_" + cmd, {}).get("calls", 0)
                for cmd in ("get", "evalsha", "eval")
            }

        start = counts()
        cycle("unavailable", routes=routes)
        offline = platform("switch")
        assert offline["phase"] == "UNKNOWN" and offline["claims"] == lost["claims"]
        assert offline["confirmation"]["reason"] == "control_unavailable"
        routes["switch_42"] = ROUTES["switch_42"] | {"ready": False}
        cycle("original", routes=routes)
        end = counts()
    restored = platform("switch")
    assert start == end and restored["phase"] == "CONFIRMED"
    assert restored["confirmation"]["source"] == "lookup" and restored["release"] == "rel42"
    assert restored["parameters"] == {"threads": 4}
    other_side = control("switch", 43)
    assert other_side["run_id"] is None and other_side["command"] is None
    with ENGINE.connect() as conn:
        current = conn.scalar(sa.select(job.c.deployment_id).where(job.c.id == "switch"))
    assert current == "switch_43"
    REPORT["ac05"] = {
        "lost": lost,
        "current": current,
        "offline": offline,
        "restored": restored,
        "rel42": control("switch"),
        "rel43": other_side,
        "rel43_calls": [start, end],
    }
    print("AC05：Redis 跳过创建回复，切到 rel43，原路由中断后仅查 rel42", flush=True)


@contextmanager
def worker(name, slow=False):
    os.environ["CATALOG_MYSQL_DATABASE"] = schema(name)
    row = platform(name)
    rid = row["control_run_id"]
    with TemporaryDirectory() as tmp, serve(slow=slow) as site:
        directory = Path(tmp)
        trace = directory / "worker.jsonl"
        with independent_supervisor(row["namespace"], worker_env(site, trace), directory) as proc:
            try:
                if slow:
                    wait_until(site.arrived.is_set, proc, 20)
                    assert site.waiting_run == rid
                yield proc
            finally:
                site.release.set()
            with Redis(host="control") as client:
                svc = service(client, row["namespace"])
                wait_until(lambda: svc.get_run(rid).status.is_terminal, proc, 45)
                final = svc.get_run(rid)
                assert final.status == RunStatus.SUCCEEDED and final.request_digest == row["digest"]
                assert final.terminal_receipt["run_id"] == rid and final.owner_epoch == 1
                assert final.terminal_receipt["owner_epoch"] == final.owner_epoch
                assert (
                    svc.command_queue.get_command_status(f"cmd_start_{rid}") == CommandStatus.ACKED
                )
                assert not svc.command_queue.stats().pending
        actual = observe(site, trace, rid)
        actual["result"] = final.terminal_receipt["run_result"]
        check_sample(actual, "normal")
        check_result(actual, "normal")
        (exit_event,) = logs(directory / "exit.jsonl")
        assert exit_event["supervisor_pid"] == proc.pid and exit_event["verified"]
        assert exit_event["pid"] == final.pid and exit_event["exit_code"] == 0
        assert {e["pid"] for e in actual["log"]} == {final.pid}
        save(name, actual)
        REPORT["workers"][name] = {
            "exit": exit_event,
            "control": control(name),
            "runtime_id": rid,
            "factory": sum(e["event"] == "factory" for e in actual["log"]),
            "seed_batches": sum(e["event"] == "seed_batch" for e in actual["log"]),
            "rows": len(actual["db"]["rows"]),
            "receipts": actual["db"]["receipts"],
            "result": actual["result"],
        }


def check_stale(step, ticket):
    with process(step, "stale", ticket=ticket):
        pass
    assert [e["event"] for e in REPORT["steps"][step]["calls"]] == ["claim"]
    assert not control("claim")["run_id"]


def ac15(old_api):
    request(old_api, "claim")
    with process("old", "claim") as old:
        request(old_api, "pending")
        with worker("active", slow=True) as supervisor:
            before = {name: platform(name) for name in LANES}
            assert [before[n]["phase"] for n in LANES] == [
                "CONFIRMED",
                "UNKNOWN",
                "CONFIRMED",
                "CLAIMED",
                "PENDING",
            ]
            running = control("active")
            assert running["status"] == "running"
            old_api.kill()
            old.kill()
            assert old.wait(timeout=4) == old_api.wait(timeout=4) == -9
            claimed = before["claim"]
            ticket = Claim(claimed["intent"], claimed["epoch"])
            # 只改变本批次已领取的租约到期时间；代次及阶段均由产品路径推进。
            with ENGINE.begin() as conn:
                changed = conn.execute(
                    dispatch_outbox.update()
                    .where(
                        dispatch_outbox.c.id == ticket.intent_id,
                        dispatch_outbox.c.phase == "CLAIMED",
                    )
                    .values(lease_until=sa.text("UTC_TIMESTAMP(6) - INTERVAL 1 SECOND"))
                )
                assert changed.rowcount == 1
            check_stale("expired", ticket)
            with api() as new_api, process("restart", "claim") as replacement:
                for name in LANES:
                    request(new_api, name, replay=True)
                assert platform("claim")["epoch"] == ticket.epoch + 1
                check_stale("superseded", ticket)
                # 两个领取屏障都放行。
                replacement.stdin.write("continue\ncontinue\n")
                replacement.stdin.flush()
            assert supervisor.poll() is None
            calls = REPORT["steps"]["restart"]["calls"]
            reads = [e["run_id"] for e in calls[:3] if e["event"] == "get_run"]
            assert set(reads) == {
                before[n]["control_run_id"] for n in ("active", "unknown", "switch")
            }
            created = [e["run_id"] for e in calls if e["event"] == "create_run_once"]
            assert created == [before[n]["control_run_id"] for n in ("claim", "pending")]
            after = {name: platform(name) for name in LANES}
            assert all(after[n]["claims"] == before[n]["claims"] for n in LANES)
            assert all(after[n]["phase"] == "CONFIRMED" for n in LANES if n != "unknown")
            assert after["unknown"]["phase"] == "UNKNOWN" and not control("unknown")["run_id"]
            assert [after[n]["epoch"] for n in LANES] == [1, 1, 1, 2, 1]
            assert running == control("active")
            REPORT["ac15"] = {
                "api_pids": [old_api.pid, new_api.pid],
                "supervisor_pid": supervisor.pid,
                "before": before,
                "after": after,
                "running_before": running,
                "running_after": control("active"),
                "old_epoch": ticket.epoch,
            }
    print("AC15：API 与派发器重启，旧领取两度被拒，P05 同进程继续", flush=True)


def rejection_checks():
    # A 已提交 SENDING，B 先查无记录，A 随后收到框架的明确无副作用拒绝。
    with api() as proc:
        request(proc, "quota")
    initial = platform("quota")
    capped = deepcopy(ROUTES)
    capped["quota_42"]["max_active_runs"] = 0
    with process("quota", "before", routes=capped) as sender:
        assert platform("quota")["phase"] == "SENDING"
        cycle("quota_reader", routes=capped)
        missed = platform("quota")
        assert missed["phase"] == "UNKNOWN" and missed["confirmation"]["reason"] == "not_found"
        sender.stdin.write("continue\n")
        sender.stdin.flush()
    refused = platform("quota")
    save("quota-race", {"read": missed, "after_quota": refused})
    assert refused["phase"] == "PENDING" and refused["confirmation"]["reason"] == "quota"
    assert refused["epoch"] == 1 and not control("quota")["run_id"]
    assert refused["claims"] == initial["claims"]
    # 不改重试时间，让常驻进程走实际的到期扫描。
    with process("capacity_back", "live") as live:
        wait_until(lambda: platform("quota")["phase"] == "CONFIRMED", live, 20)
        live.terminate()
    recovered = platform("quota")
    assert recovered["phase"] == "CONFIRMED" and recovered["epoch"] == 2
    assert recovered["control_run_id"] == initial["control_run_id"]
    assert (
        recovered["digest"] == initial["digest"]
        and recovered["confirmation"]["source"] == "created"
    )
    assert control("quota")["pending"] == 1
    with worker("quota"):
        pass

    # 另一个控制空间已有同 ID、异摘要的记录，未启动 Supervisor。
    with api() as proc:
        request(proc, "conflict")
    requested = platform("conflict")
    with Redis(host="control") as client:
        svc = service(client, requested["namespace"])
        rid = requested["control_run_id"]
        existing = svc.create_run_once(rid, "catalog_list", requested["parameters"], "0" * 64)
        assert existing.created
        cycle("conflict")
        conflict = platform("conflict")
        assert conflict["phase"] == "UNKNOWN" and conflict["epoch"] == 1
        assert conflict["confirmation"]["reason"] == "identity_conflict"
        calls = cycle("manual")
        assert all(e.get("run_id") != rid for e in calls)
        assert platform("conflict") == conflict and conflict["claims"] == requested["claims"]
        assert svc.get_run(rid) == existing.record and svc.command_queue.stats().pending == 1
        REPORT["rejections"] = {
            "read": missed,
            "quota": refused,
            "capacity_back": recovered,
            "conflict": conflict,
            "control_digest": existing.record.request_digest,
            "pending": svc.command_queue.stats().pending,
        }
    print("配额拒绝后同 ID 派发一次，身份冲突转人工核对", flush=True)


def main(framework=DISPATCH_VERSION):
    initialize(framework=framework)
    with api() as first:
        ac04(first)
        ac05(first)
        ac15(first)
    for name in ("claim", "pending", "switch"):
        with worker(name):
            pass
    calls = cycle("final")
    # ST-103 还要查询 Redis 业务库存，不能把库存 Lua 调用统计为额外的控制请求。
    assert all(c["event"] in ("get_run", "script_load", "evalsha") for c in calls)
    assert sorted(c["run_id"] for c in calls if c["event"] == "get_run") == sorted(
        row["control_run_id"] for row in REPORT["ac15"]["after"].values()
    )
    for name in LANES:
        released = framework in (OUTPUT_VERSION, FINAL_VERSION) and name != "unknown"
        row = platform(name, released=released)
        attempts = [
            e
            for s in REPORT["steps"].values()
            for e in s["calls"]
            if e["event"] == "create_run_once" and e["run_id"] == row["control_run_id"]
        ]
        assert len(attempts) == int(name != "unknown")
        state = control(name, released=released)
        assert state["pending"] == 0
        if name == "unknown":
            assert state["run_id"] is None and state["command"] is None
        else:
            assert state["status"] == "succeeded" and state["command"] == "acked"
    REPORT["unknown_control"] = control("unknown")
    rejection_checks()
    assert platform("unknown")["phase"] == "UNKNOWN"
    assert control("unknown")["run_id"] is None
    REPORT["status"] = "PASS"
    save("result", REPORT)


if __name__ == "__main__":
    from candidate import expected

    main(expected(DISPATCH_VERSION))
