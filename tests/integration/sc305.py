"""真实、独占的目录副本：停止输入 → 全量核对 → 离线异卷恢复 → 单实例对照。"""

import json
import os
import secrets
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from candidate import expected
from catalog.workers import database
from check_env import bindings
from cold_worker import BUSINESS_REGISTRY, route_proof
from fixture import HISTORY, OUTPUT, PREFIX, read_db, save
from redis import Redis
from sc112 import listen
from sc201 import TOKENS, USERS, bind, call, login
from strider_console.adapters.strider.cutover import (
    inspect_drain,
    partitions,
    upgrade_catalog,
)
from strider_console.api import create_app
from strider_console.db import platform_engine
from strider_console.manifest import RECOVERY_VERSION, STRIDER_VERSION
from strider_console.models import deployment, deployment_default, job, project, release
from strider_console.services.access import authenticate, create_account
from strider_console.services.releases import publish

PROOF = Path("/proof")
STAGES = ("baseline", "upgrade", "rollback")
PLATFORM = platform_engine()
BUSINESS = sa.create_engine(
    sa.URL.create(
        "mysql+pymysql",
        username="crawler",
        password=os.environ["CATALOG_MYSQL_PASSWORD"],
        host="mysql",
        database="catalog",
    ),
    hide_parameters=True,
)
CONTROL = Redis(host="control", decode_responses=True, socket_connect_timeout=2, socket_timeout=3)
QUEUE = Redis(host="queue", decode_responses=True, socket_connect_timeout=2, socket_timeout=3)


def read(name):
    return json.loads((OUTPUT / f"{name}.json").read_text())


def scope(stages):
    return {s: read(s)["run_id"] for s in stages}


def inspect(runs):
    return inspect_drain(PLATFORM, BUSINESS, CONTROL, QUEUE, runs)


def clear(runs):
    result = inspect(runs)
    if result["blocked"]:
        raise RuntimeError(result)
    return result


def prepare_routes():
    # 平台仅登记实际副本的历史路由。不能用普通“切默认”代替批准迁移。
    command.upgrade(Config("backend/alembic.ini"), "head")
    resources = bindings()
    os.environ["CONSOLE_PUBLICATIONS"] = str(PROOF)
    (PROOF / "live/prior").mkdir(parents=True)
    password = secrets.token_urlsafe(24)
    with PLATFORM.begin() as conn:
        conn.execute(project.insert().values(id="catalog", repository="strider-local"))
        conn.execute(project.insert().values(id="archive", repository="strider-local"))
        USERS["owner"] = (
            create_account(
                conn,
                "owner",
                password,
                [("catalog", "test"), ("catalog", "prod"), ("archive", "test")],
            ),
            password,
        )
        other = secrets.token_urlsafe(24)
        USERS["operator"] = (create_account(conn, "operator", other), other)
        for name, project_id, environment, version, commit in (
            ("prior", "catalog", "test", STRIDER_VERSION, os.environ["SC305_PRIOR"]),
            ("other", "archive", "test", expected(RECOVERY_VERSION), os.environ["C1_STRIDER_COMMIT"]),
            ("prod", "catalog", "prod", expected(RECOVERY_VERSION), os.environ["C1_STRIDER_COMMIT"]),
            ("target", "catalog", "test", expected(RECOVERY_VERSION), os.environ["C1_STRIDER_COMMIT"]),
        ):
            conn.execute(
                release.insert().values(
                    id=name,
                    project_id=project_id,
                    git_sha=commit,
                    framework_version=version,
                    image_digest=os.environ["SC305_IMAGE"],
                    lock_digest="offline",
                    validation={"kind": "offline"},
                    manifest=Path("strider.yaml")
                    .read_text()
                    .replace(STRIDER_VERSION, version)
                    .replace("project: catalog", "project: " + project_id),
                    registry=BUSINESS_REGISTRY,
                )
            )
            conn.execute(
                deployment.insert().values(
                    id=name,
                    project_id=project_id,
                    release_id=name,
                    environment=environment,
                    pool="isolated",
                    control_ref="control",
                    namespace="baseline" if name == "prior" else name,
                    config_revision="1",
                    binding_revision="1",
                    bindings={k: v["instance"] for k, v in resources.items()},
                    readiness={
                        "identity": route_proof().identity if name == "prior" else None,
                        "resources": {
                            k: {"db": v["db"], "kind": k.split("_")[1]}
                            for k, v in resources.items()
                        },
                    },
                )
            )


def compete():
    def reject(name):
        result = call(
            port,
            "operator",
            f"deployments/{name}/activate",
            method="POST",
            body={"expected_revision": int(name == "target")},
            status=409,
        )
        assert result == {"error": "cold_cutover_required"}, result
        return result["error"]

    # 持有真实激活事务尚未提交，在 MySQL 上观察两个 HTTP 连接分别等待项目和共享实例。
    with listen(create_app()) as port, ThreadPoolExecutor(2) as pool:
        login(port, "owner")
        bind(port, "operator", "operator")
        bind(port, "operator", "operator", env="prod")
        bind(port, "operator", "operator", project_id="archive")
        login(port, "operator")
        with PLATFORM.execution_options(isolation_level="READ COMMITTED").begin() as conn:
            actor = authenticate(conn, "Bearer " + TOKENS["operator"], "deployment.activate")
            winner, status = publish(
                conn, actor, "deployment.activate", {"expected_revision": 0}, deployment_id="prior"
            )
            assert status == 200 and winner["revision"] == 1, winner
            conn.execute(
                job.insert().values(
                    id="main",
                    project_id="catalog",
                    deployment_id="prior",
                    revision=1,
                    entry="catalog_list",
                    parameters={},
                    mutex_rules={"overlap": "SKIP"},
                    acceptance_rules={"catalog_revision": 1},
                    recovery_mode="none",
                )
            )
            peers = {name: pool.submit(reject, name) for name in ("prod", "other")}
            waiting = sa.text("""
                SELECT COUNT(DISTINCT ID) FROM information_schema.PROCESSLIST
                WHERE ID<>CONNECTION_ID() AND COMMAND='Query' AND INFO LIKE 'SELECT%FOR UPDATE%'
            """)
            deadline = time.monotonic() + 5
            while conn.scalar(waiting) != 2:
                for future in peers.values():
                    if future.done():
                        raise AssertionError(future.result())
                if time.monotonic() >= deadline:
                    raise TimeoutError("并发激活未到达两个锁等待点")
                time.sleep(0.02)
        losers = {name: f.result() for name, f in peers.items()}
        same = reject("target")
    with PLATFORM.connect() as conn:
        default = conn.execute(
            sa.select(deployment_default.c.deployment_id, deployment_default.c.revision)
        ).one()
        assert tuple(default) == ("prior", 1)
        binding = conn.execute(sa.select(job.c.deployment_id, job.c.revision)).one()
        assert tuple(binding) == ("prior", 1)
    save(
        "route",
        {
            "winner": winner,
            "concurrent": losers,
            "waiters": 2,
            "same_scope": same,
            "default": list(default),
            "job": list(binding),
        },
    )


def canary(stage):
    env = os.environ.copy()
    if stage != "upgrade":
        env["PYTHONPATH"] = "/prior:" + env["PYTHONPATH"]
    with subprocess.Popen([sys.executable, "-m", "cold_worker", stage], env=env) as proc:
        if stage == "baseline":
            deadline = time.monotonic() + 45
            while not (PROOF / "live/prior/status.json").exists():
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("原版本 Supervisor 启动失败")
                time.sleep(0.05)
            try:
                compete()
            except BaseException:
                (PROOF / "abort").touch()
                raise
            (PROOF / "activated").touch()
            marker = PROOF / "inflight"
            while not marker.exists() and proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.05)
            if marker.exists():
                try:
                    state = inspect({"baseline": marker.read_text()})
                    save("inflight", state)
                    assert (
                        "source.unsettled" in state["blocked"]
                        and "baseline.exit" in state["blocked"]
                    )
                    assert state["counts"]["all_batches"]["unfinished_nodes"] > 0
                finally:
                    (PROOF / "drain").touch()
        assert proc.wait(timeout=100) == 0, stage
    runs = scope(STAGES[: STAGES.index(stage) + 1])
    save(stage + "-drained", clear(runs))
    inputs = read("inputs")
    assert inputs["strider"] == STRIDER_VERSION
    assert inputs["strider_commit"] == os.environ["SC305_PRIOR"]
    assert json.loads(json.dumps(read_db(HISTORY))) == inputs["history"]
    for s, rid in runs.items():
        assert json.loads(json.dumps(read_db(rid))) == read(s)["actual"]


def sql_copy(engine):
    content = {}
    with engine.connect() as conn:
        conn.exec_driver_sql("START TRANSACTION READ ONLY")
        for table in sa.inspect(conn).get_table_names():
            name = engine.dialect.identifier_preparer.quote_identifier(table)
            data = conn.exec_driver_sql("SELECT * FROM " + name)
            content[table] = {
                "columns": list(data.keys()),
                "rows": sorted(repr(tuple(row)) for row in data),
            }
    return content


def redis_copy(client):
    values = {}
    for key in sorted(set(client.scan_iter())):
        kind = client.type(key)
        if kind == "zset":
            value = client.zrange(key, 0, -1, withscores=True)
        elif kind == "hash":
            value = sorted(client.hgetall(key).items())
        elif kind == "set":
            value = sorted(client.smembers(key))
        elif kind == "list":
            value = client.lrange(key, 0, -1)
        elif kind == "string":
            value = client.get(key)
        else:
            raise ValueError("无法核对的 Redis 类型: " + kind)
        values[key] = [kind, value]
    return values


def snapshot():
    # 原值只存在批次内临时卷，不向宿主导出会话、队列正文或数据库内容。
    return json.dumps(
        {
            "mysql": sql_copy(BUSINESS),
            "platform": sql_copy(PLATFORM),
            "queue": redis_copy(QUEUE),
            "control": redis_copy(CONTROL),
        },
        sort_keys=True,
    )


def backup(direction, restoring):
    runs = scope(STAGES[: STAGES.index(direction)])
    first = clear(runs)
    content = snapshot()
    witness = PROOF / direction
    if restoring:
        if content != witness.read_text():
            raise RuntimeError("异卷恢复原值不一致")
        assert first == read(direction + "-freeze")["inventory"]
    else:
        if clear(runs) != first or snapshot() != content:
            raise RuntimeError("停写点仍有变化")
        witness.write_text(content)
    state = json.loads(content)
    save(
        direction + ("-restore" if restoring else "-freeze"),
        {
            "inventory": first,
            "sql_rows": {
                key: {t: len(v["rows"]) for t, v in state[key].items()}
                for key in ("mysql", "platform")
            },
            "redis_keys": {k: len(state[k]) for k in ("control", "queue")},
            "result": "restored_equal" if restoring else "stopped_stable",
            "checked_at": time.time(),
        },
    )


def schema():
    with BUSINESS.connect() as conn:
        columns = conn.exec_driver_sql("""
            SELECT table_name,column_name,collation_name FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name IN
            ('strider_task_dispatches','strider_task_tree_nodes','strider_task_requeue_epochs',
             'strider_sink_receipts','strider_task_fences') AND column_name='run_id' ORDER BY table_name
        """).all()
        extras = conn.exec_driver_sql("""
            SELECT column_name,data_type,is_nullable FROM information_schema.columns
            WHERE table_schema=DATABASE() AND ((table_name='strider_task_dispatches' AND column_name='state_intent')
            OR (table_name='strider_task_fences' AND column_name='seed_batch_size')) ORDER BY column_name
        """).all()
    return {
        "identities": {r[0]: r[2] for r in columns},
        "extras": [list(r) for r in extras],
    }


def migrate():
    prior = schema()
    assert len(prior["identities"]) == 5 and set(prior["identities"].values()) != {
        "utf8mb4_0900_bin"
    }
    before = sql_copy(BUSINESS)
    db = database()
    try:
        upgrade_catalog(db)
    finally:
        db.close()
    after = schema()
    assert len(after["identities"]) == 5 and set(after["identities"].values()) == {
        "utf8mb4_0900_bin"
    }
    assert after["extras"] == [
        ["seed_batch_size", "int", "YES"],
        ["state_intent", "mediumtext", "YES"],
    ]
    with BUSINESS.connect() as conn:
        for name, data in before.items():
            quote = BUSINESS.dialect.identifier_preparer.quote_identifier
            columns = ",".join(map(quote, data["columns"]))
            values = conn.exec_driver_sql(f"SELECT {columns} FROM {quote(name)}")
            assert sorted(repr(tuple(r)) for r in values) == data["rows"], name
    save(
        "migration",
        {
            "before": prior,
            "after": after,
            "preserved": {t: len(v["rows"]) for t, v in before.items()},
        },
    )


def pending_ack():
    # 与框架 ack 顺序相同，停在协调器确认之后、分片收据释放之前。
    q = partitions(QUEUE)
    reservation = q.coordinator.admit_and_register(
        "cutover",
        1,
        "all",
        max_queue_size=200,
        strict_global=True,
        completed_ttl=3600,
    )
    assert reservation.status == "admitted"
    assert q._partitions[1]["all"].enqueue(
        "cutover", "{}", _staged=True, _publish_epoch=reservation.epoch
    )
    staged = inspect(scope(STAGES[:2]))
    assert {"partition.1.staged", "coordinator.active", "coordinator.reserved"} <= set(
        staged["blocked"]
    ), staged
    q.recover_pending_publishes()
    (lease,) = q.claim("drain")
    route, _, epoch, _ = q.coordinator.inspect_route("cutover")
    shard = q._partitions[route[0]][route[1]]
    assert shard.ack("cutover", lease.lease_token)
    assert q.coordinator.release_active(
        "cutover",
        mark_completed=True,
        remove_route=True,
        completed_ttl=3600,
        expected_epoch=epoch,
    )
    assert not q.has_unfinished_publications() and shard.get_acknowledged_epoch("cutover") == epoch
    runs = scope(STAGES[:2])
    before = redis_copy(QUEUE)
    state = inspect(runs)
    assert state["blocked"] == [f"partition.{route[0]}.pending_acks"], state
    assert before == redis_copy(QUEUE)
    fresh = partitions(QUEUE)
    fresh.recover_pending_publishes()
    fresh.reconcile_coordinator_state()
    assert not fresh.has_unfinished_publications() and fresh.is_completed("cutover")
    assert shard.get_acknowledged_epoch("cutover") is None
    save(
        "ack",
        {
            "staged": staged,
            "epoch": epoch,
            "partition": route[0],
            "before": state,
            "after": clear(runs),
        },
    )


def report():
    assert schema() == read("migration")["after"]
    assert partitions(QUEUE).is_completed("cutover")
    restored = [row.split() for row in (OUTPUT / "restores.txt").read_text().splitlines()]
    stopped = [row.split() for row in (OUTPUT / "stopped.txt").read_text().splitlines()]
    for direction, src, dst in (
        ("upgrade", PREFIX, PREFIX + "-upgrade"),
        ("rollback", PREFIX + "-upgrade", PREFIX + "-rollback"),
    ):
        stores = ("mysql", "platform", "control", "queue")
        assert [row for row in restored if row[0] == direction] == [
            [direction, s, src, dst] for s in stores
        ]
        assert [row[1:3] for row in stopped if row[0] == direction] == [
            [s, "exited:0"] for s in stores
        ]
        assert read(direction + "-restore")["checked_at"] < read(direction)["factory"]["at"]
    results = [read(stage) for stage in STAGES]
    assert len({r["run_id"] for r in results}) == 3
    assert read("unknown")["blocked"] == ["queue.unknown"]
    save(
        "result",
        {
            "task": "SC-305",
            "status": "PASS",
            "batch": PREFIX,
            "prior": os.environ["SC305_PRIOR"],
            "candidate": os.environ["C1_STRIDER_COMMIT"],
            "console": os.environ["C1_CONSOLE_BASE"],
            "gate_image": os.environ["SC305_IMAGE"],
            "sample": read("inputs")["sample"],
            "python": read("inputs")["python"],
            "platform": read("inputs")["os"] + "/" + read("inputs")["arch"],
            "mysql": read("inputs")["mysql"],
            "redis": {k: v["version"] for k, v in read("inputs")["redis"].items()},
            "route": read("route"),
            "unknown": read("unknown"),
            "inflight": read("inflight"),
            "volumes": restored,
            "stopped": stopped,
            "migration": read("migration"),
            "ack": read("ack"),
            "backups": {
                s: {p: read(s + "-" + p) for p in ("freeze", "restore")} for s in STAGES[1:]
            },
            "workers": results,
            "final": read("rollback-drained"),
            "retained_schema": schema(),
            "negative": read("inputs")["negative"],
            "historical": HISTORY,
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("验收必须启用断言")
    action = sys.argv[1]
    if action == "baseline":
        prepare_routes()
        canary(action)
    elif action == "unknown":
        state = inspect(scope(["baseline"]))
        save(action, state)
        assert state["blocked"] == ["queue.unknown"], state
    elif action in ("freeze", "restore"):
        backup(sys.argv[2], action == "restore")
    elif action in ("upgrade", "rollback"):
        assert read(action + "-restore")["result"] == "restored_equal"
        if snapshot() != (PROOF / action).read_text():
            raise RuntimeError("验证恢复后出现额外写入")
        if action == "upgrade":
            migrate()
        canary(action)
        if action == "upgrade":
            pending_ack()
        else:
            report()
    else:
        raise ValueError(action)
