"""隔离商品目录环境。初始化、后台和 Supervisor 是不同进程，Web 不加载本模块。"""

import importlib
import json
import os
import platform
import signal
import sys
import time
from importlib.metadata import version
from pathlib import Path
from threading import Event

import sqlalchemy as sa
from redis import Redis
from strider_console.adapters.strider.readiness import Reporter, inspect, installed_lock
from strider_console.db import platform_engine
from strider_console.manifest import (
    BATCH,
    BATCH_ENTRIES,
    CATALOG_ENTRIES,
    COOPERATION_VERSION,
    TASK_TABLE,
    parse_manifest,
)
from strider_console.models import project
from strider_console.services.publications import Rejected, artifact, read_file, target

BAKED = json.loads(Path("build.json").read_text())
REGISTRY = json.loads(Path("registry.json").read_text())


def check():
    installed = version("strider")
    manifest = parse_manifest(BAKED["manifest"], framework_version=installed)
    entries = BATCH_ENTRIES if "catalog_task" in REGISTRY else CATALOG_ENTRIES
    if (
        Path("strider.yaml").read_text() != BAKED["manifest"]
        or manifest.project != "catalog"
        or {k: v.kind for k, v in manifest.spiders.items()} != entries
        or {k: v.factory for k, v in manifest.spiders.items()} != REGISTRY
    ):
        raise ValueError("制品入口或框架版本不符")
    for factory in REGISTRY.values():
        module, name = factory.split(":")
        if not callable(getattr(importlib.import_module(module), name)):
            raise TypeError("入口不可调用")
    print(
        json.dumps(
            {
                "python_version": platform.python_version(),
                "framework_version": version("strider"),
                "lock_digest": installed_lock(),
                "passed": True,
            }
        )
    )


def prepare(*, remote=False):
    from alembic import command
    from alembic.config import Config
    from catalog.workers import database
    from strider.pipelines.receipt import MysqlReceiptStore

    engine = platform_engine()
    with engine.connect() as conn:
        if (
            conn.scalar(sa.text("SELECT DATABASE()")) != "console"
            or sa.inspect(conn).get_table_names()
        ):
            raise RuntimeError("仅允许空的专用平台库")
    with (
        Redis(host="control", decode_responses=True) as control,
        Redis(host="queue", decode_responses=True) as queue,
    ):
        server = queue.info("server")["run_id"]
        if control.dbsize() or queue.dbsize() or control.info("server")["run_id"] == server:
            raise RuntimeError("需要两个独立的空 Redis")
    db = database()
    try:
        conn, cursor = db.get_connection()
        try:
            cursor.execute("SELECT DATABASE(), @@server_uuid, COUNT(*) FROM products")
            ((schema, instance, count),) = cursor.fetchall()
            cursor.execute("SHOW TABLES")
            if schema != "catalog" or count or [r[0] for r in cursor] != ["products"]:
                raise RuntimeError("仅允许全新样本库")
        finally:
            db.close_connection(conn, cursor)
        if "catalog_task" in REGISTRY:
            from strider.core.task_runtime import MysqlTaskSource

            db.execute(
                f"CREATE TABLE {TASK_TABLE} (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0, "
                "first_key INT NOT NULL, last_key INT NOT NULL) ENGINE=InnoDB"
            )
            source = MysqlTaskSource(TASK_TABLE, ["id"], mysqldb=db)
            source.ensure_schema()
            source.prepare_run_results()
            source.create_default_dispatch_store()
            db.execute(f"INSERT INTO {TASK_TABLE} (id,first_key,last_key) VALUES (1,1,5),(2,6,10)")
        if "catalog_batch" in REGISTRY:
            from strider.core.task_runtime import MysqlBatchCoordinator

            db.execute(f"CREATE TABLE catalog_batch_tasks LIKE {TASK_TABLE}")
            db.execute(
                "INSERT INTO catalog_batch_tasks (id,first_key,last_key) VALUES (1,1,5),(2,6,10)"
            )
            MysqlBatchCoordinator(BATCH["table"], BATCH["name"], mysqldb=db).ensure_schema()
            # 业务样本的运行侧观察记录；框架的批次表不记录是谁新开、接管或观察到他人关批。
            db.execute(
                "CREATE TABLE catalog_batch_runs (runtime_run_id VARBINARY(128) PRIMARY KEY, "
                "coordinator VARCHAR(64) NOT NULL, batch_name VARCHAR(64) NOT NULL, "
                "origin VARCHAR(16) NOT NULL, batch_id BIGINT UNSIGNED, batch_epoch BIGINT UNSIGNED, "
                "closed_by VARCHAR(8)) ENGINE=InnoDB"
            )
        db.execute("CREATE TABLE product_mirror LIKE products")
        MysqlReceiptStore(db, commit_table="strider_sink_commits").ensure_schema()
    finally:
        db.close()
    command.upgrade(Config("backend/alembic.ini"), "head")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="catalog", repository="strider-local"))
    engine.dispose()
    plan = {
        "project_id": "catalog",
        "environment": "test",
        "release_id": BAKED["id"],
        "pool": "isolated",
        "control_ref": "control",
        "config_revision": "config-1",
        "binding_revision": "binding-1",
        "bindings": {
            "catalog_redis": {"instance": server, "db": 0},
            "catalog_mysql": {"instance": instance, "db": schema},
        },
    }
    if not remote and version("strider") == COOPERATION_VERSION:
        plan["backend"] = "local"
    path = Path(os.environ["CONSOLE_PUBLICATIONS"])
    plans = {
        key.rsplit("-", 1)[1]: {**plan, "release_id": key}
        for key in read_file("artifacts.json")
    }
    (path / "targets.json").write_text(json.dumps(plans))
    print("空平台库已迁移，独立控制与业务 Redis、空商品表及事务证据表已就绪", flush=True)


def route_for(name, release_id):
    build = artifact(release_id, "catalog", "strider-local")
    plan = target(name, build, "test")
    route = {
        k: plan[k]
        for k in ("namespace", "control_ref", "release_id", "config_revision", "binding_revision")
    }
    if "backend" in plan:
        route["backend"] = plan["backend"]
    route.update(
        registry=REGISTRY,
        image_digest=build["image_digest"],
        ready=True,
        max_active_runs=1,
        redis={"host": plan["control_ref"]},
        catalog={
            "redis": {"host": os.environ["CATALOG_REDIS_HOST"]},
            "mysql": {
                "host": os.environ["CATALOG_MYSQL_HOST"],
                "database": plan["bindings"]["catalog_mysql"]["db"],
                "username": "crawler",
                "password": os.environ["CATALOG_MYSQL_PASSWORD"],
            },
        },
    )
    return route


def dispatch():
    from strider_console.dispatcher.__main__ import main

    routes = {
        name: route_for(name, plan["release_id"])
        for name, plan in read_file("targets.json").items()
    }
    os.environ["CONSOLE_CONTROL_ROUTES"] = json.dumps(routes)
    sys.argv = [sys.argv[0], *sys.argv[2:]]
    main()


def supervise():
    from catalog.site import serve
    from strider.control import RedisCommandQueue, RedisRunStore, WorkerSupervisor
    from strider_console.adapters.strider.output import LoggingBackend

    build = artifact(BAKED["id"], "catalog", "strider-local")
    plan = target(os.environ.get("DEPLOYMENT_ID", "local"), build, "test")
    reporter = Reporter("/lane", plan, build)
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    with (
        serve(
            signals=Path("/signals") if os.environ.get("SC207_VERIFY") else None,
            fail="P07" if os.environ.get("SC207_VERIFY") == "sc210-partial" else None,
        ) as site,
        Redis(host=plan["control_ref"], decode_responses=True) as client,
    ):
        os.environ.update(CATALOG_SITE=site.url, CATALOG_TRACE="/signals/trace.jsonl")
        env = {
            key: os.environ[key]
            for key in (
                "PATH",
                "PYTHONPATH",
                "PYTHONDONTWRITEBYTECODE",
                "LOG_LEVEL",
                "CATALOG_REDIS_HOST",
                "CATALOG_MYSQL_HOST",
                "CATALOG_MYSQL_DATABASE",
                "CATALOG_MYSQL_PASSWORD",
                "CATALOG_SITE",
                "CATALOG_TRACE",
                "CATALOG_OBSERVE",
            )
        }
        if "catalog_batch" in REGISTRY:
            env["CATALOG_REPLAY"] = os.environ["CATALOG_REPLAY"] = "1"
        drill = os.environ.get("SC207_VERIFY") == "sc303"
        if os.environ.get("SC207_VERIFY") == "sc304":
            env["CATALOG_RECOVERY_DRILL"] = os.environ["CATALOG_RECOVERY_DRILL"] = "1"
        if drill:
            env["CATALOG_DRILL"] = os.environ["CATALOG_DRILL"] = "1"
        if os.environ.get("SC207_VERIFY") == "sc302-lost":
            env["C1_EXIT_BEFORE_RECEIPT"] = os.environ["C1_EXIT_BEFORE_RECEIPT"] = "1"
        if os.environ.get("SC207_VERIFY") == "sc211":
            env["CATALOG_SAMPLE_SECONDS"] = os.environ["CATALOG_SAMPLE_SECONDS"] = "0.2"
        try:
            checks = inspect(
                plan,
                build,
                image_id=read_file("running.json")[plan["id"]],
                baked=BAKED,
                registry=REGISTRY,
                env=env,
            )
        except Rejected as exc:
            reporter.publish({}, capacity=0, error=exc.reason)
            raise
        if "catalog_batch" in REGISTRY:
            checks["catalog_port"] = int(site.url.rsplit(":", 1)[1])
        client.ping()
        namespace = plan["namespace"]
        backend = LoggingBackend(os.environ["CONSOLE_LOG_ROOT"])
        supervisor = WorkerSupervisor(
            RedisRunStore(client, namespace),
            RedisCommandQueue(client, namespace),
            REGISTRY,
            env_allowlist=set(env),
            execution_backend=backend,
            max_concurrent_runs=1,
            owner_lease_seconds=90,
            grace_period_seconds=20,
        )
        try:
            last = 0
            while not stop.is_set():
                if time.monotonic() - last >= 1:
                    reporter.publish(checks, capacity=1)
                    last = time.monotonic()
                if drill and Path("/signals/hold-commands").exists():
                    stop.wait(0.05)
                    continue
                supervisor.process_once(timeout=0.05)
        finally:
            reporter.publish(checks, capacity=0)
            supervisor.stop(timeout=30)
            if not backend.flush():
                raise RuntimeError("实例日志未排空")


if __name__ == "__main__":
    {"check": check, "prepare": prepare, "dispatch": dispatch, "supervise": supervise}[
        sys.argv[1]
    ]()
