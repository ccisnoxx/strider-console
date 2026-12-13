"""G4 隔离环境：两个节点、每节点两个完整部署路由，Worker 不接触控制 Redis。"""

import json
import os
import sys
import time
from copy import deepcopy
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from execution import BAKED, REGISTRY, prepare
from redis import Redis
from strider.control import (
    DockerExecutionBackend,
    RedisCommandQueue,
    RedisRunStore,
    WorkerSupervisor,
    create_docker_worker_app,
)
from strider_console.adapters.strider.readiness import Reporter, inspect
from strider_console.services.publications import (
    artifact,
    node_namespace,
    read_file,
    target,
)
from werkzeug.serving import make_server

CLUSTER = REGISTRY["catalog_list"] == "catalog.cooperation:build_delivery"
PORTS = {"nodea": {"local": 8443, "next": 8444}, "nodeb": {"local": 8445, "next": 8446}}


def bootstrap():
    from catalog.workers import database
    from strider.pipelines.receipt import MysqlReceiptStore

    prepare(remote=True)
    if CLUSTER:
        plans = read_file("targets.json")
        plans["next"] = dict(plans["local"], cooperation="catalog_list", config_revision="cluster-1")
        Path("/publications/targets.json").write_text(json.dumps(plans))
        return
    os.environ["CATALOG_MYSQL_DATABASE"] = "catalog_next"
    db = database()
    try:
        db.execute("CREATE TABLE product_mirror LIKE products")
        MysqlReceiptStore(db, commit_table="strider_sink_commits").ensure_schema()
    finally:
        db.close()
    plans = read_file("targets.json")
    other = deepcopy(plans["local"])
    other["bindings"]["catalog_mysql"]["db"] = "catalog_next"
    other["binding_revision"] = "binding-2"
    plans["next"] = other
    Path("/publications/targets.json").write_text(json.dumps(plans))


def events(client, build):
    servers = []
    for node, routes in PORTS.items():
        for name, port in routes.items():
            plan = target(name, build, "test")
            store = RedisRunStore(client, node_namespace(plan["namespace"], node))
            app = create_docker_worker_app(store)
            servers.append(
                make_server(
                    "0.0.0.0",
                    port,
                    app,
                    threaded=True,
                    ssl_context=("/public/tls.crt", "/private/tls.key"),
                )
            )
    for server in servers[:-1]:
        Thread(target=server.serve_forever, daemon=True).start()
    servers[-1].serve_forever()


class GateDocker(DockerExecutionBackend):
    """只在领取和登记计划之间设置时序屏障。所有创建仍交给固定候选及真实引擎。"""

    def prepare_execution_ref(self, **kwargs):
        ref = super().prepare_execution_ref(**kwargs)
        hold = Path("/signals/hold-intent")
        if hold.exists():
            Path("/signals/claimed").write_text(kwargs["run_id"])
            deadline = time.monotonic() + 45
            while hold.exists():
                if time.monotonic() > deadline:
                    raise TimeoutError("STOP 未在计划登记前到达")
                time.sleep(0.05)
        return ref

    def spawn(self, **kwargs):
        with Path("/signals/spawns").open("a") as stream:
            stream.write(kwargs["run_id"] + "\n")
        return super().spawn(**kwargs)


def supervise(client, build, node):
    batch = os.environ["BATCH"]
    root = os.environ["SC401_BUILD"]
    image = read_file("running.json")[node]
    capacity = 2 if CLUSTER and node == "nodea" else 1
    lanes = []
    for name, port in PORTS[node].items():
        plan = target(name, build, "test")
        namespace = node_namespace(plan["namespace"], node)
        env = {
            k: os.environ[k]
            for k in (
                "PATH",
                "PYTHONPATH",
                "PYTHONDONTWRITEBYTECODE",
                "LOG_LEVEL",
                "CATALOG_MYSQL_PASSWORD",
            )
        }
        env.update(
            CATALOG_SITE="http://site:8080",
            CATALOG_TRACE="/signals/trace.jsonl",
            CATALOG_MYSQL_HOST="mysql",
            CATALOG_MYSQL_DATABASE=plan["bindings"]["catalog_mysql"]["db"],
            CATALOG_REDIS_HOST="queue",
        )
        if CLUSTER or node == "nodea":
            env["CATALOG_DRILL"] = "1"
        report = Reporter(Path("/reports") / name, plan, build)
        checks = inspect(plan, build, image_id=image, baked=BAKED, registry=REGISTRY, env=env)
        backend = GateDocker(
            image,
            worker_url=f"https://events:{port}",
            extra_run_args=(
                "--network",
                batch + "_business",
                "--label",
                batch.split("-")[0] + ".batch=" + batch,
                "--label",
                "sc401.node=" + node,
                "-v",
                root + "/public:/cert:ro",
                "-e",
                "SSL_CERT_FILE=/cert/tls.crt",
                "-v",
                root + "/signals:/signals",
            ),
        )
        supervisor = WorkerSupervisor(
            RedisRunStore(client, namespace),
            RedisCommandQueue(client, namespace),
            REGISTRY,
            host_id=node,
            supervisor_id=f"{batch}_{node}_{name}",
            execution_backend=backend,
            max_concurrent_runs=capacity,
            owner_lease_seconds=90,
            worker_heartbeat_interval_seconds=0.5,
            activation_timeout_seconds=20,
            env=env,
        )
        lanes.append((supervisor, report, checks, namespace))
    last = 0
    while True:
        if time.monotonic() - last >= 1:
            client.ping()
            for _, report, checks, namespace in lanes:
                report.publish(checks, capacity=capacity, node_id=node, namespace=namespace)
            last = time.monotonic()
            Path("/tmp/ready").write_text(node)
        for supervisor, *_ in lanes:
            supervisor.process_once(timeout=0.1)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "prepare":
        bootstrap()
    elif mode == "site":
        from catalog.site import Handler

        class CatalogSite(Handler):
            def do_GET(self):
                # 同一固定站点延迟让单线程与两消费者都有可测量的请求窗口。
                if CLUSTER:
                    time.sleep(0.2)
                super().do_GET()

        with ThreadingHTTPServer(("0.0.0.0", 8080), CatalogSite) as server:
            server.fail = server.slow = server.wrong_key = False
            server.requests = []
            server.signals = Path("/signals")
            server.serve_forever()
    else:
        release = artifact(BAKED["id"], "catalog", "strider-local")
        with Redis(host="control", decode_responses=True) as redis:
            if mode == "events":
                events(redis, release)
            else:
                supervise(redis, release, mode)
