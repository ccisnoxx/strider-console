"""SC-202 的外部构建检查及部署内 Supervisor。商品样本、注册表和验证代码随镜像冻结。"""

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

from catalog.site import serve
from redis import Redis
from strider.control import RedisCommandQueue, RedisRunStore, WorkerSupervisor
from strider_console.adapters.strider.readiness import Reporter, inspect, installed_lock
from strider_console.manifest import COOPERATION_VERSION, OUTPUT_VERSION, parse_manifest
from strider_console.services.publications import Rejected, artifact, read_file, target

BAKED = json.loads(Path("build.json").read_text())
REGISTRY = json.loads(Path("registry.json").read_text())
LANE = Path("/lane")
SIGNALS = Path("/signals")


def check_image():
    installed = version("strider")
    manifest = parse_manifest(BAKED["manifest"], framework_version=installed)
    assert manifest.project == "catalog" and installed in (OUTPUT_VERSION, COOPERATION_VERSION)
    expected = {k: v.factory for k, v in manifest.spiders.items()}
    for factory in expected.values():
        module, name = factory.split(":")
        assert callable(getattr(importlib.import_module(module), name))
    passed = expected == REGISTRY
    print(
        json.dumps(
            {
                "python_version": platform.python_version(),
                "framework_version": version("strider"),
                "lock_digest": installed_lock(),
                "passed": passed,
            }
        )
    )
    return 0 if passed else 3


def supervise():
    name = os.environ["TARGET"]
    plan = read_file("targets.json")[name]
    build = artifact(plan["release_id"], "catalog", "strider-local")
    plan = target(name, build, plan["environment"])
    image = read_file("running.json")[name]
    reporter = Reporter(LANE, plan, build)
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    with serve(slow=name == "old") as site:
        os.environ.update(CATALOG_SITE=site.url, CATALOG_TRACE=str(LANE / "trace.jsonl"))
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
            )
        }
        try:
            checks = inspect(plan, build, image_id=image, baked=BAKED, registry=REGISTRY, env=env)
        except Rejected as exc:
            reporter.publish({}, capacity=0, error=exc.reason)
            return
        assert not site.requests and not checks["seeded"]
        with Redis(host=plan["control_ref"], decode_responses=True) as client:
            assert client.ping()
            ns = plan["namespace"]
            supervisor = WorkerSupervisor(
                RedisRunStore(client, ns),
                RedisCommandQueue(client, ns),
                REGISTRY,
                env_allowlist=set(env),
                owner_lease_seconds=90,
                grace_period_seconds=20,
            )
            try:
                last = 0
                while not stop.is_set():
                    if time.monotonic() - last >= 0.5:
                        if not (SIGNALS / (name + ".pause")).exists():
                            reporter.publish(checks, capacity=1)
                        last = time.monotonic()
                    supervisor.process_once(timeout=0.05)
                    if site.arrived.is_set() and not site.release.is_set():
                        (LANE / "waiting").touch()
                        if (SIGNALS / "release").exists():
                            site.release.set()
                    if site.requests:
                        (LANE / "requests.tmp").write_text(json.dumps(site.requests))
                        (LANE / "requests.tmp").replace(LANE / "requests.json")
            finally:
                site.release.set()
                reporter.publish(checks, capacity=0)
                supervisor.stop(timeout=30)


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        sys.exit(check_image())
    supervise()
