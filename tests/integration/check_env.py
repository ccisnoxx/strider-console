import os
from pathlib import Path
from tempfile import TemporaryDirectory

from candidate import expected
from catalog.site import serve
from fixture import connect, logs, read_db, save
from redis import Redis
from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import STRIDER_VERSION, parse_manifest
from supervise import BASE_ENV, REGISTRY

FRAMEWORK = expected(STRIDER_VERSION)
MANIFEST = Path("examples/catalog-crawler/strider.yaml").read_text().replace(STRIDER_VERSION, FRAMEWORK)


def worker_env(site, trace):
    env = {key: os.environ[key] for key in BASE_ENV} | {
        "CATALOG_SITE": site.url,
        "CATALOG_TRACE": str(trace),
    }
    if "CATALOG_MYSQL_DATABASE" in os.environ:
        env["CATALOG_MYSQL_DATABASE"] = os.environ["CATALOG_MYSQL_DATABASE"]
    return env


def bindings():
    with Redis(host="queue", decode_responses=True) as redis:
        instance = redis.info("server")["run_id"]
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT @@server_uuid, DATABASE()")
        server, database = cur.fetchone()
    return {
        "catalog_redis": {"instance": instance, "db": 0},
        "catalog_mysql": {"instance": server, "db": database},
    }


def check(case, expected_error=None):
    with TemporaryDirectory() as tmp, serve() as site:
        trace = Path(tmp) / "trace.jsonl"
        env = worker_env(site, trace)
        registry = REGISTRY.copy()
        expected_bindings = bindings()
        manifest = MANIFEST
        if case == "missing":
            del env["CATALOG_MYSQL_PASSWORD"]
        elif case == "missing_redis":
            del env["CATALOG_REDIS_HOST"]
        elif case == "shared":
            env["PYTHONPATH"] = "/probe/integration/conflict:" + env["PYTHONPATH"]
        elif case == "wrong_instance":
            env["CATALOG_REDIS_HOST"] = "control"
        elif case == "wrong_database":
            expected_bindings["catalog_mysql"]["db"] = "console"
        elif case == "bad_factory":
            registry["catalog_list"] = "catalog.workers:missing"
            manifest = manifest.replace("workers:build_list", "workers:missing")
        entry = parse_manifest(manifest, framework_version=FRAMEWORK).spiders["catalog_list"]
        try:
            report = preflight(entry, {}, registry=registry, bindings=expected_bindings, env=env, framework_version=FRAMEWORK)
        except PreflightError as exc:
            report = exc.report
        events = logs(trace)
        db = read_db(report["run_id"])
        save(
            f"SC-102-{case}",
            {
                "report": report,
                "log": events,
                "requests": site.requests,
                "rows": db["rows"],
                "receipts": db["receipts"],
            },
        )
        if expected_error:
            assert expected_error in report["errors"], report
        else:
            assert not report["errors"] and report["actual"]["threads"] == 4, report
        assert report["pid"] != os.getpid() and not site.requests
        assert not db["rows"] and not db["receipts"]
        assert not any(e["event"] == "seed_batch" for e in events)


def main():
    check("valid")
    check("missing", "catalog_mysql")
    check("missing_redis", "catalog_redis")
    check("shared", "queue")
    check("wrong_instance", "bindings")
    check("wrong_database", "bindings")
    check("bad_factory", "factory:AttributeError")
    print("SC-102 PASS", flush=True)
