"""SC-116：冻结采集现场和反例，通过隔离回环 HTTP 检查交付服务的实际输出。"""

import json
import logging
import os
from copy import deepcopy
from pathlib import Path
from threading import Thread
from urllib.request import urlopen

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from candidate import expected
from flask import Flask
from strider_console.db import platform_engine
from strider_console.manifest import parse_manifest
from strider_console.models import (
    deployment,
    execution,
    job,
    project,
    release,
    trigger_record,
)
from strider_console.services.delivery import assess_catalog
from strider_console.services.snapshots import record_initial_run, request_digest
from werkzeug.serving import make_server

ROOT = Path("/evidence")
LIVE = ("B01", "B02-fail", "B02-stop", "B02-no-receipt")


def load(name):
    return json.loads((ROOT / f"{name}.json").read_text())


def freeze(conn, name, observed, runtime_id):
    """旧控制层先分配身份。事后登记平台夹具，绝不借此声称是 Console 发起的派发。"""
    control = observed["control"]
    bindings = {k: v["instance"] for k, v in observed["preflight"]["actual"]["bindings"].items()}
    dep = f"dep_{name}"
    conn.execute(
        deployment.insert().values(
            id=dep,
            project_id="catalog",
            release_id="catalog-c1-v2",
            environment="test",
            pool="probe",
            control_ref="control",
            namespace=observed["namespace"],
            config_revision="config1",
            binding_revision="bind1",
            bindings=bindings,
            readiness={"ready": False, "reason": "observation_fixture"},
        )
    )
    conn.execute(
        job.insert().values(
            id=name,
            project_id="catalog",
            deployment_id=dep,
            revision=1,
            entry="catalog_list",
            parameters=control["parameters"],
            mutex_rules={"overlap": "SKIP"},
            recovery_mode="none",
            acceptance_rules={"catalog_revision": 1},
        )
    )
    trigger_id = f"tr_{name}"
    run_id = f"cr_{name}"
    conn.execute(
        trigger_record.insert().values(
            id=trigger_id,
            job_id=name,
            trigger_key=f"fixture:{name}",
            source="fixture",
            caller="fixture",
            request_digest=request_digest({}),
            decision="ACCEPTED",
            response={"trigger_id": trigger_id, "crawl_run_id": run_id, "decision": "ACCEPTED"},
        )
    )
    record_initial_run(
        conn,
        trigger_id=trigger_id,
        crawl_run_id=run_id,
        runtime_run_id=runtime_id,
        execution_id=f"exec_{name}",
        control_run_id=runtime_id,
        intent_id=f"start_{name}",
        parameters=control["parameters"],
        resource_keys=[
            json.dumps(
                ["mysql", bindings["catalog_mysql"], "catalog", "products"], separators=(",", ":")
            )
        ],
    )
    return run_id


def register(platform, live, inputs):
    with platform.connect() as conn:
        assert conn.scalar(sa.text("SELECT DATABASE()")) == "console"
        assert not sa.inspect(conn).get_table_names()
    command.upgrade(Config("alembic.ini"), "head")
    ids = {name: obs["runtime_run_id"] for name, obs in live.items()} | load("fixed_ids")
    manifest = Path("strider.yaml").read_text().replace("1.0.0a2", inputs["strider"])
    entry = parse_manifest(manifest, framework_version=inputs["strider"]).spiders["catalog_list"]
    with platform.begin() as conn:
        conn.execute(project.insert().values(id="catalog", repository="fixture:catalog-crawler"))
        conn.execute(
            release.insert().values(
                id=inputs["sample"],
                project_id="catalog",
                git_sha=inputs["console_base"],
                image_digest=os.environ["PROBE_IMAGE"],
                lock_digest="fixture",
                manifest=manifest,
                registry={entry.name: entry.factory},
                framework_version=inputs["strider"],
                validation={"kind": "observation_fixture"},
            )
        )
        runs = {}
        for name, runtime_id in ids.items():
            observation = live["B02-stop"] if name == "timeout" else live.get(name, live["B01"])
            runs[name] = freeze(conn, name, observation, runtime_id)
        # 故意切换当前规则；所有旧运行仍须按 v1 判断。
        conn.execute(job.update().values(revision=2, acceptance_rules={"catalog_revision": 2}))
    return runs, ids


def check_cases(platform, catalog, live, runs, ids):
    # 仅测试进程暴露该只读路径，不把构造固定观察的能力放进产品 API。
    app = Flask(__name__, static_folder=None)
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    cases = {}
    outputs = {}

    @app.get("/checks/<case>")
    def read(case):
        data = cases[case]
        with platform.connect() as conn:
            return assess_catalog(
                conn,
                data["crawl_run_id"],
                catalog=platform if data["database"] == "console" else catalog,
                terminal_receipt=data["terminal_receipt"],
            )

    def check(
        name,
        expected,
        *,
        source="B01",
        target=None,
        database="catalog",
        changes=None,
        worker=None,
        receipt=None,
        risks=(),
    ):
        base = live[source]
        if target is None:
            target = name if name in runs else source
        control = base["control"]
        (exit_event,) = base["exit_observations"]
        assert exit_event["verified"] and exit_event["pid"] == control["pid"]
        state = {
            "owner_epoch": control["owner_epoch"],
            "control_status": control["status"],
            "exit_status": "VERIFIED",
            "exit_code": exit_event["returncode"],
            "evidence_status": "CONFIRMED" if base["result"] is not None else "INCOMPLETE",
        }
        state.update(worker or {})
        raw = deepcopy(control["terminal_receipt"])
        if target != source:
            raw["run_id"] = ids[target]
        if changes:
            raw["run_result"].update(changes)
        if receipt is False:
            raw = None
        elif receipt:
            raw.update(receipt)
        run_id = runs[target]
        with platform.begin() as conn:
            conn.execute(
                execution.update().where(execution.c.crawl_run_id == run_id).values(**state)
            )
        cases[name] = {
            "source": source,
            "database": database,
            "fixed_variant": name not in LIVE,
            "crawl_run_id": run_id,
            "execution": state,
            "terminal_receipt": raw,
        }
        with urlopen(f"http://127.0.0.1:{server.server_port}/checks/{name}", timeout=10) as reply:
            assert reply.status == 200
            result = json.load(reply)
        outputs[name] = result
        assert result["acceptance_status"] == expected, (name, result)
        assert set(risks) <= set(result["risks"]), (name, result)
        print(name, expected, result["risks"], flush=True)
        return result

    with make_server("127.0.0.1", 0, app) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            ok = check("B01", "PASSED")
            assert not ok["risks"] and ok["business"]["committed_count"] == 10
            assert not any(ok["business"]["diff"].values())
            failed = check(
                "B02-fail", "FAILED", source="B02-fail", risks=["dead", "delivery.partial_failure"]
            )
            assert failed["business"]["diff"]["missing"] == ["P07"]
            stop = check(
                "B02-stop",
                "FAILED",
                source="B02-stop",
                risks=["control.stopped", "delivery.incomplete"],
            )
            assert stop["exit_code"] == 0 and stop["business"]["committed_count"] == 5
            missing = check(
                "B02-no-receipt", "UNKNOWN", source="B02-no-receipt", risks=["missing_run_result"]
            )
            assert missing["run_result"] is None and missing["delivery_status"] == "unknown"
            assert missing["exit_code"] == 0 and missing["business"]["committed_count"] == 10
            for name in LIVE:
                saved = outputs[name]
                assert saved["business"]["rows"] == live[name]["db"]["rows"]
                assert saved["business"]["receipt_keys"] == live[name]["db"]["receipts"]
                assert saved["runtime_run_id"] == live[name]["runtime_run_id"]

            wrong = check("wrong_key", "FAILED", risks=["products.missing", "products.extra"])
            assert wrong["business"]["committed_count"] == 10
            assert wrong["business"]["diff"] == {
                "missing": ["P10"],
                "extra": ["P11"],
                "duplicates": [],
                "mismatch": [],
            }
            price = check("wrong_price", "FAILED", risks=["products.mismatch"])
            assert price["business"]["diff"]["mismatch"] == [
                {"key": "P05", "expected_cents": 500, "actual_cents": 999}
            ]
            gap = check("missing_receipt", "UNKNOWN", risks=["receipt_keys_mismatch"])
            assert gap["business"]["receipt_diff"] == {"missing": ["P05"], "extra": []}
            wrong_target = check(
                "wrong_target", "UNKNOWN", database="console", risks=["catalog_binding_mismatch"]
            )
            assert wrong_target["business"] is None
            barrier = live["B02-stop"]["stop"]
            stopping = check(
                "stopping",
                "PENDING",
                source="B02-stop",
                target="timeout",
                worker={
                    "control_status": barrier["status"],
                    "exit_status": "PENDING",
                    "exit_code": barrier["exit_code"],
                    "evidence_status": "PENDING",
                },
                receipt=False,
                risks=["exit_unverified"],
            )
            assert stopping["business"]["rows"] == barrier["before"]["rows"]
            timeout = check(
                "timeout",
                "FAILED",
                source="B02-stop",
                worker={
                    "exit_status": "UNVERIFIED",
                    "exit_code": None,
                    "evidence_status": "INCOMPLETE",
                },
                receipt=False,
                risks=["exit_unverified", "missing_run_result", "products.missing"],
            )
            assert timeout["business"]["rows"] == live["B02-stop"]["stop"]["before"]["rows"]
            assert timeout["business"]["committed_count"] == 4 and timeout["exit_code"] is None

            check(
                "pending_events", "FAILED", changes={"pending_events": 1}, risks=["pending_events"]
            )
            check("uncertain", "UNKNOWN", changes={"uncertain": 1}, risks=["uncertain"])
            check(
                "settlement",
                "UNKNOWN",
                changes={"missing_evidence": ["source_settlement"]},
                risks=["missing.source_settlement"],
            )
            check(
                "mixed",
                "FAILED",
                changes={
                    "delivery_status": "failed",
                    "shutdown_incomplete": True,
                    "uncertain": 2,
                    "dead": 1,
                    "failed_events": 1,
                    "pending_events": 1,
                    "missing_evidence": ["batch_settlement"],
                },
                risks=[
                    "shutdown_incomplete",
                    "dead",
                    "failed_events",
                    "pending_events",
                    "uncertain",
                    "missing.batch_settlement",
                    "delivery.failed",
                ],
            )
            unread = check(
                "unreadable_stats",
                "UNKNOWN",
                changes={"missing_evidence": ["queue_stats", "event_outbox_stats"]},
            )
            for field in ("dead", "uncertain", "pending_events", "failed_events"):
                assert unread["run_result"][field] is None
            for case, args in (
                ("old_epoch", {"worker": {"owner_epoch": ok["owner_epoch"] + 1}}),
                ("foreign", {"receipt": {"run_id": ids["B02-fail"]}}),
            ):
                stale = check(case, "UNKNOWN", risks=["receipt_identity_mismatch"], **args)
                assert stale["run_result"] is None and stale["delivery_status"] == "unknown"
            check(
                "unverified",
                "UNKNOWN",
                worker={"exit_status": "UNVERIFIED"},
                risks=["exit_unverified"],
            )
            check("conflict", "UNKNOWN", receipt={"exit_code": 1}, risks=["receipt_conflict"])
            check(
                "count_conflict",
                "UNKNOWN",
                changes={"succeeded": 9},
                risks=["succeeded_count_conflict"],
            )
            check("waiting", "PENDING", worker={"evidence_status": "PENDING"}, receipt=False)
            unused = check(
                "unused",
                "NOT_APPLICABLE",
                worker={
                    "exit_status": "NOT_STARTED",
                    "exit_code": None,
                    "control_status": None,
                    "owner_epoch": None,
                },
                receipt=False,
            )
            assert unused["business"] is None
        finally:
            server.shutdown()
            thread.join()
    return cases, outputs


def main():
    if not __debug__:
        raise RuntimeError("验收入口不能禁用断言")
    inputs = load("inputs")
    assert inputs["stage"] == "sc116" and inputs["strider"] == expected("1.0.0a2")
    live = {name: load(name) for name in LIVE}
    platform = platform_engine()
    catalog = sa.create_engine(
        sa.URL.create(
            "mysql+pymysql",
            username="crawler",
            password=os.environ["CATALOG_MYSQL_PASSWORD"],
            host=os.environ["CATALOG_MYSQL_HOST"],
            database="catalog",
        ),
        hide_parameters=True,
        connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"},
    )
    with catalog.connect() as conn:
        assert conn.scalar(sa.text("SELECT @@transaction_read_only")) == 1
        pipelines = conn.scalars(
            sa.text("SELECT DISTINCT pipeline_name FROM strider_sink_receipts")
        ).all()
        assert pipelines == ["default:catalog.products"], pipelines
    runs, ids = register(platform, live, inputs)
    with platform.connect() as conn:
        current = conn.scalar(sa.select(job.c.acceptance_rules).where(job.c.id == "B01"))
        assert current == {"catalog_revision": 2}
    cases, outputs = check_cases(platform, catalog, live, runs, ids)
    report = {
        "task": "SC-116",
        "scope": "catalog / fixed observations, no Console dispatch",
        "input": {
            key: inputs[key]
            for key in (
                "prefix",
                "console_base",
                "sample",
                "strider",
                "strider_commit",
                "mysql",
                "redis",
                "expected",
            )
        },
        "probe_image": os.environ["PROBE_IMAGE"],
        "receipt_pipeline": pipelines[0],
        "current_rules": current,
        "live": {
            name: {
                k: obs[k]
                for k in (
                    "runtime_run_id",
                    "namespace",
                    "exit_observations",
                    "stats",
                    "outbox",
                    "stop",
                )
            }
            for name, obs in live.items()
        },
        "cases": cases,
        "http": outputs,
    }
    (ROOT / "result.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
