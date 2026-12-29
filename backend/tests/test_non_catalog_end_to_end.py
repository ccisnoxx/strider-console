"""P1 #1 端到端回归：两个非 catalog 项目完整完成“发布 → 触发 → 结算 → 释放 → 第二轮触发”。"""

import json
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import sqlalchemy as sa
from strider import Request
from strider.core.serialization import serialize_request_v2
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.evidence import settlement as observe_settlement
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.models import (
    account,
    crawl_run,
    execution,
    login_session,
    member,
    project,
    resource_claim,
)
from strider_console.services import access, publications, releases, schedules, triggers
from strider_console.services.evidence import apply_observation
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests.fixtures_release import CURRENT_STRIDER_VERSION


def _build_manifest(project_id: str, entry_name: str, redis_alias: str, mysql_alias: str) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        f"  - name: {entry_name}\n"
        "    kind: Spider\n"
        f"    factory: {project_id}.workers:build_{entry_name}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        f"      - {redis_alias}\n"
        f"      - {mysql_alias}\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        threads:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 2\n"
    )


def _setup_project(
    engine,
    pub_root,
    redis_inst,
    *,
    project_id: str,
    entry_name: str,
    redis_alias: str,
    mysql_alias: str,
    dataset_id: str,
    mysql_instance: str,
    mysql_db: str,
    sink_id: str,
    table_name: str,
    min_inserted: int | None = None,
):
    with redis_inst.client() as client:
        ident = ensure_redis_identity(client, dataset_id, generation=1)

    manifest_text = _build_manifest(project_id, entry_name, redis_alias, mysql_alias)
    registry = {entry_name: f"{project_id}.workers:build_{entry_name}"}
    digest = "sha256:" + "b" * 64
    build_id = f"rel_{project_id}_1"
    target_id = f"dep_{project_id}_1"
    plan_bindings = {
        redis_alias: {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        mysql_alias: {"kind": "mysql", "instance": mysql_instance, "db": mysql_db},
    }

    artifacts_path = pub_root / "artifacts.json"
    targets_path = pub_root / "targets.json"
    artifacts = json.loads(artifacts_path.read_text()) if artifacts_path.exists() else {}
    targets = json.loads(targets_path.read_text()) if targets_path.exists() else {}
    artifacts[build_id] = {
        "repository": f"https://example.com/{project_id}.git",
        "git_ref": "refs/heads/main",
        "git_sha": "2" * 40,
        "image_digest": digest,
        "image_id": digest,
        "source_digest": digest,
        "lock_digest": digest,
        "python_version": "3.12.13",
        "framework_version": CURRENT_STRIDER_VERSION,
        "manifest": manifest_text,
        "registry": registry,
        "passed": True,
    }
    targets[target_id] = {
        "project_id": project_id,
        "environment": "prod",
        "release_id": build_id,
        "pool": "default",
        "control_ref": f"ctrl_{project_id}",
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "bindings": plan_bindings,
    }
    artifacts_path.write_text(json.dumps(artifacts), encoding="utf-8")
    targets_path.write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "prod")
    proof = publications.identity(plan, ver)

    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": {
                    "entries": {entry_name: "Spider"},
                    "queue_governance": observed_governance(entry_name),
                    "image_id": digest,
                    "python": "3.12.13",
                    "strider": CURRENT_STRIDER_VERSION,
                    "registry_digest": request_digest(registry),
                    "bindings": plan_bindings,
                    "redis_generations": {redis_alias: 1},
                    "redis_process_ids": {redis_alias: ident.process_run_id},
                    "pipeline": sink_id,
                    "delivery": ["transactional"],
                    "sink_targets": {sink_id: table_name},
                    "strict": True,
                    "preflight_pids": {entry_name: 2001},
                },
                "error": None,
            }
        ),
        encoding="utf-8",
    )

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git"))
        if not conn.scalar(sa.select(account.c.id).where(account.c.id == "acc_op")):
            conn.execute(account.insert().values(id="acc_op", username="op", password_hash="x"))
            conn.execute(
                login_session.insert().values(
                    token_hash="tok_op",
                    account_id="acc_op",
                    expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
                )
            )
        conn.execute(
            member.insert().values(
                project_id=project_id, environment="prod", account_id="acc_op", role="operator"
            )
        )
        actor = access.Session("acc_op", "tok_op")
        _, st = releases.publish(
            conn, actor, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
        )
        assert st == 201
        _, st = releases.publish(
            conn,
            actor,
            "deployment.create",
            {"environment": "prod", "release_id": build_id, "target_id": target_id},
        )
        assert st == 201
        _, st = releases.publish(
            conn, actor, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
        )
        assert st == 200

        job_body = {
            "project_id": project_id,
            "environment": "prod",
            "entry": entry_name,
            "expected_default_revision": 1,
        }
        if min_inserted is not None:
            job_body["min_inserted"] = {sink_id: min_inserted}
        job_reply, st = schedules.create_job(conn, actor, job_body)
        assert st == 201
        return actor, job_reply["job_id"], target_id


def _fake_storage_check(snapshot, sink_id: str, table_name: str, request_ids: list[str], inserted_per_req: int = 1):
    run_id = snapshot["runtime_run_id"]
    receipts = Counter({(req_id, 1): 1 for req_id in request_ids})
    commits = [
        {
            "run_id": run_id,
            "sink_id": sink_id,
            "target_table": table_name,
            "evidence_source": "sink_commit",
            "first_receipt_id": idx, "statement_count": 1, "statement_sizes": [1],
            "ok": True,
            "status": "committed",
            "write_policy": "strict",
            "commit_id": f"{idx:032x}",
            "request_id": req_id,
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 1,
            "committed_count": inserted_per_req,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": inserted_per_req,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": inserted_per_req,
        }
        for idx, req_id in enumerate(request_ids, start=1)
    ]
    return {
        "tasks": None,
        "inputs": {sink_id: {"receipts": receipts, "commits": commits}},
        "failures": [],
        "gaps": [],
    }


def _complete_requests_in_redis(redis_inst, namespace: str, run_id: str, request_ids: list[str], *, leave_dead: bool = False):
    with redis_inst.client() as client:
        queue = RedisLeaseQueue(namespace, redis_client=client)
        for req_id in request_ids:
            payload = serialize_request_v2(
                Request(url=f"https://example.com/{req_id}"), run_id=run_id, request_id=req_id
            )
            queue.enqueue(req_id, payload)
        for idx, _ in enumerate(request_ids):
            (leased,) = queue.claim("worker-1", lease_seconds=30.0, count=1)
            if leave_dead and idx == len(request_ids) - 1:
                queue.nack(leased.request_id, leased.lease_token, error="boom", force_dead=True)
            else:
                queue.ack(leased.request_id, leased.lease_token)


def _settle_run(engine, redis_inst, run_id: str, sink_id: str, table_name: str, request_ids: list[str], *, dead: int = 0):
    with engine.connect() as conn:
        row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run_id)).one()
        worker = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()
    snapshot = row.snapshot
    namespace = f"{snapshot['entry']}:{snapshot['runtime_run_id']}"
    _complete_requests_in_redis(
        redis_inst, namespace, snapshot["runtime_run_id"], request_ids, leave_dead=bool(dead)
    )
    route = {"business": {"redis": redis_inst.endpoint, "mysql": {"host": "unused"}}}
    fake_check = _fake_storage_check(
        snapshot, sink_id, table_name, request_ids[:-dead] if dead else request_ids
    )
    with (
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch(
            "strider_console.adapters.strider.evidence.storage_observation",
            return_value=fake_check,
        ),
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        facts = observe_settlement(route, snapshot)

    succeeded = len(request_ids) - dead
    control_result = {
        "source": "lookup",
        "control_run_id": worker.control_run_id,
        "request_digest": request_digest(snapshot),
        "status": "failed" if dead else "succeeded",
        "owner_epoch": 1,
        "observation": {
            "activation_stage": "activated",
            "launch_pending": False,
            "termination_unverified": False,
            "exit_proof": {
                "source": "local_waitpid",
                "exit_code": 1 if dead else 0,
                "observed_at": time.time(),
            },
            "exit_code": 1 if dead else 0,
            "finished_at": time.time(),
            "identity": {"host_id": "h1", "supervisor_id": "sup1", "pid": 4321},
            "receipt": {
                "run_id": worker.control_run_id,
                "owner_epoch": 1,
                "status": "failed" if dead else "succeeded",
                "exit_code": 1 if dead else 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "partial_failure" if dead else "complete",
                    "succeeded": succeeded,
                    "dead": dead,
                    "uncertain": 0,
                    "pending_events": 0,
                    "failed_events": 0,
                    "shutdown_incomplete": False,
                    "missing_evidence": [],
                },
            },
            "receipt_at": time.time(),
        },
    }
    with engine.begin() as conn:
        current_worker = conn.execute(sa.select(execution).where(execution.c.id == worker.id)).one()
        apply_observation(conn, current_worker, snapshot, control_result, facts, {})
    return snapshot, facts


def test_two_non_catalog_projects_complete_two_full_rounds_and_release_resources(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    books_redis = redis_factory("books_redis")
    orders_redis = redis_factory("orders_redis")

    actor_b, books_job, _ = _setup_project(
        console_engine,
        tmp_path,
        books_redis,
        project_id="books",
        entry_name="books_sync",
        redis_alias="books_redis",
        mysql_alias="books_mysql",
        dataset_id="ds_books_prod",
        mysql_instance="mysql_books",
        mysql_db="books_db",
        sink_id="books_sink",
        table_name="books",
        min_inserted=2,
    )
    actor_o, orders_job, _ = _setup_project(
        console_engine,
        tmp_path,
        orders_redis,
        project_id="orders",
        entry_name="orders_sync",
        redis_alias="orders_redis",
        mysql_alias="orders_mysql",
        dataset_id="ds_orders_prod",
        mysql_instance="mysql_orders",
        mysql_db="orders_db",
        sink_id="orders_sink",
        table_name="orders",
        min_inserted=None,  # 不配置业务门槛时，框架级提交覆盖仍正常结算。
    )

    # 项目一（books）首轮触发 → 结算 → 释放全部占用 → 第二轮触发成功。
    b_run1 = triggers.submit(console_engine, actor_b, books_job, "books-r1", {})
    assert b_run1["decision"] == "ACCEPTED"
    b_snap1, _ = _settle_run(
        console_engine, books_redis, b_run1["crawl_run_id"], "books_sink", "books", ["b1", "b2"]
    )
    assert b_snap1["settlement"]["adapter_id"] == "strider.spider.transactional"
    assert b_snap1["settlement"]["version"] == "2"

    with console_engine.connect() as conn:
        held = conn.execute(
            sa.select(resource_claim.c.resource_key).where(
                resource_claim.c.crawl_run_id == b_run1["crawl_run_id"]
            )
        ).scalars().all()
        assert held == []
        verdict = conn.scalar(
            sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == b_run1["crawl_run_id"])
        )
        assert verdict == "PASSED"

    b_run2 = triggers.submit(console_engine, actor_b, books_job, "books-r2", {})
    assert b_run2["decision"] == "ACCEPTED"
    _settle_run(console_engine, books_redis, b_run2["crawl_run_id"], "books_sink", "books", ["b3", "b4"])

    # 项目二（orders）首轮触发 → 结算 → 释放全部占用 → 第二轮触发成功。
    o_run1 = triggers.submit(console_engine, actor_o, orders_job, "orders-r1", {})
    assert o_run1["decision"] == "ACCEPTED"
    _settle_run(console_engine, orders_redis, o_run1["crawl_run_id"], "orders_sink", "orders", ["o1"])
    with console_engine.connect() as conn:
        assert (
            conn.execute(
                sa.select(resource_claim.c.resource_key).where(
                    resource_claim.c.crawl_run_id == o_run1["crawl_run_id"]
                )
            ).scalars().all()
            == []
        )

    o_run2 = triggers.submit(console_engine, actor_o, orders_job, "orders-r2", {})
    assert o_run2["decision"] == "ACCEPTED"
    _settle_run(console_engine, orders_redis, o_run2["crawl_run_id"], "orders_sink", "orders", ["o2"])


def test_unsettled_dead_letter_still_preserves_business_claim_without_blocking_other_project(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """缺证据/死信不释放的安全约束不能被放松：books 存在死信时第二轮被阻断，orders 互不影响。"""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    books_redis = redis_factory("books_dead_redis")
    orders_redis = redis_factory("orders_clean_redis")

    actor_b, books_job, _ = _setup_project(
        console_engine,
        tmp_path,
        books_redis,
        project_id="books",
        entry_name="books_sync",
        redis_alias="books_redis",
        mysql_alias="books_mysql",
        dataset_id="ds_books_dead",
        mysql_instance="mysql_books",
        mysql_db="books_db",
        sink_id="books_sink",
        table_name="books",
    )
    actor_o, orders_job, _ = _setup_project(
        console_engine,
        tmp_path,
        orders_redis,
        project_id="orders",
        entry_name="orders_sync",
        redis_alias="orders_redis",
        mysql_alias="orders_mysql",
        dataset_id="ds_orders_clean",
        mysql_instance="mysql_orders",
        mysql_db="orders_db",
        sink_id="orders_sink",
        table_name="orders",
    )

    b_run1 = triggers.submit(console_engine, actor_b, books_job, "books-dead-1", {})
    assert b_run1["decision"] == "ACCEPTED"
    _settle_run(
        console_engine, books_redis, b_run1["crawl_run_id"], "books_sink", "books", ["b1", "b2"], dead=1
    )

    # books 存在死信未结算：计算槽释放，但业务资源继续占用，第二轮被 resource_busy 阻断。
    b_run2 = triggers.submit(console_engine, actor_b, books_job, "books-dead-2", {})
    assert b_run2["decision"] == "BLOCKED"
    assert b_run2["reason"] == "resource_busy"
    assert b_run2["blocked_by"] == b_run1["crawl_run_id"]

    # orders 使用独立业务表与数据集，不受 books 阻塞影响。
    o_run1 = triggers.submit(console_engine, actor_o, orders_job, "orders-clean-1", {})
    assert o_run1["decision"] == "ACCEPTED"
