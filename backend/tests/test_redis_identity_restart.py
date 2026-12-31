"""P1 #2 真实 Redis 重启回归测试：持久数据集身份、单实例结算/恢复、协作组结算、诊断与旧备份回档保护。"""

import json
import sys
import time
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from strider import Request, control
from strider.core.serialization import serialize_request_v2
from strider.queue import RedisLeaseQueue

from tests.fixtures_settlement import observed_governance
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import redis_only_facts
from strider_console import dispatcher
from strider_console.adapters.strider.diagnostics import inspect_object
from strider_console.adapters.strider.dispatch import Conflict, Control
from strider_console.adapters.strider.evidence import settlement as observe_settlement
from strider_console.adapters.strider.redis_identity import (
    RedisIdentityInvalid,
    RedisIdentityMissing,
    ensure_redis_identity,
    read_redis_identity,
    rotate_redis_generation,
)
from strider_console.dispatcher.cooperation import _finalize, archived_cooperation_seal
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts, process_recovery
from strider_console.models import (
    account,
    crawl_run,
    deployment,
    deployment_default,
    dispatch_outbox,
    execution,
    job,
    login_session,
    member,
    project,
    release,
    resource_claim,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.services import access, publications, releases, resources, triggers
from strider_console.services.evidence import Archive, apply_observation
from strider_console.services.snapshots import effective, member_snapshot, persist_start, request_digest
from strider_console.services.triggers import attach_claims
from strider_console.services.run_directives import new_control_run_id
from tests.fixtures_settlement import freeze_transaction, single_route


def _fake_storage_check(snapshot, sink_id: str, table_name: str, request_ids: list[str]):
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
            "committed_count": 1,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": 1,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": 1,
        }
        for idx, req_id in enumerate(request_ids, start=1)
    ]
    return {
        "tasks": None,
        "inputs": {sink_id: {"receipts": receipts, "commits": commits}},
        "failures": [],
        "gaps": [],
    }


def _serialized_req(run_id: str, req_id: str) -> str:
    return serialize_request_v2(
        Request(url=f"https://example.com/item/{req_id}"), run_id=run_id, request_id=req_id
    )


def _seed_single_run_with_redis(engine, redis_inst, *, dataset_id="ds_books", recovery_mode="none", seed_count=None):
    with redis_inst.client() as client:
        ident = ensure_redis_identity(client, dataset_id, generation=1)

    rec_block = (
        "    recovery:\n      modes:\n        - consume_only\n        - checkpoint\n"
        if recovery_mode != "none"
        else "    recovery:\n      mode: none\n"
    )
    manifest_text = (
        "apiVersion: strider.console/v1\n"
        "project: books\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        "  - name: books_sync\n"
        "    kind: Spider\n"
        "    factory: books.workers:build\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        f"{rec_block}"
        "    connections:\n"
        "      - books_redis\n"
        "      - books_mysql\n"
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
    readiness = {
        "ready": True,
        "strict": True,
        "backend": "local",
        "entries": {"books_sync": "Spider"},
        "queue_governance": observed_governance("books_sync"),
        "delivery": ["transactional"],
        "sink_targets": {"books_sink": "books"},
        "redis_process_ids": {"books_redis": ident.process_run_id},
        "resources": {
            "books_redis": {"kind": "redis", "db": 0, "generation": 1},
            "books_mysql": {"kind": "mysql", "db": "books_db"},
        },
        **(
            {
                "recovery": {
                    "books_sync": {
                        "modes": ["consume_only", "checkpoint"],
                        "plan": {
                            "binding_id": "bind_books",
                            "snapshot_id": "snap_books",
                            **({"seed_count": seed_count} if seed_count is not None else {}),
                        },
                    }
                },
                "identity": "proof_books",
            }
            if recovery_mode != "none"
            else {}
        ),
    }
    bindings = {"books_redis": dataset_id, "books_mysql": "mysql_books"}
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="books", repository="https://example.com/books.git"))
        conn.execute(account.insert().values(id="acc_1", username="op", password_hash="x"))
        conn.execute(
            login_session.insert().values(
                token_hash="tok_1",
                account_id="acc_1",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
            )
        )
        conn.execute(
            member.insert().values(project_id="books", environment="prod", account_id="acc_1", role="operator")
        )
        conn.execute(
            release.insert().values(
                id="rel_books_1",
                project_id="books",
                git_sha="3" * 40,
                image_digest="sha256:" + "c" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest=manifest_text,
                registry={"books_sync": "books.workers:build"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_books_1",
                project_id="books",
                release_id="rel_books_1",
                environment="prod",
                pool="default",
                control_ref="ctrl_books",
                namespace="books:prod:rel_books_1:default:dep_books_1",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings=bindings,
                readiness=readiness,
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="books", environment="prod", deployment_id="dep_books_1", revision=1
            )
        )
        conn.execute(
            job.insert().values(
                id="job_books_1",
                project_id="books",
                deployment_id="dep_books_1",
                revision=1,
                entry="books_sync",
                parameters={"threads": 2},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode=recovery_mode,
            )
        )

    actor = access.Session("acc_1", "tok_1")
    with patch("strider_console.services.triggers.live", return_value=True):
        accepted = triggers.submit(engine, actor, "job_books_1", "start-1", {})
    assert accepted["decision"] == "ACCEPTED"
    with engine.connect() as conn:
        run_row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == accepted["crawl_run_id"])).one()
        exec_row = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == accepted["crawl_run_id"])).one()
    return actor, ident, run_row, exec_row


def test_redis_identity_persists_across_real_restart_and_supports_generation_rotation(redis_factory):
    redis_inst = redis_factory("ident_redis")

    # 1. 未初始化 Redis 在只读路径必须报缺失，且绝不自动写入。
    with redis_inst.client() as client:
        with pytest.raises(RedisIdentityMissing):
            read_redis_identity(client)
        assert client.exists("strider:console:dataset_identity") == 0

        first = ensure_redis_identity(client, "ds_books_prod", generation=1)
        assert first.dataset_id == "ds_books_prod"
        assert first.generation == 1
        assert first.process_run_id

        # 冲突初始化不得覆盖已有身份。
        with pytest.raises(RedisIdentityInvalid):
            ensure_redis_identity(client, "ds_other", generation=1)
        with pytest.raises(RedisIdentityInvalid):
            ensure_redis_identity(client, "ds_books_prod", generation=2)

    # 2. 真实重启 redis-server（保留 RDB 数据）：进程 run_id 必然变化，但持久身份与世代保持不变。
    new_proc_id = redis_inst.restart(save=True)
    assert new_proc_id != first.process_run_id

    with redis_inst.client() as client:
        after_restart = read_redis_identity(client)
        assert after_restart.dataset_id == "ds_books_prod"
        assert after_restart.generation == 1
        assert after_restart.process_run_id == new_proc_id

        # 3. 克隆/回档切换后递增世代，新世代立即区分于旧世代。
        rotated = rotate_redis_generation(client, expected_dataset_id="ds_books_prod")
        assert rotated.dataset_id == "ds_books_prod"
        assert rotated.generation == 2


def test_single_instance_settlement_survives_real_redis_restart_and_allows_next_run(
    console_engine, redis_factory
):
    redis_inst = redis_factory("single_restart")
    actor, initial_ident, run_row, exec_row = _seed_single_run_with_redis(console_engine, redis_inst)
    snapshot = run_row.snapshot
    namespace = f"{snapshot['entry']}:{snapshot['runtime_run_id']}"
    req_ids = ["req_1", "req_2", "req_3"]

    with redis_inst.client() as client:
        queue = RedisLeaseQueue(namespace, redis_client=client)
        for req_id in req_ids:
            queue.enqueue(req_id, _serialized_req(snapshot["runtime_run_id"], req_id))
        for _ in req_ids:
            (leased,) = queue.claim("w1", lease_seconds=30.0, count=1)
            queue.ack(leased.request_id, leased.lease_token)

    # 在尚未结算时重启业务 Redis（保留持久化数据），进程 run_id 发生变化。
    restarted_proc_id = redis_inst.restart(save=True)
    assert restarted_proc_id != initial_ident.process_run_id

    route = {"business": {"redis": redis_inst.endpoint, "mysql": {"host": "unused"}}}
    fake_check = _fake_storage_check(snapshot, "books_sink", "books", req_ids)
    with (
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        facts = observe_settlement(route, snapshot)

    assert facts["gaps"] == []
    assert facts["inventory"]["identity"]["dataset_id"] == "ds_books"
    assert facts["inventory"]["identity"]["generation"] == 1
    assert facts["inventory"]["identity"]["process_run_id"] == restarted_proc_id
    assert facts["inventory"]["identity"]["restarted"] is True
    assert facts["inventory"]["queue"]["completed"] == 3

    control_result = {
        "source": "lookup",
        "control_run_id": exec_row.control_run_id,
        "request_digest": request_digest(snapshot),
        "status": "succeeded",
        "owner_epoch": 1,
        "observation": {
            "activation_stage": "activated",
            "launch_pending": False,
            "termination_unverified": False,
            "exit_proof": {"source": "local_waitpid", "exit_code": 0, "observed_at": time.time()},
            "exit_code": 0,
            "finished_at": time.time(),
            "identity": {"host_id": "h1", "supervisor_id": "sup1", "pid": 1111},
            "receipt": {
                "run_id": exec_row.control_run_id,
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "complete",
                    "succeeded": 3,
                    "dead": 0,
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
    with console_engine.begin() as conn:
        worker = conn.execute(sa.select(execution).where(execution.c.id == exec_row.id)).one()
        apply_observation(conn, worker, snapshot, control_result, facts, {})

    with console_engine.connect() as conn:
        assert (
            conn.execute(
                sa.select(resource_claim.c.resource_key).where(
                    resource_claim.c.crawl_run_id == run_row.id
                )
            ).scalars().all()
            == []
        )
        assert (
            conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run_row.id))
            == "PASSED"
        )

    # 资源释放后，同一项目第二轮运行顺利受理。
    second = triggers.submit(console_engine, actor, "job_books_1", "start-2", {})
    assert second["decision"] == "ACCEPTED"


def test_single_instance_recovery_survives_real_redis_restart_and_failover(
    console_engine, redis_factory, tmp_path
):
    redis_primary = redis_factory("rec_primary")
    actor, initial_ident, run_row, exec_row = _seed_single_run_with_redis(
        console_engine, redis_primary, recovery_mode="consume_only", seed_count=4
    )
    snapshot = run_row.snapshot
    namespace = f"{snapshot['entry']}:{snapshot['runtime_run_id']}"
    all_reqs = ["req_1", "req_2", "req_3", "req_4"]

    # 2 条已提交并 ACK，2 条仍留在 ready 等待恢复消费。
    with redis_primary.client() as client:
        queue = RedisLeaseQueue(namespace, redis_client=client)
        for req_id in all_reqs:
            queue.enqueue(req_id, _serialized_req(snapshot["runtime_run_id"], req_id))
        for _ in range(2):
            (leased,) = queue.claim("w1", lease_seconds=30.0, count=1)
            queue.ack(leased.request_id, leased.lease_token)

    # 先模拟普通持久化重启，再模拟主节点切换到拥有相同复制数据集的备节点（全新 run_id）。
    restarted_proc = redis_primary.restart(save=True)
    assert restarted_proc != initial_ident.process_run_id

    replica_rdb = tmp_path / "replica_dump.rdb"
    redis_primary.backup_rdb(replica_rdb)
    redis_replica = redis_factory("rec_replica")
    failover_proc = redis_replica.restore_rdb_and_restart(replica_rdb)
    assert failover_proc not in (initial_ident.process_run_id, restarted_proc)

    # 构造已核实退出的前序控制记录与归档证据，计算槽已释放而业务资源仍保留。
    proof = {"source": "local_waitpid", "exit_code": 1}
    identity = {"host_id": "h1", "supervisor_id": "sup1", "pid": 2222}
    seeds = {"cursor": 4, "complete": True}
    with console_engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == exec_row.id)
            .values(phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_row.id)
            .values(
                control_status="stopped",
                owner_epoch=1,
                exit_status="VERIFIED",
                exit_code=1,
                evidence_status="CONFIRMED",
            )
        )
        worker = conn.execute(sa.select(execution).where(execution.c.id == exec_row.id)).one()
        archive = Archive(conn, worker, 1)
        archive.add("exit", proof)
        archive.add("control", {"status": "stopped", "identity": identity, "seeds": seeds})
        # 释放计算槽，保留业务资源占用，匹配单实例核实退出后的真实状态。
        conn.execute(
            resource_claim.update()
            .where(resource_claim.c.resource_key == resources.job_slot("job_books_1"))
            .values(crawl_run_id=None, reason=None)
        )

    fake_record = SimpleNamespace(
        run_id=exec_row.control_run_id,
        status=control.RunStatus.STOPPED,
        owner_epoch=1,
        successor_run_id=None,
        seed_cursor=4, seed_verified=4, seed_generation="g", seed_dataset="data", seed_intent=None,
        seed_complete=True,
    )
    fake_checked = {
        "status": "stopped",
        "owner_epoch": 1,
        "observation": {
            "termination_unverified": False,
            "launch_pending": False,
            "exit_proof": {**proof, "observed_at": time.time()},
            "identity": identity,
            "seeds": seeds,
        },
    }

    class _FakeControl:
        routes = {"dep_books_1": {"business": {"redis": redis_replica.endpoint, "mysql": {"host": "u"}}}}

        def bind(self, _snapshot, *, sending):
            return SimpleNamespace(
                get_run=lambda _cid: fake_record,
                store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
            )

        def _checked(self, _rec, _snap, _digest, _src):
            return fake_checked

    fake_check = _fake_storage_check(snapshot, "books_sink", "books", ["req_1", "req_2"])
    with console_engine.begin() as conn:
        conn.execute(run_operation.insert().values(
            id="op_rec_1", crawl_run_id=run_row.id, execution_id=exec_row.id,
            kind="recover", account_id=actor.caller, session_ref=actor.token_hash,
            request_key="rk_1", state="PENDING",
        ))
    with (
        patch("strider_console.services.triggers.live", return_value=True),
        patch("strider_console.dispatcher.recovery._fetch_business_facts",
              side_effect=lambda route, snap, **kw: redis_only_facts(route, snap, fake_check)),
    ):
        process_recovery(console_engine, _FakeControl())
    with console_engine.connect() as conn:
        operation = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_rec_1")).one()
        assert operation.state == "ACCEPTED", operation.reason
        result = operation.response

    assert result["crawl_run_id"] == run_row.id
    assert result["runtime_run_id"] == run_row.runtime_run_id
    assert result["execution_id"] != exec_row.id
    with console_engine.connect() as conn:
        attempt2 = conn.execute(
            sa.select(execution).where(execution.c.id == result["execution_id"])
        ).one()
        assert attempt2.attempt == 2
        assert attempt2.recovery["prior_keys"] == ["req_1", "req_2"]
        assert attempt2.recovery["repeatable_keys"] == []


@contextmanager
def _local_workers(ctrl, snapshot):
    route = ctrl.routes[snapshot["deployment"]["id"]]
    runs = ctrl.bind(snapshot, sending=False)
    backend = Path(__file__).resolve().parents[1]
    supervisor = control.WorkerSupervisor(
        runs.store, runs.command_queue, spider_registry=route["registry"],
        python_executable=sys.executable, cwd=str(backend),
        env={"PYTHONPATH": str(backend), "PYTHONDONTWRITEBYTECODE": "1"},
    )
    ids = [m["control_run_id"] for m in snapshot.get("members", [snapshot])]

    def until(condition):
        deadline = time.monotonic() + 25
        while not condition():
            assert time.monotonic() < deadline, [runs.get_run(cid).status for cid in ids]
            supervisor.process_once()
            time.sleep(0.02)

    try:
        yield runs, until
    finally:
        supervisor.stop()
        runs.store.redis_client.close()


@pytest.mark.parametrize(("mode", "issued"), [
    ("checkpoint", ["origin:first", "next:last"]),
    ("consume_only", ["origin:first", "origin:last"]),
    ("deterministic_reseed", ["origin:first", "next:first", "next:last"]),
])
def test_a3_recovery_uses_one_runtime_and_preserves_requests(redis_factory, mode, issued):
    from strider_console.adapters.strider.preflight import _recovery_plans
    from tests.fixtures_cooperation import recover_orders

    business = redis_factory("business")
    registry = {"orders_sync": "tests.fixtures_cooperation:recover_orders"}
    route = {
        "control_ref": "ctrl", "namespace": "orders", "release_id": "release",
        "registry": registry, "ready": True, "redis": redis_factory("controls").endpoint,
    }
    ctrl = Control({"dep": route})
    binding, plan = _recovery_plans(recover_orders, [mode])
    assert plan.to_dict() == {**binding, "mode": mode}
    origin, next_id = new_control_run_id(spider=True), new_control_run_id(spider=True)
    root = {
        "deployment": {"id": "dep", "control_ref": "ctrl", "namespace": "orders", "bindings": {"db": "mysql"}},
        "resource_policy": {"sink_lock": "exclusive_table"},
        "release": {"id": "release", "framework_version": CURRENT_STRIDER_VERSION, "registry_digest": request_digest(registry)},
        "entry": "orders_sync", "spider_kind": "Spider", "parameters": {"port": business.port},
        "execution_id": "exec1", "control_run_id": origin, "runtime_run_id": origin,
        "recovery_mode": mode, "recovery_plan": plan.to_dict(),
        "resource_keys": [
            resources.redis_key("orders", 0, "queue", f"orders_sync:{origin}", generation=1),
            resources.redis_key("orders", 0, "outbox", f"orders_sync:{origin}", generation=1),
            resources.mysql_key("mysql", "orders_db", "orders"),
        ],
    }

    root["deployment"]["sink_targets"] = {"orders_sink": "orders"}
    freeze_transaction(root)

    def run(snapshot):
        digest = request_digest(snapshot)
        key = snapshot["control_run_id"]

        def send():
            return ctrl.observe(ctrl.bind(snapshot, sending=True), snapshot, digest, sending=True)

        assert send()["source"] == "created"
        assert send()["source"] == "existing"
        with _local_workers(ctrl, snapshot) as (runs, until):
            until(lambda: runs.get_run(key).status.is_terminal)
        terminal = ctrl.observe(ctrl.bind(snapshot, sending=False), snapshot, digest, sending=False)
        assert terminal["observation"]["exit_identity_verified"]
        assert send() == {**terminal, "source": "existing"}
        return terminal

    failed = run(root)
    assert failed["status"] == "failed"
    progress = failed["observation"]["seeds"]
    assert progress == {"cursor": 2 if mode == "consume_only" else 1, "complete": mode == "consume_only"}
    successor = effective(root, "exec2", next_id, {
        "previous_control_run_id": origin, "resume_from": progress["cursor"] if mode == "checkpoint" else 0,
    })
    done = run(successor)
    assert done["status"] == "succeeded"
    assert done["observation"]["seeds"] == {"cursor": 2, "complete": True}
    with business.client() as client:
        assert client.lrange(f"{origin}:issued", 0, -1) == [
            item.replace("origin", origin).replace("next", next_id) for item in issued
        ]
        assert sorted(client.lrange(f"{origin}:parsed", 0, -1)) == ["first", "last"]


def _seal_group(engine, ctrl, snapshot, req_ids):
    """经真实控制队列和本地 Supervisor 执行，独立业务 Redis 上只允许 seeder 投种。"""
    ids = [m["control_run_id"] for m in snapshot["members"]]
    with _local_workers(ctrl, snapshot) as (runs, until):
        with ctrl.business_client(snapshot) as client:
            for i in range(len(ids)):
                ticket = dispatcher.claim(engine)
                assert ticket is not None
                dispatcher.send(engine, ctrl, ticket)
                with engine.connect() as conn:
                    start = conn.execute(sa.select(dispatch_outbox).where(
                        dispatch_outbox.c.id == ticket.intent_id
                    )).one()
                assert start.phase == "CONFIRMED" and start.confirmation["source"] == "created"
                member = next(m for m in snapshot["members"] if m["execution_id"] == start.execution_id)
                attempt = member_snapshot(snapshot, member)
                repeated = ctrl.observe(
                    ctrl.bind(attempt, sending=True), attempt, request_digest(attempt), sending=True,
                )
                assert repeated["source"] == "existing"
                if i == 0:
                    key = member["control_run_id"]
                    until(lambda: runs.get_run(key).seed_dataset or runs.get_run(key).status.is_terminal)
                    assert runs.get_run(key).seed_dataset
                    ctrl.prepare_group(snapshot)
                    assert not client.exists(f"{snapshot['runtime_run_id']}:seeders")
            until(lambda: all(runs.get_run(cid).status.is_terminal for cid in ids))
            rows = [runs.get_run(cid) for cid in ids]
            assert all(r.status == control.RunStatus.SUCCEEDED for r in rows), [r.error for r in rows]
            assert all(r.seed_complete and r.seed_cursor == len(req_ids) and r.exit_proof.matches(r) for r in rows)
            runtime = snapshot["runtime_run_id"]
            assert client.lrange(f"{runtime}:seeders", 0, -1) == [ids[0]]
            assert sorted(client.lrange(f"{runtime}:consumed", 0, -1)) == sorted(req_ids)
            assert all(client.get(f"{runtime}:tries:{key}") == "2" for key in req_ids)
            group = ctrl.group(snapshot, client)
            decision = group.settle(rows)
            assert decision is not None and decision.succeeded == len(req_ids)
            assert group.settle(reversed(rows)) == decision and group.settle(rows[:-1]) is None
            return decision.cooperation_seal


def _group_control(snapshot, redis_inst, redis_factory, req_ids):
    dep = snapshot["deployment"]
    factory = {0: "empty", 2: "two", 3: "three"}[len(req_ids)]
    registry = {"orders_sync": "tests.fixtures_cooperation:" + factory}
    snapshot["release"]["registry_digest"] = request_digest(registry)
    snapshot["parameters"] = {"port": redis_inst.port, "orders": " ".join(req_ids)}
    return Control({dep["id"]: {
        "control_ref": dep["control_ref"], "namespace": dep["namespace"], "backend": "local",
        "release_id": snapshot["release"]["id"], "registry": registry, "ready": True,
        "redis": redis_factory("controls").endpoint, "max_active_runs": len(snapshot["members"]),
        "business": {"redis": redis_inst.endpoint, "mysql": {"host": "u"}},
    }})


def _run_and_archive_group(engine, ctrl, snapshot, req_ids):
    seal = _seal_group(engine, ctrl, snapshot, req_ids)
    dispatcher.reconcile(engine, ctrl, startup=True)
    with engine.connect() as conn:
        workers = conn.execute(sa.select(execution).where(
            execution.c.crawl_run_id == snapshot["crawl_run_id"]
        )).all()
        assert len(workers) == len(snapshot["members"])
        assert all(w.exit_status == "VERIFIED" and w.evidence_status == "CONFIRMED" for w in workers)
        assert archived_cooperation_seal(conn, workers) == seal
    return seal


def test_cooperative_group_settlement_survives_real_redis_restart_and_releases_all_claims(
    console_engine, redis_factory
):
    _exercise_sealed_group(console_engine, redis_factory, ["o_1", "o_2", "o_3"])


def test_sealed_zero_ack_distinguishes_missing_or_mismatched_evidence(console_engine, redis_factory):
    _exercise_sealed_group(console_engine, redis_factory, [], lose_header=True)


def test_sealed_zero_is_observed_but_does_not_prove_storage_coverage(console_engine, redis_factory):
    _exercise_sealed_group(console_engine, redis_factory, [])


def _exercise_sealed_group(console_engine, redis_factory, req_ids, *, lose_header=False):
    from strider_console.adapters.strider.evidence import _inventory
    from strider_console.dispatcher.manual_review import _observe_external

    redis_inst = redis_factory("coop_restart")
    with redis_inst.client() as client:
        initial_ident = ensure_redis_identity(client, "ds_orders_coop", generation=1)

    runtime_id = "run_coop_rt_1"
    seeder_cid = new_control_run_id(spider=True)
    c1_cid = new_control_run_id(spider=True)
    c2_cid = new_control_run_id(spider=True)
    members = [
        {"execution_id": "exec_s", "control_run_id": seeder_cid, "role": "seeder", "slot": 0, "node": None},
        {"execution_id": "exec_c1", "control_run_id": c1_cid, "role": "consumer", "slot": 0, "node": None},
        {"execution_id": "exec_c2", "control_run_id": c2_cid, "role": "consumer", "slot": 1, "node": None},
    ]
    coop_plan_dict = {
        "runtime_run_id": runtime_id,
        "seeder_id": seeder_cid,
        "consumer_ids": [c1_cid, c2_cid],
        "seed_count": len(req_ids),
        "binding_id": "bind_orders",
        "snapshot_id": "snap_orders",
    }
    ns = f"orders_sync:{runtime_id}"
    resource_keys = sorted(
        [
            resources.job_slot("job_orders_1"),
            resources.mysql_key("mysql_orders", "orders_db", "orders"),
            resources.redis_key("ds_orders_coop", 0, "queue", ns, generation=1),
            resources.redis_key("ds_orders_coop", 0, "outbox", ns, generation=1),
        ]
    )
    snapshot = {
        "project_id": "orders",
        "job_id": "job_orders_1",
        "job_revision": 1,
        "entry": "orders_sync",
        "spider_kind": "Spider",
        "parameters": {"threads": 2},
        "mutex_rules": {"overlap": "SKIP"},
        "resource_keys": resource_keys,
        "resource_policy": {"sink_lock": "exclusive_table"},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_orders_1",
            "git_sha": "4" * 40,
            "image_digest": "sha256:" + "d" * 64,
            "lock_digest": "sha256:" + "d" * 64,
            "framework_version": CURRENT_STRIDER_VERSION,
            "manifest_digest": "m" * 64,
            "registry_digest": "r" * 64,
        },
        "deployment": {
            "id": "dep_orders_1",
            "environment": "prod",
            "pool": "pool_a",
            "backend": "local",
            "control_ref": "ctrl_orders",
            "namespace": "orders:prod:rel_orders_1:pool_a:dep_orders_1",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": {"orders_redis": "ds_orders_coop", "orders_mysql": "mysql_orders"},
            "sink_targets": {"orders_sink": "orders"},
            "redis_identity": {
                "dataset_id": "ds_orders_coop",
                "generation": 1,
                "process_run_id": initial_ident.process_run_id,
            },
        },
        "members": members,
        "cooperation": coop_plan_dict,
        "trigger_id": "tr_orders_1",
        "crawl_run_id": "cr_orders_1",
        "runtime_run_id": runtime_id,
        "execution_id": "exec_s",
        "control_run_id": seeder_cid,
    }

    freeze_transaction(snapshot)
    ctrl = _group_control(snapshot, redis_inst, redis_factory, req_ids)
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="orders", repository="https://example.com/orders.git"))
        conn.execute(
            release.insert().values(
                id="rel_orders_1",
                project_id="orders",
                git_sha="4" * 40,
                image_digest="sha256:" + "d" * 64,
                lock_digest="sha256:" + "d" * 64,
                manifest="x",
                registry=ctrl.routes[snapshot["deployment"]["id"]]["registry"],
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_orders_1",
                project_id="orders",
                release_id="rel_orders_1",
                environment="prod",
                pool="pool_a",
                control_ref="ctrl_orders",
                namespace="orders:prod:rel_orders_1:pool_a:dep_orders_1",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings=snapshot["deployment"]["bindings"],
                readiness={"ready": True},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_orders_1",
                project_id="orders",
                deployment_id="dep_orders_1",
                revision=1,
                entry="orders_sync",
                parameters=snapshot["parameters"],
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="tr_orders_1",
                job_id="job_orders_1",
                trigger_key="manual:coop",
                source="manual",
                caller="acc_1",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"decision": "ACCEPTED", "crawl_run_id": "cr_orders_1"},
            )
        )
        gens = resources.reserve(conn, "job_orders_1", resource_keys)
        persist_start(conn, snapshot, "start_s")
        for m in members[1:]:
            persist_start(conn, member_snapshot(snapshot, m), f"start_{m['execution_id']}")
        attach_claims(conn, "cr_orders_1", "exec_s", gens, 1)

    seal = _run_and_archive_group(console_engine, ctrl, snapshot, req_ids)

    assert redis_inst.restart(save=True) != initial_ident.process_run_id
    # 外部封存必须来自每个成员本代的平台归档，即便业务库仍完整也不能反向补证。
    condition = sa.and_(run_event.c.source == "receipt", run_event.c.execution_id == "exec_c1")
    with console_engine.begin() as conn:
        original = conn.execute(sa.select(run_event.c.payload).where(condition)).scalar_one()
        conn.execute(run_event.update().where(condition).values(payload={**original, "run_result": {}}))
    _finalize(console_engine, ctrl, snapshot)
    with console_engine.begin() as conn:
        assert set(conn.scalars(sa.select(resource_claim.c.resource_key))) == set(resource_keys)
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) != "PASSED"
        conn.execute(run_event.update().where(condition).values(payload=original))
    with redis_inst.client(decode_responses=False) as client:
        # Redis 重启后哈希表可在只读访问时继续 rehash，DUMP 字段顺序并非逻辑内容。
        # 核对完整键空间、每个字段及值，并用专用实例的写计数抓取同值覆写。
        def contents():
            return {
                key: client.hgetall(key) if client.type(key) == b"hash" else client.dump(key)
                for key in client.scan_iter()
            }

        before = contents()
        writes = client.info("persistence")["rdb_changes_since_last_save"]
        for expected in (None, "0" * 40):
            inventory, gaps = _inventory(redis_inst.endpoint, snapshot, expected_cooperation_seal=expected)
            assert inventory is None and gaps
        inventory, gaps = _inventory(redis_inst.endpoint, snapshot, expected_cooperation_seal=seal)
        assert inventory["queue"]["cooperative_acks"] == len(req_ids) and not gaps
        assert inventory["identity"]["restarted"] is True
        assert contents() == before
        assert client.info("persistence")["rdb_changes_since_last_save"] == writes

    fake_check = _fake_storage_check(snapshot, "orders_sink", "orders", req_ids)
    with (
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        info = [(m, request_digest(member_snapshot(snapshot, m))) for m in members]
        from strider import diagnostics
        with patch.object(diagnostics, "queue_inventory", wraps=diagnostics.queue_inventory) as scan:
            read = _observe_external(ctrl, snapshot, None, info, seal=seal)["group"]
        assert scan.call_count == 1
        assert read["decision"] == len(req_ids)
        assert read["facts"]["inventory"]["queue"]["cooperative_acks"] == len(req_ids)
        if req_ids:
            _assert_group_view_invalidation(ctrl, snapshot, info, seal, redis_inst)
        if lose_header:
            # 空集合由封存头证明。头丢失后，同样的 SCARD=0 必须保持未决。
            with redis_inst.client() as client:
                queue = RedisLeaseQueue(ns, redis_client=client)
                assert not client.scard(queue.key_cooperative_acks)
                assert client.delete(queue.key_cooperative_ack_header) == 1
            read = _observe_external(ctrl, snapshot, None, info, seal=seal)["group"]
            assert read["decision"] is None and read["facts"]["inventory"] is None
            with pytest.raises(ValueError, match="Cooperation rejected"):
                _finalize(console_engine, ctrl, snapshot)
            with console_engine.connect() as conn:
                assert set(conn.scalars(sa.select(resource_claim.c.resource_key))) == set(resource_keys)
                assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) != "PASSED"
            with redis_inst.client() as client:
                assert not client.exists(queue.key_cooperative_ack_header)
            return

        _finalize(console_engine, ctrl, snapshot)
        _finalize(console_engine, ctrl, snapshot)

    with console_engine.connect() as conn:
        if not req_ids:
            # 存储样例没有收据或提交证据。ACK 真零不能满足冻结的 sink 覆盖要求。
            assessment = conn.scalar(sa.select(run_event.c.payload).where(run_event.c.source == "assessment"))
            assert assessment["inventory"]["queue"]["cooperative_acks"] == 0
            assert "sink.orders_sink.coverage" in assessment["risks"]
            assert "queue_evidence_lost" not in assessment["risks"] and not assessment["settled"]
            assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "UNKNOWN"
            assert set(conn.scalars(sa.select(resource_claim.c.resource_key))) == set(resource_keys)
            return
        # 协作组作业槽与全部业务资源均被释放。
        assert (
            conn.execute(
                sa.select(resource_claim.c.resource_key).where(
                    resource_claim.c.crawl_run_id == "cr_orders_1"
                )
            ).scalars().all()
            == []
        )
        assert (
            conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == "cr_orders_1"))
            == "PASSED"
        )
        coop_ev = conn.execute(
            sa.select(run_event.c.payload).where(
                run_event.c.crawl_run_id == "cr_orders_1", run_event.c.source == "cooperation"
            )
        ).scalar_one()
        assert coop_ev == {"outcome": "settled", "succeeded": len(req_ids)}


def test_diagnostics_survives_real_redis_restart_and_blocks_generation_change(redis_factory):
    redis_inst = redis_factory("diag_restart")
    with redis_inst.client() as client:
        ident = ensure_redis_identity(client, "ds_diag", generation=1)
        ns = "books_sync:run_diag_1"
        queue = RedisLeaseQueue(ns, redis_client=client)
        queue.enqueue("req_dead_1", _serialized_req("run_diag_1", "req_dead_1"))
        (leased,) = queue.claim("w1", lease_seconds=30.0, count=1)
        queue.nack(leased.request_id, leased.lease_token, error="err", force_dead=True)

    restarted_proc = redis_inst.restart(save=True)
    assert restarted_proc != ident.process_run_id

    q_key = resources.redis_key("ds_diag", 0, "queue", ns, generation=1)
    snapshot = {
        "entry": "books_sync",
        "spider_kind": "Spider",
        "runtime_run_id": "run_diag_1",
        "control_run_id": "run_diag_1",
        "deployment": {"id": "dep_diag", "sink_targets": {}},
    }
    worker = SimpleNamespace(
        id="exec_diag_1", control_run_id="run_diag_1", owner_epoch=1, desired_state="STOP"
    )
    fake_rec = SimpleNamespace(
        run_id="run_diag_1", owner_epoch=1, status=control.RunStatus.FAILED, pid=None
    )

    class _FakeControl:
        routes = {"dep_diag": {"business": {"redis": redis_inst.endpoint}}}

        def bind(self, _snap, *, sending):
            return SimpleNamespace(
                get_run=lambda _cid: fake_rec,
                store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
            )

        def _checked(self, _rec, _snap, _digest, _src):
            return {}

    state, reason, report = inspect_object(
        _FakeControl(), snapshot, worker, "request", {q_key: 1}, True, None
    )
    assert state == "DONE"
    assert reason is None
    assert len(report["items"]) == 1
    assert report["items"][0]["native_id"] == "req_dead_1"

    # 递增数据集世代后，旧代次的诊断必须立即被 Conflict 阻断。
    with redis_inst.client() as client:
        rotate_redis_generation(client, expected_dataset_id="ds_diag")
    with pytest.raises(Conflict):
        inspect_object(_FakeControl(), snapshot, worker, "request", {q_key: 1}, True, None)


def test_old_backup_restore_conservatively_blocks_settlement_recovery_and_cooperation(
    console_engine, redis_factory, tmp_path
):
    redis_inst = redis_factory("old_backup")
    _, initial_ident, run_row, exec_row = _seed_single_run_with_redis(
        console_engine, redis_inst, recovery_mode="consume_only", seed_count=3
    )
    snapshot = run_row.snapshot
    namespace = f"{snapshot['entry']}:{snapshot['runtime_run_id']}"

    # 在运行处理请求前拍下旧备份（包含相同的 dataset_id 与 generation=1，但没有任何请求记录）。
    old_backup = tmp_path / "old_dump.rdb"
    redis_inst.backup_rdb(old_backup)

    # 运行实际完成 3 条请求并落库。
    req_ids = ["req_1", "req_2", "req_3"]
    with redis_inst.client() as client:
        queue = RedisLeaseQueue(namespace, redis_client=client)
        for req_id in req_ids:
            queue.enqueue(req_id, _serialized_req(snapshot["runtime_run_id"], req_id))
        for _ in req_ids:
            (leased,) = queue.claim("w1", lease_seconds=30.0, count=1)
            queue.ack(leased.request_id, leased.lease_token)

    # 恢复旧备份重启 Redis：dataset_id/generation 相同，但本轮已完成记录全部回退丢失！
    restored_proc = redis_inst.restore_rdb_and_restart(old_backup)
    assert restored_proc != initial_ident.process_run_id

    route = {"business": {"redis": redis_inst.endpoint, "mysql": {"host": "unused"}}}
    fake_check = _fake_storage_check(snapshot, "books_sink", "books", req_ids)
    with (
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        facts = observe_settlement(route, snapshot)

    # 1. 单实例结算必须检出 queue_evidence_lost，绝不能误判为已排空并释放业务占用。
    assert facts["inventory"]["identity"]["restarted"] is True
    assert facts["inventory"]["queue"]["completed"] == 0
    control_result = {
        "source": "lookup",
        "control_run_id": exec_row.control_run_id,
        "request_digest": request_digest(snapshot),
        "status": "succeeded",
        "owner_epoch": 1,
        "observation": {
            "activation_stage": "activated",
            "launch_pending": False,
            "termination_unverified": False,
            "exit_proof": {"source": "local_waitpid", "exit_code": 0, "observed_at": time.time()},
            "exit_code": 0,
            "finished_at": time.time(),
            "identity": {"host_id": "h1", "supervisor_id": "sup1", "pid": 3333},
            "receipt": {
                "run_id": exec_row.control_run_id,
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "complete",
                    "succeeded": 3,
                    "dead": 0,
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
    with console_engine.begin() as conn:
        worker = conn.execute(sa.select(execution).where(execution.c.id == exec_row.id)).one()
        apply_observation(conn, worker, snapshot, control_result, facts, {})

    with console_engine.connect() as conn:
        verdict = conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run_row.id))
        assert verdict == "UNKNOWN"
        held = conn.execute(
            sa.select(resource_claim.c.resource_key, resource_claim.c.reason).where(
                resource_claim.c.crawl_run_id == run_row.id
            )
        ).all()
        # 业务资源（MySQL 表 + Redis 队列/Outbox）必须继续安全保留占用。
        assert len(held) == 3
        assert all(reason == "queue_evidence_lost" for _, reason in held)

    # 2. 单实例恢复在旧备份缺失已提交/已投种记录时必须被 queue_unverified 阻断。
    recovery_facts = redis_only_facts(route, snapshot, fake_check)
    with console_engine.connect() as conn:
        with pytest.raises(Blocked) as exc_info:
            _validate_business_facts(conn, snapshot, recovery_facts, fresh=False, cursor=3)
        assert str(exc_info.value) == "queue_unverified"


def test_generation_bump_and_uninitialized_redis_block_settlement(console_engine, redis_factory):
    redis_inst = redis_factory("gen_mismatch")
    _, _, run_row, _ = _seed_single_run_with_redis(console_engine, redis_inst)
    snapshot = run_row.snapshot
    route = {"business": {"redis": redis_inst.endpoint}}

    # 1. 世代递增（g1 -> g2）：原运行必须返回 queue_binding_mismatch，不可继续结算。
    with redis_inst.client() as client:
        rotate_redis_generation(client, expected_dataset_id="ds_books")
    facts_bumped = observe_settlement(route, snapshot)
    assert facts_bumped["inventory"] is None
    assert facts_bumped["gaps"] == ["queue_binding_mismatch"]

    # 2. 空白/未初始化 Redis（无持久身份键）：必须返回 queue_identity_missing，绝不当成已排空队列。
    wiped_redis = redis_factory("wiped_redis")
    facts_wiped = observe_settlement({"business": {"redis": wiped_redis.endpoint}}, snapshot)
    assert facts_wiped["inventory"] is None
    assert facts_wiped["gaps"] == ["queue_identity_missing"]


def test_node_checks_ignores_redis_process_run_id_but_enforces_dataset_and_generation():
    base = {
        "entries": {"books_sync": "Spider"},
        "queue_governance": observed_governance("books_sync"),
        "bindings": {
            "books_redis": {"kind": "redis", "instance": "ds_books", "db": 0, "generation": 1},
            "books_mysql": {"kind": "mysql", "instance": "mysql_books", "db": "books_db"},
        },
        "redis_generations": {"books_redis": 1},
        "redis_process_ids": {"books_redis": "proc_run_id_1"},
        "preflight_pids": {"books_sync": 1001},
    }
    after_restart = {
        **base,
        "redis_process_ids": {"books_redis": "proc_run_id_2"},
        "preflight_pids": {"books_sync": 2002},
    }
    after_gen_bump = {
        **base,
        "bindings": {
            **base["bindings"],
            "books_redis": {"kind": "redis", "instance": "ds_books", "db": 0, "generation": 2},
        },
        "redis_generations": {"books_redis": 2},
    }
    assert publications.node_checks(base) == publications.node_checks(after_restart)
    assert publications.node_checks(base) != publications.node_checks(after_gen_bump)


def test_cooperative_group_old_backup_restore_blocks_settlement_and_keeps_claims(
    console_engine, redis_factory, tmp_path
):
    """协作组恢复旧备份（同 dataset_id/generation，但缺少协作账本或 ACK 不全）必须保守拒绝并保留全组占用。"""
    redis_inst = redis_factory("coop_old_backup")
    with redis_inst.client() as client:
        initial_ident = ensure_redis_identity(client, "ds_orders_oldbak", generation=1)

    old_backup = tmp_path / "coop_old_dump.rdb"
    redis_inst.backup_rdb(old_backup)

    runtime_id = "run_coop_bak_1"
    seeder_cid = new_control_run_id(spider=True)
    c1_cid = new_control_run_id(spider=True)
    members = [
        {"execution_id": "exec_bs", "control_run_id": seeder_cid, "role": "seeder", "slot": 0, "node": None},
        {"execution_id": "exec_bc1", "control_run_id": c1_cid, "role": "consumer", "slot": 0, "node": None},
    ]
    coop_plan_dict = {
        "runtime_run_id": runtime_id,
        "seeder_id": seeder_cid,
        "consumer_ids": [c1_cid],
        "seed_count": 2,
        "binding_id": "bind_orders",
        "snapshot_id": "snap_orders",
    }
    ns = f"orders_sync:{runtime_id}"
    resource_keys = sorted(
        [
            resources.job_slot("job_orders_bak"),
            resources.mysql_key("mysql_orders", "orders_db", "orders"),
            resources.redis_key("ds_orders_oldbak", 0, "queue", ns, generation=1),
            resources.redis_key("ds_orders_oldbak", 0, "outbox", ns, generation=1),
        ]
    )
    snapshot = {
        "project_id": "orders",
        "job_id": "job_orders_bak",
        "job_revision": 1,
        "entry": "orders_sync",
        "spider_kind": "Spider",
        "parameters": {"threads": 2},
        "mutex_rules": {"overlap": "SKIP"},
        "resource_keys": resource_keys,
        "resource_policy": {"sink_lock": "exclusive_table"},
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_orders_bak",
            "git_sha": "4" * 40,
            "image_digest": "sha256:" + "d" * 64,
            "lock_digest": "sha256:" + "d" * 64,
            "framework_version": CURRENT_STRIDER_VERSION,
            "manifest_digest": "m" * 64,
            "registry_digest": "r" * 64,
        },
        "deployment": {
            "id": "dep_orders_bak",
            "environment": "prod",
            "pool": "pool_a",
            "backend": "local",
            "control_ref": "ctrl_orders",
            "namespace": "orders:prod:rel_orders_bak:pool_a:dep_orders_bak",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": {"orders_redis": "ds_orders_oldbak", "orders_mysql": "mysql_orders"},
            "sink_targets": {"orders_sink": "orders"},
            "redis_identity": {
                "dataset_id": "ds_orders_oldbak",
                "generation": 1,
                "process_run_id": initial_ident.process_run_id,
            },
        },
        "members": members,
        "cooperation": coop_plan_dict,
        "trigger_id": "tr_orders_bak",
        "crawl_run_id": "cr_orders_bak",
        "runtime_run_id": runtime_id,
        "execution_id": "exec_bs",
        "control_run_id": seeder_cid,
    }

    req_ids = ["o1", "o2"]
    freeze_transaction(snapshot)
    ctrl = _group_control(snapshot, redis_inst, redis_factory, req_ids)
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="orders", repository="https://example.com/orders.git"))
        conn.execute(
            release.insert().values(
                id="rel_orders_bak",
                project_id="orders",
                git_sha="4" * 40,
                image_digest="sha256:" + "d" * 64,
                lock_digest="sha256:" + "d" * 64,
                manifest="x",
                registry=ctrl.routes[snapshot["deployment"]["id"]]["registry"],
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_orders_bak",
                project_id="orders",
                release_id="rel_orders_bak",
                environment="prod",
                pool="pool_a",
                control_ref="ctrl_orders",
                namespace="orders:prod:rel_orders_bak:pool_a:dep_orders_bak",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings=snapshot["deployment"]["bindings"],
                readiness={"ready": True},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_orders_bak",
                project_id="orders",
                deployment_id="dep_orders_bak",
                revision=1,
                entry="orders_sync",
                parameters=snapshot["parameters"],
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="tr_orders_bak",
                job_id="job_orders_bak",
                trigger_key="manual:coop_bak",
                source="manual",
                caller="acc_1",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"decision": "ACCEPTED", "crawl_run_id": "cr_orders_bak"},
            )
        )
        gens = resources.reserve(conn, "job_orders_bak", resource_keys)
        persist_start(conn, snapshot, "start_bs")
        persist_start(conn, member_snapshot(snapshot, members[1]), "start_bc1")
        attach_claims(conn, "cr_orders_bak", "exec_bs", gens, 1)
    _run_and_archive_group(console_engine, ctrl, snapshot, req_ids)

    # 恢复同一数据集身份下缺少协作组的旧备份，平台回执和控制记录仍在。
    assert redis_inst.restore_rdb_and_restart(old_backup) != initial_ident.process_run_id
    with pytest.raises(ValueError, match="Cooperation rejected"):
        _finalize(console_engine, ctrl, snapshot)

    # 协作组作业槽与全部业务资源必须继续保持占用。
    with console_engine.connect() as conn:
        held = conn.execute(
            sa.select(resource_claim.c.resource_key).where(
                resource_claim.c.crawl_run_id == "cr_orders_bak"
            )
        ).scalars().all()
        assert sorted(held) == resource_keys


def test_preflight_observe_uses_persistent_redis_identity_across_restart(redis_factory, monkeypatch):
    """预检 _observe 使用持久 Redis 数据集身份，未初始化时拒绝，重启后绑定身份保持稳定。"""
    from strider import RedisEventOutboxStore, Spider
    from strider.pipelines.mysql_pipeline import MysqlPipeline

    from strider_console.adapters.strider.preflight import _observe

    monkeypatch.setattr("strider_console.adapters.strider.commit_schema.check_commit_schema", lambda cursor: None)
    redis_inst = redis_factory("preflight_redis")

    class _FakeCursor:
        def execute(self, sql, *_args):
            self._sql = sql

        def fetchall(self):
            return [("books_db", "mysql_uuid_1")] if "SELECT DATABASE()" in self._sql else []

    class _FakeDB:
        def get_connection(self):
            return object(), _FakeCursor()

        def close_connection(self, _conn, _cursor):
            pass

    class _FakePipe(MysqlPipeline):
        def __init__(self, db):
            super().__init__(db=db, pipeline_id="books_sink", target_table="books")
            self.table = "books"
            self._db = db

        @property
        def to_db(self):
            return self._db

        def supports_receipt_store(self, _store):
            return True

    def _make_worker(client):
        ns = "books_sync:run_pre_1"
        queue = RedisLeaseQueue(ns, redis_client=client)
        outbox = RedisEventOutboxStore(ns, redis_client=client).for_run("run_pre_1")
        db = _FakeDB()
        pipe = _FakePipe(db)
        parser = object.__new__(Spider)
        receipt_store = SimpleNamespace(_db=db, commit_table="strider_sink_commits",
                                        _receipt_table="strider_sink_receipts", _fence_table="strider_task_fences")
        ctx = SimpleNamespace(
            queue=queue,
            event_outbox=outbox,
            pipelines=[pipe],
            receipt_store=receipt_store,
            config=SimpleNamespace(
                spider_name="books_sync", thread_count=2, strict_run_id=True, keep_alive=False
            ),
            run_id="run_pre_1",
            queue_namespace=ns,
            _sink_router=single_route(pipe, receipt_store),
        )
        return SimpleNamespace(
            context=ctx,
            registry=SimpleNamespace(shared_parsers=lambda: [("default", parser)]),
            executor=SimpleNamespace(
                stats=lambda: SimpleNamespace(status="created", seeded_count=0, enqueue_attempted=0)
            ),
            pipeline=pipe,
        )

    spec = {
        "books_redis": {"kind": "redis", "instance": "ds_pre_books", "db": 0, "generation": 1},
        "books_mysql": {"kind": "mysql", "instance": "mysql_uuid_1", "db": "books_db"},
    }

    # 1. 未初始化 Redis 必须拒绝。
    with redis_inst.client() as client:
        with (
            patch("strider.pipelines.resolve_commit_evidence", return_value=True),
            pytest.raises(RedisIdentityMissing),
        ):
            _observe(_make_worker(client), spec)

        # 2. 初始化持久身份后，预检绑定的是 dataset_id + generation，而非进程 run_id。
        ident1 = ensure_redis_identity(client, "ds_pre_books", generation=1)
        with patch("strider.pipelines.resolve_commit_evidence", return_value=True):
            obs1 = _observe(_make_worker(client), spec)
            worker = _make_worker(client)
            for view in (
                RedisEventOutboxStore("books_sync:run_pre_1", redis_client=client).for_run("other"),
                RedisEventOutboxStore("books_sync:other", redis_client=client).for_run("run_pre_1"),
                RedisEventOutboxStore("books_sync:run_pre_1", redis_client=client),
            ):
                worker.context.event_outbox = view
                with pytest.raises(TypeError, match="事件与实际运行或队列不匹配"):
                    _observe(worker, spec)

    assert obs1["bindings"]["books_redis"] == {
        "kind": "redis",
        "instance": "ds_pre_books",
        "db": 0,
        "generation": 1,
    }
    assert obs1["redis_process_ids"] == {"books_redis": ident1.process_run_id}
    assert obs1["redis_generations"] == {"books_redis": 1}

    # 3. 重启真实 Redis 后：bindings 不变，仅 redis_process_ids 反映新进程 run_id。
    proc2 = redis_inst.restart(save=True)
    assert proc2 != ident1.process_run_id
    with redis_inst.client() as client:
        with patch("strider.pipelines.resolve_commit_evidence", return_value=True):
            obs2 = _observe(_make_worker(client), spec)

    assert obs2["bindings"]["books_redis"] == obs1["bindings"]["books_redis"]
    assert obs2["redis_process_ids"] == {"books_redis": proc2}


@pytest.mark.parametrize("cooperative", [None, "concurrent_write", "partition_mutex"])
def test_idempotent_deployment_reregistration_succeeds_after_redis_restart(
    console_engine, redis_factory, tmp_path, monkeypatch, cooperative
):
    """业务 Redis 重启导致 redis_process_ids 变化后，重复登记同一部署必须幂等返回 200 而非 409。"""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    redis_inst = redis_factory("rereg_redis")
    with redis_inst.client() as client:
        ident1 = ensure_redis_identity(client, "ds_rereg", generation=1)

    execution_options = ""
    if cooperative:
        execution_options = f"      cooperative_consumers: 1\n    resources:\n      sink_lock: {cooperative}\n"
        if cooperative == "partition_mutex":
            execution_options += "      partition_param: shard_id\n      partition_column: shard_id\n"
        else:
            execution_options += "      write_policy: upsert\n"
    manifest_text = (
        "apiVersion: strider.console/v1\n"
        "project: books\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        "  - name: books_sync\n"
        "    kind: Spider\n"
        "    factory: books.workers:build\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        f"{execution_options}"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        "      - books_redis\n"
        "      - books_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        threads:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 2\n"
        "        shard_id: {type: integer, minimum: 1, maximum: 8, default: 1}\n"
    )
    registry = {"books_sync": "books.workers:build"}
    digest = "sha256:" + "a" * 64
    plan_bindings = {
        "books_redis": {"kind": "redis", "instance": "ds_rereg", "db": 0, "generation": 1},
        "books_mysql": {"kind": "mysql", "instance": "mysql_books", "db": "books_db"},
    }
    (tmp_path / "artifacts.json").write_text(
        json.dumps(
            {
                "rel_rereg_1": {
                    "repository": "repo_books",
                    "git_ref": "refs/heads/main",
                    "git_sha": "1" * 40,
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
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "targets.json").write_text(
        json.dumps(
            {
                "dep_rereg_1": {
                    "project_id": "books",
                    "environment": "prod",
                    "release_id": "rel_rereg_1",
                    "pool": "default",
                    "control_ref": "ctrl_local",
                    "config_revision": "cfg_1",
                    "binding_revision": "bind_1",
                    "bindings": plan_bindings,
                    **({"cooperation": "books_sync"} if cooperative else {}),
                }
            }
        ),
        encoding="utf-8",
    )
    ver = publications.artifact("rel_rereg_1", "books", "repo_books")
    plan = publications.target("dep_rereg_1", ver, "prod")
    proof = publications.identity(plan, ver)

    live_dir = tmp_path / "live" / "dep_rereg_1"
    live_dir.mkdir(parents=True, exist_ok=True)
    status_doc = {
        "identity": proof,
        "observed_at": int(time.time()),
        "capacity": 2,
        "checks": {
            "entries": {"books_sync": "Spider"},
            "queue_governance": observed_governance("books_sync"),
            "image_id": digest,
            "python": "3.12.13",
            "strider": CURRENT_STRIDER_VERSION,
            "registry_digest": request_digest(registry),
            "bindings": plan_bindings,
            "redis_generations": {"books_redis": 1},
            "redis_process_ids": {"books_redis": ident1.process_run_id},
            "pipeline": "books_sink",
            "delivery": ["transactional"],
            "sink_targets": {"books_sink": "books"},
            "strict": True,
            "preflight_pids": {"books_sync": 1001},
        },
        "error": None,
    }
    if cooperative:
        meta = {"binding_id": "bind_books", "snapshot_id": "snap_books", "seed_count": 0}
        status_doc["checks"]["sink_isolation"] = {
            "books_sink": (
                {"mode": cooperative, "partition_column": "shard_id", "unique_constraint": True}
                if cooperative == "partition_mutex"
                else {"mode": cooperative, "write_policy": "upsert", "idempotent": True}
            )
        }
        for count, capacity in ((None, 2), (False, 2), (2**31, 2), (0, 1)):
            status_doc["capacity"] = capacity
            status_doc["checks"]["cooperation"] = {"books_sync": {**meta, "seed_count": count}}
            (live_dir / "status.json").write_text(json.dumps(status_doc), encoding="utf-8")
            with pytest.raises(publications.Rejected, match="preflight_failed"):
                publications.checked_deployment("dep_rereg_1", ver, "prod")
        status_doc["capacity"] = 2
        status_doc["checks"]["cooperation"] = {"books_sync": meta}
    if not cooperative:
        governance = status_doc["checks"].pop("queue_governance")
        (live_dir / "status.json").write_text(json.dumps(status_doc), encoding="utf-8")
        with pytest.raises(publications.Rejected, match="preflight_failed"):
            publications.checked_deployment("dep_rereg_1", ver, "prod")
        status_doc["checks"]["queue_governance"] = governance
    (live_dir / "status.json").write_text(json.dumps(status_doc), encoding="utf-8")

    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="books", repository="repo_books"))
        conn.execute(account.insert().values(id="acc_r", username="op_r", password_hash="x"))
        conn.execute(
            login_session.insert().values(
                token_hash="tok_r",
                account_id="acc_r",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
            )
        )
        conn.execute(
            member.insert().values(project_id="books", environment="prod", account_id="acc_r", role="operator")
        )
        actor = access.Session("acc_r", "tok_r")
        _, st = releases.publish(
            conn, actor, "release.create", {"environment": "prod", "artifact_id": "rel_rereg_1"}, project_id="books"
        )
        assert st == 201
        _, st = releases.publish(
            conn, actor, "deployment.create", {"environment": "prod", "release_id": "rel_rereg_1", "target_id": "dep_rereg_1"}
        )
        assert st == 201

        # 重启业务 Redis，心跳上报新的 redis_process_ids，再次登记同一部署应幂等返回 200。
        proc2 = redis_inst.restart(save=True)
        assert proc2 != ident1.process_run_id
        status_doc["observed_at"] = int(time.time())
        status_doc["checks"]["redis_process_ids"]["books_redis"] = proc2
        (live_dir / "status.json").write_text(json.dumps(status_doc), encoding="utf-8")

        reply, st = releases.publish(
            conn, actor, "deployment.create", {"environment": "prod", "release_id": "rel_rereg_1", "target_id": "dep_rereg_1"}
        )
        assert st == 200, reply

    if cooperative:
        _check_initial_and_rerun(console_engine, actor)
    else:
        # 模拟历史修订。重新登记后仅新修订可以产生含实测治理参数的快照。
        with console_engine.begin() as conn:
            legacy = dict(conn.execute(sa.select(deployment)).mappings().one())
            legacy["id"] = "old_books"
            legacy["readiness"].pop("queue_governance")
            conn.execute(deployment.insert().values(**legacy))
            for target_id in ("old_books", "dep_rereg_1"):
                conn.execute(job.insert().values(
                    id=target_id, project_id="books", deployment_id=target_id, revision=1,
                    entry="books_sync", parameters={}, mutex_rules={"overlap": "SKIP"},
                    acceptance_rules={}, recovery_mode="none",
                ))
        blocked = triggers.submit(console_engine, actor, "old_books", "old", {})
        assert blocked["decision"] == "BLOCKED" and blocked["reason"] == "deployment_not_ready"
        assert triggers.submit(console_engine, actor, "dep_rereg_1", "new", {})["decision"] == "ACCEPTED"
        with console_engine.connect() as conn:
            snap, = conn.scalars(sa.select(crawl_run.c.snapshot)).all()
            assert snap["deployment"]["queue_governance"] == governance["books_sync"]
            old = conn.scalar(sa.select(deployment.c.readiness).where(deployment.c.id == "old_books"))
            assert "queue_governance" not in old


def _check_initial_and_rerun(engine, actor):
    from strider_console.adapters.strider.dispatch import InvalidStart, Unavailable, start_inputs
    from strider_console.dispatcher.recovery import _check_seed_binding, _materialize_rerun_snapshot
    from strider_console.services.stops import cancel_unstarted, lock_attempt

    with engine.begin() as conn:
        for shard, job_id in enumerate(("books_job", "next_job"), 1):
            conn.execute(job.insert().values(
                id=job_id, project_id="books", deployment_id="dep_rereg_1", revision=1,
                entry="books_sync", parameters={"shard_id": shard}, mutex_rules={"overlap": "SKIP"},
                acceptance_rules={}, recovery_mode="none",
            ))
    accepted = triggers.submit(engine, actor, "books_job", "first", {})
    assert accepted["decision"] == "ACCEPTED"
    with engine.connect() as conn:
        run = conn.execute(sa.select(crawl_run)).one()
        target = conn.execute(sa.select(deployment)).one()
        entry = triggers.verified_entry(conn, target, "books_sync")
        snap = run.snapshot
        assert len(conn.execute(sa.select(dispatch_outbox)).all()) == 2
        assert [m["role"] for m in snap["members"]] == ["seeder", "consumer"]
        assert all(m["node"] is None for m in snap["members"])
        assert snap["deployment"]["local_operations"] == ["diagnostics", "rerun"]
        _check_seed_binding(snap, target, entry)
        child, _ = _materialize_rerun_snapshot(conn, run, target, entry, "next_group")
        old = {m["control_run_id"] for m in snap["members"]}
        assert old.isdisjoint(m["control_run_id"] for m in child["members"])
        for group in (snap, child):
            for worker in group["members"]:
                attempt = member_snapshot(group, worker)
                options, _ = start_inputs(attempt, request_digest(attempt), None)
                plan = options["cooperation"]
                assert plan.runtime_run_id == group["runtime_run_id"] and plan.seed_count == 0
                assert plan.members == tuple(m["control_run_id"] for m in group["members"])
        with pytest.raises(Unavailable):
            Control({target.id: {"max_active_runs": 1}}).prepare_group(snap)
        with pytest.raises(InvalidStart, match="unsupported_cooperation_backend"):
            Control({}).prepare_group({**snap, "deployment": {"backend": "docker"}})
        for broken in (
            {**snap, "members": list(reversed(snap["members"]))},
            {**snap, "cooperation": {k: v for k, v in snap["cooperation"].items() if k != "seed_count"}},
            {**snap, "cooperation": {**snap["cooperation"], "seed_count": False}},
        ):
            with pytest.raises(InvalidStart):
                start_inputs(broken, request_digest(broken), None)
            with pytest.raises(Blocked, match="unsupported_recovery"):
                _check_seed_binding(broken, target, entry)
        for field, value in (("binding_id", "other"), ("snapshot_id", "later"), ("seed_count", 1)):
            with pytest.raises(Blocked):
                _check_seed_binding({**snap, "cooperation": {**snap["cooperation"], field: value}}, target, entry)

    # 同一部署即使允许两个作业并发写表，也不可各派一名成员占满两个名额。
    second = triggers.submit(engine, actor, "next_job", "second", {})
    assert second["decision"] == "BLOCKED" and second["reason"] == "resource_busy"
    with engine.begin() as conn:
        assert len(conn.execute(sa.select(dispatch_outbox)).all()) == 2
        for m in snap["members"]:
            cancel_unstarted(conn, *lock_attempt(conn, m["execution_id"]))
    _finalize(engine, None, snap)
    later = triggers.submit(engine, actor, "next_job", "after-release", {})
    assert later["decision"] == "ACCEPTED"
    # 已经释放过的第一组再次对账，不得影响第二组持有的同名槽。
    _finalize(engine, None, snap)
    with engine.connect() as conn:
        next_group = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == later["crawl_run_id"]))
        assert len(next_group["members"]) == 2
        assert next_group["runtime_run_id"] != snap["runtime_run_id"]
        shared = set(snap["resource_keys"]) & set(next_group["resource_keys"])
        assert shared == {resources.cooperation_slot(target.id)}
        assert conn.execute(sa.select(resource_claim.c.crawl_run_id, resource_claim.c.generation)
                            .where(resource_claim.c.resource_key.in_(shared))).one() == (later["crawl_run_id"], 2)


def _assert_group_view_invalidation(ctrl, snapshot, info, seal, inst):
    from dataclasses import replace

    from strider import diagnostics
    from strider_console.adapters.strider.redis_identity import REDIS_IDENTITY_KEY
    from strider_console.dispatcher.manual_review import _observe_external

    original = diagnostics.event_inventory
    for fault in ("source", "database", "new_event", "generation", "seal", "lost_read", "restart"):
        def interrupt(box):
            if fault == "source":
                current = original(box)
                wrong = replace(current.scope.sources[0], db=99)
                return diagnostics.Inventory(dict(current), replace(current.scope, sources=(wrong,)), {})
            if fault == "database":
                with inst.client() as client:
                    client.swapdb(0, 1)
                    try:
                        return original(box)
                    finally:
                        client.swapdb(0, 1)
            if fault == "lost_read":
                raise diagnostics.InventoryUnavailable("outbox", "connection_changed")
            if fault == "restart":
                inst.restart(save=True)
            else:
                # 写后恢复原值，只有共同监视区间能证明本轮发生过变化。
                with inst.client() as client:
                    if fault == "new_event":
                        client.zadd(box.key_ready, {"late": 1})
                        client.zrem(box.key_ready, "late")
                    elif fault == "generation":
                        before = client.get(REDIS_IDENTITY_KEY)
                        rotate_redis_generation(client, expected_dataset_id="ds_orders_coop")
                        client.set(REDIS_IDENTITY_KEY, before)
                    else:
                        q = RedisLeaseQueue(box.namespace, redis_client=client)
                        prior = client.hget(q.key_cooperative_ack_header, "seal")
                        assert prior
                        client.hset(q.key_cooperative_ack_header, "seal", "changed")
                        client.hset(q.key_cooperative_ack_header, "seal", prior)
            return original(box)

        with patch.object(diagnostics, "event_inventory", side_effect=interrupt) as observed:
            changed = _observe_external(ctrl, snapshot, None, info, seal=seal)["group"]
        assert observed.call_count == 1
        assert changed["decision"] is None and changed["facts"]["inventory"] is None, fault


def test_busy_redis_port_never_adopts_other_instance(redis_factory, tmp_path):
    owner = redis_factory("owner")
    other = type(owner)(tmp_path / "other", port=owner.port)
    with owner.client() as client:
        before = client.info("server")["run_id"]
        try:
            with pytest.raises(RuntimeError, match="redis-server"):
                other.start()
            assert other.proc is None
        finally:
            other.stop(save=False)
        assert client.info("server")["run_id"] == before
