"""P1 #2 真实 Redis 重启回归测试：持久数据集身份、单实例结算/恢复、协作组结算、诊断与旧备份回档保护。"""

import json
import shutil
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from strider import Request, control
from strider.core.serialization import serialize_request_v2
from strider.queue import RedisLeaseQueue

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
from strider_console.dispatcher.cooperation import _finalize
from strider_console.dispatcher.recovery import Blocked, _business, _decide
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
from strider_console.services import access, publications, releases, resources, schedules, triggers
from strider_console.services.evidence import Archive, apply_observation
from strider_console.services.settlement import resolve_settlement
from strider_console.services.snapshots import effective, member_snapshot, persist_start, request_digest
from strider_console.services.triggers import attach_claims


def _fake_storage_check(snapshot, sink_id: str, table_name: str, request_ids: list[str]):
    run_id = snapshot["runtime_run_id"]
    receipts = Counter({(req_id, 1): 1 for req_id in request_ids})
    commits = [
        {
            "run_id": run_id,
            "sink_id": sink_id,
            "target_table": table_name,
            "evidence_source": "sink_commit",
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
        "  version: 1.0.0a2+st402.1\n"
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
                framework_version="1.0.0a2+st402.1",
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
    _, initial_ident, run_row, exec_row = _seed_single_run_with_redis(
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
        seed_cursor=4,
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
    operation = SimpleNamespace(
        id="op_rec_1",
        crawl_run_id=run_row.id,
        execution_id=exec_row.id,
        kind="recover",
        account_id="acc_1",
        request_key="rk_1",
    )
    with (
        patch("strider_console.services.triggers.live", return_value=True),
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
        console_engine.begin() as conn,
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        result = _decide(conn, _FakeControl(), run_row, operation)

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


def test_cooperative_group_settlement_survives_real_redis_restart_and_releases_all_claims(
    console_engine, redis_factory
):
    redis_inst = redis_factory("coop_restart")
    with redis_inst.client() as client:
        initial_ident = ensure_redis_identity(client, "ds_orders_coop", generation=1)

    runtime_id = "run_coop_rt_1"
    seeder_cid = "run_coop_seed_1"
    c1_cid = "run_coop_cons_1"
    c2_cid = "run_coop_cons_2"
    members = [
        {"execution_id": "exec_s", "control_run_id": seeder_cid, "role": "seeder", "slot": 0, "node": {"id": "n1", "capacity": 4, "slot": 0}},
        {"execution_id": "exec_c1", "control_run_id": c1_cid, "role": "consumer", "slot": 0, "node": {"id": "n1", "capacity": 4, "slot": 1}},
        {"execution_id": "exec_c2", "control_run_id": c2_cid, "role": "consumer", "slot": 1, "node": {"id": "n2", "capacity": 4, "slot": 0}},
    ]
    coop_plan_dict = {
        "runtime_run_id": runtime_id,
        "seeder_id": seeder_cid,
        "consumer_ids": [c1_cid, c2_cid],
        "seed_count": 3,
        "binding_id": "bind_orders",
        "snapshot_id": "snap_orders",
    }
    ns = f"orders_sync:{runtime_id}"
    resource_keys = sorted(
        [
            resources.job_slot("job_orders_1"),
            resources.node_slot("orders", "prod", "pool_a", "n1", 0),
            resources.node_slot("orders", "prod", "pool_a", "n1", 1),
            resources.node_slot("orders", "prod", "pool_a", "n2", 0),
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
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_orders_1",
            "git_sha": "4" * 40,
            "image_digest": "sha256:" + "d" * 64,
            "lock_digest": "sha256:" + "d" * 64,
            "framework_version": "1.0.0a2+st402.1",
            "manifest_digest": "m" * 64,
            "registry_digest": "r" * 64,
        },
        "deployment": {
            "id": "dep_orders_1",
            "environment": "prod",
            "pool": "pool_a",
            "backend": "docker",
            "control_ref": "ctrl_orders",
            "base_namespace": "orders:prod:rel_orders_1:pool_a:dep_orders_1",
            "namespace": "orders:prod:rel_orders_1:pool_a:dep_orders_1:node:n1",
            "node": members[0]["node"],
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

    # 用真实 strider.control.RedisCooperation + RedisLeaseQueue 完成协作组投种与 3 条请求 ACK。
    req_ids = ["o_1", "o_2", "o_3"]
    with redis_inst.client() as client:
        plan = control.CooperationPlan.from_dict(coop_plan_dict)
        group = control.RedisCooperation(client, "orders_sync", plan, {"threads": 2})
        group.prepare()
        group._join(seeder_cid, 1)
        group._join(c1_cid, 1)
        group._join(c2_cid, 1)
        queue = RedisLeaseQueue(ns, redis_client=client)
        queue.retain_cooperative_acks()
        for req_id in req_ids:
            queue.enqueue(req_id, _serialized_req(runtime_id, req_id))
        group._seeded(1)
        for _ in req_ids:
            (leased,) = queue.claim("consumer", lease_seconds=30.0, count=1)
            queue.ack(leased.request_id, leased.lease_token)

    # 写入平台库：整组 3 个执行成员都已核实成功退出，持有计算节点槽与业务资源。
    proofs = {}
    receipts = {}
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
                registry={"orders_sync": "orders.workers:build"},
                framework_version="1.0.0a2+st402.1",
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
                parameters={"threads": 2},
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

        for idx, m in enumerate(members):
            cid = m["control_run_id"]
            proof = {"source": "docker_inspect", "exit_code": 0}
            member_succeeded = 0 if m["role"] == "seeder" else (2 if idx == 1 else 1)
            receipt = {
                "run_id": cid,
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "complete",
                    "succeeded": member_succeeded,
                    "dead": 0,
                    "uncertain": 0,
                    "pending_events": 0,
                    "failed_events": 0,
                    "shutdown_incomplete": False,
                    "missing_evidence": [],
                },
            }
            proofs[m["execution_id"]] = proof
            receipts[m["execution_id"]] = receipt
            conn.execute(
                execution.update()
                .where(execution.c.id == m["execution_id"])
                .values(
                    control_status="succeeded",
                    owner_epoch=1,
                    exit_status="VERIFIED",
                    exit_code=0,
                    evidence_status="CONFIRMED",
                )
            )
            w = conn.execute(sa.select(execution).where(execution.c.id == m["execution_id"])).one()
            arch = Archive(conn, w, 1)
            arch.add("exit", proof)
            arch.add("receipt", receipt)

    # 在协作组结算前重启业务 Redis（保留持久化数据），进程 run_id 变化。
    restarted_proc = redis_inst.restart(save=True)
    assert restarted_proc != initial_ident.process_run_id

    # 构造真实的 Control.group() + business_client()，仅模拟控制端 get_run 返回已退出记录。
    ctrl = Control({"dep_orders_1": {"business": {"redis": redis_inst.endpoint, "mysql": {"host": "u"}}}})

    plan_obj = control.CooperationPlan.from_dict(coop_plan_dict)

    def _fake_bind(attempt, *, sending):
        cid = attempt["control_run_id"]
        eid = attempt["execution_id"]
        rec = SimpleNamespace(
            run_id=cid,
            spider_name="orders_sync",
            parameters={"threads": 2},
            cooperation=plan_obj,
            request_digest=request_digest(attempt),
            execution_ref=f"container_{eid}",
            status=control.RunStatus.SUCCEEDED,
            owner_epoch=1,
            exit_code=0,
            launch_pending=False,
            termination_unverified=False,
            exit_proof=SimpleNamespace(matches=lambda _r: True),
            terminal_receipt=receipts[eid],
        )
        return SimpleNamespace(
            get_run=lambda _cid, _rec=rec: _rec,
            store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
        )

    def _fake_checked(rec, attempt, _digest, _src):
        eid = attempt["execution_id"]
        return {
            "observation": {
                "exit_proof": {**proofs[eid], "observed_at": time.time()},
                "receipt": receipts[eid],
            }
        }

    fake_check = _fake_storage_check(snapshot, "orders_sink", "orders", req_ids)
    with (
        patch.object(ctrl, "bind", side_effect=_fake_bind),
        patch.object(ctrl, "_checked", side_effect=_fake_checked),
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        _finalize(console_engine, ctrl, snapshot)

    with console_engine.connect() as conn:
        # 协作组全部计算节点槽与业务资源均被释放。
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
        coop_ev = conn.scalar(
            sa.select(run_event.c.payload).where(
                run_event.c.crawl_run_id == "cr_orders_1", run_event.c.source == "cooperation"
            )
        )
        assert coop_ev == {"outcome": "settled", "succeeded": 3}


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
    with (
        patch("strider_console.adapters.strider.evidence.sa.create_engine") as mock_engine_fn,
        patch("strider_console.adapters.strider.evidence.storage_observation", return_value=fake_check),
        console_engine.connect() as conn,
    ):
        mock_engine_fn.return_value.dispose.return_value = None
        with pytest.raises(Blocked) as exc_info:
            _business(conn, route, snapshot, fresh=False, cursor=3)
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
    seeder_cid = "run_coop_bak_s"
    c1_cid = "run_coop_bak_c1"
    members = [
        {"execution_id": "exec_bs", "control_run_id": seeder_cid, "role": "seeder", "slot": 0, "node": {"id": "n1", "capacity": 4, "slot": 0}},
        {"execution_id": "exec_bc1", "control_run_id": c1_cid, "role": "consumer", "slot": 0, "node": {"id": "n2", "capacity": 4, "slot": 0}},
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
            resources.node_slot("orders", "prod", "pool_a", "n1", 0),
            resources.node_slot("orders", "prod", "pool_a", "n2", 0),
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
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_orders_bak",
            "git_sha": "4" * 40,
            "image_digest": "sha256:" + "d" * 64,
            "lock_digest": "sha256:" + "d" * 64,
            "framework_version": "1.0.0a2+st402.1",
            "manifest_digest": "m" * 64,
            "registry_digest": "r" * 64,
        },
        "deployment": {
            "id": "dep_orders_bak",
            "environment": "prod",
            "pool": "pool_a",
            "backend": "docker",
            "control_ref": "ctrl_orders",
            "base_namespace": "orders:prod:rel_orders_bak:pool_a:dep_orders_bak",
            "namespace": "orders:prod:rel_orders_bak:pool_a:dep_orders_bak:node:n1",
            "node": members[0]["node"],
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

    with redis_inst.client() as client:
        plan = control.CooperationPlan.from_dict(coop_plan_dict)
        group = control.RedisCooperation(client, "orders_sync", plan, {"threads": 2})
        group.prepare()
        group._join(seeder_cid, 1)
        group._join(c1_cid, 1)
        queue = RedisLeaseQueue(ns, redis_client=client)
        queue.retain_cooperative_acks()
        for req_id in ("o1", "o2"):
            queue.enqueue(req_id, _serialized_req(runtime_id, req_id))
        group._seeded(1)
        for _ in range(2):
            (leased,) = queue.claim("consumer", lease_seconds=30.0, count=1)
            queue.ack(leased.request_id, leased.lease_token)

    # 恢复旧备份：同 dataset_id/generation，但协作账本丢失。
    redis_inst.restore_rdb_and_restart(old_backup)

    proofs, receipts = {}, {}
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
                registry={"orders_sync": "orders.workers:build"},
                framework_version="1.0.0a2+st402.1",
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
                parameters={"threads": 2},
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
        for idx, m in enumerate(members):
            cid = m["control_run_id"]
            proof = {"source": "docker_inspect", "exit_code": 0}
            receipt = {
                "run_id": cid,
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": {
                    "execution_status": "succeeded",
                    "delivery_status": "complete",
                    "succeeded": 0 if idx == 0 else 2,
                    "dead": 0,
                    "uncertain": 0,
                    "pending_events": 0,
                    "failed_events": 0,
                    "shutdown_incomplete": False,
                    "missing_evidence": [],
                },
            }
            proofs[m["execution_id"]] = proof
            receipts[m["execution_id"]] = receipt
            conn.execute(
                execution.update()
                .where(execution.c.id == m["execution_id"])
                .values(
                    control_status="succeeded",
                    owner_epoch=1,
                    exit_status="VERIFIED",
                    exit_code=0,
                    evidence_status="CONFIRMED",
                )
            )
            w = conn.execute(sa.select(execution).where(execution.c.id == m["execution_id"])).one()
            arch = Archive(conn, w, 1)
            arch.add("exit", proof)
            arch.add("receipt", receipt)

    ctrl = Control({"dep_orders_bak": {"business": {"redis": redis_inst.endpoint, "mysql": {"host": "u"}}}})
    plan_obj = control.CooperationPlan.from_dict(coop_plan_dict)

    def _fake_bind(attempt, *, sending):
        eid = attempt["execution_id"]
        rec = SimpleNamespace(
            run_id=attempt["control_run_id"],
            spider_name="orders_sync",
            parameters={"threads": 2},
            cooperation=plan_obj,
            request_digest=request_digest(attempt),
            execution_ref=f"container_{eid}",
            status=control.RunStatus.SUCCEEDED,
            owner_epoch=1,
            exit_code=0,
            launch_pending=False,
            termination_unverified=False,
            exit_proof=SimpleNamespace(matches=lambda _r: True),
            terminal_receipt=receipts[eid],
        )
        return SimpleNamespace(
            get_run=lambda _cid, _rec=rec: _rec,
            store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
        )

    def _fake_checked(_rec, attempt, _digest, _src):
        eid = attempt["execution_id"]
        return {
            "observation": {
                "exit_proof": {**proofs[eid], "observed_at": time.time()},
                "receipt": receipts[eid],
            }
        }

    with (
        patch.object(ctrl, "bind", side_effect=_fake_bind),
        patch.object(ctrl, "_checked", side_effect=_fake_checked),
        pytest.raises(ValueError, match="Cooperation rejected"),
    ):
        _finalize(console_engine, ctrl, snapshot)

    # 协作组全部计算节点槽与业务资源必须继续保持占用。
    with console_engine.connect() as conn:
        held = conn.execute(
            sa.select(resource_claim.c.resource_key).where(
                resource_claim.c.crawl_run_id == "cr_orders_bak"
            )
        ).scalars().all()
        assert sorted(held) == resource_keys


def test_preflight_observe_uses_persistent_redis_identity_across_restart(redis_factory):
    """预检 _observe 使用持久 Redis 数据集身份，未初始化时拒绝，重启后绑定身份保持稳定。"""
    from strider import RedisEventOutboxStore, Spider
    from strider.pipelines.mysql_pipeline import MysqlPipeline

    from strider_console.adapters.strider.preflight import _observe

    redis_inst = redis_factory("preflight_redis")

    class _FakeCursor:
        def execute(self, sql, *_args):
            self._sql = sql

        def fetchone(self):
            return ("books_db", "mysql_uuid_1")

    class _FakeDB:
        def get_connection(self):
            return object(), _FakeCursor()

        def close_connection(self, _conn, _cursor):
            pass

    class _FakePipe(MysqlPipeline):
        def __init__(self, db):
            self.pipeline_id = "books_sink"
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
        outbox = RedisEventOutboxStore(ns, redis_client=client)
        db = _FakeDB()
        pipe = _FakePipe(db)
        parser = object.__new__(Spider)
        receipt_store = SimpleNamespace(commit_table="strider_sink_commits")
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
            sink_health=lambda: [{"delivery_guarantee": "transactional"}],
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


def test_idempotent_deployment_reregistration_succeeds_after_redis_restart(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """业务 Redis 重启导致 redis_process_ids 变化后，重复登记同一部署必须幂等返回 200 而非 409。"""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    redis_inst = redis_factory("rereg_redis")
    with redis_inst.client() as client:
        ident1 = ensure_redis_identity(client, "ds_rereg", generation=1)

    manifest_text = (
        "apiVersion: strider.console/v1\n"
        "project: books\n"
        "framework:\n"
        "  name: strider\n"
        "  version: 1.0.0a2+st402.1\n"
        "spiders:\n"
        "  - name: books_sync\n"
        "    kind: Spider\n"
        "    factory: books.workers:build\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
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
                    "framework_version": "1.0.0a2+st402.1",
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
            "image_id": digest,
            "python": "3.12.13",
            "strider": "1.0.0a2+st402.1",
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
