"""核心结算与证据归档契约回归测试（覆盖 AirSpider / TaskSpider / BatchSpider 与跨观测重启检测）。"""

from collections import Counter
from types import SimpleNamespace

import sqlalchemy as sa

from strider_console.models import crawl_run, deployment, execution, job, project, release, resource_claim, trigger_record
from strider_console.services import resources
from strider_console.services.delivery import assess_observation
from strider_console.services.evidence import Archive, _assess_and_release
from strider_console.services.settlement import resolve_settlement, verify_snapshot_settlement
from strider_console.services.snapshots import persist_start, request_digest
from strider_console.services.triggers import attach_claims
from tests.fixtures_settlement import freeze_transaction


def _worker():
    return SimpleNamespace(
        id="exec_1",
        crawl_run_id="cr_1",
        control_run_id="ctrl_1",
        owner_epoch=1,
        exit_status="VERIFIED",
        evidence_status="CONFIRMED",
        control_status="succeeded",
        exit_code=0,
    )


def test_air_spider_settlement_requires_no_redis_and_verifies_snapshot():
    snapshot = {
        "trigger_id": "tr_1",
        "crawl_run_id": "cr_1",
        "runtime_run_id": "rt_1",
        "spider_kind": "AirSpider",
        "acceptance_rules": {},
        "deployment": {"id": "dep_air", "sink_targets": {"air_sink": "air_rows"}},
    }
    freeze_transaction(snapshot)
    adapter = verify_snapshot_settlement(snapshot)
    assert adapter is not None
    assert adapter.adapter_id == "strider.air_spider.transactional"
    assert adapter.requires_redis is False

    receipt = {
        "run_id": "ctrl_1",
        "owner_epoch": 1,
        "status": "succeeded",
        "exit_code": 0,
        "run_result": {
            "execution_status": "succeeded",
            "delivery_status": "complete",
            "succeeded": 2,
            "dead": 0,
            "uncertain": 0,
            "pending_events": 0,
            "failed_events": 0,
            "shutdown_incomplete": False,
            "missing_evidence": [],
        },
    }
    check = {"tasks": None, "inputs": {}, "failures": [], "gaps": []}
    summaries = [
        {
            "sink_id": "air_sink",
            "coverage": {"complete": True, "gaps": []},
            "min_inserted": None,
        }
    ]
    view, unsettled = assess_observation(
        _worker(), snapshot, receipt, check, summaries=summaries, inventory=None
    )
    assert view["acceptance_status"] == "PASSED"
    assert unsettled == []


def test_task_spider_and_batch_spider_assessment_preserve_safety_guards():
    task_snapshot = {
        "trigger_id": "tr_t",
        "crawl_run_id": "cr_t",
        "runtime_run_id": "rt_t",
        "spider_kind": "TaskSpider",
        "deployment": {"id": "dep_t", "task_table": "orders_tasks", "sink_targets": {"s": "orders"}},
    }
    freeze_transaction(task_snapshot)
    receipt = {
        "run_id": "ctrl_1",
        "owner_epoch": 1,
        "status": "succeeded",
        "exit_code": 0,
        "run_result": {
            "execution_status": "succeeded",
            "delivery_status": "complete",
            "succeeded": 2,
            "dead": 0,
            "uncertain": 0,
            "pending_events": 0,
            "failed_events": 0,
            "shutdown_incomplete": False,
            "source_succeeded": 2,
            "source_failed": 0,
            "missing_evidence": [],
        },
    }
    check = {
        "failures": [],
        "gaps": [],
        "tasks": {
            "stock": {"counts": {"total": 2, "done": 2, "succeeded": 2, "failed": 0, "todo": 0, "doing": 0}},
            "settlement": {"counts": {"done": 2, "succeeded": 2, "failed": 0}},
            "dispatch": {"counts": {"active": 0, "unsettled": 0, "pending_nodes": 1}},
        },
    }
    _, missing = assess_observation(_worker(), task_snapshot, receipt, check, summaries=[])
    assert set(missing) == {"queue_evidence_lost", "task.dispatch_pending"}
    view, unsettled = assess_observation(
        _worker(), task_snapshot, receipt, check, summaries=[],
        inventory={"queue": {"completed": 2, "tombstone_evictions": 0}},
    )
    assert view["acceptance_status"] == "UNKNOWN"
    assert unsettled == ["task.dispatch_pending"]

    # BatchSpider not_due 应返回 NOT_APPLICABLE 且允许结算释放。
    batch_snapshot = {
        "trigger_id": "tr_b",
        "crawl_run_id": "cr_b",
        "runtime_run_id": "rt_b",
        "parameters": {},
        "spider_kind": "BatchSpider",
        "deployment": {
            "id": "dep_b",
            "batch": {
                "source": "billing_tasks",
                "table": "billing_batches",
                "name": "daily",
                "runs_table": "strider_batch_runs",
                "not_due_parameters_digest": request_digest({}),
            },
            "sink_targets": {"s": "billing_rows"},
        },
    }
    freeze_transaction(batch_snapshot)
    not_due_receipt = {
        **receipt,
        "run_result": {
            "execution_status": "succeeded",
            "delivery_status": "complete",
            "succeeded": 0,
            "dead": 0,
            "uncertain": 0,
            "pending_events": 0,
            "failed_events": 0,
            "shutdown_incomplete": False,
            "missing_evidence": [],
        },
    }
    not_due_check = {
        "failures": [],
        "gaps": [],
        "inputs": {"s": {"commits": [], "receipts": Counter()}},
        "tasks": {
            "origin": "not_due",
            "dispatch": {"counts": {"active": 0, "unsettled": 0, "pending_nodes": 0}},
        },
    }
    identity = {"dataset_id": "batch", "generation": 1, "process_run_id": "process"}
    batch_snapshot["deployment"]["redis_identity"] = identity
    inventory = {
        "queue": {"completed": 0},
        "outbox": {"succeeded": 0},
        "before_first_claim": True,
        "identity": {**identity, "restarted": False},
    }
    b_view, b_unsettled = assess_observation(
        _worker(), batch_snapshot, not_due_receipt, not_due_check, summaries=[], inventory=inventory,
    )
    assert b_view["acceptance_status"] == "NOT_APPLICABLE"
    assert b_unsettled == []
    for part, key in (("queue", "completed"), ("queue", "tombstone_evictions"), ("outbox", "succeeded")):
        changed = {**inventory, part: {**inventory[part], key: 1}}
        view, pending = assess_observation(
            _worker(), batch_snapshot, not_due_receipt, not_due_check, summaries=[], inventory=changed,
        )
        assert view["acceptance_status"] == "UNKNOWN" and "batch.execution_unverified" in pending


def test_task_spider_and_batch_spider_zero_count_runresult_compatibility():
    """以固定 Strider 1.0.0a2 的真实 RunResult.to_dict() 核实零计数省略兼容边界。"""
    from strider.core.runtime import RunResult

    zero_dict = RunResult(
        execution_status="succeeded",
        delivery_status="complete",
        succeeded=0,
        source_succeeded=0,
        source_failed=0,
    ).to_dict()
    # 实证确认固定版本 Strider 在双源计数均为 0 时省略 source_succeeded / source_failed。
    assert "source_succeeded" not in zero_dict and "source_failed" not in zero_dict

    base_receipt = {
        "run_id": "ctrl_1",
        "owner_epoch": 1,
        "status": "succeeded",
        "exit_code": 0,
        "run_result": zero_dict,
    }
    task_snapshot = {
        "trigger_id": "tr_tz",
        "crawl_run_id": "cr_tz",
        "runtime_run_id": "rt_tz",
        "spider_kind": "TaskSpider",
        "deployment": {"id": "dep_tz", "task_table": "orders_tasks", "sink_targets": {"s": "orders"}},
    }
    freeze_transaction(task_snapshot, version="1")
    zero_stock = {"counts": {"total": 0, "done": 0, "succeeded": 0, "failed": 0}}
    clean_dispatch = {"counts": {"active": 0, "unsettled": 0, "pending_nodes": 0}}

    # 1. 标准 Strider run_settlement 对无凭据返回 missing="no_run_receipts" -> 必须继续保守保留占锁！
    no_receipts_check = {
        "failures": [],
        "gaps": [],
        "tasks": {
            "stock": zero_stock,
            "settlement": {"counts": None, "missing": "no_run_receipts"},
            "dispatch": clean_dispatch,
        },
    }
    v_no_rec, u_no_rec = assess_observation(_worker(), task_snapshot, base_receipt, no_receipts_check, summaries=[])
    assert v_no_rec["acceptance_status"] == "UNKNOWN"
    assert u_no_rec == ["task.no_run_receipts"]

    # 2. 账本显式确认零结算且 RunResult.to_dict() 省略双零字段 -> 与 BatchSpider 一致判定 PASSED
    explicit_zero_check = {
        "failures": [],
        "gaps": [],
        "tasks": {
            "stock": zero_stock,
            "settlement": {"counts": {"done": 0, "succeeded": 0, "failed": 0}, "missing": None},
            "dispatch": clean_dispatch,
        },
    }
    v_ok, u_ok = assess_observation(_worker(), task_snapshot, base_receipt, explicit_zero_check, summaries=[])
    assert v_ok["acceptance_status"] == "PASSED"
    assert u_ok == []
    assert v_ok["task_monitor"]["confirmed"] is True

    # 3. 显式零账本但请求 succeeded > 0 -> 必须报 task.receipt_mismatch
    bad_req_receipt = {
        **base_receipt,
        "run_result": {**zero_dict, "succeeded": 2},
    }
    v_mis, u_mis = assess_observation(_worker(), task_snapshot, bad_req_receipt, explicit_zero_check, summaries=[])
    assert v_mis["acceptance_status"] == "UNKNOWN"
    assert u_mis == ["task.receipt_mismatch"]

    # 4. 仅提供单边源计数、或缺失 source_settlement、或非零账本缺少源计数 -> 均须报 task.runner_missing
    half_receipt = {**base_receipt, "run_result": {**zero_dict, "source_succeeded": 0}}
    v_half, u_half = assess_observation(_worker(), task_snapshot, half_receipt, explicit_zero_check, summaries=[])
    assert v_half["acceptance_status"] == "UNKNOWN" and u_half == ["task.runner_missing"]

    missing_ev_receipt = {**base_receipt, "run_result": {**zero_dict, "missing_evidence": ["source_settlement"]}}
    v_mev, u_mev = assess_observation(_worker(), task_snapshot, missing_ev_receipt, explicit_zero_check, summaries=[])
    assert v_mev["acceptance_status"] == "UNKNOWN"
    assert "task.runner_missing" in u_mev and "missing.source_settlement" in u_mev

    nonzero_check = {
        "failures": [],
        "gaps": [],
        "tasks": {
            "stock": {"counts": {"total": 2, "done": 2, "succeeded": 2, "failed": 0}},
            "settlement": {"counts": {"done": 2, "succeeded": 2, "failed": 0}, "missing": None},
            "dispatch": clean_dispatch,
        },
    }
    v_nz, u_nz = assess_observation(_worker(), task_snapshot, base_receipt, nonzero_check, summaries=[])
    assert v_nz["acceptance_status"] == "UNKNOWN" and u_nz == ["task.runner_missing"]

    # 5. BatchSpider 完整空批（total=0）与真实 RunResult.to_dict() 同样通过
    batch_snapshot = {
        "trigger_id": "tr_bz",
        "crawl_run_id": "cr_bz",
        "runtime_run_id": "rt_bz",
        "spider_kind": "BatchSpider",
        "deployment": {
            "id": "dep_bz",
            "batch": {
                "source": "billing_tasks",
                "table": "billing_batches",
                "name": "daily",
                "runs_table": "billing_batch_runs",
            },
            "sink_targets": {"s": "billing_rows"},
        },
    }
    freeze_transaction(batch_snapshot, version="1")
    empty_batch_check = {
        "failures": [],
        "gaps": [],
        "tasks": {
            "origin": "new",
            "batch_id": "b0",
            "batch_epoch": 1,
            "closed_by": "local",
            "settlement": {"total": 0, "done": 0, "succeeded": 0, "failed": 0},
            "dispatch": clean_dispatch,
        },
    }
    vb, ub = assess_observation(_worker(), batch_snapshot, base_receipt, empty_batch_check, summaries=[])
    assert vb["acceptance_status"] == "PASSED"
    assert ub == []
    assert vb["batch_monitor"]["confirmed"] is True


def test_cross_observation_process_run_id_change_triggers_restart_continuity_check(console_engine):
    """即使旧快照未冻结初始 process_run_id，前后两次观察的进程 run_id 变化仍会触发重启连续性校验。"""
    r_keys = sorted(
        [
            resources.job_slot("job_legacy"),
            resources.mysql_key("mysql_1", "app_db", "items"),
            resources.redis_key("ds_legacy", 0, "queue", "items_sync:rt_leg", generation=1),
            resources.redis_key("ds_legacy", 0, "outbox", "items_sync:rt_leg", generation=1),
        ]
    )
    snapshot = {
        "project_id": "legacy_app",
        "job_id": "job_legacy",
        "job_revision": 1,
        "entry": "items_sync",
        "spider_kind": "Spider",
        "parameters": {"threads": 1},
        "mutex_rules": {"overlap": "SKIP"},
        "resource_keys": r_keys,
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_leg",
            "git_sha": "5" * 40,
            "image_digest": "sha256:" + "e" * 64,
            "lock_digest": "sha256:" + "e" * 64,
            "framework_version": "1.0.0a2",
            "manifest_digest": "m" * 64,
            "registry_digest": "r" * 64,
        },
        "deployment": {
            "id": "dep_leg",
            "environment": "prod",
            "pool": "default",
            "backend": "local",
            "control_ref": "ctrl_leg",
            "namespace": "legacy_app:prod:rel_leg:default:dep_leg",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": {"r": "ds_legacy", "m": "mysql_1"},
            "sink_targets": {"s": "items"},
        },
        "trigger_id": "tr_leg",
        "crawl_run_id": "cr_leg",
        "runtime_run_id": "rt_leg",
        "execution_id": "exec_leg",
        "control_run_id": "rt_leg",
    }
    freeze_transaction(snapshot, version="1")
    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="legacy_app", repository="https://example.com/leg.git"))
        conn.execute(
            release.insert().values(
                id="rel_leg",
                project_id="legacy_app",
                git_sha="5" * 40,
                image_digest="sha256:" + "e" * 64,
                lock_digest="sha256:" + "e" * 64,
                manifest="x",
                registry={"items_sync": "leg.w:b"},
                framework_version="1.0.0a2",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_leg",
                project_id="legacy_app",
                release_id="rel_leg",
                environment="prod",
                pool="default",
                control_ref="ctrl_leg",
                namespace="legacy_app:prod:rel_leg:default:dep_leg",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings={"r": "ds_legacy", "m": "mysql_1"},
                readiness={"ready": True},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_legacy",
                project_id="legacy_app",
                deployment_id="dep_leg",
                revision=1,
                entry="items_sync",
                parameters={"threads": 1},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="tr_leg",
                job_id="job_legacy",
                trigger_key="manual:leg",
                source="manual",
                caller="acc_1",
                request_digest="d" * 64,
                decision="ACCEPTED",
                response={"decision": "ACCEPTED", "crawl_run_id": "cr_leg"},
            )
        )
        gens = resources.reserve(conn, "job_legacy", r_keys)
        persist_start(conn, snapshot, "start_leg")
        attach_claims(conn, "cr_leg", "exec_leg", gens, 1)
        conn.execute(
            execution.update()
            .where(execution.c.id == "exec_leg")
            .values(
                control_status="succeeded",
                owner_epoch=1,
                exit_status="VERIFIED",
                exit_code=0,
                evidence_status="CONFIRMED",
            )
        )
        worker = conn.execute(sa.select(execution).where(execution.c.id == "exec_leg")).one()
        arch = Archive(conn, worker, 1)
        # 首次观察记录 proc_old。
        arch.add(
            "assessment",
            {
                "acceptance_status": "UNKNOWN",
                "inventory": {
                    "identity": {
                        "dataset_id": "ds_legacy",
                        "generation": 1,
                        "process_run_id": "proc_old",
                        "restarted": False,
                    }
                },
            },
        )
        # 第二次观察看到新进程 proc_new 且 completed 丢失为 0，应触发 queue_evidence_lost 并保留占用。
        receipt = {
            "run_id": "rt_leg",
            "owner_epoch": 1,
            "status": "succeeded",
            "exit_code": 0,
            "run_result": {
                "execution_status": "succeeded",
                "delivery_status": "complete",
                "succeeded": 2,
                "dead": 0,
                "uncertain": 0,
                "pending_events": 0,
                "failed_events": 0,
                "shutdown_incomplete": False,
                "missing_evidence": [],
            },
        }
        check = {
            "tasks": None,
            "inputs": {
                "s": {
                    "receipts": Counter({("r1", 1): 1, ("r2", 1): 1}),
                    "commits": [
                        {
                            "run_id": "rt_leg",
                            "sink_id": "s",
                            "target_table": "items",
                            "evidence_source": "sink_commit",
                            "ok": True,
                            "status": "committed",
                            "write_policy": "strict",
                            "commit_id": f"{i:032x}",
                            "request_id": f"r{i}",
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
                        for i in (1, 2)
                    ],
                }
            },
            "failures": [],
            "gaps": [],
        }
        facts = {
            "inventory": {
                "queue": {"ready": 0, "processing": 0, "delayed": 0, "dead": 0, "uncertain": 0, "staged": 0, "completed": 0, "tombstone_evictions": 0},
                "outbox": {"pending": 0, "leased": 0, "succeeded": 0, "dead": 0},
                "task_dispatch": "NOT_APPLICABLE",
                "identity": {
                    "dataset_id": "ds_legacy",
                    "generation": 1,
                    "process_run_id": "proc_new",
                    "restarted": False,
                },
            },
            "check": check,
            "gaps": [],
        }
        _assess_and_release(arch, worker, snapshot, receipt, facts, [], False)

    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == "cr_leg")) == "UNKNOWN"
        held = conn.execute(
            sa.select(resource_claim.c.reason).where(resource_claim.c.crawl_run_id == "cr_leg")
        ).scalars().all()
        assert len(held) == 3
        assert set(held) == {"queue_evidence_lost"}
