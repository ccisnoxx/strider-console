"""P2 #7 回归测试：提交证据游标增量摄取与完整性封口、紧凑摘要、事件/提交游标分页、懒加载 Archive 与安全清理守卫。"""

from collections import Counter
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    crawl_run,
    delivery_commit,
    delivery_summary,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    resource_claim,
    run_event,
    run_operation,
    trigger_record,
)
from strider_console.services import access, commits
from strider_console.services.evidence import Archive
from tests.fixtures_settlement import freeze_transaction


def _seed_run(conn, *, run_id: str, created_at: datetime, control_status: str = "succeeded"):
    if not conn.scalar(sa.select(project.c.id).where(project.c.id == "evp")):
        conn.execute(project.insert().values(id="evp", repository="https://example.com/evp.git"))
        conn.execute(
            release.insert().values(
                id="rel_ev",
                project_id="evp",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "1" * 64,
                manifest="apiVersion: strider.console/v1",
                registry={"s": "m:f"},
                framework_version="1.0.0a2",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_ev",
                project_id="evp",
                release_id="rel_ev",
                environment="prod",
                pool="default",
                control_ref="ctrl_ev",
                namespace="evp:prod:rel_ev:default:dep_ev",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={"ready": True, "backend": "local"},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_ev",
                project_id="evp",
                deployment_id="dep_ev",
                revision=1,
                entry="s",
                parameters={},
                mutex_rules=[],
                acceptance_rules={},
                recovery_mode="none",
            )
        )
    tid = f"tr_{run_id}"
    eid = f"exec_{run_id}"
    cid = f"run_{run_id[-8:]:0>32}"
    snap = {
        "project_id": "evp",
        "job_id": "job_ev",
        "job_revision": 1,
        "entry": "s",
        "spider_kind": "Spider",
        "parameters": {},
        "resource_keys": [],
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_ev",
            "git_sha": "1" * 40,
            "image_digest": "sha256:" + "1" * 64,
            "framework_version": "1.0.0a2",
        },
        "deployment": {
            "id": "dep_ev",
            "environment": "prod",
            "pool": "default",
            "backend": "local",
            "control_ref": "ctrl_ev",
            "namespace": "evp:prod:rel_ev:default:dep_ev",
            "config_revision": "c1",
            "binding_revision": "b1",
            "sink_targets": {"main_sink": "items"},
        },
        "trigger_id": tid,
        "crawl_run_id": run_id,
        "runtime_run_id": cid,
        "execution_id": eid,
        "control_run_id": cid,
    }
    freeze_transaction(snap, version="1")
    conn.execute(
        trigger_record.insert().values(
            id=tid,
            job_id="job_ev",
            trigger_key=f"tk_{run_id}",
            source="manual",
            caller="u1",
            request_digest="d" * 64,
            decision="ACCEPTED",
            response={"crawl_run_id": run_id},
            created_at=created_at,
        )
    )
    conn.execute(
        crawl_run.insert().values(
            id=run_id,
            trigger_id=tid,
            runtime_run_id=cid,
            snapshot=snap,
            acceptance_status="PASSED" if control_status == "succeeded" else "PENDING",
            created_at=created_at,
        )
    )
    conn.execute(
        execution.insert().values(
            id=eid,
            crawl_run_id=run_id,
            control_run_id=cid,
            role="worker",
            slot=0,
            attempt=1,
            control_ref="ctrl_ev",
            namespace=snap["deployment"]["namespace"],
            desired_state="RUN",
            control_status=control_status,
            exit_status="VERIFIED" if control_status == "succeeded" else "PENDING",
            evidence_status="CONFIRMED" if control_status == "succeeded" else "PENDING",
            owner_epoch=1,
            observed_at=created_at,
            created_at=created_at,
        )
    )
    conn.execute(
        dispatch_outbox.insert().values(
            id=f"st_{run_id}",
            execution_id=eid,
            action="START",
            request_digest="d" * 64,
            phase="CONFIRMED",
            created_at=created_at,
        )
    )
    return snap, eid, cid


def _commit_row(runtime_id: str, idx: int, *, write_policy: str = "strict", inserted: int = 1):
    return {
        "run_id": runtime_id,
        "sink_id": "main_sink",
        "target_table": "items",
        "evidence_source": "sink_commit",
        "first_receipt_id": idx, "statement_count": 1, "statement_sizes": [1],
        "ok": True,
        "status": "committed",
        "write_policy": write_policy,
        "commit_id": f"{idx:032x}",
        "request_id": f"req_{idx}",
        "fencing_token": 1,
        "breakdown_ambiguous": False,
        "receipt_reserved_count": 1,
        "committed_count": 1,
        "duplicate_count": 0,
        "warning_count": 0,
        "failed_count": 0,
        "inserted_count": inserted,
        "updated_count": 0,
        "ignored_count": 0,
        "affected_rows": 1,
    }


def test_incremental_commit_ingestion_requires_complete_seal_and_compact_summary(console_engine):
    now = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        snap, _, runtime_id = _seed_run(conn, run_id="cr_inc_001", created_at=now)
        all_rows = [_commit_row(runtime_id, i) for i in range(1, 81)]
        receipts = Counter({(f"req_{i}", 1): 1 for i in range(1, 81)})
        min_id, max_id = all_rows[0]["commit_id"], all_rows[-1]["commit_id"]

        # 批次 1（30/80）：未封口，绝不可判定 complete=True！
        s1 = commits.summarize(
            conn,
            snap,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": all_rows[:30],
                    "incremental": True,
                    "seal": {"source_count": 80, "min_commit_id": min_id, "max_commit_id": max_id, "has_more": True},
                }
            },
            persist=True,
        )[0]
        assert s1["commit_count"] == 30
        assert s1["watermark"]["sealed"] is False
        assert s1["coverage"]["complete"] is False
        assert "evidence_scan_incomplete" in s1["coverage"]["gaps"]

        # 批次 2（60/80）：去重且仍未封口
        s2 = commits.summarize(
            conn,
            snap,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": all_rows[25:60],  # 故意重叠 5 条验证唯一键去重
                    "incremental": True,
                    "seal": {"source_count": 80, "min_commit_id": min_id, "max_commit_id": max_id, "has_more": True},
                }
            },
            persist=True,
        )[0]
        assert s2["commit_count"] == 60
        assert "evidence_scan_incomplete" in s2["coverage"]["gaps"]

        # 批次 3（80/80）：封口水位匹配，摘要紧凑且覆盖完整
        s3 = commits.summarize(
            conn,
            snap,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": all_rows[60:],
                    "incremental": True,
                    "seal": {"source_count": 80, "min_commit_id": min_id, "max_commit_id": max_id, "has_more": False},
                }
            },
            persist=True,
        )[0]
        assert s3["commit_count"] == 80
        assert s3["commit_ids_truncated"] is True
        assert len(s3["commit_ids"]) == commits.MAX_INLINE_COMMIT_IDS
        assert s3["commit_range"] == {"first": min_id, "last": max_id}
        assert s3["commit_digest"].startswith("sha256:")
        assert s3["watermark"] == {"cursor": max_id, "sealed": True, "source_total": 80}
        assert s3["coverage"]["complete"] is True
        assert s3["coverage"]["covered"] == 80

        # 验证 basis 不再存全量收据列表，只存紧凑摘要
        basis = conn.scalar(
            sa.select(delivery_summary.c.basis)
            .where(delivery_summary.c.crawl_run_id == "cr_inc_001")
            .order_by(delivery_summary.c.revision.desc())
            .limit(1)
        )
        assert basis["receipt_count"] == 80
        assert basis["receipt_digest"].startswith("sha256:")
        assert "receipts" not in basis

        # 负向校验：若上游提交表丢失历史行（source_count=79 < archived 80），立即标记 commit_missing
        s_missing = commits.summarize(
            conn,
            snap,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": [],
                    "incremental": True,
                    "seal": {"source_count": 79, "min_commit_id": min_id, "max_commit_id": max_id, "has_more": False},
                }
            },
            persist=False,
        )[0]
        assert "commit_missing" in s_missing["coverage"]["gaps"]
        assert s_missing["coverage"]["complete"] is False


def test_events_and_commits_cursor_pagination_and_bounded_detail(console_engine):
    now = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        snap, eid, runtime_id = _seed_run(conn, run_id="cr_pg_001", created_at=now)
        admin_uid = access.create_account(conn, "adm_pg", "AdminPass_12345678!", [("evp", "prod")])
        tok = access.login(conn, "adm_pg", "AdminPass_12345678!")["access_token"]

        # 写入 130 条事件（超过内联上限 100）和 75 条提交记录
        base_t = now - timedelta(seconds=200)
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": f"ev_pg_{i:04d}",
                    "crawl_run_id": "cr_pg_001",
                    "execution_id": eid,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": f"1:control:{i:08d}",
                    "occurred_at": base_t + timedelta(seconds=i),
                    "observed_at": base_t + timedelta(seconds=i),
                    "payload": {
                        "status": "running",
                        "activation_stage": "activated",
                        "termination_unverified": False,
                        "launch_pending": False,
                    },
                }
                for i in range(130)
            ],
        )
        conn.execute(
            delivery_commit.insert(),
            [
                {
                    "crawl_run_id": "cr_pg_001",
                    "sink_id": "main_sink",
                    "commit_id": f"{i:032x}",
                    "evidence": commits.commit_evidence(_commit_row(runtime_id, i), "1"),
                }
                for i in range(1, 76)
            ],
        )

    with patch("strider_console.api.platform_engine", return_value=console_engine):
        client = create_app().test_client()
    headers = {"Authorization": f"Bearer {tok}"}

    # 1. 详情接口只返回有界 100 条事件，并附带总数与截断标识
    det = client.get("/api/v1/runs/cr_pg_001", headers=headers).get_json()
    assert det["events_total"] == 130
    assert det["events_truncated"] is True
    assert len(det["events"]) == 100
    assert det["events_next_cursor"]

    # 2. 事件游标分页无重无漏读完 130 条
    all_ev = []
    cur = None
    while True:
        q = "limit=40" + (f"&cursor={cur}" if cur else "")
        res = client.get(f"/api/v1/runs/cr_pg_001/events?{q}", headers=headers)
        assert res.status_code == 200
        body = res.get_json()
        assert body["total_count"] == 130
        all_ev.extend(body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert len(all_ev) == 130
    assert client.get("/api/v1/runs/cr_pg_001/events?cursor=invalid!", headers=headers).status_code == 400

    # 3. 提交明细游标分页无重无漏读完 75 条
    all_cids = []
    cur = None
    while True:
        q = "sink_id=main_sink&limit=30" + (f"&cursor={cur}" if cur else "")
        res = client.get(f"/api/v1/runs/cr_pg_001/commits?{q}", headers=headers)
        assert res.status_code == 200
        body = res.get_json()
        assert body["total_count"] == 75
        all_cids.extend(item["commit_id"] for item in body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert len(all_cids) == 75 and len(set(all_cids)) == 75


def test_lazy_archive_and_guarded_evidence_pruning(console_engine):
    old = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=60)
    with console_engine.begin() as conn:
        # 1. 验证 Archive 懒加载 assessment 去重与顺序编号
        _, eid_a, cid_a = _seed_run(conn, run_id="cr_pr_ok", created_at=old)
        worker_a = conn.execute(sa.select(execution).where(execution.c.id == eid_a)).one()
        arch = Archive(conn, worker_a, 1)
        arch.add("assessment", {"acceptance_status": "PENDING", "settled": False})
        arch.add("assessment", {"acceptance_status": "PENDING", "settled": False})  # 重复应跳过
        arch.add("assessment", {"acceptance_status": "PASSED", "settled": True})
        assert not dict.__contains__(arch.events, "assessment")  # 写入未触发全量加载
        assert len(arch.events["assessment"]) == 2

        # 2. 验证受控清理守卫：只清理已安全完结的 cr_pr_ok，保留持锁/转人工/待运维的运行
        _, eid_claim, cid_claim = _seed_run(conn, run_id="cr_pr_claim", created_at=old)
        _, eid_man, cid_man = _seed_run(conn, run_id="cr_pr_manual", created_at=old)
        _, eid_op, cid_op = _seed_run(conn, run_id="cr_pr_op", created_at=old)
        acc_id = access.create_account(conn, "op_prune", "OperPass_123456789!")

        for rid, cid in (
            ("cr_pr_ok", cid_a),
            ("cr_pr_claim", cid_claim),
            ("cr_pr_manual", cid_man),
            ("cr_pr_op", cid_op),
        ):
            conn.execute(
                delivery_commit.insert().values(
                    crawl_run_id=rid,
                    sink_id="main_sink",
                    commit_id=f"{1:032x}",
                    evidence=commits.commit_evidence(_commit_row(cid, 1), "1"),
                )
            )
            conn.execute(
                delivery_summary.insert().values(
                    crawl_run_id=rid,
                    sink_id="main_sink",
                    scope="run",
                    revision=1,
                    summary={"commit_count": 1},
                    basis={"receipt_count": 1},
                    created_at=old,
                )
            )

        # cr_pr_claim 仍持有资源占用
        conn.execute(
            resource_claim.insert().values(
                resource_key='["mysql","s1","db1","t1"]', crawl_run_id="cr_pr_claim", generation=1
            )
        )
        # cr_pr_manual 处于未结案人工核对
        conn.execute(
            run_event.insert().values(
                id="ev_man_1",
                crawl_run_id="cr_pr_manual",
                execution_id=eid_man,
                source="manual",
                owner_epoch=1,
                event_key="1:manual:00000000",
                occurred_at=old,
                payload={"reason": "retention_elapsed"},
            )
        )
        # cr_pr_op 有待执行运维工单
        conn.execute(
            run_operation.insert().values(
                id="op_pend_1",
                crawl_run_id="cr_pr_op",
                execution_id=eid_op,
                account_id=acc_id,
                kind="manual_review",
                request_key="rk_pend_1",
                state="PENDING",
            )
        )

        report = commits.prune_settled_evidence(conn, older_than_days=30, batch_limit=50)
        assert report == {"pruned_runs": 1, "pruned_commits": 1}

        remaining = set(conn.scalars(sa.select(delivery_commit.c.crawl_run_id)).all())
        assert remaining == {"cr_pr_claim", "cr_pr_manual", "cr_pr_op"}
        # 审计摘要行仍完整保留
        assert conn.scalar(
            sa.select(sa.func.count())
            .select_from(delivery_summary)
            .where(delivery_summary.c.crawl_run_id == "cr_pr_ok")
        ) == 1
