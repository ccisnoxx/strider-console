"""最终验收专项测试：
1. 证据分页与增量封口边界（正/反向事件游标、同时间戳平局、来源过滤、含冒号 sink_id、跨 sink 游标拒绝、
   增量冲突、空源封口、父子运行与非终态清理守卫）。
2. 资源锁全向跨模式互斥矩阵（整表阻断分区/并发、异列分区互斥、表名前缀防碰撞、同作业 job_overlap、
   释放后再申请跨模式切换）。
3. 细粒度锁叠加真实 Redis 重启与旧备份回档的故障恢复、代次继承防旧释放单、以及人工核对工单有界查询与结案。
"""

import json
import shutil
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import sqlalchemy as sa
from strider.control import RunRecord, RunStatus
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.redis_identity import ensure_redis_identity, read_redis_identity
from strider_console.api import create_app
from strider_console.dispatcher.manual_review import process_manual_review
from strider_console.dispatcher.recovery import process_recovery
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
from strider_console.services import (
    access,
    commits,
    details,
    manual_review,
    publications,
    releases,
    resources,
    schedules,
    triggers,
)
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.test_evidence_incremental_pagination import _commit_row, _seed_run
from tests.test_resource_lock_policies import _register_project


def test_event_pagination_forward_backward_tiebreak_source_and_auth(console_engine):
    now = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        _, eid_exact, _ = _seed_run(conn, run_id="cr_ev_100", created_at=now)
        _, eid_over, _ = _seed_run(conn, run_id="cr_ev_130", created_at=now)
        _, eid_empty, _ = _seed_run(conn, run_id="cr_ev_000", created_at=now)

        access.create_account(conn, "adm_ev_b", "AdminPass_12345678!", [("evp", "prod")])
        tok = access.login(conn, "adm_ev_b", "AdminPass_12345678!")["access_token"]
        access.create_account(conn, "other_user", "OtherPass_12345678!")
        other_tok = access.login(conn, "other_user", "OtherPass_12345678!")["access_token"]

        # 恰好 100 条事件：不截断，无 before_cursor，但提供 next_cursor 供增量尾随
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": f"ev_e100_{i:04d}",
                    "crawl_run_id": "cr_ev_100",
                    "execution_id": eid_exact,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": f"1:control:{i:08d}",
                    "occurred_at": now + timedelta(seconds=i),
                    "observed_at": now + timedelta(seconds=i),
                    "payload": {
                        "status": "running",
                        "activation_stage": "activated",
                        "termination_unverified": False,
                        "launch_pending": False,
                    },
                }
                for i in range(100)
            ],
        )

        # 130 条事件：前 20 条故意共用完全相同的 observed_at，检验 (observed_at, event_key, id) 平局稳定排序；
        # 混入 assessment 来源测试 source 过滤。
        same_ts = now - timedelta(seconds=500)
        rows_130 = []
        for i in range(130):
            ts = same_ts if i < 20 else same_ts + timedelta(seconds=i)
            is_assess = i % 10 == 0
            rows_130.append(
                {
                    "id": f"ev_e130_{i:04d}",
                    "crawl_run_id": "cr_ev_130",
                    "execution_id": eid_over,
                    "source": "assessment" if is_assess else "control",
                    "owner_epoch": 1,
                    "event_key": f"1:{'assessment' if is_assess else 'control'}:{i:08d}",
                    "occurred_at": ts,
                    "observed_at": ts,
                    "payload": (
                        {"acceptance_status": "PENDING", "settled": False}
                        if is_assess
                        else {
                            "status": "running",
                            "activation_stage": "activated",
                            "termination_unverified": False,
                            "launch_pending": False,
                        }
                    ),
                }
            )
        conn.execute(run_event.insert(), rows_130)

    with patch("strider_console.api.platform_engine", return_value=console_engine):
        client = create_app().test_client()
    headers = {"Authorization": f"Bearer {tok}"}
    other_headers = {"Authorization": f"Bearer {other_tok}"}

    # 1. 空事件运行与恰好 100 条事件边界
    det_empty = client.get("/api/v1/runs/cr_ev_000", headers=headers).get_json()
    assert det_empty["events_total"] == 0
    assert det_empty["events_truncated"] is False
    assert det_empty["events_before_cursor"] is None
    assert det_empty["events_next_cursor"] is None
    empty_page = client.get("/api/v1/runs/cr_ev_000/events", headers=headers).get_json()
    assert empty_page == {
        "items": [],
        "next_cursor": None,
        "has_more": False,
        "total_count": 0,
        "direction": "asc",
    }

    det_100 = client.get("/api/v1/runs/cr_ev_100", headers=headers).get_json()
    assert det_100["events_total"] == 100
    assert det_100["events_truncated"] is False
    assert det_100["events_before_cursor"] is None
    assert det_100["events_next_cursor"]

    # 2. 130 条事件：利用 events_before_cursor + direction=desc 精准回翻截断的前 30 条，无重无漏！
    det_130 = client.get("/api/v1/runs/cr_ev_130", headers=headers).get_json()
    assert det_130["events_total"] == 130
    assert det_130["events_truncated"] is True
    assert len(det_130["events"]) == 100
    assert det_130["events_before_cursor"]
    assert det_130["events_next_cursor"]

    older_desc = []
    cur = det_130["events_before_cursor"]
    while True:
        res = client.get(
            f"/api/v1/runs/cr_ev_130/events?direction=desc&limit=11&cursor={cur}",
            headers=headers,
        )
        assert res.status_code == 200
        body = res.get_json()
        assert body["direction"] == "desc"
        assert body["total_count"] == 130
        older_desc.extend(body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert len(older_desc) == 30
    combined = list(reversed(older_desc)) + det_130["events"]
    assert len(combined) == 130

    # 与正向全量分页逐条完全一致（含前 20 条相同时间戳平局）
    forward_all = []
    cur = None
    while True:
        q = "limit=13" + (f"&cursor={cur}" if cur else "")
        res = client.get(f"/api/v1/runs/cr_ev_130/events?{q}", headers=headers)
        assert res.status_code == 200
        body = res.get_json()
        forward_all.extend(body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert forward_all == combined

    # 3. 追加 3 条新事件后，使用 detail 返回的 events_next_cursor 正向尾随只读到新增 3 条（零重复）
    with console_engine.begin() as conn:
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": f"ev_e130_{i:04d}",
                    "crawl_run_id": "cr_ev_130",
                    "execution_id": eid_over,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": f"1:control:{i:08d}",
                    "occurred_at": same_ts + timedelta(seconds=i),
                    "observed_at": same_ts + timedelta(seconds=i),
                    "payload": {
                        "status": "succeeded",
                        "activation_stage": "activated",
                        "termination_unverified": False,
                        "launch_pending": False,
                    },
                }
                for i in range(130, 133)
            ],
        )
    tail = client.get(
        f"/api/v1/runs/cr_ev_130/events?cursor={det_130['events_next_cursor']}&limit=10",
        headers=headers,
    )
    assert tail.status_code == 200
    tail_body = tail.get_json()
    assert len(tail_body["items"]) == 3
    assert all(item["status"] == "succeeded" for item in tail_body["items"])
    assert tail_body["has_more"] is False

    # 4. source 过滤（13 条 assessment）
    assess_items = []
    cur = None
    while True:
        q = "source=assessment&limit=5" + (f"&cursor={cur}" if cur else "")
        body = client.get(f"/api/v1/runs/cr_ev_130/events?{q}", headers=headers).get_json()
        assert body["total_count"] == 13
        assess_items.extend(body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert len(assess_items) == 13
    assert all(i["source"] == "assessment" for i in assess_items)

    # 5. 参数与鉴权边界校验（跨项目无权限返回 404 不泄露存在性，未认证返回 401）
    for bad_q in ("limit=0", "limit=201", "direction=sideways", "source=", "cursor=", "foo=bar"):
        assert client.get(f"/api/v1/runs/cr_ev_130/events?{bad_q}", headers=headers).status_code == 400
    assert client.get("/api/v1/runs/cr_ev_130/events").status_code == 401
    assert client.get("/api/v1/runs/cr_ev_130/events", headers=other_headers).status_code == 404
    assert client.get("/api/v1/runs/cr_missing_999/events", headers=headers).status_code == 404


def test_commit_pagination_colon_sink_cross_sink_conflict_and_child_prune_guards(console_engine):
    old = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=60)
    with console_engine.begin() as conn:
        snap, _, runtime_id = _seed_run(conn, run_id="cr_cm_001", created_at=old)
        access.create_account(conn, "adm_cm_b", "AdminPass_12345678!", [("evp", "prod")])
        tok = access.login(conn, "adm_cm_b", "AdminPass_12345678!")["access_token"]

        # 两个带冒号的 sink_id（符合 SINK_ID_RE），验证 rsplit(":", 1) 与跨 sink 游标拦截
        rows = []
        for idx in range(1, 13):
            rows.append(
                {
                    "crawl_run_id": "cr_cm_001",
                    "sink_id": "catalog:products",
                    "commit_id": f"{idx:032x}",
                    "evidence": commits.commit_evidence(_commit_row(runtime_id, idx), "1"),
                }
            )
        for idx in range(1, 9):
            rows.append(
                {
                    "crawl_run_id": "cr_cm_001",
                    "sink_id": "catalog:prices",
                    "commit_id": f"{idx + 100:032x}",
                    "evidence": commits.commit_evidence(_commit_row(runtime_id, idx + 100), "1"),
                }
            )
        conn.execute(delivery_commit.insert(), rows)

        # 增量模式冲突检测 + 空源封口 + 缺少 seal 护栏
        snap_inc, _, rt_inc = _seed_run(conn, run_id="cr_cm_inc", created_at=old)
        r1 = _commit_row(rt_inc, 1, inserted=1)
        r2_conflict = _commit_row(rt_inc, 1, inserted=5)
        r2_conflict["committed_count"] = 5
        r2_conflict["receipt_reserved_count"] = 5
        r2_conflict["affected_rows"] = 5
        receipts = Counter({("req_1", 1): 1})
        commits.summarize(
            conn,
            snap_inc,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": [r1],
                    "incremental": True,
                    "seal": {
                        "source_count": 1,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r1["commit_id"],
                        "has_more": False,
                    },
                }
            },
            persist=True,
        )
        # 同一 commit_id 载荷变化 -> 必须报 commit_conflict 且不可 complete
        conf_sum = commits.summarize(
            conn,
            snap_inc,
            {
                "main_sink": {
                    "receipts": receipts,
                    "commits": [r2_conflict],
                    "incremental": True,
                    "seal": {
                        "source_count": 1,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r1["commit_id"],
                        "has_more": False,
                    },
                }
            },
            persist=True,
        )[0]
        assert "commit_conflict" in conf_sum["coverage"]["gaps"]
        assert conf_sum["coverage"]["conflict_count"] == 1
        assert conf_sum["coverage"]["conflicting_ids"] == [r1["commit_id"]]
        assert conf_sum["coverage"]["complete"] is False

        # 缺失 seal 对象 -> 报 evidence_scan_incomplete
        no_seal = commits.summarize(
            conn,
            snap_inc,
            {"main_sink": {"receipts": receipts, "commits": [], "incremental": True}},
            persist=False,
        )[0]
        assert "evidence_scan_incomplete" in no_seal["coverage"]["gaps"]
        assert no_seal["watermark"]["sealed"] is False

        # 清理第 5 道守卫：父运行已过期且自身无占用，但存在持锁子运行 -> 绝不可清理父运行明细
        _, _, rt_parent = _seed_run(conn, run_id="cr_parent_old", created_at=old)
        _, _, rt_child = _seed_run(conn, run_id="cr_child_hold", created_at=old)
        _, _, rt_running = _seed_run(
            conn, run_id="cr_nonterm_old", created_at=old, control_status="running"
        )
        conn.execute(
            crawl_run.update()
            .where(crawl_run.c.id == "cr_child_hold")
            .values(parent_run_id="cr_parent_old")
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key='["mysql","s_p","db_p","t_p"]',
                crawl_run_id="cr_child_hold",
                generation=1,
            )
        )
        for rid, rt in (
            ("cr_parent_old", rt_parent),
            ("cr_nonterm_old", rt_running),
        ):
            conn.execute(
                delivery_commit.insert().values(
                    crawl_run_id=rid,
                    sink_id="main_sink",
                    commit_id=f"{1:032x}",
                    evidence=commits.commit_evidence(_commit_row(rt, 1), "1"),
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

        # cr_cm_001 与 cr_cm_inc 可被清理，但 cr_parent_old（有持锁子运行）与 cr_nonterm_old（非终态）必须保留
        # 先给 cr_cm_001 和 cr_cm_inc 加上占用，专注验证 cr_parent_old 和 cr_nonterm_old
        conn.execute(
            resource_claim.insert().values(
                [
                    {"resource_key": '["job","hold_cm1"]', "crawl_run_id": "cr_cm_001", "generation": 1},
                    {"resource_key": '["job","hold_inc"]', "crawl_run_id": "cr_cm_inc", "generation": 1},
                ]
            )
        )
        assert commits.prune_settled_evidence(conn, older_than_days=30, batch_limit=50) == {
            "pruned_runs": 0,
            "pruned_commits": 0,
        }
        # 释放子运行占用后，父运行即可安全清理，非终态运行依然保留
        conn.execute(
            resource_claim.update()
            .where(resource_claim.c.crawl_run_id == "cr_child_hold")
            .values(crawl_run_id=None)
        )
        assert commits.prune_settled_evidence(conn, older_than_days=30, batch_limit=50) == {
            "pruned_runs": 1,
            "pruned_commits": 1,
        }
        remaining = set(conn.scalars(sa.select(delivery_commit.c.crawl_run_id)).all())
        assert "cr_parent_old" not in remaining
        assert "cr_nonterm_old" in remaining
        assert (
            conn.scalar(
                sa.select(sa.func.count())
                .select_from(delivery_summary)
                .where(delivery_summary.c.crawl_run_id == "cr_parent_old")
            )
            == 1
        )

    with patch("strider_console.api.platform_engine", return_value=console_engine):
        client = create_app().test_client()
    headers = {"Authorization": f"Bearer {tok}"}

    # 无过滤跨多 sink 分页（共 20 条，含冒号 sink_id）
    all_pairs = []
    cur = None
    while True:
        q = "limit=7" + (f"&cursor={cur}" if cur else "")
        res = client.get(f"/api/v1/runs/cr_cm_001/commits?{q}", headers=headers)
        assert res.status_code == 200
        body = res.get_json()
        assert body["total_count"] == 20
        all_pairs.extend((it["sink_id"], it["commit_id"]) for it in body["items"])
        cur = body["next_cursor"]
        if not body["has_more"]:
            break
    assert len(all_pairs) == 20 and len(set(all_pairs)) == 20
    assert all_pairs == sorted(all_pairs)

    # 带冒号 sink_id 过滤分页，并验证把 catalog:products 的游标误传给 catalog:prices 时返回 400
    p1 = client.get(
        "/api/v1/runs/cr_cm_001/commits?sink_id=catalog:products&limit=5", headers=headers
    ).get_json()
    assert p1["total_count"] == 12 and p1["has_more"] is True
    assert p1["next_cursor"].startswith("catalog:products:")
    cross = client.get(
        f"/api/v1/runs/cr_cm_001/commits?sink_id=catalog:prices&cursor={p1['next_cursor']}",
        headers=headers,
    )
    assert cross.status_code == 400 and cross.get_json() == {"error": "invalid_cursor"}

    for bad_q in ("limit=0", "limit=201", "sink_id=", "cursor=", "cursor=nocolon"):
        assert client.get(f"/api/v1/runs/cr_cm_001/commits?{bad_q}", headers=headers).status_code == 400


def test_resource_lock_full_cross_mode_matrix_prefix_isolation_and_release(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("lock_matrix_biz")

    shard_param = (
        "        shard_id:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 16\n"
        "          default: 1\n"
    )
    region_param = (
        "        region_id:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 1\n"
    )

    p_excl = _register_project(
        console_engine, pub_root, biz_redis, project_id="mx_excl", entry="e_excl", table="orders"
    )
    p_excl_arch = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="mx_arch",
        entry="e_arch",
        table="orders_archive",
    )
    p_part_shard = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="mx_part_s",
        entry="e_part_s",
        table="orders",
        resources_yaml="    resources:\n      sink_lock: partition_mutex\n      partition_param: shard_id\n      partition_column: shard_id\n",
        extra_params=shard_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "shard_id", "unique_constraint": True},
    )
    p_part_region = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="mx_part_r",
        entry="e_part_r",
        table="orders",
        resources_yaml="    resources:\n      sink_lock: partition_mutex\n      partition_param: region_id\n      partition_column: region_id\n",
        extra_params=region_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "region_id", "unique_constraint": True},
    )
    p_conc_a = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="mx_conc_a",
        entry="e_conc_a",
        table="orders",
        resources_yaml="    resources:\n      sink_lock: concurrent_write\n      write_policy: upsert\n",
        sink_isolation={"mode": "concurrent_write", "write_policy": "upsert", "idempotent": True},
    )
    p_conc_b = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="mx_conc_b",
        entry="e_conc_b",
        table="orders",
        resources_yaml="    resources:\n      sink_lock: concurrent_write\n      write_policy: upsert\n",
        sink_isolation={"mode": "concurrent_write", "write_policy": "upsert", "idempotent": True},
    )

    with console_engine.begin() as conn:
        j_excl, _ = schedules.create_job(
            conn, p_excl["op_sess"], {"project_id": "mx_excl", "environment": "prod", "entry": "e_excl", "expected_default_revision": 1}
        )
        j_arch, _ = schedules.create_job(
            conn, p_excl_arch["op_sess"], {"project_id": "mx_arch", "environment": "prod", "entry": "e_arch", "expected_default_revision": 1}
        )
        j_shard1, _ = schedules.create_job(
            conn, p_part_shard["op_sess"], {"project_id": "mx_part_s", "environment": "prod", "entry": "e_part_s", "expected_default_revision": 1, "parameters": {"shard_id": 1}}
        )
        j_region1, _ = schedules.create_job(
            conn, p_part_region["op_sess"], {"project_id": "mx_part_r", "environment": "prod", "entry": "e_part_r", "expected_default_revision": 1, "parameters": {"region_id": 1}}
        )
        j_conc_a, _ = schedules.create_job(
            conn, p_conc_a["op_sess"], {"project_id": "mx_conc_a", "environment": "prod", "entry": "e_conc_a", "expected_default_revision": 1}
        )
        j_conc_b, _ = schedules.create_job(
            conn, p_conc_b["op_sess"], {"project_id": "mx_conc_b", "environment": "prod", "entry": "e_conc_b", "expected_default_revision": 1}
        )

    def _release_run(run_id: str):
        with console_engine.begin() as conn:
            eid = conn.scalar(sa.select(execution.c.id).where(execution.c.crawl_run_id == run_id))
            orig = resources.original_claims(conn, eid)
            released = resources.release_claims(conn, run_id, orig)
            assert set(released) == set(orig)

    # 阶段 1：整表独占活跃 -> 阻断同表分区锁、同表并发锁，但不阻断前缀相似表 orders_archive；同作业重入保持 job_overlap
    r_excl = triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m1-excl", {})
    assert r_excl["decision"] == "ACCEPTED"
    r_excl_ov = triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m1-excl-ov", {})
    assert r_excl_ov["decision"] == "SKIPPED" and r_excl_ov["reason"] == "job_overlap"
    r_arch = triggers.submit(console_engine, p_excl_arch["op_sess"], j_arch["job_id"], "m1-arch", {})
    assert r_arch["decision"] == "ACCEPTED"
    assert triggers.submit(console_engine, p_part_shard["op_sess"], j_shard1["job_id"], "m1-ps", {})["reason"] == "resource_busy"
    assert triggers.submit(console_engine, p_conc_a["op_sess"], j_conc_a["job_id"], "m1-ca", {})["reason"] == "resource_busy"
    _release_run(r_excl["crawl_run_id"])
    _release_run(r_arch["crawl_run_id"])

    # 阶段 2：分区锁（shard_id）活跃 -> 阻断同表异列分区（region_id）、并发写入与整表独占
    r_ps = triggers.submit(console_engine, p_part_shard["op_sess"], j_shard1["job_id"], "m2-ps", {})
    assert r_ps["decision"] == "ACCEPTED"
    assert triggers.submit(console_engine, p_part_region["op_sess"], j_region1["job_id"], "m2-pr", {})["reason"] == "resource_busy"
    assert triggers.submit(console_engine, p_conc_a["op_sess"], j_conc_a["job_id"], "m2-ca", {})["reason"] == "resource_busy"
    assert triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m2-excl", {})["reason"] == "resource_busy"
    _release_run(r_ps["crawl_run_id"])

    # 阶段 3：并发写入活跃 -> 允许另一作业并发写入，同作业重入报 job_overlap，且阻断分区锁与整表独占
    r_ca = triggers.submit(console_engine, p_conc_a["op_sess"], j_conc_a["job_id"], "m3-ca", {})
    r_cb = triggers.submit(console_engine, p_conc_b["op_sess"], j_conc_b["job_id"], "m3-cb", {})
    assert r_ca["decision"] == "ACCEPTED" and r_cb["decision"] == "ACCEPTED"
    r_ca_ov = triggers.submit(console_engine, p_conc_a["op_sess"], j_conc_a["job_id"], "m3-ca-ov", {})
    assert r_ca_ov["decision"] == "SKIPPED" and r_ca_ov["reason"] == "job_overlap"
    assert triggers.submit(console_engine, p_part_shard["op_sess"], j_shard1["job_id"], "m3-ps", {})["reason"] == "resource_busy"
    assert triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m3-excl", {})["reason"] == "resource_busy"
    _release_run(r_ca["crawl_run_id"])
    # 只释放一个并发写入时，另一并发写入仍应继续阻断整表与分区锁
    assert triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m3-excl-half", {})["reason"] == "resource_busy"
    _release_run(r_cb["crawl_run_id"])

    # 全部释放后整表独占可再次受理
    r_excl2 = triggers.submit(console_engine, p_excl["op_sess"], j_excl["job_id"], "m4-excl", {})
    assert r_excl2["decision"] == "ACCEPTED"


def test_fault_recovery_with_partition_lock_redis_restart_and_manual_closure(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """验证细粒度分区锁 + 真实 Redis 重启恢复（代次继承）+ 旧 RDB 回档阻断 + 人工核对受控结案全链路。"""
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("fault_rec_biz")

    with biz_redis.client() as r:
        ident0 = ensure_redis_identity(r, "ds_fault_rec", generation=1)
    # 留存一份空白早期的 RDB 备份（用于后续模拟旧备份回档丢失已完成记录）
    old_rdb_backup = tmp_path / "old_dump.rdb"
    shutil.copyfile(biz_redis.save_rdb(), old_rdb_backup)

    manifest_text = (
        "apiVersion: strider.console/v1\n"
        "project: rec_part\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        "  - name: sync_part\n"
        "    kind: Spider\n"
        "    factory: rec_part.workers:build_sync\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      modes:\n"
        "        - checkpoint\n"
        "    resources:\n"
        "      sink_lock: partition_mutex\n"
        "      partition_param: shard_id\n"
        "      partition_column: shard_id\n"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        shard_id:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 1\n"
    )
    digest = "sha256:" + "a" * 64
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident0.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_rec_srv", "db": "rec_db"},
    }
    artifacts = {
        "rel_rec_1": {
            "repository": "https://example.com/rec_part.git",
            "git_ref": "refs/heads/main",
            "git_sha": "7" * 40,
            "image_digest": digest,
            "image_id": digest,
            "source_digest": digest,
            "lock_digest": digest,
            "python_version": "3.12.11",
            "framework_version": CURRENT_STRIDER_VERSION,
            "manifest": manifest_text,
            "registry": {"sync_part": "rec_part.workers:build_sync"},
            "passed": True,
        }
    }
    targets = {
        "dep_rec_1": {
            "project_id": "rec_part",
            "environment": "prod",
            "release_id": "rel_rec_1",
            "pool": "default",
            "control_ref": "ctrl_rec",
            "config_revision": "c1",
            "binding_revision": "b1",
            "bindings": bindings,
        }
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets), encoding="utf-8")
    ver = publications._artifact("rel_rec_1", artifacts["rel_rec_1"], "rec_part", artifacts["rel_rec_1"]["repository"])
    plan = publications._target("dep_rec_1", targets["dep_rec_1"], ver, "prod")
    proof = publications.identity(plan, ver)
    checks = {
        "entries": {"sync_part": "Spider"},
        "queue_governance": observed_governance("sync_part"),
        "image_id": digest,
        "python": "3.12.11",
        "strider": CURRENT_STRIDER_VERSION,
        "registry_digest": request_digest(artifacts["rel_rec_1"]["registry"]),
        "bindings": bindings,
        "redis_generations": {"app_redis": 1},
        "redis_process_ids": {"app_redis": ident0.process_run_id},
        "pipeline": "rec_sink",
        "delivery": ["transactional"],
        "sink_targets": {"rec_sink": "orders_rec"},
        "sink_isolation": {
            "rec_sink": {"mode": "partition_mutex", "partition_column": "shard_id", "unique_constraint": True}
        },
        "recovery": {
            "sync_part": {
                "modes": ["checkpoint"],
                "plan": {"binding_id": "b_rec", "snapshot_id": "s_rec", "seed_count": 4},
            }
        },
        "strict": True,
        "preflight_pids": {"sync_part": 5001},
    }
    live_dir = pub_root / "live" / "dep_rec_1"
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps({"identity": proof, "observed_at": int(time.time()), "capacity": 4, "checks": checks, "error": None}),
        encoding="utf-8",
    )

    with console_engine.begin() as conn:
        conn.execute(project.insert().values(id="rec_part", repository="https://example.com/rec_part.git"))
        access.create_account(conn, "adm_rec", "AdminPass_12345678!", [("rec_part", "prod")])
        op_uid = access.create_account(conn, "op_rec", "OperPass_123456789!")
        adm_tok = access.login(conn, "adm_rec", "AdminPass_12345678!")["access_token"]
        access.set_role(
            conn, access.authenticate(conn, f"Bearer {adm_tok}", "member.grant"), "rec_part", "prod", op_uid, "operator"
        )
        op_tok = access.login(conn, "op_rec", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "run.start")
        assert releases.publish(conn, op_sess, "release.create", {"environment": "prod", "artifact_id": "rel_rec_1"}, project_id="rec_part")[1] == 201
        assert releases.publish(conn, op_sess, "deployment.create", {"environment": "prod", "release_id": "rel_rec_1", "target_id": "dep_rec_1"})[1] == 201
        assert releases.publish(conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id="dep_rec_1")[1] == 200

        j1, _ = schedules.create_job(
            conn,
            op_sess,
            {
                "project_id": "rec_part",
                "environment": "prod",
                "entry": "sync_part",
                "expected_default_revision": 1,
                "recovery_mode": "checkpoint",
                "parameters": {"shard_id": 1},
            },
        )
        j2, _ = schedules.create_job(
            conn,
            op_sess,
            {
                "project_id": "rec_part",
                "environment": "prod",
                "entry": "sync_part",
                "expected_default_revision": 1,
                "recovery_mode": "checkpoint",
                "parameters": {"shard_id": 2},
            },
        )

    # 1. 启动 shard 1 并模拟中断（退出已核实、释放计算槽，但保留分区锁与业务队列占用）
    r1 = triggers.submit(console_engine, op_sess, j1["job_id"], "rec-s1", {})
    assert r1["decision"] == "ACCEPTED"
    run_id = r1["crawl_run_id"]
    with console_engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        w1 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()
        st1 = conn.execute(
            sa.select(dispatch_outbox).where(dispatch_outbox.c.execution_id == w1.id, dispatch_outbox.c.action == "START")
        ).one()
        orig_claims_1 = resources.original_claims(conn, w1.id)
        part_key = resources.mysql_partition_key("mysql_rec_srv", "rec_db", "orders_rec", "shard_id", 1)
        assert orig_claims_1[part_key] == 1

        # 模拟进程被 SIGTERM 中断并已核实退出，同时写入 1 条已提交请求及控制/退出归档事件
        conn.execute(
            dispatch_outbox.update().where(dispatch_outbox.c.id == st1.id).values(phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == w1.id)
            .values(
                control_status="stopped",
                exit_status="VERIFIED",
                exit_code=15,
                owner_epoch=1,
                evidence_status="INCOMPLETE",
            )
        )
        # 释放计算槽，保留分区与业务队列占用
        resources.release_claims(conn, run_id, {resources.job_slot(j1["job_id"]): orig_claims_1[resources.job_slot(j1["job_id"])]})
        now = datetime.now(UTC).replace(tzinfo=None)
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": "ev_rec_ctrl",
                    "crawl_run_id": run_id,
                    "execution_id": w1.id,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": "1:control:00000000",
                    "occurred_at": now,
                    "observed_at": now,
                    "payload": {
                        "status": "stopped",
                        "activation_stage": "activated",
                        "identity": {"pid": 9001},
                        "seeds": {"cursor": 1, "complete": False},
                        "exit_code": 15,
                        "launch_pending": False,
                        "termination_unverified": False,
                    },
                },
                {
                    "id": "ev_rec_exit",
                    "crawl_run_id": run_id,
                    "execution_id": w1.id,
                    "source": "exit",
                    "owner_epoch": 1,
                    "event_key": "1:exit:00000000",
                    "occurred_at": now,
                    "observed_at": now,
                    "payload": {"exit_code": 15, "source": "local"},
                },
            ],
        )

    # 在真实业务 Redis 写入已完成请求 1 条，并执行真实 redis-server 重启（run_id 变化但数据完整）
    ns = f"sync_part:{snap['runtime_run_id']}"
    with biz_redis.client() as r:
        q = RedisLeaseQueue(ns, redis_client=r)
        r.zadd(q.key_completed, {"req_1": time.time()})
        r.mset({q.key_eviction_baseline: 1, q.key_tombstone_evictions: 0})
    biz_redis.stop(save=True)
    biz_redis.start()
    with biz_redis.client() as r:
        ident_after_restart = read_redis_identity(r)
    assert ident_after_restart.dataset_id == ident0.dataset_id
    assert ident_after_restart.generation == 1
    assert ident_after_restart.process_run_id != ident0.process_run_id

    # 2. 构造可信控制桩与业务结算桩，执行 checkpoint 恢复：
    #    应通过 Redis 重启校验、继承并换代分区锁（1 -> 2），且不阻塞异分区 shard 2！
    rec_row = {
        "run_id": snap["runtime_run_id"],
        "sink_id": "rec_sink",
        "target_table": "orders_rec",
        "evidence_source": "sink_commit",
        "first_receipt_id": 1, "statement_count": 1, "statement_sizes": [1],
        "ok": True,
        "status": "committed",
        "write_policy": "strict",
        "commit_id": "1" * 32,
        "request_id": "req_1",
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
    fake_record = RunRecord(
        run_id=w1.control_run_id,
        spider_name="sync_part",
        status=RunStatus.STOPPED,
        owner_epoch=1,
        seed_cursor=1, seed_verified=1, seed_generation="g", seed_dataset="data",
        seed_complete=False,
    )

    class _FakeControl:
        def __init__(self, endpoint):
            self.routes = {"dep_rec_1": {"business": {"redis": endpoint}}}

        def bind(self, snapshot, *, sending=False):
            return SimpleNamespace(
                get_run=lambda cid: fake_record,
                store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
            )

        def _checked(self, record, snapshot, digest, action):
            return {
                "status": "stopped",
                "owner_epoch": 1,
                "observation": {
                    "activation_stage": "activated",
                    "identity": {"pid": 9001},
                    "seeds": {"cursor": 1, "complete": False},
                    "exit_code": 15,
                    "exit_proof": {"exit_code": 15, "source": "local", "observed_at": time.time()},
                    "launch_pending": False,
                    "termination_unverified": False,
                    "finished_at": time.time(),
                    "receipt": None,
                },
            }

        def observe(self, service, snapshot, digest, *, sending=False):
            return self._checked(fake_record, snapshot, digest, "lookup")

        def inspect_settlement(self, snapshot, result):
            from strider_console.adapters.strider.evidence import _inventory

            inv, gaps = _inventory(biz_redis.endpoint, snapshot, admission=False)
            return {"inventory": inv, "check": None, "gaps": gaps}

    def _fake_settlement(route, snapshot, *, tasks_only=False, admission=False, seed_prefix=None, seed_intent=None):
        from tests.fixtures_settlement import redis_only_inventory

        inv, gaps = redis_only_inventory(biz_redis.endpoint, snapshot, admission=admission)
        return {
            "inventory": inv,
            "gaps": gaps,
            "check": {
                "tasks": None,
                "inputs": {"rec_sink": {"receipts": Counter({("req_1", 1): 1}), "commits": [rec_row]}},
                "failures": [],
                "gaps": [],
            },
        }

    ctrl = _FakeControl(biz_redis.endpoint)
    # 控制记录已有投种进度，缺少数据集时即使队列数量吻合，也不能创建后继。
    with console_engine.begin() as conn:
        conn.execute(run_operation.insert().values(
            id="op_no_dataset", crawl_run_id=run_id, execution_id=w1.id, account_id=op_sess.caller,
            session_ref=op_sess.token_hash, kind="recover", request_key="rk_no_dataset", state="PENDING",
        ))
        starts = conn.scalar(sa.select(sa.func.count()).select_from(dispatch_outbox))
    with patch.object(fake_record, "seed_dataset", None):
        process_recovery(console_engine, ctrl)
    with console_engine.connect() as conn:
        denied = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_no_dataset")).one()
        assert (denied.state, denied.reason) == ("REJECTED", "seed_unknown")
        assert conn.scalar(sa.select(sa.func.count()).select_from(execution).where(execution.c.crawl_run_id == run_id)) == 1
        assert conn.scalar(sa.select(sa.func.count()).select_from(dispatch_outbox)) == starts

    with console_engine.begin() as conn:
        conn.execute(
            run_operation.insert().values(
                id="op_rec_1",
                crawl_run_id=run_id,
                execution_id=w1.id,
                account_id=op_sess.caller,
                session_ref=op_sess.token_hash,
                kind="recover",
                request_key="rk_rec_1",
                state="PENDING",
            )
        )
    with patch("strider_console.dispatcher.recovery.settlement", side_effect=_fake_settlement):
        process_recovery(console_engine, ctrl)

    with console_engine.begin() as conn:
        op1 = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_rec_1")).one()
        assert op1.state == "ACCEPTED", op1.reason
        w2_id = op1.response["execution_id"]
        w2 = conn.execute(sa.select(execution).where(execution.c.id == w2_id)).one()
        assert w2.attempt == 2
        assert w2.recovery["resume_from"] == 1
        assert w2.recovery["prior_keys"] == ["req_1"]
        # 分区锁已换代为 generation=2；旧代 release_claims(gen=1) 绝不能误释放！
        assert resources.release_claims(conn, run_id, {part_key: 1}) == {}
        owner_now, gen_now = conn.execute(
            sa.select(resource_claim.c.crawl_run_id, resource_claim.c.generation).where(
                resource_claim.c.resource_key == part_key
            )
        ).one()
        assert (owner_now, gen_now) == (run_id, 2)

    # shard 1 恢复期间，同表异分区 shard 2 仍可正常并发受理！
    r2 = triggers.submit(console_engine, op_sess, j2["job_id"], "rec-s2-concurrent", {})
    assert r2["decision"] == "ACCEPTED"

    # 3. 模拟旧 RDB 回档丢失已完成记录 -> 再次恢复被 queue_unverified 拒绝，随后走人工核对受控结案释放分区锁
    biz_redis.stop(save=False)
    shutil.copyfile(old_rdb_backup, biz_redis.data_dir / "dump.rdb")
    biz_redis.start()

    with console_engine.begin() as conn:
        st2 = conn.execute(
            sa.select(dispatch_outbox).where(dispatch_outbox.c.execution_id == w2_id, dispatch_outbox.c.action == "START")
        ).one()
        conn.execute(dispatch_outbox.update().where(dispatch_outbox.c.id == st2.id).values(phase="CONFIRMED"))
        conn.execute(
            execution.update()
            .where(execution.c.id == w2_id)
            .values(
                control_status="stopped",
                exit_status="VERIFIED",
                exit_code=15,
                owner_epoch=1,
                evidence_status="INCOMPLETE",
            )
        )
        # 写入 120 条历史 assessment 与 1 条 manual，顺便验证 ticket_view 只查最新 1 条 assessment
        now2 = datetime.now(UTC).replace(tzinfo=None)
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": f"ev_rec2_a_{i:04d}",
                    "crawl_run_id": run_id,
                    "execution_id": w2_id,
                    "source": "assessment",
                    "owner_epoch": 1,
                    "event_key": f"2:1:assessment:{i:08d}",
                    "occurred_at": now2 + timedelta(milliseconds=i),
                    "observed_at": now2 + timedelta(milliseconds=i),
                    "payload": {
                        "delivery_status": "unknown",
                        "acceptance_status": "UNKNOWN",
                        "risks": ["queue_evidence_lost"],
                        "conflicts": [],
                        "settled": False,
                    },
                }
                for i in range(120)
            ]
            + [
                {
                    "id": "ev_rec2_ctrl",
                    "crawl_run_id": run_id,
                    "execution_id": w2_id,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": "2:1:control:00000000",
                    "occurred_at": now2,
                    "observed_at": now2,
                    "payload": {
                        "status": "stopped",
                        "activation_stage": "activated",
                        "identity": {"pid": 9001},
                        "seeds": {"cursor": 1, "complete": False},
                        "exit_code": 15,
                        "launch_pending": False,
                        "termination_unverified": False,
                    },
                },
                {
                    "id": "ev_rec2_exit",
                    "crawl_run_id": run_id,
                    "execution_id": w2_id,
                    "source": "exit",
                    "owner_epoch": 1,
                    "event_key": "2:1:exit:00000000",
                    "occurred_at": now2,
                    "observed_at": now2,
                    "payload": {"exit_code": 15, "source": "local"},
                },
                {
                    "id": "ev_rec2_man",
                    "crawl_run_id": run_id,
                    "execution_id": w2_id,
                    "source": "manual",
                    "owner_epoch": 1,
                    "event_key": "2:1:manual:00000000",
                    "occurred_at": now2,
                    "observed_at": now2,
                    "payload": {"reason": "retention_elapsed"},
                },
            ],
        )
        # 释放 attempt 2 的计算槽，再尝试 recover -> 旧 RDB 丢记录必须被 queue_unverified 拒绝！
        orig_claims_2 = resources.original_claims(conn, w2_id)
        resources.release_claims(conn, run_id, {resources.job_slot(j1["job_id"]): orig_claims_2[resources.job_slot(j1["job_id"])]})
        conn.execute(
            run_operation.insert().values(
                id="op_rec_2",
                crawl_run_id=run_id,
                execution_id=w2_id,
                account_id=op_sess.caller,
                session_ref=op_sess.token_hash,
                kind="recover",
                request_key="rk_rec_2",
                state="PENDING",
            )
        )

    fake_record_2 = RunRecord(
        run_id=w2.control_run_id,
        spider_name="sync_part",
        status=RunStatus.STOPPED,
        owner_epoch=1,
        seed_cursor=1, seed_verified=1, seed_generation="g", seed_dataset="data",
        seed_complete=False,
    )
    ctrl.bind = lambda snapshot, sending=False: SimpleNamespace(
        get_run=lambda cid: fake_record_2,
        store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)),
    )
    with patch("strider_console.dispatcher.recovery.settlement", side_effect=_fake_settlement):
        process_recovery(console_engine, ctrl)

    with console_engine.begin() as conn:
        op2 = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_rec_2")).one()
        assert op2.state == "REJECTED" and op2.reason == "queue_unverified"

        # 查人工核对工单：正确识别 sink_partition 占用与 generation=2
        run_row = conn.execute(details.projection().where(crawl_run.c.id == run_id)).one()
        ticket = manual_review.ticket_view(conn, run_row)
        assert ticket["open"] is True
        assert ticket["expected_generations"][part_key] == 2
        assert any(h["kind"] == "sink_partition" and h["generation"] == 2 for h in ticket["held_claims"])

        # 用过期代次提交人工核销 -> 必须被 claim_generation_mismatch 拒绝
        stale_gens = dict(ticket["expected_generations"])
        stale_gens[part_key] = 1
        conn.execute(
            run_operation.insert().values(
                id="op_mr_stale",
                crawl_run_id=run_id,
                execution_id=w2_id,
                account_id=op_sess.caller,
                session_ref=op_sess.token_hash,
                kind="manual_review",
                request_key="rk_mr_stale",
                state="PENDING",
                response={
                    "request": {
                        "execution_id": w2_id,
                        "mode": "release_verified_exit",
                        "reason": "stale attempt",
                        "evidence_ref": "INC-STALE",
                        "expected_owner_epoch": 1,
                        "expected_generations": stale_gens,
                    }
                },
            )
        )
    assert process_manual_review(console_engine, ctrl) is True
    with console_engine.begin() as conn:
        op_stale = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_mr_stale")).one()
        assert op_stale.state == "REJECTED" and op_stale.reason == "claim_generation_mismatch"

        # 用精确原代次提交 release_verified_exit -> 释放分区锁并追加 manual_close，且不伪造 PASSED
        conn.execute(
            run_operation.insert().values(
                id="op_mr_ok",
                crawl_run_id=run_id,
                execution_id=w2_id,
                account_id=op_sess.caller,
                session_ref=op_sess.token_hash,
                kind="manual_review",
                request_key="rk_mr_ok",
                state="PENDING",
                response={
                    "request": {
                        "execution_id": w2_id,
                        "mode": "release_verified_exit",
                        "reason": "old backup verified offline",
                        "evidence_ref": "INC-2026-9001",
                        "expected_owner_epoch": 1,
                        "expected_generations": ticket["expected_generations"],
                    }
                },
            )
        )
    assert process_manual_review(console_engine, ctrl) is True
    with console_engine.begin() as conn:
        op_ok = conn.execute(sa.select(run_operation).where(run_operation.c.id == "op_mr_ok")).one()
        assert op_ok.state == "ACCEPTED" and op_ok.reason == "manual_verified_release"
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run_id)) != "PASSED"
        assert conn.scalar(sa.select(resource_claim.c.crawl_run_id).where(resource_claim.c.resource_key == part_key)) is None

    # 释放后 shard 1 可立即启动新一轮运行！
    r1_next = triggers.submit(console_engine, op_sess, j1["job_id"], "rec-s1-round2", {})
    assert r1_next["decision"] == "ACCEPTED"
