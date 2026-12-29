"""P2 #6 回归测试：可信可冻结的细粒度资源锁策略（exclusive_table / partition_mutex / concurrent_write）。
验证：
1. 无真实隔离证明或非幂等并发策略在清单位/部署登记阶段即被拒绝。
2. partition_mutex 支持同表异分区并发、同分区互斥、与整表独占跨模式互斥，且策略冻结进运行快照。
3. concurrent_write 支持多项目/作业幂等并发写入、与整表/分区互斥，并在结算阶段核验实际 write_policy。
4. TaskSpider 任务源与 BatchSpider 协调器始终保持独占锁，不随目标输出表策略降级。
"""

import json
import time
from collections import Counter

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.manifest import ManifestError, ResourcePolicy, parse_manifest
from strider_console.models import crawl_run, project
from strider_console.services import (
    access,
    commits,
    details,
    publications,
    releases,
    resources,
    schedules,
    triggers,
)
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests.fixtures_release import CURRENT_STRIDER_VERSION


def _manifest_with_resources(project_id: str, entry: str, *, resources_yaml: str = "", extra_params: str = "") -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        f"  - name: {entry}\n"
        "    kind: Spider\n"
        f"    factory: {project_id}.workers:build_{entry}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        f"{resources_yaml}"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        threads:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 2\n"
        f"{extra_params}"
    )


def _register_project(
    engine,
    pub_root,
    biz_redis,
    *,
    project_id: str,
    entry: str,
    table: str,
    resources_yaml: str = "",
    extra_params: str = "",
    sink_isolation: dict | None = None,
    expect_deploy_status: int = 201,
):
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, "ds_lock_shared", generation=1)
    manifest_text = _manifest_with_resources(
        project_id, entry, resources_yaml=resources_yaml, extra_params=extra_params
    )
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    digest = "sha256:" + "e" * 64
    build_id = f"rel_{project_id}_1"
    target_id = f"dep_{project_id}_1"
    sink_id = f"{project_id}_sink"
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_lock_srv", "db": "shared_db"},
    }
    artifacts_path = pub_root / "artifacts.json"
    targets_path = pub_root / "targets.json"
    artifacts = json.loads(artifacts_path.read_text()) if artifacts_path.exists() else {}
    targets = json.loads(targets_path.read_text()) if targets_path.exists() else {}
    artifacts[build_id] = {
        "repository": f"https://example.com/{project_id}.git",
        "git_ref": "refs/heads/main",
        "git_sha": "5" * 40,
        "image_digest": digest,
        "image_id": digest,
        "source_digest": digest,
        "lock_digest": digest,
        "python_version": "3.12.11",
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
        "control_ref": "ctrl_lock",
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "bindings": bindings,
    }
    artifacts_path.write_text(json.dumps(artifacts), encoding="utf-8")
    targets_path.write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "prod")
    proof = publications.identity(plan, ver)

    checks = {
        "entries": {entry: "Spider"},
        "queue_governance": observed_governance(entry),
        "image_id": digest,
        "python": "3.12.11",
        "strider": CURRENT_STRIDER_VERSION,
        "registry_digest": request_digest(registry),
        "bindings": bindings,
        "redis_generations": {"app_redis": 1},
        "redis_process_ids": {"app_redis": ident.process_run_id},
        "pipeline": sink_id,
        "delivery": ["transactional"],
        "sink_targets": {sink_id: table},
        "strict": True,
        "preflight_pids": {entry: 4001},
    }
    if sink_isolation is not None:
        checks["sink_isolation"] = {sink_id: sink_isolation}

    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps({"identity": proof, "observed_at": int(time.time()), "capacity": 8, "checks": checks, "error": None}),
        encoding="utf-8",
    )

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository=artifacts[build_id]["repository"]))
        admin_uid = access.create_account(conn, f"adm_{project_id}", "AdminPass_12345678!", [(project_id, "prod")])
        op_uid = access.create_account(conn, f"op_{project_id}", "OperPass_123456789!")
        adm_tok = access.login(conn, f"adm_{project_id}", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, project_id, "prod", op_uid, "operator")
        op_tok = access.login(conn, f"op_{project_id}", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "run.start")

        _, st = releases.publish(
            conn, op_sess, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
        )
        assert st == 201
        dep_res, dep_st = releases.publish(
            conn,
            op_sess,
            "deployment.create",
            {"environment": "prod", "release_id": build_id, "target_id": target_id},
        )
        assert dep_st == expect_deploy_status, (dep_st, dep_res)
        if dep_st != 201:
            return {"deploy_error": dep_res}
        _, st = releases.publish(
            conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
        )
        assert st == 200
        return {"op_sess": op_sess, "target_id": target_id, "sink_id": sink_id}


def test_manifest_and_deployment_reject_unverified_or_non_idempotent_lock_policies(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    # 1. 清单拒绝未声明的 partition_param
    bad_part = _manifest_with_resources(
        "p_bad1",
        "s1",
        resources_yaml="    resources:\n      sink_lock: partition_mutex\n      partition_param: shard_id\n      partition_column: shard_id\n",
    )
    with pytest.raises(ManifestError, match="partition_param"):
        parse_manifest(bad_part)

    # 2. 清单拒绝 concurrent_write 使用 strict 非幂等策略
    bad_conc = _manifest_with_resources(
        "p_bad2",
        "s2",
        resources_yaml="    resources:\n      sink_lock: concurrent_write\n      write_policy: strict\n",
    )
    with pytest.raises(ManifestError, match="concurrent_write"):
        parse_manifest(bad_conc)

    # 3. 部署登记缺少 sink_isolation 隔离证明时，拒绝降级为 partition_mutex
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("lock_biz_reject")

    shard_param = (
        "        shard_id:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 16\n"
        "          default: 1\n"
    )
    res = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="unver_part",
        entry="part_sync",
        table="shared_orders",
        resources_yaml="    resources:\n      sink_lock: partition_mutex\n      partition_param: shard_id\n      partition_column: shard_id\n",
        extra_params=shard_param,
        sink_isolation=None,
        expect_deploy_status=422,
    )
    assert res["deploy_error"] == {"error": "isolation_unverified"}


def test_partition_mutex_allows_disjoint_shards_and_blocks_overlap_or_exclusive(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("lock_biz_part")

    shard_param = (
        "        shard_id:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 16\n"
        "          default: 1\n"
    )
    part_yaml = (
        "    resources:\n"
        "      sink_lock: partition_mutex\n"
        "      partition_param: shard_id\n"
        "      partition_column: shard_id\n"
    )
    part_iso = {"mode": "partition_mutex", "partition_column": "shard_id", "unique_constraint": True}

    p_part = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="part_proj",
        entry="orders_part",
        table="shared_orders",
        resources_yaml=part_yaml,
        extra_params=shard_param,
        sink_isolation=part_iso,
    )
    p_excl = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="excl_proj",
        entry="orders_excl",
        table="shared_orders",
    )

    with console_engine.begin() as conn:
        job_s1, _ = schedules.create_job(
            conn,
            p_part["op_sess"],
            {
                "project_id": "part_proj",
                "environment": "prod",
                "entry": "orders_part",
                "expected_default_revision": 1,
                "parameters": {"shard_id": 1},
            },
        )
        job_s2, _ = schedules.create_job(
            conn,
            p_part["op_sess"],
            {
                "project_id": "part_proj",
                "environment": "prod",
                "entry": "orders_part",
                "expected_default_revision": 1,
                "parameters": {"shard_id": 2},
            },
        )
        job_s1_dup, _ = schedules.create_job(
            conn,
            p_part["op_sess"],
            {
                "project_id": "part_proj",
                "environment": "prod",
                "entry": "orders_part",
                "expected_default_revision": 1,
                "parameters": {"shard_id": 1},
            },
        )
        job_excl, _ = schedules.create_job(
            conn,
            p_excl["op_sess"],
            {
                "project_id": "excl_proj",
                "environment": "prod",
                "entry": "orders_excl",
                "expected_default_revision": 1,
            },
        )

    # 1. 同表异分区（shard 1 与 shard 2）可并发受理！
    r1 = triggers.submit(console_engine, p_part["op_sess"], job_s1["job_id"], "p-s1", {})
    r2 = triggers.submit(console_engine, p_part["op_sess"], job_s2["job_id"], "p-s2", {})
    assert r1["decision"] == "ACCEPTED"
    assert r2["decision"] == "ACCEPTED"

    # 2. 同表同分区（另一个作业申请 shard 1）仍被 resource_busy 阻断！
    r1_dup = triggers.submit(console_engine, p_part["op_sess"], job_s1_dup["job_id"], "p-s1-dup", {})
    assert r1_dup["decision"] == "BLOCKED" and r1_dup["reason"] == "resource_busy"

    # 3. 跨模式互斥：整表独占作业申请同一张 shared_orders 必须被活跃分区锁阻断！
    r_excl = triggers.submit(console_engine, p_excl["op_sess"], job_excl["job_id"], "p-excl", {})
    assert r_excl["decision"] == "BLOCKED" and r_excl["reason"] == "resource_busy"

    # 4. 验证快照冻结了 resource_policy 且详情将分区锁识别为 sink_partition
    with console_engine.begin() as conn:
        det = details.detail(conn, p_part["op_sess"], r1["crawl_run_id"])
    assert det["resource_policy"] == {
        "sink_lock": "partition_mutex",
        "partition_param": "shard_id",
        "partition_column": "shard_id",
        "partition_value": 1,
    }
    assert any(h["kind"] == "sink_partition" for h in det["held"])


def test_concurrent_write_allows_multi_project_upsert_and_rejects_strict_at_settlement(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("lock_biz_conc")

    conc_yaml = (
        "    resources:\n"
        "      sink_lock: concurrent_write\n"
        "      write_policy: upsert\n"
    )
    conc_iso = {"mode": "concurrent_write", "write_policy": "upsert", "idempotent": True}

    pa = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="conc_a",
        entry="sync_a",
        table="shared_events",
        resources_yaml=conc_yaml,
        sink_isolation=conc_iso,
    )
    pb = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="conc_b",
        entry="sync_b",
        table="shared_events",
        resources_yaml=conc_yaml,
        sink_isolation=conc_iso,
    )
    p_excl = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="conc_excl",
        entry="sync_excl",
        table="shared_events",
    )

    with console_engine.begin() as conn:
        ja, _ = schedules.create_job(
            conn,
            pa["op_sess"],
            {"project_id": "conc_a", "environment": "prod", "entry": "sync_a", "expected_default_revision": 1},
        )
        jb, _ = schedules.create_job(
            conn,
            pb["op_sess"],
            {"project_id": "conc_b", "environment": "prod", "entry": "sync_b", "expected_default_revision": 1},
        )
        je, _ = schedules.create_job(
            conn,
            p_excl["op_sess"],
            {"project_id": "conc_excl", "environment": "prod", "entry": "sync_excl", "expected_default_revision": 1},
        )

    # 1. 两个经认证幂等并发写入的项目同时写入同一张表 -> 双双 ACCEPTED！
    ra = triggers.submit(console_engine, pa["op_sess"], ja["job_id"], "ca-1", {})
    rb = triggers.submit(console_engine, pb["op_sess"], jb["job_id"], "cb-1", {})
    assert ra["decision"] == "ACCEPTED"
    assert rb["decision"] == "ACCEPTED"

    # 2. 整表独占项目在并发写入活跃期间必须被阻断！
    re_res = triggers.submit(console_engine, p_excl["op_sess"], je["job_id"], "ce-1", {})
    assert re_res["decision"] == "BLOCKED" and re_res["reason"] == "resource_busy"

    # 3. 结算期强制核对实际 write_policy：upsert 通过，strict 触发 write_policy_mismatch 拒绝结算！
    with console_engine.begin() as conn:
        snap_a = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == ra["crawl_run_id"]))
        rt_id = snap_a["runtime_run_id"]
        sink_id = pa["sink_id"]
        assert resources.matches_mysql_binding(
            snap_a["resource_keys"], "mysql_lock_srv", "shared_db", table="shared_events"
        )
        receipts = Counter({("req_1", 1): 1})
        base_commit = {
            "run_id": rt_id,
            "sink_id": sink_id,
            "target_table": "shared_events",
            "evidence_source": "sink_commit",
            "first_receipt_id": 1, "statement_count": 1, "statement_sizes": [1],
            "ok": True,
            "status": "committed",
            "commit_id": "a" * 32,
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
        bad_summary = commits.summarize(
            conn, snap_a, {sink_id: {"receipts": receipts, "commits": [{**base_commit, "write_policy": "strict"}]}}, persist=False
        )[0]
        assert "write_policy_mismatch" in bad_summary["coverage"]["gaps"]
        assert bad_summary["coverage"]["complete"] is False

        ok_summary = commits.summarize(
            conn, snap_a, {sink_id: {"receipts": receipts, "commits": [{**base_commit, "write_policy": "upsert"}]}}, persist=True
        )[0]
        assert ok_summary["coverage"]["complete"] is True


def test_task_source_and_batch_coordinator_always_remain_exclusive():
    bindings = {"app_redis": "ds_1", "app_mysql": "srv_1"}
    readiness = {
        "ready": True,
        "resources": {
            "app_redis": {"kind": "redis", "db": 0, "generation": 1},
            "app_mysql": {"kind": "mysql", "db": "biz_db"},
        },
        "task_tables": {"task_entry": "crawl_tasks"},
        "batches": {
            "batch_entry": {
                "source": "batch_tasks",
                "table": "batch_coord",
                "name": "daily",
                "runs_table": "batch_runs",
            }
        },
        "sink_targets": {"out_sink": "results"},
        "sink_isolation": {
            "out_sink": {"mode": "partition_mutex", "partition_column": "shard_id", "unique_constraint": True}
        },
    }
    pol = ResourcePolicy(sink_lock="partition_mutex", partition_param="shard_id", partition_column="shard_id")

    task_keys = resources.resource_keys(
        "job_t1",
        "task_entry",
        ("app_redis", "app_mysql"),
        bindings,
        readiness,
        "run_1",
        kind="TaskSpider",
        resource_policy=pol,
        parameters={"shard_id": 3},
    )
    assert resources.mysql_key("srv_1", "biz_db", "crawl_tasks") in task_keys
    assert resources.mysql_partition_key("srv_1", "biz_db", "results", "shard_id", 3) in task_keys

    batch_keys = resources.resource_keys(
        "job_b1",
        "batch_entry",
        ("app_redis", "app_mysql"),
        bindings,
        readiness,
        "run_2",
        kind="BatchSpider",
        resource_policy=pol,
        parameters={"shard_id": 4},
    )
    assert resources.mysql_key("srv_1", "biz_db", "batch_tasks") in batch_keys
    assert resources.batch_key("srv_1", "biz_db", "batch_coord", "daily") in batch_keys
    assert resources.mysql_partition_key("srv_1", "biz_db", "results", "shard_id", 4) in batch_keys


def test_table_lock_compatibility_escapes_underscore_in_table_and_partition_column(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    """合法下划线不得作为 SQL LIKE 通配符：
    1. 表名 a_b 的分区锁不得误伤表名 aXb 的整表独占锁或并发锁（防误报 resource_busy）。
    2. 同表不同分区列 dtX1 与 dt_1 必须严格互斥（防反向条件 ~startswith 漏拦）。
    """
    from sqlalchemy.dialects import mysql as mysql_dialect
    from strider_console.models import resource_claim

    # 1. 验证 MySQL 方言下显式生成 ESCAPE '/' 且下划线已转义为 /_
    expr = resource_claim.c.resource_key.startswith(
        '["mysql_partition","inst_1","db_1","a_b",', autoescape=True
    )
    compiled = expr.compile(dialect=mysql_dialect.dialect())
    assert "ESCAPE '/'" in str(compiled)
    assert "a/_b" in next(iter(compiled.params.values()))

    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("lock_biz_like_escape")

    part_param = (
        "        part_val:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 100\n"
        "          default: 1\n"
    )
    # 2. 表 a_b 持有分区锁，表 aXb 申请整表独占锁与并发写入锁必须均不被误拦；同表 a_b 独占锁必被拒。
    p_ab = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_ab",
        entry="sync_ab",
        table="a_b",
        resources_yaml=(
            "    resources:\n"
            "      sink_lock: partition_mutex\n"
            "      partition_param: part_val\n"
            "      partition_column: dt_1\n"
        ),
        extra_params=part_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "dt_1", "unique_constraint": True},
    )
    p_axb_excl = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_axb_e",
        entry="sync_axb_e",
        table="aXb",
    )
    p_axb_conc = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_axb_c",
        entry="sync_axb_c",
        table="aXb",
        resources_yaml="    resources:\n      sink_lock: concurrent_write\n      write_policy: upsert\n",
        sink_isolation={"mode": "concurrent_write", "write_policy": "upsert", "idempotent": True},
    )
    p_ab_excl = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_ab_e",
        entry="sync_ab_e",
        table="a_b",
    )
    # 3. 同表 orders_tbl 上不同分区列 dtX1 与 dt_1（以及同列 dt_1 异值）的正反向兼容矩阵。
    p_col_x = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_col_x",
        entry="sync_col_x",
        table="orders_tbl",
        resources_yaml=(
            "    resources:\n"
            "      sink_lock: partition_mutex\n"
            "      partition_param: part_val\n"
            "      partition_column: dtX1\n"
        ),
        extra_params=part_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "dtX1", "unique_constraint": True},
    )
    p_col_u = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_col_u",
        entry="sync_col_u",
        table="orders_tbl",
        resources_yaml=(
            "    resources:\n"
            "      sink_lock: partition_mutex\n"
            "      partition_param: part_val\n"
            "      partition_column: dt_1\n"
        ),
        extra_params=part_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "dt_1", "unique_constraint": True},
    )
    p_col_u2 = _register_project(
        console_engine,
        pub_root,
        biz_redis,
        project_id="like_col_u2",
        entry="sync_col_u2",
        table="orders_tbl",
        resources_yaml=(
            "    resources:\n"
            "      sink_lock: partition_mutex\n"
            "      partition_param: part_val\n"
            "      partition_column: dt_1\n"
        ),
        extra_params=part_param,
        sink_isolation={"mode": "partition_mutex", "partition_column": "dt_1", "unique_constraint": True},
    )

    with console_engine.begin() as conn:
        j_ab = schedules.create_job(
            conn,
            p_ab["op_sess"],
            {
                "project_id": "like_ab",
                "environment": "prod",
                "entry": "sync_ab",
                "expected_default_revision": 1,
                "parameters": {"part_val": 1},
            },
        )[0]["job_id"]
        j_axb_e = schedules.create_job(
            conn, p_axb_excl["op_sess"], {"project_id": "like_axb_e", "environment": "prod", "entry": "sync_axb_e", "expected_default_revision": 1}
        )[0]["job_id"]
        j_axb_c = schedules.create_job(
            conn, p_axb_conc["op_sess"], {"project_id": "like_axb_c", "environment": "prod", "entry": "sync_axb_c", "expected_default_revision": 1}
        )[0]["job_id"]
        j_ab_e = schedules.create_job(
            conn, p_ab_excl["op_sess"], {"project_id": "like_ab_e", "environment": "prod", "entry": "sync_ab_e", "expected_default_revision": 1}
        )[0]["job_id"]
        j_col_x = schedules.create_job(
            conn,
            p_col_x["op_sess"],
            {
                "project_id": "like_col_x",
                "environment": "prod",
                "entry": "sync_col_x",
                "expected_default_revision": 1,
                "parameters": {"part_val": 1},
            },
        )[0]["job_id"]
        j_col_u = schedules.create_job(
            conn,
            p_col_u["op_sess"],
            {
                "project_id": "like_col_u",
                "environment": "prod",
                "entry": "sync_col_u",
                "expected_default_revision": 1,
                "parameters": {"part_val": 1},
            },
        )[0]["job_id"]
        j_col_u2 = schedules.create_job(
            conn,
            p_col_u2["op_sess"],
            {
                "project_id": "like_col_u2",
                "environment": "prod",
                "entry": "sync_col_u2",
                "expected_default_revision": 1,
                "parameters": {"part_val": 2},
            },
        )[0]["job_id"]

    # a_b 分区锁占用后，aXb 并发写入锁应放行（不得被 a_b 通配符误拦）
    r_ab = triggers.submit(console_engine, p_ab["op_sess"], j_ab, "like-ab-1", {})
    assert r_ab["decision"] == "ACCEPTED"

    r_axb_c = triggers.submit(console_engine, p_axb_conc["op_sess"], j_axb_c, "like-axb-c-1", {})
    assert r_axb_c["decision"] == "ACCEPTED"

    # 释放 aXb 并发锁后，aXb 独占锁也应放行（不得被 a_b 分区锁误拦）
    with console_engine.begin() as conn:
        conn.execute(resource_claim.update().where(resource_claim.c.crawl_run_id == r_axb_c["crawl_run_id"]).values(crawl_run_id=None))
    r_axb_e = triggers.submit(console_engine, p_axb_excl["op_sess"], j_axb_e, "like-axb-e-1", {})
    assert r_axb_e["decision"] == "ACCEPTED"

    # 同表 a_b 的独占锁必须被 a_b 分区锁正确阻断
    r_ab_e = triggers.submit(console_engine, p_ab_excl["op_sess"], j_ab_e, "like-ab-e-1", {})
    assert r_ab_e["decision"] == "BLOCKED" and r_ab_e["reason"] == "resource_busy"

    # 同表 orders_tbl 上 dtX1 分区锁占用后，不同分区列 dt_1 必须被阻断（不得因 _ 匹配 X 漏过反向检查）
    r_col_x = triggers.submit(console_engine, p_col_x["op_sess"], j_col_x, "like-colx-1", {})
    assert r_col_x["decision"] == "ACCEPTED"

    r_col_u_blocked = triggers.submit(console_engine, p_col_u["op_sess"], j_col_u, "like-colu-1", {})
    assert r_col_u_blocked["decision"] == "BLOCKED" and r_col_u_blocked["reason"] == "resource_busy"

    # 释放 dtX1 后，同分区列 dt_1 的不同分区值 1 / 2 允许并发
    with console_engine.begin() as conn:
        conn.execute(resource_claim.update().where(resource_claim.c.crawl_run_id == r_col_x["crawl_run_id"]).values(crawl_run_id=None))
    r_col_u1 = triggers.submit(console_engine, p_col_u["op_sess"], j_col_u, "like-colu-2", {})
    assert r_col_u1["decision"] == "ACCEPTED"
    r_col_u2 = triggers.submit(console_engine, p_col_u2["op_sess"], j_col_u2, "like-colu-3", {})
    assert r_col_u2["decision"] == "ACCEPTED"
