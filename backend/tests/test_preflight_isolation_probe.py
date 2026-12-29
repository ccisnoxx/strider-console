"""preflight 自动探测 MySQL 唯一索引与隔离证明（sink_isolation）回归测试。"""

import json
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from strider import RedisEventOutboxStore, Spider
from strider.pipelines.mysql_pipeline import InsertPolicy, MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider import preflight as preflight_mod
from strider_console.adapters.strider import readiness as readiness_mod
from strider_console.adapters.strider.preflight import (
    PreflightError,
    _isolation_verified,
    _observe,
    probe_mysql_sink_isolation,
)
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.services import publications
from strider_console.services.publications import Rejected
from strider_console.services.snapshots import request_digest
from tests.fixtures_release import CURRENT_STRIDER_VERSION


class _FakeInfoSchemaCursor:
    """模拟 MySQL information_schema.COLUMNS / STATISTICS 查询响应。"""

    def __init__(self, columns, statistics):
        self._columns = columns
        self._statistics = statistics
        self._last_rows = []
        self._last_sql = ""

    def execute(self, sql, params=None):
        self._last_sql = sql
        if "SELECT DATABASE()" in sql:
            self._last_rows = [("biz_db", "mysql_uuid_probe")]
        elif "information_schema.TRIGGERS" in sql:
            self._last_rows = getattr(self, "trigger_rows", [(0, 1, 0, 0)])
        elif "information_schema.COLUMNS" in sql:
            self._last_rows = list(self._columns)
        elif "information_schema.STATISTICS" in sql:
            self._last_rows = list(self._statistics)
        else:
            self._last_rows = []

    def fetchall(self):
        return list(self._last_rows)


def test_probe_mysql_sink_isolation_partition_mutex_matrix():
    pol = {"sink_lock": "partition_mutex", "partition_param": "shard_id", "partition_column": "shard_id"}

    # 1. 复合主键包含 NOT NULL 分区列 -> 通过
    c1 = _FakeInfoSchemaCursor(
        columns=[("shard_id", "NO", ""), ("order_id", "NO", "")],
        statistics=[("PRIMARY", "shard_id", 1, None), ("PRIMARY", "order_id", 2, None)],
    )
    r1 = probe_mysql_sink_isolation(c1, "biz_db", "orders", policy=pol)
    assert r1 == {
        "mode": "partition_mutex",
        "partition_column": "shard_id",
        "unique_constraint": True,
        "verified_indexes": ["PRIMARY"],
        "source": "information_schema",
    }

    # 不可见、仅有可部分撤销的全局授权、可见且有改写，以及可直接核实的表级授权。
    for rows, allowed in [([], False), ([(0, 0, 0, 0)], False), ([(1, 1, 0, 0)], False),
                          ([(0, 1, 0, 1)], False), ([(1, 0, 1, 0)], True)]:
        c1.trigger_rows = rows
        result = probe_mysql_sink_isolation(c1, "biz_db", "orders", policy=pol)
        assert result["unique_constraint"] is allowed
        if not allowed:
            assert result["error"] == "partition_trigger_unverified"

    # 2. 自增代理主键 + 含分区列的复合唯一索引 -> 通过
    c2 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", ""), ("order_no", "NO", "")],
        statistics=[
            ("PRIMARY", "id", 1, None),
            ("uk_shard_order", "shard_id", 1, None),
            ("uk_shard_order", "order_no", 2, None),
        ],
    )
    r2 = probe_mysql_sink_isolation(c2, "biz_db", "orders", policy=pol)
    assert r2["unique_constraint"] is True
    assert r2["verified_indexes"] == ["uk_shard_order"]

    # 3. 缺少分区列 -> 拒绝
    c3 = _FakeInfoSchemaCursor(columns=[("id", "NO", "auto_increment")], statistics=[("PRIMARY", "id", 1, None)])
    r3 = probe_mysql_sink_isolation(c3, "biz_db", "orders", policy=pol)
    assert r3["unique_constraint"] is False and r3["error"] == "partition_column_missing"

    # 4. 分区列可空（NULLABLE） -> 拒绝
    c4 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "YES", ""), ("order_no", "NO", "")],
        statistics=[("PRIMARY", "id", 1, None), ("uk_shard_order", "shard_id", 1, None)],
    )
    r4 = probe_mysql_sink_isolation(c4, "biz_db", "orders", policy=pol)
    assert r4["unique_constraint"] is False and r4["error"] == "partition_column_nullable"

    # 5. 无覆盖分区列的唯一索引（仅代理主键） -> 拒绝
    c5 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", "")],
        statistics=[("PRIMARY", "id", 1, None)],
    )
    r5 = probe_mysql_sink_isolation(c5, "biz_db", "orders", policy=pol)
    assert r5["unique_constraint"] is False and r5["error"] == "missing_partition_unique_index"

    # 6. 分区列仅建立前缀唯一索引（SUB_PART=4） -> 拒绝
    c6 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", ""), ("order_no", "NO", "")],
        statistics=[("PRIMARY", "id", 1, None), ("uk_prefix", "shard_id", 1, 4), ("uk_prefix", "order_no", 2, None)],
    )
    r6 = probe_mysql_sink_isolation(c6, "biz_db", "orders", policy=pol)
    assert r6["unique_constraint"] is False and r6["error"] == "missing_partition_unique_index"

    # 7. 存在不含分区列的全局唯一索引（或表达式唯一索引 COLUMN_NAME=None） -> 拒绝，防止跨分区写冲突
    c7 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", ""), ("sku", "NO", "")],
        statistics=[
            ("PRIMARY", "id", 1, None),
            ("uk_shard_sku", "shard_id", 1, None),
            ("uk_shard_sku", "sku", 2, None),
            ("uk_global_sku", "sku", 1, None),
        ],
    )
    r7 = probe_mysql_sink_isolation(c7, "biz_db", "orders", policy=pol)
    assert r7["unique_constraint"] is False and r7["error"] == "unscoped_unique_index:uk_global_sku"

    c8 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", ""), ("code", "NO", "")],
        statistics=[
            ("PRIMARY", "id", 1, None),
            ("uk_shard_code", "shard_id", 1, None),
            ("uk_expr", None, 1, None),
        ],
    )
    r8 = probe_mysql_sink_isolation(c8, "biz_db", "orders", policy=pol)
    assert r8["unique_constraint"] is False and r8["error"] == "unscoped_unique_index:uk_expr"


def test_probe_mysql_sink_isolation_concurrent_write_matrix():
    pol_upsert = {"sink_lock": "concurrent_write", "write_policy": "upsert"}
    pol_ignore = {"sink_lock": "concurrent_write", "write_policy": "ignore_duplicate"}

    # 1. upsert + 业务唯一索引 -> 通过
    c1 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("biz_key", "NO", "")],
        statistics=[("PRIMARY", "id", 1, None), ("uk_biz", "biz_key", 1, None)],
    )
    r1 = probe_mysql_sink_isolation(c1, "biz_db", "events", policy=pol_upsert, pipeline_write_policy="upsert")
    assert r1 == {
        "mode": "concurrent_write",
        "write_policy": "upsert",
        "idempotent": True,
        "verified_indexes": ["uk_biz"],
        "source": "information_schema",
    }

    # 2. ignore_duplicate + 自然业务主键 -> 通过
    c2 = _FakeInfoSchemaCursor(
        columns=[("biz_key", "NO", "")],
        statistics=[("PRIMARY", "biz_key", 1, None)],
    )
    r2 = probe_mysql_sink_isolation(c2, "biz_db", "events", policy=pol_ignore, pipeline_write_policy="ignore_duplicate")
    assert r2["idempotent"] is True and r2["verified_indexes"] == ["PRIMARY"]

    # 3. 仅有自增代理主键（无业务唯一索引） -> 无法真正幂等去重，必须拒绝
    c3 = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("payload", "YES", "")],
        statistics=[("PRIMARY", "id", 1, None)],
    )
    r3 = probe_mysql_sink_isolation(c3, "biz_db", "events", policy=pol_upsert, pipeline_write_policy="upsert")
    assert r3["idempotent"] is False and r3["error"] == "missing_idempotent_unique_index"

    # 4. Pipeline 实际写入策略为 strict 或与清单不匹配 -> 拒绝
    r4 = probe_mysql_sink_isolation(c1, "biz_db", "events", policy=pol_upsert, pipeline_write_policy="strict")
    assert r4["idempotent"] is False and r4["error"] == "write_policy_mismatch"
    r5 = probe_mysql_sink_isolation(c1, "biz_db", "events", policy=pol_upsert, pipeline_write_policy="ignore_duplicate")
    assert r5["idempotent"] is False and r5["error"] == "write_policy_mismatch"


def test_preflight_observe_readiness_and_publications_end_to_end_auto_probe(redis_factory, tmp_path, monkeypatch):
    """验证 preflight._observe -> readiness.inspect -> publications.checked_deployment 自动透传与拒绝隔离证明。"""
    redis_inst = redis_factory("probe_e2e_redis")
    with redis_inst.client() as client:
        ident = ensure_redis_identity(client, "ds_probe_e2e", generation=1)

    class _FakeDB:
        def __init__(self, cursor):
            self._cursor = cursor

        def get_connection(self):
            return object(), self._cursor

        def close_connection(self, _conn, _cursor):
            pass

    from tests.fixtures_settlement import single_route
    class _FakePipe(MysqlPipeline):
        def __init__(self, db, *, insert_policy=InsertPolicy.UPSERT):
            self.pipeline_id = "orders_sink"
            self.table = "shared_orders"
            self.insert_policy = insert_policy
            self._db = db

        @property
        def to_db(self):
            return self._db

        def supports_receipt_store(self, _store):
            return True

    def _run_observe(cursor, resource_policy, *, insert_policy=InsertPolicy.UPSERT):
        with redis_inst.client() as client:
            ns = "sync_orders:run_probe_1"
            queue = RedisLeaseQueue(ns, redis_client=client)
            outbox = RedisEventOutboxStore(ns, redis_client=client).for_run("run_probe_1")
            pipe = _FakePipe(_FakeDB(cursor), insert_policy=insert_policy)
            parser = object.__new__(Spider)
            receipt_store = MysqlReceiptStore(pipe.to_db)
            ctx = SimpleNamespace(
                queue=queue,
                event_outbox=outbox,
                pipelines=[pipe],
                receipt_store=receipt_store,
                config=SimpleNamespace(
                    spider_name="sync_orders", thread_count=2, strict_run_id=True, keep_alive=False
                ),
                run_id="run_probe_1",
                queue_namespace=ns,
                _sink_router=single_route(pipe, receipt_store),
            )
            worker = SimpleNamespace(
                context=ctx,
                registry=SimpleNamespace(shared_parsers=lambda: [("sync_orders", parser)]),
                executor=SimpleNamespace(
                    stats=lambda: SimpleNamespace(status="created", seeded_count=0, enqueue_attempted=0)
                ),
                pipeline=pipe,
            )
            bindings_spec = {
                "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
                "app_mysql": {"kind": "mysql", "instance": "mysql_uuid_probe", "db": "biz_db"},
            }
            with (
                patch("strider.pipelines.resolve_commit_evidence", return_value=True),
                patch("strider_console.adapters.strider.commit_schema.check_commit_schema"),
            ):
                return _observe(worker, bindings_spec, resource_policy=resource_policy)

    part_policy = {"sink_lock": "partition_mutex", "partition_param": "shard_id", "partition_column": "shard_id"}
    good_cursor = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", ""), ("order_no", "NO", "")],
        statistics=[
            ("PRIMARY", "id", 1, None),
            ("uk_shard_order", "shard_id", 1, None),
            ("uk_shard_order", "order_no", 2, None),
        ],
    )
    obs_ok = _run_observe(good_cursor, part_policy)
    assert _isolation_verified(part_policy, obs_ok["sink_targets"], obs_ok["sink_isolation"]) is True
    assert obs_ok["sink_isolation"]["default:orders_sink"]["source"] == "information_schema"
    assert obs_ok["sink_isolation"]["default:orders_sink"]["verified_indexes"] == ["uk_shard_order"]

    # 缺索引时 _isolation_verified 立即判 False
    bad_cursor = _FakeInfoSchemaCursor(
        columns=[("id", "NO", "auto_increment"), ("shard_id", "NO", "")],
        statistics=[("PRIMARY", "id", 1, None)],
    )
    obs_bad = _run_observe(bad_cursor, part_policy)
    assert _isolation_verified(part_policy, obs_bad["sink_targets"], obs_bad["sink_isolation"]) is False
    assert obs_bad["sink_isolation"]["default:orders_sink"]["error"] == "missing_partition_unique_index"

    # 验证 readiness.inspect 将 sink_isolation 错误映射为 Rejected("isolation_unverified")，通过时透传到 publications
    manifest_text = (
        "apiVersion: strider.console/v1\n"
        "project: auto_iso\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {CURRENT_STRIDER_VERSION}\n"
        "spiders:\n"
        "  - name: sync_orders\n"
        "    kind: Spider\n"
        "    factory: auto_iso.workers:build_sync\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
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
    digest = "sha256:" + "b" * 64
    registry = {"sync_orders": "auto_iso.workers:build_sync"}
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_uuid_probe", "db": "biz_db"},
    }
    build = {
        "id": "rel_ai_1",
        "git_sha": "3" * 40,
        "manifest": manifest_text,
        "registry": registry,
        "framework_version": CURRENT_STRIDER_VERSION,
        "lock_digest": readiness_mod.installed_lock(),
        "validation": {
            "image_id": digest,
            "source_digest": digest,
            "python_version": preflight_mod.platform.python_version(),
        },
    }
    baked = {
        "id": "rel_ai_1",
        "git_sha": "3" * 40,
        "source_digest": digest,
        "manifest": manifest_text,
    }
    plan = {
        "id": "dep_ai_1",
        "project_id": "auto_iso",
        "environment": "prod",
        "release_id": "rel_ai_1",
        "pool": "default",
        "control_ref": "ctrl_ai",
        "config_revision": "c1",
        "binding_revision": "b1",
        "bindings": bindings,
    }

    with patch.object(
        readiness_mod,
        "preflight",
        side_effect=PreflightError({"errors": ["sink_isolation"], "actual": obs_bad}),
    ):
        with pytest.raises(Rejected) as exc_info:
            readiness_mod.inspect(plan, build, image_id=digest, baked=baked, registry=registry, env={})
        assert exc_info.value.reason == "isolation_unverified"

    with patch.object(
        readiness_mod,
        "preflight",
        return_value={
            "pid": 8801,
            "actual": {
                **obs_ok,
                "python_version": preflight_mod.platform.python_version(),
                "strider": CURRENT_STRIDER_VERSION,
            },
        },
    ):
        checks = readiness_mod.inspect(plan, build, image_id=digest, baked=baked, registry=registry, env={})
    assert checks["sink_isolation"] == obs_ok["sink_isolation"]

    # 接入 publications.checked_deployment 完整校验，确认 verified_indexes 与 source 落盘到 readiness
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    (pub_root / "artifacts.json").write_text(
        json.dumps(
            {
                "rel_ai_1": {
                    "repository": "https://example.com/auto_iso.git",
                    "git_ref": "refs/heads/main",
                    "git_sha": "3" * 40,
                    "image_digest": digest,
                    "image_id": digest,
                    "source_digest": digest,
                    "lock_digest": build["lock_digest"],
                    "python_version": build["validation"]["python_version"],
                    "framework_version": CURRENT_STRIDER_VERSION,
                    "manifest": manifest_text,
                    "registry": registry,
                    "passed": True,
                }
            }
        ),
        encoding="utf-8",
    )
    target_spec = {k: v for k, v in plan.items() if k != "id"}
    (pub_root / "targets.json").write_text(json.dumps({"dep_ai_1": target_spec}), encoding="utf-8")
    ver = publications._artifact(
        "rel_ai_1", json.loads((pub_root / "artifacts.json").read_text())["rel_ai_1"], "auto_iso", "https://example.com/auto_iso.git"
    )
    t_plan = publications._target("dep_ai_1", target_spec, ver, "prod")
    proof = publications.identity(t_plan, ver)
    live_dir = pub_root / "live" / "dep_ai_1"
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps({"identity": proof, "observed_at": int(time.time()), "capacity": 4, "checks": checks, "error": None}),
        encoding="utf-8",
    )
    dep_row = publications.checked_deployment("dep_ai_1", ver, "prod")
    assert dep_row["readiness"]["sink_isolation"]["default:orders_sink"] == {
        "mode": "partition_mutex",
        "partition_column": "shard_id",
        "unique_constraint": True,
        "verified_indexes": ["uk_shard_order"],
        "source": "information_schema",
    }
