"""P1 #1 回归测试：结算适配器准入、多表多入口隔离、快照防篡改与自定义适配器扩展。"""

import json
import time
from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.evidence import settlement as observe_settlement
from strider_console.manifest import ManifestError, parse_manifest
from strider_console.models import (
    account,
    crawl_run,
    deployment,
    deployment_default,
    execution,
    job,
    login_session,
    member,
    project,
    release,
    resource_claim,
)
from strider_console.services import access, jobs, publications, releases, resources, schedules, triggers
from strider_console.services.settlement import (
    SettlementAdapter,
    UnsupportedSettlement,
    register_adapter,
    resolve_settlement,
    unregister_adapter,
    verify_snapshot_settlement,
)
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import observed_governance
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.fixtures_settlement import freeze_transaction


def _manifest_yaml(
    project_name: str,
    spiders_block: str,
    *,
    framework_version: str = CURRENT_STRIDER_VERSION,
) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_name}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {framework_version}\n"
        "spiders:\n"
        f"{spiders_block}"
    )


def _spider_block(
    name: str,
    factory: str,
    *,
    kind: str = "Spider",
    connections: tuple[str, ...] = ("app_redis", "app_mysql"),
    settlement_yaml: str = "",
) -> str:
    conns = "\n".join(f"      - {c}" for c in connections)
    return (
        f"  - name: {name}\n"
        f"    kind: {kind}\n"
        f"    factory: {factory}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        f"{settlement_yaml}"
        "    connections:\n"
        f"{conns}\n"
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


def _seed_auth(conn, project_id: str, environment: str = "prod", role: str = "operator"):
    conn.execute(project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git"))
    if not conn.scalar(sa.select(account.c.id).where(account.c.id == "acc_admin")):
        conn.execute(account.insert().values(id="acc_admin", username="admin", password_hash="x"))
        conn.execute(
            login_session.insert().values(
                token_hash="tok_admin",
                account_id="acc_admin",
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
            )
        )
    conn.execute(
        member.insert().values(
            project_id=project_id, environment=environment, account_id="acc_admin", role=role
        )
    )
    return access.Session("acc_admin", "tok_admin")


def _write_publication_files(
    pub_root,
    *,
    project_id: str,
    build_id: str,
    target_id: str,
    manifest_text: str,
    registry: dict[str, str],
    plan_bindings: dict,
    checks_extra: dict | None = None,
    environment: str = "prod",
    framework_version: str = CURRENT_STRIDER_VERSION,
):
    artifacts_path = pub_root / "artifacts.json"
    targets_path = pub_root / "targets.json"
    artifacts = json.loads(artifacts_path.read_text()) if artifacts_path.exists() else {}
    targets = json.loads(targets_path.read_text()) if targets_path.exists() else {}

    digest = "sha256:" + "a" * 64
    artifacts[build_id] = {
        "repository": f"https://example.com/{project_id}.git",
        "git_ref": "refs/heads/main",
        "git_sha": "1" * 40,
        "image_digest": digest,
        "image_id": digest,
        "source_digest": digest,
        "lock_digest": digest,
        "python_version": "3.12.13",
        "framework_version": framework_version,
        "manifest": manifest_text,
        "registry": registry,
        "passed": True,
    }
    targets[target_id] = {
        "project_id": project_id,
        "environment": environment,
        "release_id": build_id,
        "pool": "default",
        "control_ref": "ctrl_local",
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "bindings": plan_bindings,
    }
    artifacts_path.write_text(json.dumps(artifacts), encoding="utf-8")
    targets_path.write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, environment)
    proof = publications.identity(plan, ver)

    manifest = parse_manifest(manifest_text, framework_version=framework_version)
    checks = {
        "entries": {name: e.kind for name, e in manifest.spiders.items()},
        "queue_governance": observed_governance(*(n for n, e in manifest.spiders.items() if e.kind != "AirSpider")),
        "image_id": digest,
        "python": "3.12.13",
        "strider": framework_version,
        "registry_digest": request_digest(registry),
        "bindings": plan_bindings,
        "pipeline": "mysql_default",
        "delivery": ["transactional"],
        "sink_targets": {"mysql_default": f"{project_id}_items"},
        "strict": True,
        "preflight_pids": {name: 1000 + i for i, name in enumerate(manifest.spiders)},
        **(checks_extra or {}),
    }
    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": checks,
                "error": None,
            }
        ),
        encoding="utf-8",
    )
    return ver, plan


def test_manifest_settlement_declaration_parsing():
    valid = _manifest_yaml(
        "books",
        _spider_block(
            "books_sync",
            "books.worker:build",
            settlement_yaml="    settlement:\n      adapter: custom.books\n      version: '2'\n",
        ),
    )
    parsed = parse_manifest(valid)
    entry = parsed.spiders["books_sync"]
    assert entry.settlement_adapter == "custom.books"
    assert entry.settlement_version == "2"

    invalid = _manifest_yaml(
        "books",
        _spider_block(
            "books_sync",
            "books.worker:build",
            settlement_yaml="    settlement:\n      adapter: ''\n",
        ),
    )
    with pytest.raises(ManifestError):
        parse_manifest(invalid)


def test_unregistered_settlement_adapter_rejected_at_deployment_job_activation_and_trigger(
    console_engine, tmp_path, monkeypatch
):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    manifest_text = _manifest_yaml(
        "analytics",
        _spider_block(
            "metrics_sync",
            "analytics.worker:build",
            settlement_yaml="    settlement:\n      adapter: analytics.unregistered\n",
        ),
    )
    bindings = {
        "app_redis": {"kind": "redis", "instance": "ds_analytics", "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_analytics", "db": "analytics_db"},
    }
    ver, _ = _write_publication_files(
        tmp_path,
        project_id="analytics",
        build_id="rel_unreg",
        target_id="dep_unreg",
        manifest_text=manifest_text,
        registry={"metrics_sync": "analytics.worker:build"},
        plan_bindings=bindings,
        checks_extra={
            "redis_generations": {"app_redis": 1},
            "redis_process_ids": {"app_redis": "proc_init_1"},
        },
    )

    # 1. 部署登记前直接拒绝，不允许未注册适配器进入就绪状态。
    with pytest.raises(publications.Rejected) as exc_info:
        publications.checked_deployment("dep_unreg", ver, "prod")
    assert exc_info.value.reason == "unsupported_settlement"

    # 2. 即便绕过发布层直接写入旧部署，建作业、激活切换和触发受理也会在执行前拒绝。
    readiness = {
        "ready": True,
        "strict": True,
        "entries": {"metrics_sync": "Spider"},
        "queue_governance": observed_governance("metrics_sync"),
        "delivery": ["transactional"],
        "sink_targets": {"mysql_default": "analytics_items"},
        "resources": {
            "app_redis": {"kind": "redis", "db": 0, "generation": 1},
            "app_mysql": {"kind": "mysql", "db": "analytics_db"},
        },
    }
    with console_engine.begin() as conn:
        actor = _seed_auth(conn, "analytics")
        conn.execute(
            release.insert().values(
                id="rel_unreg",
                project_id="analytics",
                git_sha="1" * 40,
                image_digest="sha256:" + "a" * 64,
                lock_digest="sha256:" + "a" * 64,
                manifest=manifest_text,
                registry={"metrics_sync": "analytics.worker:build"},
                framework_version=CURRENT_STRIDER_VERSION,
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_unreg",
                project_id="analytics",
                release_id="rel_unreg",
                environment="prod",
                pool="default",
                control_ref="ctrl_local",
                namespace="analytics:prod:rel_unreg:default:dep_unreg",
                config_revision="cfg_1",
                binding_revision="bind_1",
                bindings={"app_redis": "ds_analytics", "app_mysql": "mysql_analytics"},
                readiness=readiness,
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="analytics", environment="prod", deployment_id="dep_unreg", revision=1
            )
        )

        # 作业创建页不暴露不可结算入口，创建接口直接返回 422 unsupported_settlement。
        view = jobs.page(conn, actor, "analytics", "prod", None)
        assert view["creation"]["reason"] == "entry_not_ready"
        assert view["creation"]["diagnostics"][0]["name"] == "metrics_sync"
        body, status = schedules.create_job(
            conn,
            actor,
            {
                "project_id": "analytics",
                "environment": "prod",
                "entry": "metrics_sync",
                "expected_default_revision": 1,
            },
        )
        assert (status, body) == (422, {"error": "unsupported_settlement"})

        # 触发受理阶段也不允许启动或预占任何资源。
        conn.execute(
            job.insert().values(
                id="job_legacy_unreg",
                project_id="analytics",
                deployment_id="dep_unreg",
                revision=1,
                entry="metrics_sync",
                parameters={"threads": 2},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )

    decision = triggers.submit(console_engine, actor, "job_legacy_unreg", "k1", {})
    assert decision["decision"] == "BLOCKED"
    assert decision["reason"] == "unsupported_settlement"
    assert decision["crawl_run_id"] is None

    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(sa.func.count()).select_from(crawl_run)) == 0
        assert conn.scalar(sa.select(sa.func.count()).select_from(execution)) == 0
        assert conn.scalar(sa.select(sa.func.count()).select_from(resource_claim)) == 0


def test_missing_sink_targets_and_batch_without_runs_table_rejected_before_execution(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    # 1. 缺失 sink_targets 的部署不能通过登记。
    spider_manifest = _manifest_yaml(
        "invoices",
        _spider_block("invoices_sync", "invoices.worker:build"),
    )
    bindings = {
        "app_redis": {"kind": "redis", "instance": "ds_inv", "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_inv", "db": "inv_db"},
    }
    ver, _ = _write_publication_files(
        tmp_path,
        project_id="invoices",
        build_id="rel_nosink",
        target_id="dep_nosink",
        manifest_text=spider_manifest,
        registry={"invoices_sync": "invoices.worker:build"},
        plan_bindings=bindings,
        checks_extra={"sink_targets": None},
    )
    with pytest.raises(publications.Rejected) as exc_info:
        publications.checked_deployment("dep_nosink", ver, "prod")
    assert exc_info.value.reason == "preflight_failed"

    # 2. BatchSpider 缺少 runs_table 在准入阶段即拒绝，避免运行后卡死在 batch.no_opening。
    batch_manifest = _manifest_yaml(
        "billing",
        _spider_block("billing_batch", "billing.worker:build", kind="BatchSpider"),
    )
    ver_b, _ = _write_publication_files(
        tmp_path,
        project_id="billing",
        build_id="rel_batch",
        target_id="dep_batch",
        manifest_text=batch_manifest,
        registry={"billing_batch": "billing.worker:build"},
        plan_bindings=bindings,
        checks_extra={
            "batches": {
                "billing_batch": {
                    "source": "billing_tasks",
                    "table": "billing_batches",
                    "name": "daily",
                }
            }
        },
    )
    with pytest.raises(publications.Rejected) as exc_info:
        publications.checked_deployment("dep_batch", ver_b, "prod")
    assert exc_info.value.reason == "preflight_failed"

    entry = parse_manifest(batch_manifest).spiders["billing_batch"]
    readiness_missing_runs = {
        "ready": True,
        "strict": True,
        "delivery": ["transactional"],
        "sink_targets": {"mysql_default": "billing_rows"},
        "batches": {
            "billing_batch": {
                "source": "billing_tasks",
                "table": "billing_batches",
                "name": "daily",
            }
        },
        "resources": {
            "app_redis": {"kind": "redis", "db": 0, "generation": 1},
            "app_mysql": {"kind": "mysql", "db": "inv_db"},
        },
    }
    with pytest.raises(UnsupportedSettlement):
        resolve_settlement(
            entry,
            {"app_redis": "ds_inv", "app_mysql": "mysql_inv"},
            readiness_missing_runs,
        )
    with pytest.raises(resources.NotReady):
        resources.resource_keys(
            "job_b",
            entry.name,
            entry.connections,
            {"app_redis": "ds_inv", "app_mysql": "mysql_inv"},
            readiness_missing_runs,
            "run_1",
            kind="BatchSpider",
        )


def test_multi_spider_project_isolates_per_entry_sink_targets_and_locks(tmp_path, monkeypatch):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    manifest_text = _manifest_yaml(
        "library",
        _spider_block("books_sync", "library.worker:books")
        + _spider_block("authors_sync", "library.worker:authors"),
    )
    bindings = {
        "app_redis": {"kind": "redis", "instance": "ds_lib", "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_lib", "db": "lib_db"},
    }
    ver, _ = _write_publication_files(
        tmp_path,
        project_id="library",
        build_id="rel_lib",
        target_id="dep_lib",
        manifest_text=manifest_text,
        registry={
            "books_sync": "library.worker:books",
            "authors_sync": "library.worker:authors",
        },
        plan_bindings=bindings,
        checks_extra={
            "sink_targets": {"sink_books": "books", "sink_authors": "authors"},
            "delivery": ["transactional", "transactional"],
            "entry_sink_targets": {
                "books_sync": {"sink_books": "books"},
                "authors_sync": {"sink_authors": "authors"},
            },
            "entry_deliveries": {
                "books_sync": ["transactional"],
                "authors_sync": ["transactional"],
            },
            "redis_generations": {"app_redis": 1},
            "redis_process_ids": {"app_redis": "proc_lib_1"},
        },
    )

    checked = publications.checked_deployment("dep_lib", ver, "prod")
    books_keys = resources.resource_keys(
        "job_books",
        "books_sync",
        ("app_redis", "app_mysql"),
        checked["bindings"],
        checked["readiness"],
        "run_b1",
    )
    authors_keys = resources.resource_keys(
        "job_authors",
        "authors_sync",
        ("app_redis", "app_mysql"),
        checked["bindings"],
        checked["readiness"],
        "run_a1",
    )
    assert resources.mysql_key("mysql_lib", "lib_db", "books") in books_keys
    assert resources.mysql_key("mysql_lib", "lib_db", "authors") not in books_keys
    assert resources.mysql_key("mysql_lib", "lib_db", "authors") in authors_keys
    assert resources.mysql_key("mysql_lib", "lib_db", "books") not in authors_keys
    assert resources.redis_key("ds_lib", 0, "queue", "books_sync:run_b1", generation=1) in books_keys


def test_custom_settlement_adapter_registration_and_snapshot_tamper_protection():
    custom = SettlementAdapter(
        adapter_id="custom.orders.transactional",
        version="2",
        spider_kinds=("Spider",),
        requires_redis=True,
    )
    register_adapter(custom)
    try:
        manifest_text = _manifest_yaml(
            "orders",
            _spider_block(
                "orders_sync",
                "orders.worker:build",
                settlement_yaml="    settlement:\n      adapter: custom.orders.transactional\n      version: '2'\n",
            ),
        )
        entry = parse_manifest(manifest_text).spiders["orders_sync"]
        readiness = {
            "ready": True,
            "strict": True,
            "delivery": ["transactional"],
            "sink_targets": {"orders_sink": "orders"},
            "resources": {
                "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                "app_mysql": {"kind": "mysql", "db": "orders_db"},
            },
        }
        frozen = resolve_settlement(
            entry,
            {"app_redis": "ds_orders", "app_mysql": "mysql_orders"},
            readiness,
            {"min_inserted": {"orders_sink": 1}},
        )
        assert frozen["adapter_id"] == "custom.orders.transactional"
        assert frozen["version"] == "2"

        snapshot = {
            "spider_kind": "Spider",
            "acceptance_rules": {"min_inserted": {"orders_sink": 1}},
            "deployment": {"sink_targets": {"orders_sink": "orders"}},
            "settlement": frozen,
        }
        assert verify_snapshot_settlement(snapshot) == custom

        # 篡改配置摘要或目标表后，结算端必须保守拒绝（unsupported_settlement）。
        tampered = {
            **snapshot,
            "deployment": {"sink_targets": {"orders_sink": "other_table"}},
        }
        assert verify_snapshot_settlement(tampered) is None
        obs = observe_settlement({}, tampered)
        assert obs["gaps"] == ["unsupported_settlement"]
    finally:
        unregister_adapter("custom.orders.transactional", "2")

    # 适配器注销后，未登记适配器快照不能通过核验。
    assert verify_snapshot_settlement(snapshot) is None


def test_activation_rejects_job_with_unsupported_acceptance_rules(console_engine, tmp_path, monkeypatch):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    manifest_text = _manifest_yaml(
        "books",
        _spider_block("books_sync", "books.worker:build"),
    )
    bindings = {
        "app_redis": {"kind": "redis", "instance": "ds_books", "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_books", "db": "books_db"},
    }
    _write_publication_files(
        tmp_path,
        project_id="books",
        build_id="rel_v1",
        target_id="dep_v1",
        manifest_text=manifest_text,
        registry={"books_sync": "books.worker:build"},
        plan_bindings=bindings,
    )
    _write_publication_files(
        tmp_path,
        project_id="books",
        build_id="rel_v2",
        target_id="dep_v2",
        manifest_text=manifest_text,
        registry={"books_sync": "books.worker:build"},
        plan_bindings=bindings,
    )

    with console_engine.begin() as conn:
        actor = _seed_auth(conn, "books")
        for rel_id, dep_id in (("rel_v1", "dep_v1"), ("rel_v2", "dep_v2")):
            _, status = releases.publish(
                conn, actor, "release.create", {"environment": "prod", "artifact_id": rel_id}, project_id="books"
            )
            assert status == 201
            _, status = releases.publish(
                conn,
                actor,
                "deployment.create",
                {"environment": "prod", "release_id": rel_id, "target_id": dep_id},
            )
            assert status == 201
        _, status = releases.publish(
            conn, actor, "deployment.activate", {"expected_revision": 0}, deployment_id="dep_v1"
        )
        assert status == 200
        # 构造一条带不支持验收规则键的历史作业，切版时必须被 incompatible_job 拦截。
        conn.execute(
            job.insert().values(
                id="job_bad_rule",
                project_id="books",
                deployment_id="dep_v1",
                revision=1,
                entry="books_sync",
                parameters={"threads": 2},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={"custom_unknown_rule": 1},
                recovery_mode="none",
            )
        )
        reply, status = releases.publish(
            conn, actor, "deployment.activate", {"expected_revision": 1}, deployment_id="dep_v2"
        )
        assert status == 409
        assert reply == {"error": "incompatible_job"}


@pytest.mark.parametrize("kind", ["Spider", "AirSpider", "TaskSpider", "BatchSpider"])
def test_a3_freezes_v2_and_only_reads_explicit_v1_history(kind):
    from dataclasses import replace
    from types import SimpleNamespace

    from strider_console.adapters.strider.dispatch import InvalidStart, start_inputs
    from strider_console.services.settlement import check_recovery_settlement, require_start_settlement

    kinds = ("mysql",) if kind == "AirSpider" else ("mysql", "redis")
    text = _manifest_yaml(
        "orders", _spider_block("sync", "orders.worker:build", kind=kind, connections=kinds),
        framework_version=CURRENT_STRIDER_VERSION,
    )
    entry = parse_manifest(text).spiders["sync"]
    dep = {"sink_targets": {"default:orders": "orders"}}
    if kind == "TaskSpider":
        dep["task_table"] = "tasks"
    if kind == "BatchSpider":
        dep["batch"] = {"name": "daily", "table": "batches", "source": "tasks",
                        "runs_table": "strider_batch_runs", "not_due_parameters_digest": request_digest({})}
    target = SimpleNamespace(
        bindings={k: f"{k}_orders" for k in kinds},
        readiness={**dep, "ready": True, "strict": True, "delivery": ["transactional"],
                   "resources": {k: {"kind": k} for k in kinds}},
    )
    desc = resolve_settlement(entry, target.bindings, target.readiness, {})
    assert desc["version"] == "2" and desc["config_digest"]
    current = {"spider_kind": kind, "deployment": dep, "settlement": desc, "acceptance_rules": {}}
    if kind != "AirSpider":
        with pytest.raises(InvalidStart, match="unsupported_settlement"):
            start_inputs(current, request_digest(current), None)
        assert verify_snapshot_settlement(current)
        with pytest.raises(UnsupportedSettlement) as error:
            check_recovery_settlement(current, entry, target)
        assert error.value.evidence_reason == "missing_queue_governance"
        with pytest.raises(UnsupportedSettlement) as version:
            require_start_settlement({**current, "settlement": {**desc, "version": "other"}})
        assert version.value.evidence_reason is None
        target.readiness["queue_governance"] = observed_governance("sync")
        dep["queue_governance"] = dict(target.readiness["queue_governance"]["sync"])
        dep["queue_governance"]["max_completed_tombstones"] += 1
        with pytest.raises(UnsupportedSettlement) as error:
            check_recovery_settlement(current, entry, target)
        assert error.value.evidence_reason is None
        dep["queue_governance"]["max_completed_tombstones"] -= 1
        target.readiness["queue_governance"]["sync"]["max_completed_tombstones"] = 100000.0
        with pytest.raises(UnsupportedSettlement) as error:
            check_recovery_settlement(current, entry, target)
        assert error.value.evidence_reason is None
        target.readiness["queue_governance"] = observed_governance("sync")
    require_start_settlement(current)
    check_recovery_settlement(current, entry, target)
    if kind == "BatchSpider":
        foreign = {**dep["batch"], "runs_table": "historical_runs"}
        with pytest.raises(UnsupportedSettlement):
            resolve_settlement(entry, target.bindings, {**target.readiness, "batch": foreign}, {})
        alternate = freeze_transaction({**current, "deployment": {**dep, "batch": foreign}})
        with pytest.raises(UnsupportedSettlement):
            require_start_settlement(alternate)
        assert verify_snapshot_settlement(freeze_transaction(alternate, version="1")).version == "1"
    legacy = {**current, "settlement": {**desc, "version": "1"}}
    assert verify_snapshot_settlement(legacy).version == "1"
    with pytest.raises(UnsupportedSettlement):
        resolve_settlement(replace(entry, settlement_adapter=desc["adapter_id"], settlement_version="1"),
                           target.bindings, target.readiness, {})
    for bad in (None, {**desc, "version": "3"}, {**desc, "config_digest": "wrong"},
                {k: v for k, v in desc.items() if k != "version"}):
        unknown = {**current, "settlement": bad}
        assert verify_snapshot_settlement(unknown) is None
        assert observe_settlement({}, unknown)["gaps"] == ["unsupported_settlement"]
        with pytest.raises(UnsupportedSettlement):
            check_recovery_settlement(unknown, entry, target)
    for frozen in (legacy, {k: v for k, v in current.items() if k != "settlement"}):
        with pytest.raises(InvalidStart, match="unsupported_settlement"):
            start_inputs(frozen, request_digest(frozen), None)
        with pytest.raises(UnsupportedSettlement):
            check_recovery_settlement(frozen, entry, target)
    target.readiness["sink_targets"] = {"default:orders": "other"}
    with pytest.raises(UnsupportedSettlement):
        check_recovery_settlement(current, entry, target)


def test_activation_explains_adapter_version_change_with_same_id():
    from types import SimpleNamespace

    def manifest(version):
        declaration = f"    settlement:\n      adapter: strider.spider.transactional\n      version: '{version}'\n"
        return parse_manifest(_manifest_yaml(
            "books", _spider_block("sync", "books.worker:build", settlement_yaml=declaration),
            framework_version=CURRENT_STRIDER_VERSION,
        ))

    job_row = SimpleNamespace(id="j", display_name="sync", entry="sync", recovery_mode="none",
                              resource_profile=None, parameters={}, acceptance_rules={})
    target = SimpleNamespace(
        bindings={"app_redis": "ds", "app_mysql": "db"},
        readiness={"ready": True, "strict": True, "delivery": ["transactional"],
                   "sink_targets": {"default:books": "books"},
                   "resources": {"app_mysql": {"kind": "mysql"}, "app_redis": {"kind": "redis"}}},
    )
    forward = releases._evaluate_job_compatibility(job_row, target, manifest("2"), manifest("1"))
    assert forward["compatible"] and forward["entry_changes"] == [
        {"field": "settlement_version", "before": "1", "after": "2"},
    ]
    backward = releases._evaluate_job_compatibility(job_row, target, manifest("1"), manifest("2"))
    assert not backward["compatible"] and backward["issues"][0]["code"] == "unsupported_settlement"
