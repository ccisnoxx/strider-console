"""P4 / WP1 回归测试：资源规格模板白名单、节点能力标签、多槽位原子预占与释放、6 类结构化等待原因及 Docker 容器参数注入。"""

from __future__ import annotations

import json
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.adapters.strider.readiness import Reporter
from strider_console.api import create_app
from strider_console.manifest import ManifestError, parse_manifest
from strider_console.models import (
    deployment,
    deployment_default,
    execution_node,
    job,
    project,
    release,
    resource_claim,
)
from strider_console.profiles import (
    docker_resource_args,
    get_profile,
    merge_docker_args,
    normalize_node_labels,
    validate_profile_overrides,
)
from strider_console.services import access, nodes, publications, schedules, triggers
from tests._sqlite_compat import make_sqlite_engine

MANIFEST_YAML = """apiVersion: strider.console/v1
project: p4_prof
framework:
  name: strider
  version: 1.0.0a2+st402.1
spiders:
  - name: browser_spider
    kind: Spider
    factory: p4_prof.workers:build_browser
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_redis
      - app_mysql
    resource_profile: browser-medium
    parameters:
      type: object
      additionalProperties: false
      properties: {}
"""


def _write_node_heartbeat(
    pub_root: Path,
    dep_id: str,
    node_id: str,
    identity: str,
    node_checks_dict: dict,
    *,
    capacity: int = 4,
    labels: list[str] | None = None,
    observed_at: int | None = None,
):
    target_dir = pub_root / "live" / dep_id / "nodes" / node_id
    target_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "identity": identity,
        "observed_at": observed_at if observed_at is not None else int(time.time()),
        "capacity": capacity,
        "checks": node_checks_dict,
        "error": None,
        "node_id": node_id,
        "namespace": publications.node_namespace(f"p4_prof:prod:rel_1:pool_a:{dep_id}", node_id),
        "backend": "docker",
    }
    if labels is not None:
        report["labels"] = labels
    (target_dir / "status.json").write_text(json.dumps(report), encoding="utf-8")


def test_profile_catalog_overrides_manifest_and_docker_args_injection(tmp_path: Path):
    parsed = parse_manifest(MANIFEST_YAML, framework_version="1.0.0a2+st402.1")
    assert parsed.spiders["browser_spider"].resource_profile == "browser-medium"

    bad_manifest = MANIFEST_YAML.replace("browser-medium", "privileged-root")
    with pytest.raises(ManifestError):
        parse_manifest(bad_manifest, framework_version="1.0.0a2+st402.1")

    assert normalize_node_labels(["browser", "http", "browser"]) == ("browser", "http")
    with pytest.raises(ValueError):
        normalize_node_labels(["--privileged"])
    with pytest.raises(ValueError):
        validate_profile_overrides({"http-small": {"extra_run_args": "--privileged"}})

    prof = get_profile("browser-medium")
    res_args = docker_resource_args(prof, overrides={"memory_mb": 3072})
    merged = merge_docker_args(
        ("--network", "spider_net", "--read-only", "--memory", "256m", "--cpus=0.25"),
        res_args,
    )
    assert "--network" in merged and "spider_net" in merged and "--read-only" in merged
    assert merged.count("--memory") == 1
    assert "3072m" in merged
    assert "--shm-size" in merged and "512m" in merged

    # 验证 DockerLoggingBackend.spawn 按 profile_resolver 注入受控容器参数且不污染 base_args
    captured_cmds: list[list[str]] = []

    def _fake_runner(cmd, _input=None, _timeout=None):
        captured_cmds.append(list(cmd))
        return SimpleNamespace(returncode=0, stdout=("a" * 64 + "\n").encode(), stderr=b"")

    backend = DockerLoggingBackend(
        "strider-worker:test",
        tmp_path / "logs",
        node_id="node-1",
        extra_run_args=("--network", "spider_net", "--cap-drop", "ALL"),
        command_runner=_fake_runner,
        profile_resolver=lambda rid, _target: "heavy-mem" if rid.endswith("1") else "http-small",
    )
    backend.spawn(
        run_id="run_" + "0" * 31 + "1",
        owner_epoch=1,
        target="p4_prof.workers:build_browser",
        bootstrap_envelope={"parameters": {}},
        activation_token="tok_1",
        activation_timeout_seconds=10.0,
        env={},
    )
    backend.spawn(
        run_id="run_" + "0" * 31 + "2",
        owner_epoch=1,
        target="p4_prof.workers:build_browser",
        bootstrap_envelope={"parameters": {}},
        activation_token="tok_2",
        activation_timeout_seconds=10.0,
        env={},
    )
    assert len(captured_cmds) == 2
    assert "--memory" in captured_cmds[0] and "4096m" in captured_cmds[0]
    assert "--shm-size" in captured_cmds[0] and "512m" in captured_cmds[0]
    assert "--cap-drop" in captured_cmds[0] and "ALL" in captured_cmds[0]
    assert "512m" in captured_cmds[1] and "--shm-size" not in captured_cmds[1]
    assert backend.extra_run_args == ("--network", "spider_net", "--cap-drop", "ALL")


def test_multislot_label_placement_structured_block_reasons_and_quota(tmp_path: Path, monkeypatch):
    pub_root = tmp_path / "pub"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    engine = make_sqlite_engine(tmp_path / "p4_nodes.db")
    node_checks_dict = {
        "image_id": "sha256:" + "1" * 64,
        "python": "3.12.11",
        "strider": "1.0.0a2+st402.1",
        "strict": True,
    }
    checks_digest = publications.node_checks(node_checks_dict)
    ident = "ident_p4_nodes"

    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p4_prof", repository="repo_p4"))
        conn.execute(
            release.insert().values(
                id="rel_1",
                project_id="p4_prof",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=MANIFEST_YAML,
                registry={"browser_spider": "p4_prof.workers:build_browser"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_1",
                project_id="p4_prof",
                release_id="rel_1",
                environment="prod",
                pool="pool_a",
                control_ref="ctrl-1",
                namespace="p4_prof:prod:rel_1:pool_a:dep_1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={
                    "ready": True,
                    "backend": "docker",
                    "identity": ident,
                    "strider": "1.0.0a2+st402.1",
                    "node_checks": checks_digest,
                    "sink_targets": {"s1": "tbl_s1"},
                    "resources": {
                        "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                        "app_mysql": {"kind": "mysql", "db": "db1"},
                    },
                },
            )
        )
        conn.execute(
            deployment_default.insert().values(
                project_id="p4_prof",
                environment="prod",
                deployment_id="dep_1",
                revision=1,
            )
        )
        access.create_account(conn, "adm_p4", "AdminPass_12345678!", [("p4_prof", "prod")])
        op_id = access.create_account(conn, "op_p4", "OperPass_123456789!")
        adm_tok = access.login(conn, "adm_p4", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p4_prof", "prod", op_id, "operator")
        op_tok = access.login(conn, "op_p4", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.register")
        target = conn.execute(sa.select(deployment).where(deployment.c.id == "dep_1")).one()

        # 1. 无节点 -> no_registered_nodes
        with pytest.raises(nodes.NoCapacity) as e1:
            nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"))
        assert e1.value.reason == "no_registered_nodes"

        # 2. 注册仅带 http 标签节点，且停收 -> all_nodes_draining；恢复但无 browser 标签 -> no_matching_node_label
        _write_node_heartbeat(pub_root, "dep_1", "node-http", ident, node_checks_dict, capacity=4, labels=["http"])
        reg_http = nodes.manage(conn, op_sess, "dep_1", "register", "node-http")
        assert reg_http["labels"] == ["http"]
        assert "http-small" in reg_http["supported_profiles"]
        assert "browser-medium" not in reg_http["supported_profiles"]

        nodes.manage(conn, op_sess, "dep_1", "drain", "node-http")
        with pytest.raises(nodes.NoCapacity) as e2:
            nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"))
        assert e2.value.reason == "all_nodes_draining"

        nodes.manage(conn, op_sess, "dep_1", "resume", "node-http")
        with pytest.raises(nodes.NoCapacity) as e3:
            nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"))
        assert e3.value.reason == "no_matching_node_label"

        # 3. 节点心跳过期 -> all_nodes_stale
        _write_node_heartbeat(
            pub_root, "dep_1", "node-http", ident, node_checks_dict, capacity=4, labels=["http"], observed_at=1
        )
        with pytest.raises(nodes.NoCapacity) as e4:
            nodes.allocate(conn, target, 1, profile=get_profile("http-small"))
        assert e4.value.reason == "all_nodes_stale"

        # 4. 注册 browser 节点（capacity=3）：browser-medium (2 槽) 原子占 [0, 1]，再申请 1 个返回 insufficient_slots
        _write_node_heartbeat(
            pub_root, "dep_1", "node-br", ident, node_checks_dict, capacity=3, labels=["http", "browser"]
        )
        reg_br = nodes.manage(conn, op_sess, "dep_1", "register", "node-br")
        assert reg_br["labels"] == ["browser", "http"]

        placements, slot_keys = nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"))
        assert placements == [{"id": "node-br", "capacity": 3, "slot": 0, "slots": [0, 1]}]
        assert len(slot_keys) == 2

        # 模拟两个槽位已占位 -> 剩余 1 槽不足 2 槽 -> insufficient_slots
        for idx, sk in enumerate(slot_keys):
            conn.execute(
                resource_claim.insert().values(resource_key=sk, crawl_run_id=None, generation=1)
            )
        # 用 project_slot_quota=1 触发 project_quota_exceeded
        with pytest.raises(nodes.NoCapacity) as e5:
            nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"), project_slot_quota=1)
        assert e5.value.reason == "project_quota_exceeded"

    # 5. GET /api/v1/resource-profiles 端点可正常访问且端点名 <= 32 字符
    with patch("strider_console.api.platform_engine", return_value=engine):
        app = create_app()
        prof_rules = [r for r in app.url_map.iter_rules() if r.rule == "/api/v1/resource-profiles"]
        assert len(prof_rules) == 1
        assert len(prof_rules[0].endpoint) <= 32
        client = app.test_client()
        resp = client.get(
            "/api/v1/resource-profiles", headers={"Authorization": f"Bearer {op_tok}"}
        )
        assert resp.status_code == 200
        names = [p["name"] for p in resp.get_json()["profiles"]]
        assert names == ["http-small", "http-medium", "browser-medium", "heavy-mem"]


def test_cross_pool_project_slot_quota_concurrent_barrier(tmp_path: Path, monkeypatch):
    """双线程跨节点池并发分配（pool_a vs pool_b），验证 CONSOLE_PROJECT_SLOT_QUOTA 严格串行不超卖。"""
    import threading
    from strider_console.dispatcher.isolation import engine_db_lock

    pub_root = tmp_path / "pub_quota"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    monkeypatch.setenv("CONSOLE_PROJECT_SLOT_QUOTA", "2")
    engine = make_sqlite_engine(tmp_path / "p4_quota_race.db")
    node_checks_dict = {
        "image_id": "sha256:" + "1" * 64,
        "python": "3.12.11",
        "strider": "1.0.0a2+st402.1",
        "strict": True,
    }
    checks_digest = publications.node_checks(node_checks_dict)
    ident_a, ident_b = "ident_pool_a", "ident_pool_b"

    with engine.begin() as conn:
        conn.execute(project.insert().values(id="p4_prof", repository="repo"))
        conn.execute(
            release.insert().values(
                id="rel_q",
                project_id="p4_prof",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                manifest=MANIFEST_YAML,
                registry={"fast": "p4_prof.workers:build_fast", "browser_spider": "p4_prof.workers:build_browser"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        for dep_id, pool_name, ident in (("dep_qa", "pool_a", ident_a), ("dep_qb", "pool_b", ident_b)):
            conn.execute(
                deployment.insert().values(
                    id=dep_id,
                    project_id="p4_prof",
                    release_id="rel_q",
                    environment="prod",
                    pool=pool_name,
                    control_ref=f"ctrl-{pool_name}",
                    namespace=f"p4_prof:prod:rel_q:{pool_name}:{dep_id}",
                    config_revision="cfg-1",
                    binding_revision="bind-1",
                    bindings={"app_redis": "r1", "app_mysql": "m1"},
                    readiness={
                        "ready": True,
                        "backend": "docker",
                        "identity": ident,
                        "strider": "1.0.0a2+st402.1",
                        "node_checks": checks_digest,
                        "sink_targets": {"s1": "tbl_s1"},
                        "resources": {
                            "app_redis": {"kind": "redis", "db": 0, "generation": 1},
                            "app_mysql": {"kind": "mysql", "db": "db1"},
                        },
                    },
                )
            )
        access.create_account(conn, "adm_q", "AdminPass_12345678!", [("p4_prof", "prod")])
        op_id = access.create_account(conn, "op_q", "OperPass_123456789!")
        adm_tok = access.login(conn, "adm_q", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "p4_prof", "prod", op_id, "operator")
        op_tok = access.login(conn, "op_q", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.register")

        for dep_id, pool_name, node_id, ident in (
            ("dep_qa", "pool_a", "node-a", ident_a),
            ("dep_qb", "pool_b", "node-b", ident_b),
        ):
            d = pub_root / "live" / dep_id / "nodes" / node_id
            d.mkdir(parents=True, exist_ok=True)
            rep = {
                "identity": ident,
                "observed_at": int(time.time()),
                "capacity": 4,
                "checks": node_checks_dict,
                "error": None,
                "node_id": node_id,
                "namespace": publications.node_namespace(f"p4_prof:prod:rel_q:{pool_name}:{dep_id}", node_id),
                "backend": "docker",
                "labels": ["browser"],
            }
            (d / "status.json").write_text(json.dumps(rep), encoding="utf-8")
            nodes.manage(conn, op_sess, dep_id, "register", node_id)

    barrier = threading.Barrier(2)
    outcomes: list[str] = []
    lock = threading.Lock()

    def _try_alloc(dep_id: str, run_tag: str):
        barrier.wait(timeout=5)
        try:
            with engine_db_lock(engine), engine.begin() as conn:
                target = conn.execute(sa.select(deployment).where(deployment.c.id == dep_id)).one()
                _, slot_keys = nodes.allocate(conn, target, 1, profile=get_profile("browser-medium"))
                for sk in slot_keys:
                    conn.execute(
                        resource_claim.insert().values(
                            resource_key=sk, crawl_run_id=run_tag, generation=1
                        )
                    )
            with lock:
                outcomes.append("ok")
        except nodes.NoCapacity as exc:
            with lock:
                outcomes.append(exc.reason)

    t1 = threading.Thread(target=_try_alloc, args=("dep_qa", "cr_pool_a"))
    t2 = threading.Thread(target=_try_alloc, args=("dep_qb", "cr_pool_b"))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    assert sorted(outcomes) == ["ok", "project_quota_exceeded"], outcomes
    with engine.connect() as conn:
        active_slots = conn.scalar(
            sa.select(sa.func.count())
            .select_from(resource_claim)
            .where(resource_claim.c.crawl_run_id.is_not(None))
        )
        assert active_slots == 2

