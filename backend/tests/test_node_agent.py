"""阶段 2 回归与验收测试：远程 Docker 执行节点正式启动单元（node_agent）、受控日志代理与重启续采。"""

from __future__ import annotations

import json
import os
import platform
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from importlib.metadata import version
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import yaml
from strider.control import RedisRunStore, RunRecord, RunStatus

from strider_console.adapters.strider.output import Capture
from strider_console.adapters.strider.readiness import installed_lock
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.models import project
from strider_console.node_agent import NodeAgent, NodeConfig, NodeConfigError
from strider_console.services import access, logs, nodes, publications, releases
from strider_console.services.snapshots import request_digest
from strider_console.runners.bundler import write_script_entries_bundle
from tests.fixtures_settlement import observed_governance

REPO_ROOT = Path(__file__).resolve().parents[2]


def _docker_manifest(project_id: str, entry: str) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        f"  version: {version('strider')}\n"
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
    )


def _prepare_remote_publication(pub_root: Path, biz_redis, *, project_id: str, entry: str, target_id: str):
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, f"ds_{project_id}", generation=1)
    manifest_text = _docker_manifest(project_id, entry)
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    digest = "sha256:" + "a" * 64
    build_id = f"rel_{project_id}_1"
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_node_srv", "db": "biz_db"},
    }
    artifacts = {
        build_id: {
            "repository": f"https://example.com/{project_id}.git",
            "git_ref": "refs/heads/main",
            "git_sha": "7" * 40,
            "image_digest": digest,
            "image_id": digest,
            "source_digest": digest,
            "lock_digest": digest,
            "python_version": "3.12.11",
            "framework_version": version("strider"),
            "manifest": manifest_text,
            "registry": registry,
            "passed": True,
        }
    }
    targets = {
        target_id: {
            "project_id": project_id,
            "environment": "prod",
            "release_id": build_id,
            "pool": "pool_a",
            "control_ref": "ctrl_docker",
            "config_revision": "cfg_1",
            "binding_revision": "bind_1",
            "bindings": bindings,
            "backend": "docker",
        }
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets), encoding="utf-8")
    checks = {
        "entries": {entry: "Spider"},
        "queue_governance": observed_governance(entry),
        "image_id": digest,
        "python": "3.12.11",
        "strider": version("strider"),
        "registry_digest": request_digest(registry),
        "bindings": bindings,
        "redis_generations": {"app_redis": 1},
        "redis_process_ids": {"app_redis": ident.process_run_id},
        "pipeline": f"{project_id}_sink",
        "delivery": ["transactional"],
        "sink_targets": {f"{project_id}_sink": "items"},
        "strict": True,
        "preflight_pids": {entry: 5001},
    }
    return {
        "build_id": build_id,
        "target_id": target_id,
        "repository": artifacts[build_id]["repository"],
        "checks": checks,
    }


def test_node_deployment_requires_installed_framework_version(redis_factory, tmp_path):
    from strider_console.node_agent import load_deployment_context

    _prepare_remote_publication(
        tmp_path, redis_factory("c01_node"), project_id="c01", entry="books", target_id="dep1"
    )
    context = load_deployment_context(tmp_path, "dep1", "node1")
    assert context.build["framework_version"] == version("strider")
    path = tmp_path / "artifacts.json"
    artifacts = json.loads(path.read_text(encoding="utf-8"))
    item = artifacts["rel_c01_1"]
    item["manifest"] = item["manifest"].replace(item["framework_version"], "1.0.0a2")
    item["framework_version"] = "1.0.0a2"
    path.write_text(json.dumps(artifacts), encoding="utf-8")
    with pytest.raises(NodeConfigError, match="部署指定的 Strider 版本"):
        load_deployment_context(tmp_path, "dep1", "node1")


def test_node_agent_live_inspect_forwards_session_provider_checks():
    provider_checks = {
        "sess_live": {
            "provider": "external_vault",
            "reachable": True,
            "session_ref_exists": True,
            "version": 3,
            "expires_at": time.time() + 3600,
            "requires_manual_intervention": False,
            "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
        }
    }
    config = NodeConfig.from_dict(
        {
            "node_id": "node_live",
            "deployment_id": "dep_live",
            "publications_root": "/tmp/publications",
            "log_root": "/tmp/logs",
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "log_proxy": {"token": "node-live-token"},
            "live_inspect": {
                "image_id": "sha256:" + "a" * 64,
                "baked": {},
                "session_provider_checks": provider_checks,
            },
        }
    )
    agent = NodeAgent.__new__(NodeAgent)
    agent.config = config
    agent.context = SimpleNamespace(
        plan={"session_bindings": {"sess_live": {"provider": "external_vault"}}},
        build={},
        registry={},
        node_namespace="node_namespace",
    )
    agent.reporter = SimpleNamespace(
        publish=lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("live inspect should not publish a failure")
        )
    )

    with patch(
        "strider_console.node_agent.inspect_readiness",
        return_value={"session_providers": provider_checks},
    ) as inspect:
        checks = agent._resolve_checks()

    assert inspect.call_args.kwargs["session_provider_checks"] == provider_checks
    assert checks["session_providers"] == provider_checks


def test_node_agent_live_inspect_runs_secret_provider_readiness_chain(tmp_path: Path):
    project_root = tmp_path / "worker"
    (project_root / "scripts").mkdir(parents=True)
    (project_root / "scripts/sync.py").write_text("print('ok')\n", encoding="utf-8")
    framework_version = version("strider")
    manifest_text = yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": "secret_node",
            "framework": {"name": "strider", "version": framework_version},
            "entries": [
                {
                    "name": "daily_sync",
                    "kind": "PythonScript",
                    "script": {"path": "scripts/sync.py"},
                    "capabilities": {"secret": {"ref": "api_key"}},
                    "execution": {"mode": "oneshot", "replicas": 1},
                    "connections": [],
                    "parameters": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": {},
                    },
                }
            ],
        },
        sort_keys=False,
    )
    registry = write_script_entries_bundle(
        manifest_text,
        project_root / "_strider_script_entries.py",
        module_name="_strider_script_entries",
        framework_version=framework_version,
    )
    metadata = tmp_path / "metadata.json"
    metadata.write_text(
        json.dumps({"api_key": {"version": 5, "capabilities": ["read_once"]}}), encoding="utf-8"
    )
    values = tmp_path / "secret-values"
    values.mkdir()
    (values / "api_key").write_bytes(b"TOP_SECRET_VALUE")
    digest = "sha256:" + "a" * 64
    build = {
        "id": "rel_secret_node_1",
        "git_sha": "1" * 40,
        "manifest": manifest_text,
        "registry": registry,
        "framework_version": framework_version,
        "lock_digest": installed_lock(),
        "validation": {
            "image_id": digest,
            "source_digest": digest,
            "python_version": platform.python_version(),
            "lock_digest": installed_lock(),
        },
    }
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(project_root), str(Path("backend/src").resolve()), env.get("PYTHONPATH", "")]
    )
    env["STRIDER_SECRET_PROVIDER_METADATA_FILE"] = str(metadata)
    env["STRIDER_SECRET_PROVIDER_VALUE_DIR"] = str(values)
    env["STRIDER_PROJECT_ROOT"] = str(project_root)
    config = NodeConfig.from_dict(
        {
            "node_id": "node_secret",
            "deployment_id": "dep_secret",
            "publications_root": str(tmp_path / "pub"),
            "log_root": str(tmp_path / "logs"),
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "worker_env": env,
            "secret_provider_mounts": [
                {"source": str(metadata), "target": str(metadata)},
                {"source": str(values), "target": str(values)},
            ],
            "log_proxy": {"token": "node-secret-token"},
            "live_inspect": {
                "image_id": digest,
                "baked": {
                    "id": build["id"],
                    "git_sha": build["git_sha"],
                    "source_digest": digest,
                    "manifest": manifest_text,
                },
                "registry": registry,
                "env": {
                    "STRIDER_SECRET_PROVIDER_METADATA_FILE": str(tmp_path / "wrong-metadata.json"),
                    "STRIDER_SECRET_PROVIDER_VALUE_DIR": str(tmp_path / "wrong-values"),
                },
            },
        }
    )
    agent = NodeAgent.__new__(NodeAgent)
    agent.config = config
    agent.context = SimpleNamespace(
        plan={"bindings": {}},
        build=build,
        registry=registry,
        node_namespace="secret_node_namespace",
    )
    agent.reporter = SimpleNamespace(publish=lambda *args, **kwargs: None)

    checks = agent._resolve_checks()

    assert checks["secret_providers"]["daily_sync"] == {
        "provider": "file",
        "reachable": True,
        "secret_ref_exists": True,
        "version": 5,
        "expires_at": None,
        "capabilities": ["read_once"],
    }

    failures: list[dict] = []
    agent.reporter = SimpleNamespace(publish=lambda *args, **kwargs: failures.append(kwargs))
    config.worker_env.pop("STRIDER_SECRET_PROVIDER_METADATA_FILE")
    with pytest.raises(NodeConfigError, match="成对配置"):
        agent._resolve_checks()
    assert failures == []

    config.worker_env["STRIDER_SECRET_PROVIDER_METADATA_FILE"] = str(metadata)
    config.worker_env.pop("STRIDER_SECRET_PROVIDER_VALUE_DIR")
    failures.clear()
    with pytest.raises(NodeConfigError, match="成对配置"):
        agent._resolve_checks()
    assert failures == []

    config.worker_env["STRIDER_SECRET_PROVIDER_VALUE_DIR"] = str(values)
    config.worker_env["STRIDER_SECRET_PROVIDER_VALUE_DIR"] = str(tmp_path / "missing-values")
    failures.clear()
    with pytest.raises(NodeConfigError, match="target"):
        agent._resolve_checks()
    assert failures == []

    config.worker_env["STRIDER_SECRET_PROVIDER_VALUE_DIR"] = str(values)
    metadata.write_text(json.dumps({}), encoding="utf-8")
    failures.clear()
    with pytest.raises(NodeConfigError, match="secret_ref_missing"):
        agent._resolve_checks()
    assert failures[-1]["error"] == "secret_ref_missing"


def test_node_config_requires_secret_provider_worker_env_and_mounts_as_a_pair(tmp_path: Path):
    base = {
        "node_id": "node_secret_pair",
        "deployment_id": "dep_secret_pair",
        "publications_root": str(tmp_path / "pub"),
        "log_root": str(tmp_path / "logs"),
        "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
        "log_proxy": {"token": "secret-pair-token"},
        "live_inspect": {"image_id": "sha256:" + "a" * 64, "baked": {}},
    }
    metadata = tmp_path / "metadata.json"
    values = tmp_path / "values"
    values.mkdir()
    mounts = [
        {"source": str(metadata), "target": str(metadata)},
        {"source": str(values), "target": str(values)},
    ]

    with pytest.raises(NodeConfigError, match="成对配置"):
        NodeConfig.from_dict(
            {
                **base,
                "worker_env": {"STRIDER_SECRET_PROVIDER_METADATA_FILE": str(metadata)},
            }
        )

    direct_mounts = ((str(metadata), str(metadata)), (str(values), str(values)))
    direct_base = {
        "node_id": "node_direct_pair",
        "deployment_id": "dep_direct_pair",
        "publications_root": str(tmp_path / "direct-pub"),
        "log_root": str(tmp_path / "direct-logs"),
        "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
        "log_proxy_token": "direct-pair-token",
        "capacity": 1,
        "secret_provider_mounts": direct_mounts,
        "checks": {"ok": True},
    }
    for invalid_env in (None, []):
        with pytest.raises(NodeConfigError, match="worker_env"):
            NodeConfig(**direct_base, worker_env=invalid_env)

    direct_config = NodeConfig(
        **direct_base,
        worker_env={
            "STRIDER_SECRET_PROVIDER_METADATA_FILE": str(metadata),
            "STRIDER_SECRET_PROVIDER_VALUE_DIR": str(values),
        },
    )
    direct_config.worker_env.pop("STRIDER_SECRET_PROVIDER_VALUE_DIR")
    with pytest.raises(NodeConfigError, match="成对配置"):
        direct_config.validate_secret_provider_contract()
    with pytest.raises(NodeConfigError, match="成对配置"):
        NodeConfig.from_dict(
            {
                **base,
                "secret_provider_mounts": mounts,
            }
        )
    with pytest.raises(NodeConfigError, match="成对配置"):
        NodeConfig.from_dict(
            {
                **base,
                "worker_env": {
                    "STRIDER_SECRET_PROVIDER_METADATA_FILE": str(metadata),
                    "STRIDER_SECRET_PROVIDER_VALUE_DIR": str(values),
                },
                "secret_provider_mounts": [],
            }
        )
    with pytest.raises(NodeConfigError, match="成对配置"):
        NodeConfig.from_dict(
            {
                **base,
                "worker_env": {
                    "STRIDER_SECRET_PROVIDER_METADATA_FILE": str(metadata),
                    "STRIDER_SECRET_PROVIDER_VALUE_DIR": str(metadata),
                },
                "secret_provider_mounts": [
                    {"source": str(metadata), "target": str(metadata)},
                ],
            }
        )


def test_node_agent_init_runtime_passes_secret_env_and_mounts_to_real_components(tmp_path: Path):
    metadata = tmp_path / "metadata.json"
    values = tmp_path / "values"
    values.mkdir()
    config = NodeConfig.from_dict(
        {
            "node_id": "node_secret_runtime",
            "deployment_id": "dep_secret_runtime",
            "publications_root": str(tmp_path / "pub"),
            "log_root": str(tmp_path / "logs"),
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "worker_env": {
                "STRIDER_SECRET_PROVIDER_METADATA_FILE": str(metadata),
                "STRIDER_SECRET_PROVIDER_VALUE_DIR": str(values),
            },
            "secret_provider_mounts": [
                {"source": str(metadata), "target": str(metadata)},
                {"source": str(values), "target": str(values)},
            ],
            "log_proxy": {"token": "secret-runtime-token"},
            "live_inspect": {"image_id": "sha256:" + "b" * 64, "baked": {}},
        }
    )
    agent = NodeAgent.__new__(NodeAgent)
    agent.config = config
    agent.context = SimpleNamespace(
        build={
            "framework_version": version("strider"),
            "validation": {"image_id": "sha256:" + "b" * 64},
            "manifest": "",
        },
        registry={},
        node_namespace="secret_runtime_namespace",
    )
    agent.reporter = SimpleNamespace(publish=lambda *args, **kwargs: None)
    agent._command_runner = None
    agent._log_stream_factory = lambda _ref: (None, None)
    agent._resolve_checks = lambda: {}

    with (
        patch("strider_console.node_agent.Redis") as redis_cls,
        patch("strider_console.node_agent.RedisRunStore") as store_cls,
        patch("strider_console.node_agent.RedisCommandQueue") as queue_cls,
        patch("strider_console.node_agent.DockerLoggingBackend") as backend_cls,
        patch("strider_console.node_agent.WorkerSupervisor") as supervisor_cls,
    ):
        agent._init_runtime(with_proxy=False)

    assert redis_cls.called
    assert store_cls.called
    assert queue_cls.called
    backend_kwargs = backend_cls.call_args.kwargs
    assert backend_kwargs["secret_provider_mounts"] == config.secret_provider_mounts
    supervisor_kwargs = supervisor_cls.call_args.kwargs
    assert supervisor_kwargs["env"] == config.worker_env
    assert supervisor_kwargs["execution_backend"] is backend_cls.return_value


def test_node_agent_heartbeat_registration_proxy_auth_and_restart_reattach(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    log_root = tmp_path / "node_logs"
    pub_root.mkdir()
    log_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))

    ctrl_redis = redis_factory("na_ctrl")
    biz_redis = redis_factory("na_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="rnode", entry="remote_sync", target_id="dep_rnode_1"
    )
    node_id = "node_prod_01"
    proxy_token = "node-proxy-secret-token-xyz"
    health_file = tmp_path / "node.healthy"

    # 1. 启动节点代理 #1：校验心跳上报、健康探针、平台节点登记及受控日志代理鉴权
    cfg1 = NodeConfig(
        node_id=node_id,
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="strider-worker:test",
        capacity=4,
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        log_proxy_token=proxy_token,
        heartbeat_interval_sec=1.0,
        reattach_interval_sec=1.0,
        poll_interval_sec=0.1,
        checks=meta["checks"],
        health_file=str(health_file),
        reconcile_on_start=False,
    )
    agent1 = NodeAgent(cfg1)
    agent1.start(start_supervisor=False)
    try:
        assert health_file.is_file()
        # 心跳文件必须通过平台 publications.node_report 严格校验
        expected_id = agent1.context.identity
        report = publications.node_report(meta["target_id"], expected_id, node_id)
        assert report["capacity"] == 4
        assert report["backend"] == "docker"
        assert report["namespace"] == agent1.context.node_namespace

        # 平台侧登记发布物、部署并注册该执行节点 -> 状态 ACCEPTING
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="rnode", repository=meta["repository"]))
            access.create_account(conn, "adm_rn", "AdminPass_12345678!", [("rnode", "prod")])
            op_uid = access.create_account(conn, "op_rn", "OperPass_123456789!")
            adm_tok = access.login(conn, "adm_rn", "AdminPass_12345678!")["access_token"]
            adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
            access.set_role(conn, adm_sess, "rnode", "prod", op_uid, "operator")
            op_tok = access.login(conn, "op_rn", "OperPass_123456789!")["access_token"]
            op_sess = access.authenticate(conn, f"Bearer {op_tok}", "node.register")
            _, st = releases.publish(
                conn,
                op_sess,
                "release.create",
                {"environment": "prod", "artifact_id": meta["build_id"]},
                project_id="rnode",
            )
            assert st == 201
            _, st = releases.publish(
                conn,
                op_sess,
                "deployment.create",
                {"environment": "prod", "release_id": meta["build_id"], "target_id": meta["target_id"]},
            )
            assert st == 201
            reg = nodes.manage(conn, op_sess, meta["target_id"], "register", node_id)
            assert reg["state"] == "ACCEPTING" and reg["capacity"] == 4

        # /healthz 探针返回 200 与节点元信息
        with urllib.request.urlopen(f"{agent1.proxy.base_url}/healthz", timeout=3) as resp:
            assert resp.status == 200
            hdata = json.loads(resp.read().decode("utf-8"))
        assert hdata["node_id"] == node_id and hdata["capacity"] == 4

        # /internal/logs 强制 Bearer 鉴权与严格参数校验
        with pytest.raises(urllib.error.HTTPError) as unauth_err:
            urllib.request.urlopen(f"{agent1.proxy.base_url}/internal/logs", timeout=3)
        assert unauth_err.value.code == 401

        bad_req = urllib.request.Request(
            f"{agent1.proxy.base_url}/internal/logs?control_run_id=bad&execution_id=e1&owner_epoch=1",
            headers={"Authorization": f"Bearer {proxy_token}"},
        )
        with pytest.raises(urllib.error.HTTPError) as bad_err:
            urllib.request.urlopen(bad_req, timeout=3)
        assert bad_err.value.code == 400

        # 2. 模拟节点崩溃前已有活跃 Docker 实例与未封口日志段（1.jsonl）
        active_run_id = "run_" + "a" * 32
        sealed_run_id = "run_" + "b" * 32
        exec_id = "exec_" + "c" * 32

        active_path = logs.directory(log_root, active_run_id, 1, node_id=node_id)
        pre_journal = logs.Journal(active_path, 1048576, 5)
        pre_cap = Capture(pre_journal, 32, owner_epoch=1, collector_source="docker_logs")
        with pre_journal.writing():
            pre_cap.record("stdout", b'strider.event {"level":"INFO","event":"phase.1","message":"before restart"}\n', 1700000100.5)
            pre_cap.record("stdout", b'strider.event {"level":"INFO","event":"phase.2","message":"still running"}\n', 1700000105.2)

        # 同时放一个已封口的旧实例目录，验证重启后绝不会重复关联已封口日志
        sealed_path = logs.directory(log_root, sealed_run_id, 1, node_id=node_id)
        sealed_journal = logs.Journal(sealed_path, 1048576, 5)
        with sealed_journal.writing():
            sealed_journal.emit({"type": "log", "message": "done", "seq": 1, "at": 1700000000.0})
            sealed_journal.emit({"type": "end"})

        # 通过 ProxyReader 在节点重启前读取前两行并保存游标
        reader1 = logs.ProxyReader(
            {"base_url": agent1.proxy.base_url, "token": proxy_token},
            active_run_id,
            exec_id,
            1,
        )
        page_before = reader1.page(None, 50)
        assert page_before["closed"] is False
        assert page_before["gap"] == "collector_interrupted"
        assert len(page_before["events"]) == 2
        cursor_before = page_before["next_cursor"]
        pre_last_seq = page_before["events"][-1]["seq"]

        # 在控制端 RedisRunStore 登记本节点活跃运行的 Docker 容器
        with ctrl_redis.client(decode_responses=False) as raw_r:
            store = RedisRunStore(raw_r, agent1.context.node_namespace)
            store.save(
                RunRecord(
                    run_id=active_run_id,
                    spider_name="remote_sync",
                    status=RunStatus.RUNNING,
                    owner_epoch=1,
                    host_id=node_id,
                    execution_backend="docker",
                    execution_ref="docker:cid_surviving_001",
                )
            )
            store.save(
                RunRecord(
                    run_id=sealed_run_id,
                    spider_name="remote_sync",
                    status=RunStatus.RUNNING,
                    owner_epoch=1,
                    host_id=node_id,
                    execution_backend="docker",
                    execution_ref="docker:cid_sealed_002",
                )
            )
    finally:
        agent1.stop()

    # 3. 节点代理重启（全新 NodeAgent #2）：自动扫描并续采存活容器，保留历史段与游标，不重复关联已封口运行
    observed_since: list[tuple[str, int | None]] = []
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()

    class _CleanProc:
        returncode = 0

        def wait(self, timeout=None):
            return 0

        def poll(self):
            return 0

        def terminate(self):
            pass

    def _reattach_stream(container_ref: str, *, since: int | None = None):
        observed_since.append((container_ref, since))
        return _CleanProc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")

    agent2 = NodeAgent(cfg1, log_stream_factory=_reattach_stream)
    agent2.start(start_supervisor=False)
    try:
        # 幂等性：再次扫描不会重复 attach 正在采集的运行或已封口的运行
        assert agent2.reattach_existing_runs() == []

        with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb") as ew:
            ow.write(b'strider.event {"level":"INFO","event":"phase.3","message":"after restart"}\n')
        assert agent2.backend.flush(timeout=3.0) is True

        assert observed_since == [("docker:cid_surviving_001", 1700000105)]

        # 使用重启前保存的游标继续从节点代理 #2 读取：无 InvalidCursor、出现 reattached 标记、seq 单调递增、最终正常封口！
        reader2 = logs.ProxyReader(
            {"base_url": agent2.proxy.base_url, "token": proxy_token},
            active_run_id,
            exec_id,
            1,
        )
        page_after = reader2.page(cursor_before, 50)
        assert page_after["closed"] is True
        assert "gap" not in page_after
        reattach_gap = next(
            e for e in page_after["events"] if e["type"] == "gap" and e["reason"] == "collector_reattached"
        )
        assert reattach_gap["since"] == 1700000105
        resumed_log = next(
            e for e in page_after["events"] if e["type"] == "log" and e.get("event") == "phase.3"
        )
        assert resumed_log["seq"] > pre_last_seq
        assert page_after["events"][-1]["type"] == "end"

        # 原分段 1.jsonl 保持不变，续采写入 2.jsonl
        assert (active_path / "1.jsonl").is_file()
        assert (active_path / "2.jsonl").is_file()
    finally:
        agent2.stop()


def test_node_agent_cli_exits_cleanly_on_sigterm_and_templates_are_valid(redis_factory, tmp_path):
    pub_root = tmp_path / "pub"
    log_root = tmp_path / "logs"
    pub_root.mkdir()
    log_root.mkdir()
    ctrl_redis = redis_factory("na_sig_ctrl")
    biz_redis = redis_factory("na_sig_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="sigp", entry="sig_sync", target_id="dep_sig_1"
    )
    checks_file = tmp_path / "checks.json"
    checks_file.write_text(json.dumps(meta["checks"]), encoding="utf-8")
    health_file = tmp_path / "sig.healthy"
    cfg_file = tmp_path / "node.json"
    cfg_file.write_text(
        json.dumps(
            {
                "node_id": "node_sig_1",
                "deployment_id": meta["target_id"],
                "publications_root": str(pub_root),
                "log_root": str(log_root),
                "worker_image": "strider-worker:test",
                "capacity": 2,
                "control_redis": ctrl_redis.endpoint,
                "log_proxy": {"host": "127.0.0.1", "port": 0, "token": "sig-token-123"},
                "checks_file": str(checks_file),
                "health_file": str(health_file),
                "heartbeat_interval_sec": 1.0,
                "poll_interval_sec": 0.1,
                "reconcile_on_start": False,
            }
        ),
        encoding="utf-8",
    )

    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT / "backend" / "src")}
    proc = subprocess.Popen(
        [sys.executable, "-m", "strider_console.node_agent", "--config", str(cfg_file)],
        env=env,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.time() + 10
        while not health_file.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert health_file.exists(), proc.stderr.read()
        t0 = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=5)
        assert rc == 0, proc.stderr.read()
        assert time.monotonic() - t0 < 3.0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # 校验生产节点模板与配置示例可被解析且符合契约
    compose = yaml.safe_load(
        (REPO_ROOT / "deploy" / "production" / "node-agent.compose.yaml").read_text(encoding="utf-8")
    )
    svc = compose["services"]["node-agent"]
    assert "strider_console.node_agent" in " ".join(svc["command"])
    assert "healthcheck" in svc

    example_cfg = json.loads(
        (REPO_ROOT / "deploy" / "production" / "node-agent.example.json").read_text(encoding="utf-8")
    )
    parsed = NodeConfig.from_dict(example_cfg)
    assert parsed.log_proxy_port == 9100 and parsed.capacity == 4

    parsed_mounts = NodeConfig.from_dict(
        {
            **example_cfg,
            "worker_env": {
                "STRIDER_SECRET_PROVIDER_METADATA_FILE": "/run/secret/metadata.json",
                "STRIDER_SECRET_PROVIDER_VALUE_DIR": "/run/secret/values",
            },
            "secret_provider_mounts": [
                {"source": "/host/secret-metadata.json", "target": "/run/secret/metadata.json"},
                {"source": "/host/secret-values", "target": "/run/secret/values"},
            ],
        }
    )
    assert parsed_mounts.secret_provider_mounts == (
        ("/host/secret-metadata.json", "/run/secret/metadata.json"),
        ("/host/secret-values", "/run/secret/values"),
    )
    with pytest.raises(NodeConfigError, match="可安全挂载"):
        NodeConfig.from_dict(
            {
                **example_cfg,
                "secret_provider_mounts": [
                    {"source": "/host/secret,metadata.json", "target": "/run/secret/metadata.json"}
                ],
            }
        )
    with pytest.raises(NodeConfigError, match="必须指向 secret_provider_mounts"):
        NodeConfig.from_dict(
            {
                **example_cfg,
                "worker_env": {
                    "STRIDER_SECRET_PROVIDER_METADATA_FILE": "/run/secret/wrong.json",
                    "STRIDER_SECRET_PROVIDER_VALUE_DIR": "/run/secret/values",
                },
                "secret_provider_mounts": [
                    {"source": "/host/secret-metadata.json", "target": "/run/secret/metadata.json"},
                ],
            }
        )

    # 缺少 token 或非法 heartbeat_interval 时配置边界立拒
    with pytest.raises(NodeConfigError):
        NodeConfig.from_dict({**example_cfg, "log_proxy": {"host": "0.0.0.0", "port": 9100, "token": ""}})
    with pytest.raises(NodeConfigError):
        NodeConfig.from_dict({**example_cfg, "heartbeat_interval_sec": 30.0})


@pytest.mark.parametrize("failure", ["version", "storage", "missing", "python"])
def test_seed_worker_requires_actual_image_protocol(failure):
    from strider_console.node_agent import _verify_seed_worker
    from strider_console.release_manifest import probe_installed_strider

    probe = probe_installed_strider()
    image = "sha256:" + "1" * 64
    actual = [[3, 12], probe["installed_version"], dict(probe["protocols"])]
    if failure == "version":
        actual[1] = "1.0.0a3"
    elif failure == "storage":
        actual[2]["storage_schema_version"] = "2"
    elif failure == "python":
        actual[0] = [3, 11]

    def runner(cmd, data, timeout):
        assert data is None and "--pull=never" in cmd and image in cmd and "--rm" in cmd
        assert cmd[cmd.index("--network") + 1] == "none"
        return SimpleNamespace(returncode=int(failure == "missing"), stdout=json.dumps(actual))

    with pytest.raises(NodeConfigError, match="投种协议"):
        _verify_seed_worker("docker", image, probe["installed_version"], command_runner=runner)


@pytest.mark.parametrize("fault", ["unknown_image", "epoch", "digest", "identity", "node_checks", "missing"])
def test_seed_spawn_must_match_queued_deployment_before_docker(tmp_path, fault):
    from strider_console.adapters.strider.output import DockerLoggingBackend
    from strider_console.release_manifest import PROTOCOL_VERSIONS

    agent = object.__new__(NodeAgent)
    agent.config = SimpleNamespace(node_id="node-a")
    target = "orders:build"
    agent.context = SimpleNamespace(node_namespace="base:node:node-a", identity="deploy", registry={"orders": target})
    agent._checks = {"docker_seed_protocol": dict(PROTOCOL_VERSIONS), "image_id": "sha256:" + "a" * 64}
    agent.store = SimpleNamespace(get=lambda key: SimpleNamespace(
        has_seed_plan=True, owner_epoch=2, host_id="node-a", request_digest="digest", spider_name="orders",
    ))
    pointer = {"digest": "digest", "identity": "deploy", "profile": "http-small",
               "node_checks": publications.node_checks(agent._checks)}
    if fault in pointer:
        pointer[fault] = "other"
    agent._redis = SimpleNamespace(get=lambda key: None if fault == "missing" else json.dumps(pointer))
    calls = []
    image = agent._checks["image_id"]
    backend = DockerLoggingBackend(
        image, tmp_path, verify_container_image=fault != "unknown_image", expected_image_id=image,
        seed_profile_resolver=agent._seed_profile, command_runner=lambda cmd: calls.append(cmd),
    )
    with pytest.raises((NodeConfigError, RuntimeError), match="Docker 投种"):
        backend.spawn(
            run_id="test", target=target, owner_epoch=1 if fault == "epoch" else 2,
            bootstrap_envelope={"docker_seed": {"cooperation": {}}},
        )
    assert calls == []
