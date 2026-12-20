"""Phase 2 WP10：runtime_attestation 镜像实测探针、parquet 可用性预检与脚本扩展预检测试。"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from importlib.metadata import version
from types import SimpleNamespace

import pytest

from strider_console.adapters.strider import readiness
from strider_console.adapters.strider.readiness import Reporter
from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import parse_manifest
from strider_console.node_agent import NodeAgent, NodeConfig, NodeConfigError
from strider_console.runners.bundler import write_script_entries_bundle
from strider_console.runners.session_client import (
    FileCasSessionStore,
    RedisCasSessionStore,
    SessionCoordinator,
)
from strider_console.services import publications
from strider_console.services.publications import Rejected

FW = version("strider")
PY_VER = platform.python_version()
SHA_IMG = "sha256:" + "d" * 64


def _hybrid_manifest(*, fmt: str = "jsonl", stack: str = "python-node-browser") -> str:
    prof_line = "    resource_profile: browser-medium\n" if "browser" in stack else ""
    fields_line = "          required_fields: [sku_id]\n" if fmt != "file" else ""
    return f"""
apiVersion: strider.console/v1
project: hybrid_proj
framework:
  name: strider
  version: "{FW}"
entries:
  - name: hybrid_collect
    kind: PythonScript
    script:
      path: scripts/collect.py
      arg_mode: cli_flags
      timeout_seconds: 300
      log_mode: structured_only
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: {stack}
{prof_line}    connections: []
    capabilities:
      data_sources: [html, json_api]
      transport: mixed
      request_processor: javascript
      session:
        mode: shared_ref
        ref: sess_hybrid
        restore_strategy: cookie_and_storage
      telemetry:
        mode: sdk
    settlement:
      adapter: script.artifact_check
      version: "1"
      artifacts:
        - id: out_data
          relative_path: "out/data.{fmt}"
          format: {fmt}
{fields_line}          min_records: 1
          max_bytes: 1048576
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""


def _build_fixture_project(tmp_path, manifest_text: str, *, npm_lock_bytes: bytes = b'{"lockfileVersion":3}'):
    proj_dir = tmp_path / "proj"
    (proj_dir / "scripts").mkdir(parents=True, exist_ok=True)
    (proj_dir / "scripts" / "collect.py").write_text("print('ok')\n", encoding="utf-8")
    lock_file = proj_dir / "package-lock.json"
    lock_file.write_bytes(npm_lock_bytes)
    npm_digest = "sha256:" + hashlib.sha256(npm_lock_bytes).hexdigest()

    mod_name = f"_wp10_entries_{tmp_path.name.replace('-', '_')}"
    reg = write_script_entries_bundle(
        manifest_text,
        proj_dir / f"{mod_name}.py",
        module_name=mod_name,
        framework_version=FW,
    )
    env = dict(os.environ)
    env["STRIDER_PROJECT_ROOT"] = str(proj_dir)
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{proj_dir}{os.pathsep}{existing_pp}" if existing_pp else str(proj_dir)
    return proj_dir, lock_file, npm_digest, reg, env


def test_readiness_probes_node_browser_and_npm_lock_digest(tmp_path):
    manifest_text = _hybrid_manifest(fmt="jsonl", stack="python-node-browser")
    _proj_dir, lock_file, npm_digest, reg, env = _build_fixture_project(tmp_path, manifest_text)
    att = {
        "stacks": ["python", "python-node-browser"],
        "node_version": "22.14.0",
        "npm_lock_digest": npm_digest,
        "browser_engine": "chromium",
        "browser_version": "134.0.6998.35",
    }
    lock_digest = readiness.installed_lock()
    build = {
        "id": "rel_hybrid",
        "git_sha": "2" * 40,
        "lock_digest": lock_digest,
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": reg,
        "validation": {
            "image_id": SHA_IMG,
            "source_digest": SHA_IMG,
            "python_version": PY_VER,
            "runtime_attestation": att,
        },
    }
    baked = {
        "id": "rel_hybrid",
        "git_sha": "2" * 40,
        "source_digest": SHA_IMG,
        "manifest": manifest_text,
        "runtime_attestation": att,
        "npm_lock_path": str(lock_file),
    }
    plan = {"bindings": {}}

    def ok_probe(argv, _env):
        if argv[0] == "node":
            return SimpleNamespace(returncode=0, stdout="v22.14.0\n", stderr="")
        if "chromium" in argv[0]:
            return SimpleNamespace(returncode=0, stdout="Chromium 134.0.6998.35\n", stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="unknown")

    report = readiness.inspect(
        plan,
        build,
        image_id=SHA_IMG,
        baked=baked,
        registry=reg,
        env=env,
        runtime_command_runner=ok_probe,
    )
    assert report["runtime_attestation"] == att
    contract = report["entry_contracts"]["hybrid_collect"]
    assert contract["settlement_adapter"] == "script.artifact_check"
    assert contract["session_ref"] == "sess_hybrid"
    assert contract["artifacts"][0]["id"] == "out_data"

    # 1. Node 版本不匹配 -> runtime_mismatch
    def bad_node(argv, _env):
        if argv[0] == "node":
            return SimpleNamespace(returncode=0, stdout="v20.11.0\n", stderr="")
        return ok_probe(argv, _env)

    with pytest.raises(Rejected) as exc:
        readiness.inspect(
            plan, build, image_id=SHA_IMG, baked=baked, registry=reg, env=env, runtime_command_runner=bad_node
        )
    assert exc.value.reason == "runtime_mismatch"

    # 2. Browser 版本不匹配 -> runtime_mismatch
    def bad_browser(argv, _env):
        if "chromium" in argv[0]:
            return SimpleNamespace(returncode=0, stdout="Chromium 120.0.0.1\n", stderr="")
        return ok_probe(argv, _env)

    with pytest.raises(Rejected) as exc:
        readiness.inspect(
            plan, build, image_id=SHA_IMG, baked=baked, registry=reg, env=env, runtime_command_runner=bad_browser
        )
    assert exc.value.reason == "runtime_mismatch"

    # 3. package-lock.json 摘要漂移 -> runtime_mismatch
    lock_file.write_bytes(b'{"lockfileVersion":3,"tampered":true}')
    with pytest.raises(Rejected) as exc:
        readiness.inspect(
            plan, build, image_id=SHA_IMG, baked=baked, registry=reg, env=env, runtime_command_runner=ok_probe
        )
    assert exc.value.reason == "runtime_mismatch"


def test_readiness_attests_metadata_only_session_provider_checks(tmp_path):
    manifest_text = _hybrid_manifest(fmt="jsonl", stack="python")
    _proj_dir, _lock_file, _npm_digest, reg, env = _build_fixture_project(tmp_path, manifest_text)
    build = {
        "id": "rel_session_probe",
        "git_sha": "2" * 40,
        "lock_digest": readiness.installed_lock(),
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": reg,
        "validation": {
            "image_id": SHA_IMG,
            "source_digest": SHA_IMG,
            "python_version": PY_VER,
        },
    }
    baked = {
        "id": "rel_session_probe",
        "git_sha": "2" * 40,
        "source_digest": SHA_IMG,
        "manifest": manifest_text,
    }
    plan = {
        "bindings": {},
        "session_bindings": {
            "sess_hybrid": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            }
        },
    }
    provider_checks = {
        "sess_hybrid": {
            "provider": "external_vault",
            "reachable": True,
            "session_ref_exists": True,
            "version": 3,
            "expires_at": time.time() + 3600,
            "requires_manual_intervention": False,
            "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
        }
    }
    report = readiness.inspect(
        plan,
        build,
        image_id=SHA_IMG,
        baked=baked,
        registry=reg,
        env=env,
        session_provider_checks=provider_checks,
    )
    assert report["session_providers"]["sess_hybrid"]["version"] == 3

    with pytest.raises(Rejected) as exc_info:
        readiness.inspect(
            plan,
            build,
            image_id=SHA_IMG,
            baked=baked,
            registry=reg,
            env=env,
        )
    assert exc_info.value.reason == "session_provider_probe_missing"


def test_node_agent_live_inspect_end_to_end_session_provider_readiness(tmp_path):
    """NodeAgent live_inspect must execute the real readiness/session-provider path."""
    manifest_text = _hybrid_manifest(fmt="jsonl", stack="python")
    _proj_dir, _lock_file, _npm_digest, reg, env = _build_fixture_project(tmp_path, manifest_text)
    build = {
        "id": "rel_node_live_e2e",
        "git_sha": "2" * 40,
        "lock_digest": readiness.installed_lock(),
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": reg,
        "validation": {
            "image_id": SHA_IMG,
            "source_digest": SHA_IMG,
            "python_version": PY_VER,
        },
    }
    baked = {
        "id": "rel_node_live_e2e",
        "git_sha": "2" * 40,
        "source_digest": SHA_IMG,
        "manifest": manifest_text,
    }
    plan = {
        "bindings": {},
        "session_bindings": {
            "sess_hybrid": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            }
        },
    }
    provider_checks = {
        "sess_hybrid": {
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
            "node_id": "node_live_e2e",
            "deployment_id": "dep_live_e2e",
            "publications_root": str(tmp_path / "publications"),
            "log_root": str(tmp_path / "logs"),
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "log_proxy": {"token": "node-live-e2e-token"},
            "live_inspect": {
                "image_id": SHA_IMG,
                "baked": baked,
                "registry": reg,
                "env": env,
                "session_provider_checks": provider_checks,
            },
        }
    )
    agent = NodeAgent.__new__(NodeAgent)
    agent.config = config
    agent.context = SimpleNamespace(plan=plan, build=build, registry=reg, node_namespace="node_namespace")
    agent.reporter = SimpleNamespace(
        publish=lambda *_args, **_kwargs: pytest.fail("successful live inspection must not publish an error")
    )

    checks = agent._resolve_checks()

    assert checks["entries"] == {"hybrid_collect": "PythonScript"}
    assert checks["entry_contracts"]["hybrid_collect"]["session_ref"] == "sess_hybrid"
    assert checks["session_providers"]["sess_hybrid"]["version"] == 3


def test_node_agent_live_inspect_failure_preserves_session_provider_reason(tmp_path, monkeypatch):
    """A live-inspect rejection must survive Reporter publication and node_report unchanged."""
    manifest_text = _hybrid_manifest(fmt="jsonl", stack="python")
    _proj_dir, _lock_file, _npm_digest, reg, env = _build_fixture_project(tmp_path, manifest_text)
    build = {
        "id": "rel_node_live_failure",
        "git_sha": "2" * 40,
        "lock_digest": readiness.installed_lock(),
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": reg,
        "validation": {
            "image_id": SHA_IMG,
            "source_digest": SHA_IMG,
            "python_version": PY_VER,
        },
    }
    baked = {
        "id": "rel_node_live_failure",
        "git_sha": "2" * 40,
        "source_digest": SHA_IMG,
        "manifest": manifest_text,
    }
    plan = {
        "bindings": {},
        "session_bindings": {
            "sess_hybrid": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            }
        },
    }
    deployment_id = "dep_live_failure"
    node_id = "node_live_failure"
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    reporter = Reporter(tmp_path / "live" / deployment_id / "nodes" / node_id, plan, build)
    config = NodeConfig.from_dict(
        {
            "node_id": node_id,
            "deployment_id": deployment_id,
            "publications_root": str(tmp_path),
            "log_root": str(tmp_path / "logs"),
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "log_proxy": {"token": "node-live-failure-token"},
            "live_inspect": {
                "image_id": SHA_IMG,
                "baked": baked,
                "registry": reg,
                "env": env,
                "session_provider_checks": None,
            },
        }
    )
    agent = NodeAgent.__new__(NodeAgent)
    agent.config = config
    agent.context = SimpleNamespace(
        plan=plan,
        build=build,
        registry=reg,
        node_namespace="hybrid_proj:prod:rel_node_live_failure:pool_a:dep_live_failure:node:node_live_failure",
    )
    agent.reporter = reporter

    with pytest.raises(NodeConfigError, match="session_provider_probe_missing"):
        agent._resolve_checks()

    status = json.loads(
        (tmp_path / "live" / deployment_id / "nodes" / node_id / "status.json").read_text(
            encoding="utf-8"
        )
    )
    assert status["error"] == "session_provider_probe_missing"
    with pytest.raises(Rejected) as exc_info:
        publications.node_report(deployment_id, reporter.identity, node_id)
    assert exc_info.value.reason == "session_provider_probe_missing"


@pytest.mark.parametrize(
    "reason",
    [
        "session_provider_probe_missing",
        "session_provider_probe_invalid",
        "session_provider_mismatch",
        "session_provider_unreachable",
        "session_ref_missing",
        "session_expired",
        "manual_verification_required",
        "session_provider_capability_missing",
    ],
)
def test_node_report_preserves_session_provider_reasons(reason, tmp_path, monkeypatch):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    node_dir = tmp_path / "live" / "dep_session_reason" / "nodes" / "node-session-reason"
    node_dir.mkdir(parents=True)
    (node_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": "session_reason_identity",
                "node_id": "node-session-reason",
                "backend": "docker",
                "observed_at": int(time.time()),
                "capacity": 1,
                "error": reason,
                "checks": {"strider": FW},
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(Rejected) as exc_info:
        publications.node_report("dep_session_reason", "session_reason_identity", "node-session-reason")
    assert exc_info.value.reason == reason


@pytest.mark.parametrize(
    "reason",
    [
        "session_provider_probe_missing",
        "session_provider_probe_invalid",
        "session_provider_mismatch",
        "session_provider_unreachable",
        "session_ref_missing",
        "session_expired",
        "manual_verification_required",
        "session_provider_capability_missing",
    ],
)
def test_heartbeat_preserves_session_provider_reasons(reason, tmp_path, monkeypatch):
    """Heartbeat must retain the concrete Session Provider reason from node_report."""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    node_dir = tmp_path / "live" / "dep_session_reason" / "nodes" / "node-session-reason"
    node_dir.mkdir(parents=True)
    (node_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": "session_reason_identity",
                "node_id": "node-session-reason",
                "backend": "docker",
                "observed_at": int(time.time()),
                "capacity": 1,
                "error": reason,
                "checks": {"strider": FW},
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(Rejected) as exc_info:
        publications.heartbeat("dep_session_reason", "session_reason_identity")
    assert exc_info.value.reason == reason


class _MetadataOnlyRedis:
    def __init__(self):
        self.hashes = {}
        self.hgetall_calls = []

    def hgetall(self, key):
        self.hgetall_calls.append(key)
        return dict(self.hashes.get(key, {}))


@pytest.mark.parametrize("provider_kind", ["file", "redis"])
def test_real_session_provider_preflight_flows_into_node_agent_live_inspect(tmp_path, provider_kind):
    """File/Redis adapters must feed SessionCoordinator metadata into real NodeAgent readiness."""
    manifest_text = _hybrid_manifest(fmt="jsonl", stack="python")
    _proj_dir, _lock_file, _npm_digest, reg, env = _build_fixture_project(tmp_path, manifest_text)
    session_ref = "sess_hybrid"
    expires_at = time.time() + 3600

    if provider_kind == "file":
        store = FileCasSessionStore(tmp_path / "file_sessions")
        assert store.try_acquire_refresh_lease(session_ref, "seed_owner", 0, 30.0) is True
        assert (
            store.commit_refresh(
                session_ref,
                "seed_owner",
                0,
                {"cookie": "FILE_SECRET_MUST_NOT_ESCAPE"},
                expires_at,
            )
            is not None
        )
    else:
        redis = _MetadataOnlyRedis()
        store = RedisCasSessionStore(redis, key_prefix="e2e_sessions")
        record_key, _lease_key = store._keys(session_ref)
        redis.hashes[record_key] = {
            b"version": b"7",
            b"expires_at": str(expires_at).encode("ascii"),
            b"state_json": b'{"cookie":"REDIS_SECRET_MUST_NOT_ESCAPE"}',
            b"requires_manual_intervention": b"0",
        }

    provider_checks = SessionCoordinator(store, owner_id="node-preflight").preflight(session_ref)
    assert provider_checks["provider"] == ("file_cas" if provider_kind == "file" else "redis_cas")
    assert provider_checks["session_ref_exists"] is True
    assert provider_checks["requires_manual_intervention"] is False
    assert "FILE_SECRET_MUST_NOT_ESCAPE" not in repr(provider_checks)
    assert "REDIS_SECRET_MUST_NOT_ESCAPE" not in repr(provider_checks)

    deployment_id = f"dep_live_{provider_kind}"
    release_id = f"rel_live_{provider_kind}"
    publications_root = tmp_path / "publications"
    publications_root.mkdir(parents=True)
    raw_build = {
        "repository": "https://example.com/hybrid_proj.git",
        "git_ref": "refs/heads/main",
        "git_sha": "2" * 40,
        "image_digest": SHA_IMG,
        "image_id": SHA_IMG,
        "source_digest": SHA_IMG,
        "lock_digest": readiness.installed_lock(),
        "python_version": PY_VER,
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": reg,
        "passed": True,
    }
    plan = {
        "project_id": "hybrid_proj",
        "environment": "prod",
        "release_id": release_id,
        "pool": "pool_a",
        "control_ref": "ctrl_live",
        "config_revision": "cfg_live",
        "binding_revision": "bind_live",
        "bindings": {},
        "backend": "docker",
        "session_bindings": {
            session_ref: {
                "provider": provider_checks["provider"],
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            }
        },
    }
    (publications_root / "artifacts.json").write_text(
        json.dumps({release_id: raw_build}), encoding="utf-8"
    )
    (publications_root / "targets.json").write_text(
        json.dumps({deployment_id: plan}), encoding="utf-8"
    )

    config = NodeConfig.from_dict(
        {
            "node_id": f"node_live_{provider_kind}",
            "deployment_id": deployment_id,
            "publications_root": str(publications_root),
            "log_root": str(tmp_path / "logs"),
            "control_redis": {"host": "127.0.0.1", "port": 6379, "db": 0},
            "capacity": 1,
            "log_proxy": {"token": f"node-live-{provider_kind}-token"},
            "live_inspect": {
                "image_id": SHA_IMG,
                "baked": {
                    "id": release_id,
                    "git_sha": raw_build["git_sha"],
                    "source_digest": SHA_IMG,
                    "manifest": manifest_text,
                },
                "registry": reg,
                "env": env,
                "session_provider_checks": {session_ref: provider_checks},
            },
        }
    )

    agent = NodeAgent(config)
    checks = agent._resolve_checks()

    assert checks["entries"] == {"hybrid_collect": "PythonScript"}
    assert checks["entry_contracts"]["hybrid_collect"]["session_ref"] == session_ref
    observed = checks["session_providers"][session_ref]
    assert observed["provider"] == provider_checks["provider"]
    assert observed["version"] == provider_checks["version"]
    assert observed["expires_at"] == provider_checks["expires_at"]
    assert observed["requires_manual_intervention"] is False
    assert observed["capabilities"] == sorted(provider_checks["capabilities"])
    if provider_kind == "redis":
        assert redis.hgetall_calls == [record_key]


def test_preflight_detects_contract_mismatch_and_parquet_unavailable(tmp_path):
    # 1. parquet 依赖不可用时 fail-closed 拒绝（当前环境未装 pyarrow；若装了则通过环境变量不干预仅验证逻辑）
    manifest_pq = _hybrid_manifest(fmt="parquet", stack="python")
    _proj_dir, _lf, _nd, reg_pq, env_pq = _build_fixture_project(tmp_path / "pq", manifest_pq)
    entry_pq = parse_manifest(manifest_pq, framework_version=FW).entries["hybrid_collect"]

    from strider_console.services.artifact_verifier import parquet_support_available

    if not parquet_support_available():
        with pytest.raises(PreflightError) as exc:
            preflight(entry_pq, {}, registry=reg_pq, bindings={}, env=env_pq, framework_version=FW)
        assert "parquet_verifier_unavailable" in exc.value.report["errors"]

        build_pq = {
            "id": "rel_pq",
            "git_sha": "3" * 40,
            "lock_digest": readiness.installed_lock(),
            "framework_version": FW,
            "manifest": manifest_pq,
            "registry": reg_pq,
            "validation": {
                "image_id": SHA_IMG,
                "source_digest": SHA_IMG,
                "python_version": PY_VER,
            },
        }
        baked_pq = {
            "id": "rel_pq",
            "git_sha": "3" * 40,
            "source_digest": SHA_IMG,
            "manifest": manifest_pq,
        }
        with pytest.raises(Rejected) as rej:
            readiness.inspect({"bindings": {}}, build_pq, image_id=SHA_IMG, baked=baked_pq, registry=reg_pq, env=env_pq)
        assert rej.value.reason == "parquet_verifier_unavailable"

    # 2. 工厂声明的 session_ref 与清单不一致 -> preflight 拦截
    manifest_jsonl = _hybrid_manifest(fmt="jsonl", stack="python")
    proj2, _lf2, _nd2, reg2, env2 = _build_fixture_project(tmp_path / "mismatch", manifest_jsonl)
    mod_file = proj2 / (reg2["hybrid_collect"].split(":")[0] + ".py")
    mod_file.write_text(
        mod_file.read_text(encoding="utf-8").replace("sess_hybrid", "other_sess"),
        encoding="utf-8",
    )
    entry2 = parse_manifest(manifest_jsonl, framework_version=FW).entries["hybrid_collect"]
    with pytest.raises(PreflightError) as exc2:
        preflight(entry2, {}, registry=reg2, bindings={}, env=env2, framework_version=FW)
    assert "session_ref" in exc2.value.report["errors"]
