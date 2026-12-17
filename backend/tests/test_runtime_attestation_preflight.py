"""Phase 2 WP10：runtime_attestation 镜像实测探针、parquet 可用性预检与脚本扩展预检测试。"""

from __future__ import annotations

import hashlib
import os
import platform
from importlib.metadata import version
from types import SimpleNamespace

import pytest

from strider_console.adapters.strider import readiness
from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import parse_manifest
from strider_console.runners.bundler import write_script_entries_bundle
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
