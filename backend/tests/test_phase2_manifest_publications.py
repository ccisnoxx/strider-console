"""Phase 2 WP7：产物契约清单、runtime_attestation、外部会话绑定与 CI 入口绑定生成测试。"""

from __future__ import annotations

import ast
import json
import time

import pytest

from strider_console.manifest import (
    ArtifactSpec,
    ManifestError,
    parse_manifest,
    validate_runtime_attestation,
    validate_session_bindings,
)
from strider_console.runners.bundler import (
    generate_script_entries_source,
    write_script_entries_bundle,
)
from strider_console.services import publications
from strider_console.services.publications import Rejected

FW = "1.0.0a2+st402.1"
SHA256_A = "sha256:" + "a" * 64
SHA256_B = "sha256:" + "b" * 64
GIT_SHA = "1" * 40


def _artifact_manifest(
    *,
    runtime_stack: str = "python-node",
    session_mode: str = "shared_ref",
    session_ref: str | None = "mall_east_session",
    relative_path: str = "exports/{region}/prices_{biz_date}.jsonl",
    fmt: str = "jsonl",
    required_fields: list[str] | None = None,
    adapter: str = "script.artifact_check",
    resource_profile: str | None = None,
) -> str:
    fields = ["sku_id", "price"] if required_fields is None else required_fields
    sess_lines = f"      session:\n        mode: {session_mode}\n"
    if session_ref is not None:
        sess_lines += f"        ref: {session_ref}\n"
        sess_lines += "        restore_strategy: cookie_and_storage\n"
    prof_line = f"    resource_profile: {resource_profile}\n" if resource_profile else ""
    fields_yaml = json.dumps(fields)
    return f"""
apiVersion: strider.console/v1
project: commerce
framework:
  name: strider
  version: "{FW}"
entries:
  - name: daily_price_sync
    kind: PythonScript
    script:
      path: scripts/daily_price_sync.py
      arg_mode: cli_flags
      timeout_seconds: 600
      log_mode: redacted_lines
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: {runtime_stack}
{prof_line}    connections: []
    capabilities:
      data_sources: [json_api, html]
      transport: http
      request_processor: javascript
{sess_lines}      telemetry:
        mode: sdk
    settlement:
      adapter: {adapter}
      version: "1"
      artifacts:
        - id: price_jsonl
          relative_path: "{relative_path}"
          format: {fmt}
          required_fields: {fields_yaml}
          min_records: 5
          max_bytes: 10485760
    parameters:
      type: object
      additionalProperties: false
      properties:
        biz_date:
          type: string
          format: date
          default: "2026-06-01"
        region:
          type: enum
          values: [east, south]
          default: east
        limit:
          type: integer
          minimum: 1
          maximum: 100
          default: 20
"""


def test_parse_artifact_manifest_and_resolve_path():
    m = parse_manifest(_artifact_manifest(), framework_version=FW)
    entry = m.entries["daily_price_sync"]
    assert entry.settlement_adapter == "script.artifact_check"
    assert entry.settlement_version == "1"
    assert len(entry.artifacts) == 1
    art = entry.artifacts[0]
    assert art.id == "price_jsonl"
    assert art.format == "jsonl"
    assert art.required_fields == ("sku_id", "price")
    assert art.min_records == 5
    assert art.max_bytes == 10485760
    assert art.resolve_path({"biz_date": "2026-12-17", "region": "south", "limit": 10}) == (
        "exports/south/prices_2026-12-17.jsonl"
    )
    assert entry.capabilities.session_mode == "shared_ref"
    assert entry.capabilities.session_ref == "mall_east_session"
    assert entry.capabilities.session_restore_strategy == "cookie_and_storage"


@pytest.mark.parametrize(
    "bad_path",
    [
        "/etc/passwd",
        "../escape.jsonl",
        "exports/../prices.jsonl",
        "exports/{unknown_param}.jsonl",
        "exports/{biz_date.jsonl",
        "exports\\prices.jsonl",
    ],
)
def test_artifact_template_rejects_traversal_and_bad_placeholders(bad_path):
    with pytest.raises(ManifestError):
        parse_manifest(_artifact_manifest(relative_path=bad_path), framework_version=FW)


def test_artifact_runtime_resolve_rejects_traversal_in_supplied_param():
    spec = ArtifactSpec(
        id="out",
        relative_path="dir/{tag}.jsonl",
        format="jsonl",
    )
    with pytest.raises(ManifestError):
        spec.resolve_path({"tag": "../evil"})
    with pytest.raises(ManifestError):
        spec.resolve_path({"tag": "a/b"})
    with pytest.raises(ManifestError):
        spec.resolve_path({"tag": ".."})


def test_artifact_rules_forbid_fields_on_file_and_artifacts_on_process_exit():
    with pytest.raises(ManifestError):
        parse_manifest(_artifact_manifest(fmt="file", required_fields=["sku_id"]), framework_version=FW)
    # file format with empty required_fields is valid
    m = parse_manifest(_artifact_manifest(fmt="file", required_fields=[]), framework_version=FW)
    assert m.entries["daily_price_sync"].artifacts[0].format == "file"

    with pytest.raises(ManifestError):
        parse_manifest(_artifact_manifest(adapter="script.process_exit"), framework_version=FW)


def test_validate_runtime_attestation_and_session_bindings():
    att = validate_runtime_attestation(
        {
            "stacks": ["python", "python-node", "python-browser"],
            "node_version": "22.14.0",
            "npm_lock_digest": SHA256_B,
            "browser_engine": "chromium",
            "browser_version": "134.0.6998.35",
        },
        required_stacks={"python-node"},
    )
    assert att["node_version"] == "22.14.0"
    assert att["browser_engine"] == "chromium"

    with pytest.raises(ValueError):
        validate_runtime_attestation({"stacks": ["python-node"]}, required_stacks={"python-node"})
    with pytest.raises(ValueError):
        validate_runtime_attestation(
            {"stacks": ["python"], "node_version": "22.14.0"},
            required_stacks=set(),
        )

    sb = validate_session_bindings(
        {
            "mall_east_session": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
            }
        },
        required_refs={"mall_east_session"},
    )
    assert sb["mall_east_session"]["allow_concurrent"] is False
    assert sb["mall_east_session"]["requires_manual_intervention"] is False

    # 任何凭据/Cookie 字段一律拒绝
    with pytest.raises(ValueError):
        validate_session_bindings(
            {
                "mall_east_session": {
                    "provider": "external_vault",
                    "scope": "project_env",
                    "allow_concurrent": False,
                    "refresh_owner": "single_refresher",
                    "cookie": "sid=secret",
                }
            },
            required_refs={"mall_east_session"},
        )


def test_publications_enforces_runtime_attestation_and_session_bindings(monkeypatch, tmp_path):
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    manifest_text = _artifact_manifest(
        runtime_stack="python-node",
        session_mode="shared_ref",
        session_ref="mall_east_session",
        adapter="script.process_exit",
    ).replace(
        """      artifacts:
        - id: price_jsonl
          relative_path: "exports/{region}/prices_{biz_date}.jsonl"
          format: jsonl
          required_fields: ["sku_id", "price"]
          min_records: 5
          max_bytes: 10485760""",
        "",
    )
    base_art = {
        "repository": "git@example.com:commerce.git",
        "git_ref": "refs/heads/main",
        "git_sha": GIT_SHA,
        "image_digest": SHA256_A,
        "image_id": SHA256_A,
        "source_digest": SHA256_A,
        "lock_digest": SHA256_A,
        "python_version": "3.12.13",
        "framework_version": FW,
        "manifest": manifest_text,
        "registry": {"daily_price_sync": "_strider_script_entries:daily_price_sync"},
        "passed": True,
    }

    # 缺少 runtime_attestation 必须被拒绝
    (tmp_path / "artifacts.json").write_text(json.dumps({"rel_1": base_art}), encoding="utf-8")
    with pytest.raises(Rejected) as exc_info:
        publications.artifact("rel_1", "commerce", "git@example.com:commerce.git")
    assert exc_info.value.reason == "runtime_attestation_missing"

    # 补全 runtime_attestation 通过登记
    att = {
        "stacks": ["python", "python-node"],
        "node_version": "22.14.0",
        "npm_lock_digest": SHA256_B,
    }
    art_ok = {**base_art, "runtime_attestation": att}
    (tmp_path / "artifacts.json").write_text(json.dumps({"rel_1": art_ok}), encoding="utf-8")
    version = publications.artifact("rel_1", "commerce", "git@example.com:commerce.git")
    assert version["validation"]["runtime_attestation"] == att

    # targets.json 缺少 session_bindings 拒绝
    base_target = {
        "project_id": "commerce",
        "environment": "prod",
        "release_id": "rel_1",
        "pool": "default",
        "control_ref": "ctrl_1",
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "bindings": {},
    }
    (tmp_path / "targets.json").write_text(json.dumps({"dep_1": base_target}), encoding="utf-8")
    with pytest.raises(Rejected) as exc_info:
        publications.target("dep_1", version, "prod")
    assert exc_info.value.reason == "invalid_session_binding"

    # 补全无凭据 session_bindings 并发布心跳 checks（含匹配 runtime_attestation）
    target_ok = {
        **base_target,
        "session_bindings": {
            "mall_east_session": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": False,
                "refresh_owner": "single_refresher",
                "version_cas": True,
            }
        },
    }
    (tmp_path / "targets.json").write_text(json.dumps({"dep_1": target_ok}), encoding="utf-8")
    plan = publications.target("dep_1", version, "prod")
    proof = publications.identity(plan, version)
    entry = parse_manifest(manifest_text, framework_version=FW).entries["daily_price_sync"]
    status_dir = tmp_path / "live" / "dep_1"
    status_dir.mkdir(parents=True, exist_ok=True)
    checks = {
        "image_id": SHA256_A,
        "python": "3.12.13",
        "strider": FW,
        "registry_digest": publications.request_digest(version["registry"]),
        "bindings": {},
        "strict": True,
        "entries": {"daily_price_sync": "PythonScript"},
        "entry_contracts": {
            "daily_price_sync": {
                "runner": "python_script",
                "runtime_stack": "python-node",
                "script": entry.script.as_dict(),
                "settlement_adapter": "script.process_exit",
                "session_ref": "mall_east_session",
            }
        },
        "runtime_attestation": att,
        "session_providers": {
            "mall_east_session": {
                "provider": "external_vault",
                "reachable": True,
                "session_ref_exists": True,
                "version": 1,
                "expires_at": time.time() + 3600,
                "requires_manual_intervention": False,
                "capabilities": ["refresh_lease", "cas_refresh", "manual_intervention"],
            }
        },
    }
    (status_dir / "status.json").write_text(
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

    deployed = publications.checked_deployment("dep_1", version, "prod")
    assert "session_bindings" not in deployed  # 归入 readiness，不污染 deployment 表列
    assert deployed["readiness"]["runtime_attestation"] == att
    assert deployed["readiness"]["session_bindings"]["mall_east_session"]["allow_concurrent"] is False
    assert deployed["readiness"]["session_providers"]["mall_east_session"]["version"] == 1

    checks_missing_provider = {key: value for key, value in checks.items() if key != "session_providers"}
    (status_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": checks_missing_provider,
                "error": None,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(Rejected) as exc_info:
        publications.checked_deployment("dep_1", version, "prod")
    assert exc_info.value.reason == "session_provider_probe_missing"

    # checks 中 runtime_attestation 不一致必须判 runtime_mismatch
    checks_bad = {**checks, "runtime_attestation": {**att, "node_version": "20.11.0"}}
    (status_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 2,
                "checks": checks_bad,
                "error": None,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(Rejected) as exc_info:
        publications.checked_deployment("dep_1", version, "prod")
    assert exc_info.value.reason == "runtime_mismatch"


def test_bundler_generates_deterministic_valid_python_module(tmp_path):
    manifest_text = _artifact_manifest()
    m = parse_manifest(manifest_text, framework_version=FW)
    src1, reg1 = generate_script_entries_source(m, module_name="_ci_entries")
    src2, reg2 = generate_script_entries_source(m, module_name="_ci_entries")
    assert src1 == src2
    assert reg1 == reg2 == {"daily_price_sync": "_ci_entries:daily_price_sync"}
    # 生成代码为合法 Python AST，包含 artifact_specs 与 session_ref
    ast.parse(src1)
    assert "artifact_specs=" in src1
    assert "session_ref='mall_east_session'" in src1
    assert "settlement_adapter='script.artifact_check'" in src1

    out_file = tmp_path / "_ci_entries.py"
    reg = write_script_entries_bundle(manifest_text, out_file, module_name="_ci_entries", framework_version=FW)
    assert reg == reg1
    assert out_file.read_text(encoding="utf-8") == src1
