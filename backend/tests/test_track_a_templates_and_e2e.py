"""Track A WP15–WP17：三类模板工程打包、实跑 E2E、生产部署配置与 MySQL 8 离线 DDL 验收测试。"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time
from importlib.metadata import version
from pathlib import Path

import pytest
import yaml
from strider.control import worker_entry

from strider_console.adapters.strider.preflight import preflight
from strider_console.manifest import parse_manifest
from strider_console.node_agent import NodeConfig
from strider_console.services import artifact_verifier, publications

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
EXAMPLES_DIR = REPO_ROOT / "examples"
BUILD_SCRIPT = REPO_ROOT / "scripts" / "build-script-release"
MIGRATE_SCRIPT = REPO_ROOT / "scripts" / "verify-mysql-migrations"
FW = version("strider")
SHA_A = "sha256:" + "a" * 64


def _run_build_script(args: list[str]) -> dict:
    proc = subprocess.run(
        [sys.executable, str(BUILD_SCRIPT), *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"build-script-release failed:\nstdout={proc.stdout}\nstderr={proc.stderr}"
    return json.loads(proc.stdout)


def test_pure_python_template_build_preflight_and_execute(tmp_path):
    proj = tmp_path / "pure-python-script"
    shutil.copytree(EXAMPLES_DIR / "pure-python-script", proj)
    pub = tmp_path / "pub"
    mod_name = f"_tpl_pure_{tmp_path.name.replace('-', '_')}"

    meta = _run_build_script(
        [
            "--project-dir",
            str(proj),
            "--module-name",
            mod_name,
            "--release-id",
            "rel_pure_1",
            "--repository",
            "https://example.com/demo_pure_script.git",
            "--git-sha",
            "1" * 40,
            "--image-digest",
            SHA_A,
            "--image-id",
            SHA_A,
            "--framework-version",
            FW,
            "--artifact-out",
            str(pub / "artifacts.json"),
            "--baked-out",
            str(pub / "baked.json"),
        ]
    )
    assert meta["registry"] == {"daily_report": f"{mod_name}:daily_report"}
    assert meta["runtime_attestation"] is None

    # 1. 预检通过（无副作用，不启动业务子进程）
    manifest_text = (proj / "manifest.yaml").read_text(encoding="utf-8")
    entry = parse_manifest(manifest_text, framework_version=FW).entries["daily_report"]
    env = {
        **os.environ,
        "STRIDER_PROJECT_ROOT": str(proj),
        "PYTHONPATH": f"{proj}{os.pathsep}{REPO_ROOT / 'backend' / 'src'}",
    }
    report = preflight(
        entry,
        {},
        registry=meta["registry"],
        bindings={},
        env=env,
        framework_version=FW,
    )
    assert report["actual"]["kind"] == "PythonScript"
    assert report["actual"]["script_contract"]["settlement_adapter"] == "script.process_exit"

    # 2. 通过真实 worker_entry 执行绑定工厂
    sys.path.insert(0, str(proj))
    try:
        old_root = os.environ.get("STRIDER_PROJECT_ROOT")
        os.environ["STRIDER_PROJECT_ROOT"] = str(proj)
        try:
            code, status, err, _res = worker_entry._execute_worker_detailed(
                meta["registry"]["daily_report"],
                "run_" + "1" * 32,
                {"biz_date": "2026-12-17", "region": "east", "dry_check": True},
            )
        finally:
            if old_root is None:
                os.environ.pop("STRIDER_PROJECT_ROOT", None)
            else:
                os.environ["STRIDER_PROJECT_ROOT"] = old_root
    finally:
        sys.path.remove(str(proj))
        sys.modules.pop(mod_name, None)

    assert (code, status.value, err) == (0, "succeeded", None)


def test_python_node_artifact_template_full_e2e_with_real_node_and_gc(tmp_path):
    if shutil.which("node") is None:
        pytest.skip("node binary unavailable in test environment")

    node_ver = subprocess.check_output(["node", "--version"], text=True).strip().lstrip("v")
    proj = tmp_path / "python-node-artifact"
    shutil.copytree(EXAMPLES_DIR / "python-node-artifact", proj)
    pub = tmp_path / "pub"
    mod_name = f"_tpl_node_{tmp_path.name.replace('-', '_')}"

    meta = _run_build_script(
        [
            "--project-dir",
            str(proj),
            "--module-name",
            mod_name,
            "--release-id",
            "rel_node_1",
            "--repository",
            "https://example.com/demo_node_artifact.git",
            "--git-sha",
            "2" * 40,
            "--image-digest",
            SHA_A,
            "--image-id",
            SHA_A,
            "--framework-version",
            FW,
            "--node-version",
            node_ver,
            "--npm-lock",
            str(proj / "package-lock.json"),
            "--artifact-out",
            str(pub / "artifacts.json"),
            "--baked-out",
            str(pub / "baked.json"),
        ]
    )
    assert meta["runtime_attestation"]["node_version"] == node_ver
    assert meta["runtime_attestation"]["npm_lock_digest"].startswith("sha256:")

    manifest_text = (proj / "manifest.yaml").read_text(encoding="utf-8")
    entry = parse_manifest(manifest_text, framework_version=FW).entries["sign_and_export"]
    env = {
        **os.environ,
        "STRIDER_PROJECT_ROOT": str(proj),
        "PYTHONPATH": f"{proj}{os.pathsep}{REPO_ROOT / 'backend' / 'src'}",
    }
    report = preflight(entry, {}, registry=meta["registry"], bindings={}, env=env, framework_version=FW)
    assert report["actual"]["script_contract"]["settlement_adapter"] == "script.artifact_check"

    # 实跑 Python -> Node.js Helper -> 写出 JSONL 产物 -> 独立核验 -> 产物目录 GC 清理
    art_root = tmp_path / "artifacts"
    run_id = "run_" + "2" * 32
    run_art_dir = artifact_verifier.prepare_artifact_run_directory(art_root, run_id, 1)

    sys.path.insert(0, str(proj))
    saved_env = {
        k: os.environ.get(k)
        for k in ("STRIDER_PROJECT_ROOT", "STRIDER_ARTIFACT_DIR", "PYTHONPATH")
    }
    try:
        os.environ["STRIDER_PROJECT_ROOT"] = str(proj)
        os.environ["STRIDER_ARTIFACT_DIR"] = str(run_art_dir)
        os.environ["PYTHONPATH"] = f"{proj}{os.pathsep}{REPO_ROOT / 'backend' / 'src'}"
        code, status, err, _res = worker_entry._execute_worker_detailed(
            meta["registry"]["sign_and_export"],
            run_id,
            {"biz_date": "2026-12-17", "limit": 3},
        )
    finally:
        sys.path.remove(str(proj))
        sys.modules.pop(mod_name, None)
        for k, v in saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    assert (code, status.value, err) == (0, "succeeded", None)

    contract = {
        "schema_version": 1,
        "adapter": "script.artifact_check",
        "artifacts": [
            {
                "id": "signed_items",
                "resolved_relative_path": "out/2026-12-17/items.jsonl",
                "format": "jsonl",
                "required_fields": ["sku_id", "signature"],
                "min_records": 2,
                "max_bytes": 1048576,
            }
        ],
    }
    verdict = artifact_verifier.verify_run_artifacts(run_art_dir, contract)
    assert verdict["status"] == "passed"
    assert verdict["artifacts"][0]["record_count"] == 3
    assert verdict["artifacts"][0]["sha256"].startswith("sha256:")

    gc_res = artifact_verifier.prune_artifact_directories(
        art_root,
        max_age_seconds=1.0,
        min_grace_seconds=0.0,
        now=time.time() + 3600.0,
    )
    assert gc_res["removed_dirs"] == 1
    assert not run_art_dir.exists()


def test_python_browser_session_template_build_target_and_execute(tmp_path):
    proj = tmp_path / "python-browser-session"
    shutil.copytree(EXAMPLES_DIR / "python-browser-session", proj)
    pub = tmp_path / "pub"
    mod_name = f"_tpl_browser_{tmp_path.name.replace('-', '_')}"

    meta = _run_build_script(
        [
            "--project-dir",
            str(proj),
            "--module-name",
            mod_name,
            "--release-id",
            "rel_browser_001",
            "--repository",
            "https://example.com/demo_browser_session.git",
            "--git-sha",
            "3" * 40,
            "--image-digest",
            SHA_A,
            "--image-id",
            SHA_A,
            "--framework-version",
            FW,
            "--browser-engine",
            "chromium",
            "--browser-version",
            "134.0.6998.35",
            "--artifact-out",
            str(pub / "artifacts.json"),
            "--baked-out",
            str(pub / "baked.json"),
        ]
    )
    artifacts_data = json.loads((pub / "artifacts.json").read_text(encoding="utf-8"))
    ver = publications._artifact(
        "rel_browser_001",
        artifacts_data["rel_browser_001"],
        "demo_browser_session",
        "https://example.com/demo_browser_session.git",
    )
    targets_data = json.loads((proj / "targets.example.json").read_text(encoding="utf-8"))
    plan = publications._target("dep_browser_prod", targets_data["dep_browser_prod"], ver, "prod")
    assert plan["session_bindings"]["mall_shared_session"]["allow_concurrent"] is False

    # 实跑模板脚本并验证 CSV 产物验收
    art_root = tmp_path / "artifacts"
    run_id = "run_" + "3" * 32
    run_art_dir = artifact_verifier.prepare_artifact_run_directory(art_root, run_id, 1)

    sys.path.insert(0, str(proj))
    saved_env = {
        k: os.environ.get(k)
        for k in ("STRIDER_PROJECT_ROOT", "STRIDER_ARTIFACT_DIR", "PYTHONPATH")
    }
    try:
        os.environ["STRIDER_PROJECT_ROOT"] = str(proj)
        os.environ["STRIDER_ARTIFACT_DIR"] = str(run_art_dir)
        os.environ["PYTHONPATH"] = f"{proj}{os.pathsep}{REPO_ROOT / 'backend' / 'src'}"
        code, status, err, _res = worker_entry._execute_worker_detailed(
            meta["registry"]["browser_collect"],
            run_id,
            {"biz_date": "2026-12-17", "category": "books"},
        )
    finally:
        sys.path.remove(str(proj))
        sys.modules.pop(mod_name, None)
        for k, v in saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    assert (code, status.value, err) == (0, "succeeded", None)
    verdict = artifact_verifier.verify_run_artifacts(
        run_art_dir,
        {
            "schema_version": 1,
            "adapter": "script.artifact_check",
            "artifacts": [
                {
                    "id": "detail_csv",
                    "resolved_relative_path": "out/2026-12-17.csv",
                    "format": "csv",
                    "required_fields": ["sku_id", "price"],
                    "min_records": 1,
                    "max_bytes": 1048576,
                }
            ],
        },
    )
    assert verdict["status"] == "passed"
    assert verdict["artifacts"][0]["record_count"] == 2


def test_deploy_manifests_alerts_and_offline_mysql_migration_script():
    # 1. 生产 compose.yaml & node-agent.compose.yaml YAML 合法且包含产物与代理透传
    prod_compose = yaml.safe_load((REPO_ROOT / "deploy/production/compose.yaml").read_text(encoding="utf-8"))
    assert "CONSOLE_NODE_LOG_PROXIES" in prod_compose["services"]["web"]["environment"]
    assert "CONSOLE_NODE_LOG_PROXIES" in prod_compose["services"]["dispatcher"]["environment"]
    assert "CONSOLE_ARTIFACT_ROOT" in prod_compose["services"]["dispatcher"]["environment"]

    node_compose = yaml.safe_load(
        (REPO_ROOT / "deploy/production/node-agent.compose.yaml").read_text(encoding="utf-8")
    )
    assert (
        node_compose["services"]["node-agent"]["environment"]["CONSOLE_ARTIFACT_ROOT"]
        == "/var/lib/strider-console/artifacts"
    )

    # 2. node-agent.example.json 可直接被 NodeConfig.from_dict 解析
    node_cfg_raw = json.loads(
        (REPO_ROOT / "deploy/production/node-agent.example.json").read_text(encoding="utf-8")
    )
    cfg = NodeConfig.from_dict(node_cfg_raw)
    assert cfg.artifact_root == "/var/lib/strider-console/artifacts"
    assert cfg.artifact_max_total_bytes == 10737418240
    assert cfg.artifact_max_age_seconds == 604800.0

    # 3. prometheus-alerts.yaml 包含 Track A 新增的产物磁盘与共享会话久占告警
    alerts_doc = yaml.safe_load(
        (REPO_ROOT / "deploy/observability/prometheus-alerts.yaml").read_text(encoding="utf-8")
    )
    alert_names = {
        rule["alert"]
        for group in alerts_doc["groups"]
        for rule in group["rules"]
    }
    assert {"StriderArtifactDiskPressure", "StriderSessionClaimHeldTooLong"} <= alert_names

    # 4. verify-mysql-migrations --check-sql-offline 通过
    proc = subprocess.run(
        [sys.executable, str(MIGRATE_SCRIPT), "--check-sql-offline"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"offline mysql check failed:\n{proc.stdout}\n{proc.stderr}"
    assert "OK: MySQL 8 offline SQL verified" in proc.stdout
