"""WP3 单测：PythonScript 预检分流、readiness 签发、publications 交接校验与混合部署。"""

from __future__ import annotations

import json
import importlib.util
import os
import platform
import sys
import threading
import time
from importlib.metadata import version
from pathlib import Path

import pytest
import yaml

from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.adapters.strider.readiness import Reporter, inspect as inspect_readiness, installed_lock
from strider_console.manifest import parse_manifest
from strider_console.services import publications
from strider_console.services.snapshots import request_digest
from strider_console.runners.bundler import write_script_entries_bundle

STRIDER_VER = version("strider")
PY_VER = platform.python_version()
DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
DIGEST_C = "sha256:" + "c" * 64
GIT_SHA = "1" * 40


def _script_manifest_yaml(*, path="scripts/sync.py", log_mode="structured_only", connections=None, secret_ref=None):
    return yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": "commerce",
            "framework": {"name": "strider", "version": STRIDER_VER},
            "entries": [
                {
                    "name": "daily_sync",
                    "kind": "PythonScript",
                    "script": {
                        "path": path,
                        "arg_mode": "cli_flags",
                        "log_mode": log_mode,
                        "timeout_seconds": 600,
                        "grace_period_seconds": 10,
                    },
                    "execution": {"mode": "oneshot", "replicas": 1},
                    **({"capabilities": {"secret": {"ref": secret_ref}}} if secret_ref else {}),
                    "connections": [] if connections is None else connections,
                    "parameters": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": {
                            "biz_date": {
                                "type": "string",
                                "format": "date",
                                "default": "2026-12-17",
                            }
                        },
                    },
                }
            ],
        },
        sort_keys=False,
    )


def _write_binding_package(root: Path, *, script_rel="scripts/sync.py", log_mode="structured_only"):
    (root / "scripts").mkdir(parents=True, exist_ok=True)
    if script_rel:
        (root / script_rel).write_text("print('hello')\n", encoding="utf-8")
    (root / "_strider_entries.py").write_text(
        f"""
from pathlib import Path
from strider_console.runners.python_script import make_script_factory

daily_sync = make_script_factory(
    entry_name="daily_sync",
    script_path={script_rel!r},
    workdir=".",
    arg_mode="cli_flags",
    timeout_seconds=600,
    grace_period_seconds=10,
    log_mode={log_mode!r},
    runtime_stack="python",
    project_root=Path(__file__).resolve().parent,
)
""",
        encoding="utf-8",
    )


def test_preflight_and_readiness_for_zero_mod_python_script(tmp_path: Path, monkeypatch):
    project_root = tmp_path / "app"
    project_root.mkdir()
    _write_binding_package(project_root)

    manifest_text = _script_manifest_yaml()
    manifest = parse_manifest(manifest_text, framework_version=STRIDER_VER)
    entry = manifest.entries["daily_sync"]
    registry = {"daily_sync": "_strider_entries:daily_sync"}

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(project_root), str(Path("backend/src").resolve()), env.get("PYTHONPATH", "")]
    )

    report = preflight(
        entry,
        {},
        registry=registry,
        bindings={},
        env=env,
        python=sys.executable,
        framework_version=STRIDER_VER,
    )
    assert report["errors"] == []
    assert report["actual"]["kind"] == "PythonScript"
    assert report["actual"]["state"] == "created"
    assert report["actual"]["pid"] is None
    assert report["actual"]["script_contract"] == {
        "runner": "python_script",
        "runtime_stack": "python",
        "script": entry.script.as_dict(),
        "settlement_adapter": "script.process_exit",
    }


    # 完整走通 publications -> readiness.inspect -> Reporter -> checked_deployment
    pubs = tmp_path / "pubs"
    pubs.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pubs))
    lock_digest = installed_lock()
    (pubs / "artifacts.json").write_text(
        json.dumps(
            {
                "rel_script_1": {
                    "repository": "https://example.com/commerce.git",
                    "git_ref": "refs/heads/main",
                    "git_sha": GIT_SHA,
                    "image_digest": DIGEST_A,
                    "image_id": DIGEST_B,
                    "source_digest": DIGEST_C,
                    "lock_digest": lock_digest,
                    "python_version": PY_VER,
                    "framework_version": STRIDER_VER,
                    "manifest": manifest_text,
                    "registry": registry,
                    "passed": True,
                }
            }
        ),
        encoding="utf-8",
    )
    (pubs / "targets.json").write_text(
        json.dumps(
            {
                "dep_script_1": {
                    "project_id": "commerce",
                    "environment": "test",
                    "release_id": "rel_script_1",
                    "pool": "default",
                    "control_ref": "redis-ctrl",
                    "config_revision": "cfg1",
                    "binding_revision": "bind1",
                    "bindings": {},
                }
            }
        ),
        encoding="utf-8",
    )

    build = publications.artifact("rel_script_1", "commerce", "https://example.com/commerce.git")
    plan = publications.target("dep_script_1", build, "test")
    checks = inspect_readiness(
        plan,
        build,
        image_id=DIGEST_B,
        baked={
            "id": "rel_script_1",
            "git_sha": GIT_SHA,
            "source_digest": DIGEST_C,
            "manifest": manifest_text,
        },
        registry=registry,
        env=env,
    )
    assert checks["entries"] == {"daily_sync": "PythonScript"}
    assert "sink_targets" not in checks
    assert checks["entry_contracts"]["daily_sync"]["settlement_adapter"] == "script.process_exit"

    Reporter(pubs / "live" / "dep_script_1", plan, build).publish(checks, capacity=2)
    checked = publications.checked_deployment("dep_script_1", build, "test")
    assert checked["bindings"] == {}
    assert checked["readiness"]["ready"] is True
    assert checked["readiness"]["entries"] == {"daily_sync": "PythonScript"}
    assert checked["readiness"]["entry_contracts"]["daily_sync"]["runner"] == "python_script"
    assert "sink_targets" not in checked["readiness"]

def test_preflight_runs_secret_provider_metadata_probe_through_generated_factory(tmp_path: Path):
    project_root = tmp_path / "app"
    project_root.mkdir()
    (project_root / "scripts").mkdir()
    (project_root / "scripts/sync.py").write_text("print('ok')\n", encoding="utf-8")
    manifest_text = _script_manifest_yaml(secret_ref="api_key")
    generated = project_root / "_strider_script_entries.py"
    registry = write_script_entries_bundle(
        manifest_text, generated, module_name="_strider_script_entries", framework_version=STRIDER_VER
    )
    metadata = tmp_path / "secret-metadata.json"
    metadata.write_text(
        json.dumps({"api_key": {"version": 7, "capabilities": ["read_once"]}}), encoding="utf-8"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(project_root), str(Path("backend/src").resolve()), env.get("PYTHONPATH", "")]
    )
    env["STRIDER_SECRET_PROVIDER_METADATA_FILE"] = str(metadata)
    values = tmp_path / "secret-values"
    values.mkdir()
    (values / "api_key").write_bytes(b"TOP_SECRET_VALUE")
    env["STRIDER_SECRET_PROVIDER_VALUE_DIR"] = str(values)
    env["STRIDER_PROJECT_ROOT"] = str(project_root)
    entry = parse_manifest(manifest_text, framework_version=STRIDER_VER).entries["daily_sync"]

    report = preflight(
        entry,
        {},
        registry=registry,
        bindings={},
        env=env,
        python=sys.executable,
        framework_version=STRIDER_VER,
    )

    assert report["errors"] == []
    assert report["actual"]["script_contract"]["secret_ref"] == "api_key"
    assert report["actual"]["secret_provider"] == {
        "provider": "file",
        "reachable": True,
        "secret_ref_exists": True,
        "version": 7,
        "expires_at": None,
        "capabilities": ["read_once"],
    }


def test_generated_factory_resolves_secret_from_worker_env_at_runtime(tmp_path: Path, monkeypatch):
    project_root = tmp_path / "app"
    (project_root / "scripts").mkdir(parents=True)
    (project_root / "scripts/sync.py").write_text(
        "from pathlib import Path\nimport os\nassert Path(os.environ['STRIDER_SECRET_FILE']).read_bytes() == b'ENV_SECRET'\n",
        encoding="utf-8",
    )
    manifest_text = _script_manifest_yaml(secret_ref="api_key")
    generated = project_root / "_strider_script_entries.py"
    write_script_entries_bundle(
        manifest_text, generated, module_name="_strider_script_entries", framework_version=STRIDER_VER
    )
    metadata = tmp_path / "secret-metadata.json"
    metadata.write_text(
        json.dumps({"api_key": {"version": 8, "capabilities": ["read_once"]}}), encoding="utf-8"
    )
    values = tmp_path / "secret-values"
    values.mkdir()
    (values / "api_key").write_bytes(b"ENV_SECRET")
    monkeypatch.setenv("STRIDER_PROJECT_ROOT", str(project_root))
    monkeypatch.setenv("STRIDER_SECRET_PROVIDER_METADATA_FILE", str(metadata))
    monkeypatch.setenv("STRIDER_SECRET_PROVIDER_VALUE_DIR", str(values))

    module_spec = importlib.util.spec_from_file_location("_strider_script_entries", generated)
    assert module_spec is not None and module_spec.loader is not None
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    runner = module.daily_sync(
        run_id="run_generated_secret",
        parameters={"biz_date": "2026-12-17"},
        stop_event=threading.Event(),
    )

    runner.run_blocking()

def test_preflight_rejects_missing_script_or_symlink_escape_or_non_runner(tmp_path: Path):
    project_root = tmp_path / "app"
    project_root.mkdir()
    outside = tmp_path / "secret.py"
    outside.write_text("print('escape')\n", encoding="utf-8")
    (project_root / "scripts").mkdir()
    (project_root / "scripts" / "sync.py").symlink_to(outside)

    (project_root / "_bad_entries.py").write_text(
        """
from pathlib import Path
from strider_console.runners.python_script import make_script_factory

escaped = make_script_factory(
    entry_name="daily_sync",
    script_path="scripts/sync.py",
    timeout_seconds=600,
    project_root=Path(__file__).resolve().parent,
)

def fake_factory(*, run_id, parameters, stop_event):
    class Fake:
        def close(self):
            pass
    return Fake()
""",
        encoding="utf-8",
    )

    manifest = parse_manifest(_script_manifest_yaml(), framework_version=STRIDER_VER)
    entry = manifest.entries["daily_sync"]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(project_root), str(Path("backend/src").resolve()), env.get("PYTHONPATH", "")]
    )

    with pytest.raises(PreflightError) as exc1:
        preflight(
            entry,
            {},
            registry={"daily_sync": "_bad_entries:escaped"},
            bindings={},
            env=env,
            python=sys.executable,
            framework_version=STRIDER_VER,
        )
    assert any(err.startswith("capabilities:ValueError") for err in exc1.value.report["errors"])

    with pytest.raises(PreflightError) as exc2:
        preflight(
            entry,
            {},
            registry={"daily_sync": "_bad_entries:fake_factory"},
            bindings={},
            env=env,
            python=sys.executable,
            framework_version=STRIDER_VER,
        )
    assert any(err.startswith("capabilities:TypeError") for err in exc2.value.report["errors"])
