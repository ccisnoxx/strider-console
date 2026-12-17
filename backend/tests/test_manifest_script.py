"""WP1 单测：通用入口 entries、PythonScript 清单声明、防路径穿越与 format=date 参数校验。"""

import pytest
import yaml

from strider_console.manifest import (
    SCRIPT_KIND,
    EntryCapabilities,
    ManifestError,
    ScriptSpec,
    parse_manifest,
)


def _base_manifest(entries, *, key="entries"):
    return yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": "commerce",
            "framework": {"name": "strider", "version": "1.0.0a2+st402.1"},
            key: entries,
        },
        sort_keys=False,
        allow_unicode=True,
    )


def _script_entry(**overrides):
    entry = {
        "name": "daily_sync",
        "kind": "PythonScript",
        "script": {
            "path": "scripts/daily_sync.py",
        },
        "execution": {"mode": "oneshot", "replicas": 1},
        "parameters": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "biz_date": {
                    "type": "string",
                    "format": "date",
                    "default": "2026-12-17",
                },
                "dry_run": {"type": "boolean", "default": False},
            },
        },
    }
    entry.update(overrides)
    return entry


def _spider_entry(name="catalog"):
    return {
        "name": name,
        "kind": "AirSpider",
        "factory": "pkg.spiders:build_catalog",
        "execution": {"mode": "oneshot", "replicas": 1},
        "queue": {"scope": "run"},
        "recovery": {"mode": "none"},
        "connections": ["warehouse"],
        "parameters": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 10}
            },
        },
    }


def test_parse_mixed_entries_with_python_script_and_spider():
    text = _base_manifest([_script_entry(), _spider_entry()])
    m = parse_manifest(text, framework_version="1.0.0a2+st402.1")

    assert set(m.entries) == {"daily_sync", "catalog"}
    assert m.spiders is m.entries

    script_e = m.entries["daily_sync"]
    assert script_e.kind == SCRIPT_KIND
    assert script_e.is_script is True
    assert script_e.runner_type == "python_script"
    assert script_e.connections == ()
    assert script_e.settlement_adapter == "script.process_exit"
    assert script_e.settlement_version == "1"
    assert script_e.script == ScriptSpec(
        path="scripts/daily_sync.py",
        module=None,
        workdir=".",
        arg_mode="cli_flags",
        timeout_seconds=3600,
        grace_period_seconds=3,
        log_mode="structured_only",
    )
    assert script_e.capabilities == EntryCapabilities(telemetry_mode="none")
    assert script_e.resolve({}) == {"biz_date": "2026-12-17", "dry_run": False}
    assert script_e.properties["biz_date"].to_schema() == {
        "type": "string",
        "minLength": 10,
        "maxLength": 10,
        "default": "2026-12-17",
        "format": "date",
    }

    spider_e = m.entries["catalog"]
    assert spider_e.is_script is False
    assert spider_e.runner_type == "strider"
    assert spider_e.capabilities.telemetry_mode == "strider"


def test_parse_script_module_and_explicit_options():
    entry = _script_entry(
        script={
            "module": "jobs.price_sync",
            "workdir": "src/jobs",
            "arg_mode": "json_file",
            "timeout_seconds": 1800,
            "grace_period_seconds": 15,
            "log_mode": "redacted_lines",
        },
        runtime={"stack": "python-browser"},
        capabilities={
            "data_sources": ["json_api", "html"],
            "transport": "mixed",
            "request_processor": "javascript",
            "session": {
                "mode": "per_run",
                "restore_strategy": "cookie_and_storage",
            },
            "telemetry": {"mode": "sdk"},
            "checkpoint": {"mode": "none"},
        },
        connections=["analytics"],
    )
    m = parse_manifest(_base_manifest([entry]))
    parsed = m.entries["daily_sync"]
    assert parsed.script.module == "jobs.price_sync"
    assert parsed.script.path is None
    assert parsed.script.workdir == "src/jobs"
    assert parsed.script.arg_mode == "json_file"
    assert parsed.script.log_mode == "redacted_lines"
    assert parsed.runtime_stack == "python-browser"
    # 含 browser 运行时未显式声明 resource_profile 时自动默认 browser-medium
    assert parsed.resource_profile == "browser-medium"
    assert parsed.connections == ("analytics",)
    assert parsed.capabilities.as_dict() == {
        "data_sources": ["json_api", "html"],
        "transport": "mixed",
        "request_processor": "javascript",
        "session": {
            "mode": "per_run",
            "ref": None,
            "restore_strategy": "cookie_and_storage",
        },
        "telemetry_mode": "sdk",
        "checkpoint_mode": "none",
    }


def test_reject_spiders_and_entries_together_or_script_in_spiders():
    both = yaml.safe_dump(
        {
            "apiVersion": "strider.console/v1",
            "project": "commerce",
            "framework": {"name": "strider", "version": "1.0.0a2+st402.1"},
            "spiders": [_spider_entry()],
            "entries": [_script_entry()],
        }
    )
    with pytest.raises(ManifestError, match="二选一"):
        parse_manifest(both)

    with pytest.raises(ManifestError, match="顶层 entries"):
        parse_manifest(_base_manifest([_script_entry()], key="spiders"))


@pytest.mark.parametrize(
    "bad_script",
    [
        {},
        {"path": "a.py", "module": "pkg.a"},
        {"path": "../escape.py"},
        {"path": "/etc/passwd.py"},
        {"path": "scripts/run.sh"},
        {"path": "scripts/.py"},
        {"path": "scripts\\win.py"},
        {"path": "scripts/a.py", "workdir": "../outside"},
        {"path": "scripts/a.py", "workdir": "/tmp"},
        {"module": "bad-module"},
        {"path": "scripts/a.py", "arg_mode": "shell"},
        {"path": "scripts/a.py", "log_mode": "raw"},
        {"path": "scripts/a.py", "timeout_seconds": 5},
        {"path": "scripts/a.py", "grace_period_seconds": 0},
    ],
)
def test_reject_invalid_script_specs(bad_script):
    with pytest.raises(ManifestError):
        parse_manifest(_base_manifest([_script_entry(script=bad_script)]))


def test_reject_invalid_date_parameter_and_browser_profile_mismatch():
    bad_default = _script_entry(
        parameters={
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "biz_date": {"type": "string", "format": "date", "default": "2026-02-30"}
            },
        }
    )
    with pytest.raises(ManifestError, match="YYYY-MM-DD"):
        parse_manifest(_base_manifest([bad_default]))

    valid = parse_manifest(_base_manifest([_script_entry()])).entries["daily_sync"]
    with pytest.raises(ManifestError, match="YYYY-MM-DD"):
        valid.resolve({"biz_date": "2026-02-29"})
    assert valid.resolve({"biz_date": "2024-02-29"})["biz_date"] == "2024-02-29"

    bad_profile = _script_entry(
        runtime={"stack": "python-node-browser"},
        resource_profile="http-small",
    )
    with pytest.raises(ManifestError, match="browser"):
        parse_manifest(_base_manifest([bad_profile]))


def test_reject_script_forbidden_queue_recovery_and_factory():
    with pytest.raises(ManifestError):
        parse_manifest(_base_manifest([_script_entry(queue={"scope": "run"})]))
    with pytest.raises(ManifestError):
        parse_manifest(_base_manifest([_script_entry(recovery={"modes": ["checkpoint"]})]))
    with pytest.raises(ManifestError):
        parse_manifest(_base_manifest([_script_entry(factory="pkg:fn")]))
