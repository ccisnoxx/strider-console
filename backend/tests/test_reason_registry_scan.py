"""Reason registry scanner regression tests."""

from __future__ import annotations

import importlib.util
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "sync-reason-codes.py"


def _load_scanner():
    spec = importlib.util.spec_from_file_location("sync_reason_codes", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_provider_reason_scanner_covers_constants_and_ignores_metadata_keys(tmp_path: Path):
    scanner = _load_scanner()
    source = tmp_path / "provider_reasons.py"
    source.write_text(
        """
REASONS = ("secret_provider_unregistered", "session_provider_unregistered")
def emit(value):
    return value
emit("secret_provider_unregistered")
CONFIG_KEY = "session_provider_checks"
EXISTS_KEY = "secret_ref_exists"
MOUNTS_KEY = "secret_provider_mounts"
""",
        encoding="utf-8",
    )

    found = scanner.scan_reason_references(
        {"secret_provider_registered": {}, "session_provider_registered": {}},
        source,
    )

    assert found == [
        (str(source), "secret_provider_unregistered"),
        (str(source), "session_provider_unregistered"),
    ]


def test_repository_provider_reason_references_are_registered():
    scanner = _load_scanner()

    assert scanner.scan_reason_references(scanner.read_backend_registry()) == []
