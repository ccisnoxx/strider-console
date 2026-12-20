"""Regression tests for the historical 0019 reference CI gate."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCANNER = ROOT / "scripts" / "verify-migration-references"


def test_current_tree_limits_0019_to_historical_material():
    result = subprocess.run(
        [sys.executable, str(SCANNER)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "historical migration and compatibility material" in result.stdout


def test_scanner_rejects_new_current_version_reference(tmp_path: Path):
    bad = tmp_path / "release-manifest.json"
    bad.write_text('{"console": {"schema_revision": "0019"}}\n', encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "release-manifest.json:1" in result.stderr


def test_scanner_allows_only_historical_contexts(tmp_path: Path):
    allowed = {
        "docs/delivery.md": "`0019` 新增单作用域 service_token 表\n",
        "scripts/verify-mysql-migrations": 'assert rev_0020.down_revision == "0019"\n',
        "backend/migrations/versions/0019_service_tokens.py": 'revision = "0019"\n',
        "backend/migrations/versions/0020_platform_metric_rollup.py": 'down_revision = "0019"\n',
        "backend/tests/test_service_tokens_0019.py": 'def test_alembic_0019_service_tokens_roundtrip():\n',
        "backend/tests/test_p1_job_metadata.py": (
            'pre_rollup = client.get("/healthz")\n'
            'conn.execute(sa.text("UPDATE alembic_version SET version_num = \'0019\'"))\n'
            'assert pre_rollup.get_json() == {"database": "migration_required", "revision": "0019"}\n'
        ),
    }
    for relative, content in allowed.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_scanner_rejects_non_historical_context_inside_allowed_file(tmp_path: Path):
    path = tmp_path / "backend" / "tests" / "test_p1_job_metadata.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('schema_revision = "' + "00" + "19" + '"\n', encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "test_p1_job_metadata.py:1" in result.stderr


def test_scanner_rejects_plain_revision_payload_without_migration_required(tmp_path: Path):
    path = tmp_path / "backend" / "tests" / "test_p1_job_metadata.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('payload = {"revision": "0019"}\n', encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "test_p1_job_metadata.py:1" in result.stderr


def test_scanner_rejects_unrelated_migration_required_payload(tmp_path: Path):
    path = tmp_path / "backend" / "tests" / "test_p1_job_metadata.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('payload = {"migration_required": True, "revision": "0019"}\n', encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "test_p1_job_metadata.py:1" in result.stderr


def test_scanner_rejects_wrong_client_healthz_shape(tmp_path: Path):
    path = tmp_path / "backend" / "tests" / "test_p1_job_metadata.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        'response = other.get("/healthz")\n'
        'assert response.get_json() == {"database": "migration_required", "revision": "0019"}\n',
        encoding="utf-8",
    )

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(tmp_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "test_p1_job_metadata.py:2" in result.stderr


def test_scanner_checks_generated_build_output_when_root_is_output_directory(tmp_path: Path):
    output = tmp_path / "dist"
    output.mkdir()
    (output / "assets").mkdir()
    (output / "assets" / "runtime.js").write_text('const schema_revision = "0019";\n', encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(SCANNER), "--root", str(output)],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert "assets/runtime.js:1" in result.stderr
