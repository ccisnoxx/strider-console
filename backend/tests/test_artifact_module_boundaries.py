"""Artifact verifier 拆分后的模块边界和兼容入口回归。"""

from __future__ import annotations

from pathlib import Path

from strider_console.services import artifact_access, artifact_io, artifact_verifier


def test_artifact_access_depends_on_io_contract_instead_of_verifier_private_symbols():
    access_source = Path(artifact_access.__file__).read_text(encoding="utf-8")
    assert "artifact_verifier" not in access_source
    assert artifact_access._HashingLimitedReader is artifact_io._HashingLimitedReader
    assert artifact_access._safe_open_regular_file is artifact_io._safe_open_regular_file
    assert artifact_verifier._HashingLimitedReader is artifact_io._HashingLimitedReader
    assert artifact_verifier._ArtifactError is artifact_io._ArtifactError


def test_legacy_verifier_entrypoints_keep_io_exceptions_and_reader_contract():
    assert artifact_verifier._SizeLimitExceeded is artifact_io._SizeLimitExceeded
    assert artifact_verifier._JsonTooLarge is artifact_io._JsonTooLarge
    assert artifact_verifier._VerifyTimeout is artifact_io._VerifyTimeout
    assert artifact_verifier._bounded_line_iter is artifact_io._bounded_line_iter
    assert artifact_verifier.fcntl is artifact_io.fcntl
