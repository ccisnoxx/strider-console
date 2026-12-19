"""WP32 & WP47 验收测试：运行 scripts/verify-e2e-live 贯通三类代表任务、WP45/WP46 发布治理与证据输出。"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_verify_e2e_live_local_smoke_and_evidence(tmp_path: Path):
    evidence_path = tmp_path / "e2e_evidence.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify-e2e-live"),
            "--mode",
            "local-smoke",
            "--write-evidence",
            str(evidence_path),
            "--json",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
    data = json.loads(proc.stdout)
    assert data["passed"] is True
    expected = {
        "delivery_compatibility",
        "mysql_migrations",
        "task_a_strider_v2_telemetry",
        "task_b_zero_mod_python_script",
        "task_c_checkpoint_and_artifact_pipeline",
        "wp45_wp46_release_and_service_tokens",
    }
    assert expected <= set(data["checks"].keys())
    for key in expected:
        assert data["checks"][key]["passed"] is True
    assert data["checks"]["task_c_checkpoint_and_artifact_pipeline"]["detail"]["checkpoint_final_page"] == 5
    assert data["checks"]["task_c_checkpoint_and_artifact_pipeline"]["detail"]["artifact_records"] == 2
    wp45_46 = data["checks"]["wp45_wp46_release_and_service_tokens"]["detail"]
    assert wp45_46["ci_release_registered"] is True
    assert wp45_46["ci_activate_blocked_403"] is True
    assert wp45_46["rollback_revision"] == 3
    assert wp45_46["revoked_token_rejected_401"] is True
    assert wp45_46["audit_attributed"] is True

    # 核验证据文件已落盘且绝不泄露任何明文服务令牌（stc_）
    raw_evidence = evidence_path.read_text(encoding="utf-8")
    assert "stc_" not in raw_evidence
    parsed = json.loads(raw_evidence)
    assert parsed["passed"] is True
    assert parsed["verified_at_utc"].endswith("Z")


def test_verify_e2e_live_require_published_gate():
    manifest = json.loads((REPO_ROOT / "release-manifest.json").read_text(encoding="utf-8"))
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify-e2e-live"),
            "--mode",
            "local-smoke",
            "--require-published",
            "--json",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=90,
    )
    if manifest["strider"]["published"]:
        assert proc.returncode == 0, proc.stderr + proc.stdout
    else:
        assert proc.returncode != 0
        assert "strider.published is false" in (proc.stderr + proc.stdout)
