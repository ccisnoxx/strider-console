"""WP32 验收测试：运行 scripts/verify-e2e-live --mode local-smoke --json 贯通全部三类代表任务。"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_verify_e2e_live_local_smoke():
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "verify-e2e-live"), "--mode", "local-smoke", "--json"],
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
    }
    assert expected <= set(data["checks"].keys())
    for key in expected:
        assert data["checks"][key]["passed"] is True
    assert data["checks"]["task_c_checkpoint_and_artifact_pipeline"]["detail"]["checkpoint_final_page"] == 5
    assert data["checks"]["task_c_checkpoint_and_artifact_pipeline"]["detail"]["artifact_records"] == 2
