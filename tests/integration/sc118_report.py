"""仅合并本批次五组成功的真实结果，不读取旧任务批次或工作区当前状态。"""

import json
import sys
from pathlib import Path

from candidate import expected

# 每项指向原始结果中的直接证据；一组运行可证明多个验收条件。
INDEX = {
    "AC01": ("contracts", "workers.normal", "workers.wrong_key"),
    "AC02": ("contracts", "ac02", "workers.normal"),
    "AC03": ("contracts", "ac03", "workers.independent"),
    "AC04": ("recovery", "ac04", "workers.active", "unknown_control"),
    "AC05": ("recovery", "ac05", "workers.switch"),
    "AC06": ("stops", "pending", "claimed", "late", "workers.late"),
    "AC07": ("stops", "handshake", "completed", "race", "workers.handshake"),
    "AC08": ("stops", "grace", "timeout", "workers.grace", "workers.timeout"),
    "AC09": (
        "contracts",
        "workers.no_result",
        "workers.mixed",
        "workers.missing_stats.receipt.run_result.missing_evidence",
        "workers.missing_stats.detail",
        "wrong_catalog",
        "workers.restored",
    ),
    "AC10": ("evidence", "ac10", "observations", "denials", "ac11"),
    "AC11": ("evidence", "ac11", "observations.duplicate", "observations.verified_conflict"),
    "AC12": ("evidence", "ac12", "observations.after_old_exit", "stale_release"),
    "AC13": (
        "contracts",
        "ac13.probe",
        "ac13.blocked",
        "ac13.both_at_P05",
        "workers.normal",
        "workers.independent",
    ),
    "AC14": (
        "logs",
        "overlap",
        "broken",
        "resume",
        "expired",
        "storage",
        "metrics",
        "pressure",
        "normal",
    ),
    "AC15": ("recovery", "ac15", "workers", "steps.restart"),
}


def collect(root, image, commit):
    evidence = {}
    cases = {}
    for name, (group, *paths) in INDEX.items():
        if group not in evidence:
            report = json.loads((root / group / "result.json").read_text())
            env = report["environment"]
            if (
                report["batch"] != root.name
                or report["image"] != image
                or report["status"] != "PASS"
                or env["strider_commit"] != commit
                or env["strider"] != expected("1.0.0a2+st103.1")
                or any(d["framework"] != env["strider"] for d in report["deployments"].values())
            ):
                raise ValueError(f"{group} 批次、候选或状态不匹配")
            evidence[group] = report
        for path in paths:
            value = evidence[group]
            for key in path.split("."):
                value = value[key]
            if not value:
                raise ValueError(f"{name} 缺少 {group}/{path}")
        cases[name] = {"group": group, "fields": paths, "status": "PASS"}
    if set(cases) != {f"AC{i:02d}" for i in range(1, 16)}:
        raise ValueError("验收编号不完整")
    if len({r["environment"]["console_base"] for r in evidence.values()}) != 1:
        raise ValueError("Console 基点不一致")
    return {"batch": root.name, "status": "PASS", "cases": cases, "evidence": evidence}


if __name__ == "__main__":
    root = Path(sys.argv[1])
    report = collect(root, *sys.argv[2:])
    (root / "result.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print("G1b: AC01–AC15 PASS")
