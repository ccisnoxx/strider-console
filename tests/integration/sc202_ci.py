"""在 Web 之外构建隔离 CI 制品。仅使用本地固定提交、锁定的 wheel 和独立冻结的样本包。"""

import json
import os
import shutil
import sys
from pathlib import Path

from build_release import build_image, output, source_digest
from candidate import FINAL, expected


def main(project, folder, repo):
    root = Path(folder)
    catalog = root / "catalog"
    catalog.mkdir()
    (root / "signals").mkdir()
    for target in ("old", "new", "wrongimage", "wrongdb"):
        (catalog / "live" / target).mkdir(parents=True)
    ref = "refs/heads/codex/st-402" if FINAL else "refs/heads/codex/st-103"
    sha = output("git", "-C", repo, "rev-parse", "--verify", "--end-of-options", ref + "^{commit}")
    if sha != os.environ["C1_STRIDER_COMMIT"]:
        raise SystemExit("CI 引用不再指向要求的提交")
    sample = root / "catalog-crawler"
    manifest = (sample / "strider.yaml").read_text().replace("1.0.0a2", expected("1.0.0a2+st103.1"))
    shutil.copytree("backend/src", root / "backend/src")
    shutil.copy("tests/integration/sc202_worker.py", root)
    frozen = source_digest(root, "sc202_worker")
    artifacts = {}
    for name in ("old", "new", "bad"):
        build_id = project + "-" + name
        registry = {
            "catalog_list": "catalog.workers:missing"
            if name == "bad"
            else "catalog.workers:build_list"
        }
        artifacts[build_id] = build_image(
            root,
            project,
            name,
            module="sc202_worker",
            dockerfile="sc202",
            sha=sha,
            ref=ref,
            frozen=frozen,
            manifest=manifest,
            registry=registry,
            expected_exit=3 if name == "bad" else 0,
        )
    # 移交目录负例：成功镜像的注册表被错误地换成失败版，Console 必须独立比对。
    artifacts[project + "-mismatch"] = artifacts[project + "-new"] | {
        "registry": artifacts[project + "-bad"]["registry"]
    }
    (catalog / "artifacts.json").write_text(json.dumps(artifacts))


if __name__ == "__main__":
    main(*sys.argv[1:])
