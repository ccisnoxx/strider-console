"""只在重放镜像内生成驱动读取的冻结构建记录。"""

import hashlib
import json
import sys
from pathlib import Path

import g1_acceptance as g1
import g2_acceptance as g2


def build(entry, manifest):
    worker = Path(entry.split(":")[0] + ".py")
    return dict(
        id="build",
        git_sha=sys.argv[1],
        source_digest="sha256:" + hashlib.sha256(worker.read_bytes()).hexdigest(),
        manifest=manifest,
        registry={"orders": entry},
    )


if __name__ == "__main__":
    probe = g1.probe_installed_strider()
    assert probe["compatible"] and len(probe["capabilities"]) == 9
    entry = g1.REGISTRY["orders"]
    orders = build(entry, g1.MANIFEST)
    Path("g1_build.json").write_text(json.dumps(orders))
    # 冷切换中旧版已占用 build，新版需在镜像内冻结为独立发布记录。
    Path("upgrade_build.json").write_text(json.dumps(dict(orders, id="upgrade")))
    recovery = {
        key: build(g2.REGISTRY["orders"], g2.declaration(key == "coop"))
        for key in ("coop", "recovery")
    }
    Path("g2_build.json").write_text(json.dumps(recovery))
    tasks = {}
    for kind, factory in (("TaskSpider", "c10_worker:tasks"), ("BatchSpider", "c10_worker:batches")):
        manifest = g1.MANIFEST.replace("kind: Spider", "kind: " + kind).replace(entry, factory)
        tasks[kind] = build(factory, manifest)
    Path("c10_build.json").write_text(json.dumps(tasks))
