"""从固定 wheel 和冻结的非 Git 输入构建本地发布镜像；实际加载后离线检查入口。"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def source_digest(root, module):
    sample = root / "catalog-crawler"
    # 非 Git 输入单独标识，禁止用 Console 基点冒充样本源版本。
    files = sorted(
        path
        for directory in (sample, root / "backend/src")
        for path in directory.rglob("*")
        if path.is_file()
    )
    source = hashlib.sha256()
    for path in [*files, root / (module + ".py")]:
        content = path.read_bytes()
        source.update(
            str(path.relative_to(root)).encode() + b"\0" + len(content).to_bytes(8, "big") + content
        )
    return "sha256:" + source.hexdigest()


def build_image(
    root,
    project,
    name,
    *,
    module,
    dockerfile,
    sha,
    ref,
    frozen,
    manifest,
    registry,
    expected_exit=0,
):
    build_id = project + "-" + name
    baked = {"id": build_id, "manifest": manifest, "git_sha": sha, "source_digest": frozen}
    (root / "build.json").write_text(json.dumps(baked))
    (root / "registry.json").write_text(json.dumps(registry))
    metadata = root / (name + ".metadata.json")
    subprocess.run(
        [
            "docker",
            "buildx",
            "build",
            "--load",
            "--network",
            "none",
            "--metadata-file",
            str(metadata),
            "--build-arg",
            "BASE=" + project + "-gate:latest",
            "-t",
            build_id + ":latest",
            "-f",
            f"deploy/compose/{dockerfile}.Dockerfile",
            str(root),
        ],
        check=True,
    )
    meta = json.loads(metadata.read_text())
    image_id = output("docker", "image", "inspect", "--format", "{{.Id}}", build_id + ":latest")
    if image_id not in (
        meta.get("containerimage.config.digest"),
        meta["containerimage.digest"],
    ):
        raise SystemExit("加载的镜像与构建元数据不符")
    result = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            image_id,
            "python",
            "-m",
            module,
            "check",
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
    )
    if result.returncode != expected_exit:
        raise SystemExit(f"制品入口检查异常：{name} / {result.returncode}")
    checked = json.loads(result.stdout.splitlines()[-1])
    artifact = {
        "repository": "strider-local",
        "git_ref": ref,
        "git_sha": sha,
        "image_digest": meta["containerimage.digest"],
        "image_id": image_id,
        "source_digest": frozen,
        "registry": registry,
        "manifest": manifest,
        **checked,
    }
    print("CI", build_id, sha, meta["containerimage.digest"], checked["passed"], flush=True)
    return artifact


def main(project, folder, *additional):
    root = Path(folder)
    catalog = root / "catalog"
    (catalog / "live" / "local").mkdir(parents=True)
    for name in ("signals", "logs"):
        (root / name).mkdir()
    for name in ("src", "migrations"):
        shutil.copytree(
            Path("backend") / name,
            root / "backend" / name,
            ignore=shutil.ignore_patterns("__pycache__"),
        )
    for name in ("alembic.ini", "requirements.txt"):
        shutil.copy(Path("backend") / name, root / "backend")
    shutil.copy("deploy/compose/execution.py", root)
    sha = os.environ["C1_STRIDER_COMMIT"]
    task = os.environ.get("DISPATCH_CASE") in ("sc301", "sc302", "sc303", "sc304")
    recovery = os.environ.get("DISPATCH_CASE") == "sc304"
    cluster = os.environ.get("DISPATCH_CASE") == "sc402"
    manifest = "strider-g3.yaml" if task else "strider-g2.yaml"
    if recovery:
        manifest = "strider-recovery.yaml"
    shutil.copy(root / "catalog-crawler" / manifest, root / "strider.yaml")
    if cluster:
        manifest_path = root / "strider.yaml"
        manifest_path.write_text(
            manifest_path.read_text().replace("+st201.1", "+st402.1")
            .replace("catalog.workers:build_delivery", "catalog.cooperation:build_delivery")
            .replace("replicas: 1}", "replicas: 1, cooperative_consumers: 2}", 1)
        )
    if os.environ.get("DISPATCH_CASE") == "sc401":
        manifest_path = root / "strider.yaml"
        manifest_path.write_text(manifest_path.read_text().replace("+st201.1", "+st401.1"))
    if os.environ.get("SC_CANDIDATE") == "6f96104":
        path = root / "strider.yaml"
        text = path.read_text()
        for tag in ("st201", "st301", "st302", "st401"):
            text = text.replace("+" + tag + ".1", "+st402.1")
        path.write_text(text)
    frozen = source_digest(root, "execution")
    releases = {}
    for name in ("local", *additional):
        releases[project + "-" + name] = build_image(
            root,
            project,
            name,
            module="execution",
            dockerfile="sc207",
            sha=sha,
            ref=sha,
            frozen=frozen,
            manifest=(root / "strider.yaml").read_text(),
            registry={
                "catalog_list": ("catalog.cooperation:build_delivery" if cluster else
                                 "catalog.recovery:build_delivery" if recovery else
                                 "catalog.workers:build_delivery"),
                "catalog_air": "catalog.workers:build_air",
                **({
                    "catalog_task": "catalog.tasks:build_task",
                    "catalog_batch": "catalog.batches:build_batch",
                } if task else {}),
            },
        )
    (catalog / "artifacts.json").write_text(json.dumps(releases))


if __name__ == "__main__":
    main(*sys.argv[1:])
