"""只在 GitHub 托管 Ubuntu 运行器准备 Playwright 的系统包。"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

PLAYWRIGHT = ["frontend/node_modules/.bin/playwright", "install-deps", "--dry-run", "chromium"]
APT = ["apt-get", "install", "--no-install-recommends", "-y"]


def missing_packages(status, output):
    # Playwright 1.66 的 Linux dry-run 用退出码 1 报告 apt-get -s 计划安装或升级的包。
    if status == 0 and output.strip() == "All system dependencies are installed.":
        return []
    lines = output.strip().splitlines()
    packages = [line.strip() for line in lines[1:]]
    if (
        status != 1
        or not packages
        or lines[0] != f"Missing system dependencies ({len(packages)}):"
        or not all(re.fullmatch(r"[a-z0-9][a-z0-9+.-]*(?::[a-z0-9-]+)?", name) for name in packages)
    ):
        raise RuntimeError(f"Playwright 依赖检查失败 ({status}) {output}")
    return packages


def archives(output):
    """只接受 APT 从当前签名索引解析的包名和强摘要。镜像地址不进入缓存键。"""
    result = {}
    for line in output.splitlines():
        if not line.startswith("'"):
            continue
        uri, filename, _, checksum = line.split()
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9+._~%:-]*\.deb", filename) or filename in result:
            raise ValueError(f"APT 包名无效或重复 {filename}")
        if not re.fullmatch(r"SHA256:[0-9a-f]{64}", checksum):
            raise ValueError(f"APT 未提供 SHA-256 {filename}")
        result[filename] = (checksum.split(":")[1], uri.strip("'").partition("/pool/")[2])
    if not result:
        raise ValueError("APT 未返回待下载的包")
    return result


def plan(root):
    probe = subprocess.run(PLAYWRIGHT, text=True, stdout=subprocess.PIPE)
    packages = missing_packages(probe.returncode, probe.stdout)
    files = {}
    if packages:
        output = subprocess.check_output(
            [*APT, "--print-uris", "-o", "Acquire::ForceHash=SHA256", *packages], text=True
        )
        files = archives(output)
    (root / "pw-plan.json").write_text(json.dumps([packages, files]))
    key = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as out:
        print(f"key={key}", file=out)
        print(f"count={len(files)}", file=out)
    print("Playwright 待安装或升级", len(files), *packages)


def verified(path, digest):
    if path.is_symlink() or not path.is_file():
        return False
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() == digest:
            return True
    print(f"忽略校验失败的包 {path.name}")
    return False


def prepare(files, cache, ready):
    # APT 可能按文件大小复用本地归档。缓存和下载均先核对本轮索引，再交给 APT。
    hits = 0
    fetch = []
    for name, (digest, pool) in files.items():
        if verified(cache / name, digest):
            shutil.copyfile(cache / name, ready / name)
            hits += 1
        elif pool:
            fetch.extend(["--output", str(ready / name), "https://archive.ubuntu.com/ubuntu/pool/" + pool])
    if fetch:
        # 限速镜像持续传输时，单纯的连接超时不会生效。主站预取失败的包仍由原 APT 源补齐。
        result = subprocess.run(["curl", "--fail", "--silent", "--show-error", "--globoff", "--parallel",
                                 "--parallel-max", "3", "--max-time", "30", "--fail-early", *fetch])
        if result.returncode:
            print(f"Ubuntu 主站预取未完成 ({result.returncode})")
    missing = 0
    for name, (digest, _) in files.items():
        path = ready / name
        if not verified(path, digest):
            path.unlink(missing_ok=True)
            missing += 1
    print(f"PLAYWRIGHT_APT total={len(files)} cache={hits} apt={missing}", flush=True)
    return missing


def install(root, apt_config):
    packages, files = json.loads((root / "pw-plan.json").read_text())
    if not packages:
        return
    cache = root / "pw-debs"
    restored = root / "pw-restored"
    if cache.is_symlink():
        raise ValueError("拒绝使用符号链接作为系统包缓存目录")
    if cache.exists():
        cache.rename(restored)
    cache.mkdir()
    ready = apt_config.parent / "pw-archives"
    ready.mkdir()
    ready.chmod(0o755)
    # sudo 不依赖继承调用方的 APT_CONFIG。下载和安装都要读与 dry-run 一致的索引。
    command = ["sudo", *APT, "-c", str(apt_config), "-o", f"Dir::Cache::archives={ready}", *packages]
    if prepare(files, restored, ready):
        subprocess.run([*command, "--download-only"], check=True)
        for name, (digest, _) in files.items():
            if not verified(ready / name, digest):
                raise ValueError(f"系统包校验失败 {name}")
    for name in files:
        shutil.copyfile(ready / name, cache / name)
    subprocess.run([*command, "--no-download"], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("plan", "install"))
    args = parser.parse_args()
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("仅限 GitHub 托管运行器")
    root = Path(os.environ["RUNNER_TEMP"])
    if args.stage == "plan":
        plan(root)
    else:
        install(root, Path(os.environ["APT_CONFIG"]))
