"""实机重放共用的专用引擎、镜像与测试容器生命周期。"""

import hashlib
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / "backend/tests"
DOCKER_MOUNTS = ["-v", "/usr/bin/docker:/usr/bin/docker:ro", "-v", "/var/run/docker.sock:/var/run/docker.sock"]


def docker(*args, timeout=90, env=None):
    return subprocess.check_output(["docker", *args], text=True, timeout=timeout, env=env).strip()


def ensure_service_image(image):
    """构建缓存不保证提供可供 docker create 使用的本地标签。"""
    if docker("image", "ls", "--quiet", "--", image):
        print("SERVICE_IMAGE local", image, flush=True)
        return
    for delay in (0, 2, 5):
        if delay:
            time.sleep(delay)
        result = subprocess.run(["docker", "pull", "--quiet", "--", image],
                                text=True, stderr=subprocess.PIPE, timeout=180)
        if result.stderr:
            print(result.stderr, file=sys.stderr, end="")
        if result.returncode == 0:
            print("SERVICE_IMAGE pulled", image, flush=True)
            return
        if not re.search(r"\b(?:502 Bad Gateway|503 Service Unavailable|504 Gateway Timeout)\b", result.stderr):
            break
    result.check_returncode()


def require_empty():
    if docker("ps", "-aq") or docker("volume", "ls", "-q") or docker("network", "ls", "-q", "--filter", "type=custom"):
        raise SystemExit("需要无容器、无卷、无自建网络的独占 Docker 引擎")


@dataclass(frozen=True)
class ReplayImage:
    id: str
    digest: str | None
    commit: str
    worker_source: str


@contextmanager
def replay_image(source, wheel, base, spec, *, require_digest=True, service_images=()):
    manifest = source / "release-manifest.json"
    subprocess.run([sys.executable, ROOT / "scripts/verify-delivery", "--manifest", manifest,
                    "--wheel", wheel, "--verify-file-sha256"], check=True, stdout=subprocess.DEVNULL)
    for image in service_images:
        ensure_service_image(image)
    tag = "console-replay:" + secrets.token_hex(6)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        shutil.copyfile(wheel, root / spec["strider"]["wheel_filename"])
        shutil.copyfile(manifest, root / manifest.name)
        for name in ("tests", "src", "migrations"):
            shutil.copytree(source / "backend" / name, root / "backend" / name,
                            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache", ".codex"))
        for name in ("alembic.ini", "requirements.txt"):
            shutil.copyfile(source / "backend" / name, root / "backend" / name)
        worker_source = "sha256:" + hashlib.sha256((root / "backend/tests/g1_worker.py").read_bytes()).hexdigest()
        subprocess.run(["docker", "build", "--pull=false", "--force-rm", "-t", tag,
                        "--build-arg", "PYTHON_IMAGE=" + spec["console"]["base_image"],
                        "--build-arg", "REDIS_IMAGE=" + spec["services"]["redis_image"],
                        "--build-arg", "BASE_COMMIT=" + base, "-f", TESTS / "replay.Dockerfile", "."],
                       cwd=root, check=True)
    try:
        image = docker("image", "inspect", tag, "--format", "{{.Id}}")
        digest = None
        if require_digest:
            repo = docker("image", "inspect", image, "--format", "{{index .RepoDigests 0}}")
            digest = repo.split("@")[1]
        print("IMAGE", image, "DIGEST", digest, "BASE", base, flush=True)
        yield ReplayImage(image, digest, base, worker_source)
    finally:
        docker("image", "rm", tag)


@contextmanager
def controller(image, network, client, mounts, env, command):
    args = [part for key in env for part in ("-e", key)]
    ident = docker("create", "--name", client, "--network", network, *mounts, *args,
                   image, "python", "-B", *command, env={**os.environ, **env})
    try:
        yield ident
    finally:
        docker("rm", "-fv", ident)
        # 只清理共享本次控制器网络的 Worker。即使清理成功也须报告残留。
        leftovers = []
        for worker in docker("ps", "-aq", "--no-trunc", "--filter", "ancestor=" + image).splitlines():
            # 同镜像的另一组可能在列举后已完成清理。只接受确认消失的完整容器 ID。
            inspected = subprocess.run(
                ["docker", "container", "inspect", "-f", "{{.HostConfig.NetworkMode}}", worker],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=90,
            )
            if inspected.returncode:
                missing = inspected.stderr.strip().endswith((f"No such container: {worker}", f"No such object: {worker}"))
                if missing and not docker("ps", "-aq", "--no-trunc", "--filter", "id=" + worker):
                    continue
            if inspected.stderr:
                print(inspected.stderr, end="", file=sys.stderr)
            inspected.check_returncode()
            mode = inspected.stdout.strip()
            if mode in ("container:" + client, "container:" + ident):
                docker("rm", "-fv", worker)
                leftovers.append(worker)
        if leftovers:
            raise RuntimeError(f"实机用例遗留 Worker {leftovers}")


def run_controller(ident, log_path, timeout, *, show_log=False):
    with log_path.open("xb") as log:
        result = subprocess.run(["docker", "start", "-a", ident], stdout=log,
                                stderr=subprocess.STDOUT, timeout=timeout)
    if show_log:
        print(log_path.read_text(), flush=True)
    exit_code = docker("inspect", "-f", "{{.State.ExitCode}}", ident)
    if result.returncode or exit_code != "0":
        if not show_log:
            # 业务日志含临时连接信息，仅输出定位失败所需的 Python 栈帧。
            for line in log_path.read_text(errors="replace").splitlines():
                if line.lstrip().startswith('File "'):
                    print(line, file=sys.stderr)
        raise RuntimeError(f"{log_path.name} 执行失败，Docker {result.returncode}，容器 {exit_code}")
