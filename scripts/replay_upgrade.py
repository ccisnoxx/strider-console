"""仅在独占 Docker 引擎上验证冷切换。旧写端永远只在旧域或其停写副本中运行。"""

import json
import os
import secrets
import subprocess
import tarfile
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from replay_docker import (
    DOCKER_MOUNTS,
    ROOT,
    TESTS,
    controller,
    docker,
    replay_image,
    require_empty,
    run_controller,
)

PREVIOUS_COMMIT = "73b46ab2655dfa3a69c17ff579a9fe007e871351"

# 由容器内实际完成的检查产生，不能仅凭容器退出码接受空跑或提前返回。
CHECKS = {
    "seed": "schema accepted",
    "pending": "schema old_admission blocked_cutover",
    "finish": "schema complete cold_checkpoint",
    "history": "schema old_admission complete replay fresh_to_old",
    "pre_restore": "schema cold_checkpoint complete",
    "upgrade": "schema cold_checkpoint read_only_before_login complete",
    "conflict": "schema preflight impact",
    "modern": "schema preflight impact rollback_guard accepted complete",
    "rollback": "schema cold_checkpoint complete revalidated accepted complete isolated_rollback",
    "old_decoder": "schema legacy_read_only reverse_guard",
    "retained": "schema complete",
    "both": "schema complete",
}


def verify_stage(stage, path):
    lines = path.read_text().splitlines()
    facts = [json.loads(line[7:]) for line in lines if line.startswith("RESULT ")]
    expected = CHECKS[stage].split()
    if [(r["stage"], r["check"]) for r in facts] != [(stage, check) for check in expected]:
        raise ValueError(f"冷切换阶段 {stage} 的证据缺失、重复或顺序错误")
    if [line for line in lines if line.startswith("OK ")] != ["OK " + stage]:
        raise ValueError(f"冷切换阶段 {stage} 缺少唯一完成记录")


@contextmanager
def previous_image(spec):
    checkout = ROOT / ".delivery/previous"
    if not (checkout / ".git").exists():
        raise ValueError("需要在 .delivery/previous 检出与 Strider 1.0.0a6 配套的 Console")
    commit = subprocess.check_output(["git", "-C", checkout, "rev-parse", "HEAD"], text=True).strip()
    if commit != PREVIOUS_COMMIT:
        raise ValueError(f"升级回退要求旧版 Console 提交 {PREVIOUS_COMMIT}，实际为 {commit}")
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp)
        archive = source / "console.tar"
        subprocess.run(["git", "-C", checkout, "archive", "-o", archive, commit,
                        "release-manifest.json", "backend"], check=True)
        with tarfile.open(archive) as tar:
            tar.extractall(source, filter="data")
        old = json.loads((source / "release-manifest.json").read_bytes())
        pin = old["strider"]
        if pin["version"] != "1.0.0a6" or not pin["published"] or spec["strider"]["version"] != "1.0.0a7":
            raise ValueError("冷切换要求已发布的 a6 基线和 a7 候选")
        if old["services"] != spec["services"]:
            raise ValueError("冷备副本要求两个版本使用相同的 MySQL 和 Redis 镜像")
        wheel = source / "previous.whl"
        subprocess.run(["curl", "-fsSL", "--proto", "=https", "--proto-redir", "=https",
                        "--max-time", "120", "-o", wheel, pin["wheel_url"]], check=True)
        with replay_image(source, wheel, commit, old) as image:
            yield image


class Switch:
    """每轮有独立网络、账号和卷，只有确认退出后才能派生数据库副本。"""

    def __init__(self, stack, old, current, services, output):
        self.stack = stack
        self.old = old
        self.current = current
        self.services = services
        self.output = output
        self.output.mkdir()
        self.password = secrets.token_urlsafe(24)
        self.user_password = secrets.token_urlsafe(24)
        self.volumes = {}
        self.running = {}
        self.completed = []
        self.network = "switch-" + secrets.token_hex(6)
        docker("network", "create", "--internal", self.network)
        stack.callback(docker, "network", "rm", self.network)

    def volume(self, key):
        if key not in self.volumes:
            name = docker("volume", "create", self.network + "-" + key)
            self.stack.callback(docker, "volume", "rm", name)
            self.volumes[key] = name
        return self.volumes[key]

    def start(self, alias, key):
        if alias in self.running:
            raise RuntimeError(f"测试实例尚未停止 {alias}")
        db = alias == "g1db"
        opts = ["-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%"] if db else []
        path = "/var/lib/mysql" if db else "/data"
        image = self.services["mysql_image" if db else "redis_image"]
        ident = docker("create", "--pull=never", "--network", self.network, "--network-alias", alias,
                       "-v", self.volume(key) + ":" + path, *opts, image,
                       env={**os.environ, "MYSQL_ROOT_PASSWORD": self.password})
        self.stack.callback(docker, "rm", "-fv", ident)
        docker("start", ident)
        self.running[alias] = ident

    def restore(self, prefix, business):
        self.start("g1db", prefix + "db")
        self.start("g1ctrl", prefix + "ctrl")
        self.start("g1biz", prefix + business)

    def stop(self, alias):
        ident = self.running[alias]
        if alias != "g1db" and docker("exec", ident, "redis-cli", "SAVE") != "OK":
            raise RuntimeError(f"Redis 快照失败 {alias}")
        docker("stop", "-t", "35", ident)
        if docker("inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", ident) != "exited 0":
            raise RuntimeError(f"测试实例未正常退出 {alias}")
        del self.running[alias]

    def shutdown(self):
        for alias in list(self.running):
            self.stop(alias)

    def copy(self, source, target, keys):
        if self.running:
            raise RuntimeError("必须停写退出后才能复制数据")
        for key in keys:
            if target + key in self.volumes:
                raise RuntimeError("禁止覆盖已有副本")
            docker("run", "--rm", "--pull=never", "--network", "none",
                   "-v", self.volumes[source + key] + ":/src:ro", "-v", self.volume(target + key) + ":/dst",
                   self.current.id, "cp", "-a", "/src/.", "/dst/")
            print("COPY", source + key, target + key, flush=True)

    def check(self, stage):
        old = stage in {"seed", "finish", "pre_restore", "rollback", "old_decoder"}
        version = "1.0.0a6" if old else "1.0.0a7"
        image = self.old if old else self.current
        client = self.network + "-client"
        env = dict(G1_PASSWORD=self.password, SWITCH_USER=self.user_password, G1_ID=image.id,
                   G1_DIGEST=image.digest, G1_BASE=image.commit, G1_SOURCE=image.worker_source,
                   G2_NETWORK="container:" + client)
        mounts = ["-v", self.volume("state") + ":/state"]
        if stage in ("conflict", "modern"):
            mounts.extend(DOCKER_MOUNTS)
        log = self.output / (stage + ".log")
        command = ["/tmp/upgrade_acceptance.py", stage, version]
        print("STEP", self.output.name, stage, version, flush=True)
        with controller(image.id, self.network, client, mounts, env, command) as ident:
            docker("cp", str(TESTS / "upgrade_acceptance.py"), ident + ":" + command[0])
            run_controller(ident, log, timeout=120)
            verify_stage(stage, log)
        self.completed.append(stage)
        print("PASS", self.output.name, stage, CHECKS[stage], flush=True)

    def roundtrip(self):
        # 先验证备份可恢复，再在主测试域升级。后续旧端只从保留的升级前备份派生。
        original = ("db", "ctrl", "old")
        self.shutdown()
        self.copy("main", "pre", original)
        self.copy("pre", "test", original)
        self.restore("test", "old")
        self.check("pre_restore")
        self.shutdown()

        self.restore("main", "old")
        self.check("upgrade")
        self.check("conflict")
        self.stop("g1biz")
        self.start("g1biz", "mainnew")
        self.check("modern")
        self.shutdown()

        self.copy("main", "post", (*original, "new"))
        self.copy("pre", "back", original)
        self.restore("back", "old")
        self.check("rollback")
        self.shutdown()

        self.restore("post", "new")
        self.check("old_decoder")
        self.check("retained")
        self.stop("g1biz")
        self.start("g1biz", "postold")
        self.check("both")


def check_upgrade(current, spec, output):
    with previous_image(spec) as old:
        # 未决阻断探针对审计和触发记录有写入，不能与冷备恢复共用数据。
        for mode, expected in (
            ("probe", "seed pending finish history"),
            ("roundtrip", "seed finish pre_restore upgrade conflict modern rollback old_decoder retained both"),
        ):
            require_empty()
            with ExitStack() as stack:
                run = Switch(stack, old, current, spec["services"], output / mode)
                run.restore("main", "old")
                run.check("seed")
                if mode == "probe":
                    run.check("pending")
                run.check("finish")
                if mode == "probe":
                    run.check("history")
                else:
                    run.roundtrip()
                run.shutdown()
                if run.completed != expected.split():
                    raise ValueError(f"冷切换阶段未完整执行 {mode} {run.completed}")
            require_empty()
            print("CLEAN", mode, flush=True)
