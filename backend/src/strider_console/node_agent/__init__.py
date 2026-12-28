"""远程 Docker 执行节点正式启动单元。

职责：
1. 加载外部交接目录（artifacts.json / targets.json）、节点配置与控制 Redis 连接。
2. 校验框架能力与就绪证明，初始化 WorkerSupervisor 与 DockerLoggingBackend。
3. 周期原子上报节点心跳、容量与能力到 publications/live/<deployment_id>/nodes/<node_id>/status.json。
4. 提供受 Bearer 鉴权保护的 /internal/logs 受控日志代理接口与 /healthz 探针。
5. 节点重启后扫描当前节点活跃 Docker 运行并幂等重关联日志采集与 Supervisor 对账。
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from redis import Redis
from strider.control import RedisCommandQueue, RedisRunStore, RunStatus, WorkerSupervisor

from strider_console.adapters.strider.output import (
    DockerLoggingBackend,
    invoke_docker_command_runner,
)
from strider_console.adapters.strider.readiness import Reporter, inspect as inspect_readiness
from strider_console.manifest import ManifestError, parse_manifest
from strider_console.profiles import (
    BUILTIN_PROFILES,
    DEFAULT_PROFILE_NAME,
    normalize_node_labels,
    profile_redis_key,
    validate_profile_overrides,
)
from strider_console.release_manifest import DeliveryError, PROTOCOL_VERSIONS, probe_installed_strider
from strider_console.services import artifact_verifier, checkpoints, logs, publications
from strider_console.services.run_directives import (
    assert_required_directives,
    expected_directive_kind,
    parse_and_verify_directives,
    run_directive_redis_key,
)

LOG = logging.getLogger(__name__)

_REDIS_ALLOWED_KEYS = frozenset({"host", "port", "db", "username", "password", "ssl"})
_LOG_QUERY_KEYS = frozenset({"control_run_id", "execution_id", "owner_epoch", "cursor", "limit"})
_SUMMARY_QUERY_KEYS = frozenset({"control_run_id", "owner_epoch"})
_CONTROL_RUN_ID_RE = re.compile(r"run_[0-9a-f]{32}")
_EXEC_ID_RE = re.compile(r"[!-~]{1,64}")
_SECRET_PROVIDER_ENV_PREFIX = "STRIDER_SECRET_PROVIDER_"
_SECRET_PROVIDER_METADATA_ENV = "STRIDER_SECRET_PROVIDER_METADATA_FILE"
_SECRET_PROVIDER_VALUE_ENV = "STRIDER_SECRET_PROVIDER_VALUE_DIR"
_SECRET_PROVIDER_NAME_ENV = "STRIDER_SECRET_PROVIDER_NAME"


def _validate_secret_provider_mounts(raw: Any) -> tuple[tuple[str, str], ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise NodeConfigError("secret_provider_mounts 必须为 source/target 对象列表")
    mounts: list[tuple[str, str]] = []
    for item in raw:
        if isinstance(item, dict) and set(item) == {"source", "target"}:
            source = item["source"]
            target = item["target"]
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            source, target = item
        else:
            raise NodeConfigError("secret_provider_mounts 每项只允许 source 和 target")
        if (
            not isinstance(source, str)
            or not isinstance(target, str)
            or not source.startswith("/")
            or not target.startswith("/")
            or not source.isprintable()
            or not target.isprintable()
            or any(ch.isspace() for ch in source)
            or any(ch.isspace() for ch in target)
            or "," in source
            or "," in target
        ):
            raise NodeConfigError("secret_provider_mounts source/target 必须为绝对且可安全挂载的路径")
        mounts.append((source, target))
    return tuple(mounts)


def _validate_secret_provider_contract(
    worker_env: Any, mounts: tuple[tuple[str, str], ...]
) -> dict[str, str]:
    if not isinstance(worker_env, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in worker_env.items()
    ):
        raise NodeConfigError("worker_env 必须为字符串键值映射")
    secret_keys = (
        _SECRET_PROVIDER_METADATA_ENV,
        _SECRET_PROVIDER_VALUE_ENV,
        _SECRET_PROVIDER_NAME_ENV,
    )
    secret_env = {key: worker_env[key] for key in secret_keys if key in worker_env}
    if secret_env and not mounts:
        raise NodeConfigError("SecretProvider worker_env 必须与 secret_provider_mounts 成对配置")
    if mounts and (
        not {
            _SECRET_PROVIDER_METADATA_ENV,
            _SECRET_PROVIDER_VALUE_ENV,
        }.issubset(secret_env)
        or not secret_env.get(_SECRET_PROVIDER_METADATA_ENV)
        or not secret_env.get(_SECRET_PROVIDER_VALUE_ENV)
        or secret_env.get(_SECRET_PROVIDER_METADATA_ENV) == secret_env.get(_SECRET_PROVIDER_VALUE_ENV)
    ):
        raise NodeConfigError("secret_provider_mounts 必须与 metadata/value worker_env 成对配置")
    mount_targets = {target for _, target in mounts}
    for key in (_SECRET_PROVIDER_METADATA_ENV, _SECRET_PROVIDER_VALUE_ENV):
        configured = secret_env.get(key)
        if configured and configured not in mount_targets:
            raise NodeConfigError(f"{key} 必须指向 secret_provider_mounts 的 target")
    return dict(worker_env)


class NodeConfigError(ValueError):
    """节点启动配置或部署上下文校验失败。"""


def _touch_health(path: str | None) -> None:
    if not path:
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(str(int(time.time())), encoding="utf-8")
    os.replace(tmp, target)


def _validate_redis_endpoint(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict) or not isinstance(raw.get("host"), str) or not raw["host"].strip():
        raise NodeConfigError("control_redis 必须包含有效 host")
    extra = set(raw) - _REDIS_ALLOWED_KEYS
    if extra:
        raise NodeConfigError(f"control_redis 包含未允许字段: {sorted(extra)}")
    cfg = dict(raw)
    if "port" in cfg:
        if type(cfg["port"]) is not int or not 1 <= cfg["port"] <= 65535:
            raise NodeConfigError("control_redis.port 必须为 1..65535 整数")
    if "db" in cfg:
        if type(cfg["db"]) is not int or cfg["db"] < 0:
            raise NodeConfigError("control_redis.db 必须为非负整数")
    if "ssl" in cfg and type(cfg["ssl"]) is not bool:
        raise NodeConfigError("control_redis.ssl 必须为布尔值")
    return cfg


def _validate_token(raw: Any) -> str:
    if not isinstance(raw, str) or not raw or not raw.isprintable() or any(ch.isspace() for ch in raw):
        raise NodeConfigError("log_proxy_token 必须为非空且不含空白字符的可见令牌")
    return raw


@dataclass(frozen=True)
class NodeConfig:
    node_id: str
    deployment_id: str
    publications_root: str
    log_root: str
    control_redis: dict[str, Any]
    worker_image: str = ""
    capacity: int = 1
    log_proxy_token: str = ""
    log_proxy_host: str = "0.0.0.0"
    log_proxy_port: int = 9100
    heartbeat_interval_sec: float = 5.0
    reattach_interval_sec: float = 5.0
    poll_interval_sec: float = 0.5
    docker_bin: str = "docker"
    extra_run_args: tuple[str, ...] = ()
    worker_env: dict[str, str] = field(default_factory=dict)
    secret_provider_mounts: tuple[tuple[str, str], ...] = ()
    checks: dict[str, Any] | None = None
    checks_file: str | None = None
    live_inspect: dict[str, Any] | None = None
    health_file: str | None = None
    log_segment_bytes: int = 1048576
    log_keep: int = 5
    log_capacity: int = 256
    log_max_total_bytes: int | None = None
    log_max_age_seconds: float | None = None
    gc_interval_sec: float = 60.0
    owner_lease_seconds: float = 30.0
    grace_period_seconds: float = 5.0
    reconcile_on_start: bool = True
    verify_docker: bool = False
    metrics_refresh_interval_sec: float = 0.0
    labels: tuple[str, ...] = ()
    profile_overrides: dict[str, dict[str, Any]] = field(default_factory=dict)
    artifact_root: str | None = None
    checkpoint_root: str | None = None
    artifact_max_total_bytes: int | None = None
    artifact_max_age_seconds: float | None = None
    artifact_gc_interval_sec: float = 300.0
    artifact_min_grace_seconds: float = 300.0

    def __post_init__(self) -> None:
        if not isinstance(self.node_id, str) or not logs.NODE_ID_RE.fullmatch(self.node_id):
            raise NodeConfigError(f"无效的 node_id: {self.node_id!r}")
        if not isinstance(self.deployment_id, str) or not publications.ID.fullmatch(self.deployment_id):
            raise NodeConfigError(f"无效的 deployment_id: {self.deployment_id!r}")
        if not isinstance(self.publications_root, str) or not self.publications_root.strip():
            raise NodeConfigError("publications_root 不能为空")
        if not isinstance(self.log_root, str) or not self.log_root.strip():
            raise NodeConfigError("log_root 不能为空")
        _validate_redis_endpoint(self.control_redis)
        mounts = _validate_secret_provider_mounts(self.secret_provider_mounts)
        object.__setattr__(self, "secret_provider_mounts", mounts)
        object.__setattr__(self, "worker_env", _validate_secret_provider_contract(self.worker_env, mounts))
        if not isinstance(self.worker_image, str):
            raise NodeConfigError("worker_image 必须为字符串（留空或 auto 表示直接采用发布物不可变 image_id）")
        if type(self.capacity) is not int or not 1 <= self.capacity <= 256:
            raise NodeConfigError("capacity 必须为 1..256 的整数")
        _validate_token(self.log_proxy_token)
        if type(self.log_proxy_port) is not int or not 0 <= self.log_proxy_port <= 65535:
            raise NodeConfigError("log_proxy_port 必须为 0..65535 的整数")
        if not 0.1 <= float(self.heartbeat_interval_sec) < publications.TTL:
            raise NodeConfigError(f"heartbeat_interval_sec 必须小于心跳 TTL({publications.TTL}s)")
        if float(self.reattach_interval_sec) < 0.1:
            raise NodeConfigError("reattach_interval_sec 必须 >= 0.1s")
        if float(self.poll_interval_sec) < 0.05:
            raise NodeConfigError("poll_interval_sec 必须 >= 0.05s")
        if self.log_segment_bytes < 512 or self.log_keep < 1 or self.log_capacity < 1:
            raise NodeConfigError("日志分段、保留数或队列容量无效")
        if self.artifact_max_total_bytes is not None and self.artifact_max_total_bytes < 1024:
            raise NodeConfigError("artifacts.max_total_bytes 必须 >= 1024")
        if self.artifact_max_age_seconds is not None and float(self.artifact_max_age_seconds) < 1.0:
            raise NodeConfigError("artifacts.max_age_seconds 必须 >= 1s")
        if float(self.artifact_gc_interval_sec) < 1.0:
            raise NodeConfigError("artifacts.gc_interval_sec 必须 >= 1s")
        if float(self.artifact_min_grace_seconds) < 0.0:
            raise NodeConfigError("artifacts.min_grace_seconds 不能为负数")
        if self.checks is None and self.checks_file is None and self.live_inspect is None:
            raise NodeConfigError("必须提供 checks、checks_file 或 live_inspect 之一以签发节点就绪能力")
        try:
            object.__setattr__(self, "labels", normalize_node_labels(self.labels))
            object.__setattr__(
                self, "profile_overrides", validate_profile_overrides(self.profile_overrides)
            )
        except ValueError as exc:
            raise NodeConfigError(str(exc)) from exc

    def validate_secret_provider_contract(self) -> None:
        mounts = _validate_secret_provider_mounts(self.secret_provider_mounts)
        _validate_secret_provider_contract(self.worker_env, mounts)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "NodeConfig":
        if not isinstance(data, dict):
            raise NodeConfigError("节点配置必须为 JSON 对象")
        proxy = data.get("log_proxy") or {}
        if not isinstance(proxy, dict):
            raise NodeConfigError("log_proxy 必须为对象")
        log_cfg = data.get("logs") or {}
        if not isinstance(log_cfg, dict):
            raise NodeConfigError("logs 必须为对象")
        art_cfg = data.get("artifacts") or {}
        if not isinstance(art_cfg, dict):
            raise NodeConfigError("artifacts 必须为对象")
        env_art_max_bytes = os.environ.get("CONSOLE_ARTIFACT_MAX_TOTAL_BYTES")
        env_art_max_age = os.environ.get("CONSOLE_ARTIFACT_MAX_AGE_SECONDS")
        raw_art_max_bytes = (
            art_cfg["max_total_bytes"]
            if art_cfg.get("max_total_bytes") is not None
            else (int(env_art_max_bytes) if env_art_max_bytes else None)
        )
        raw_art_max_age = (
            float(art_cfg["max_age_seconds"])
            if art_cfg.get("max_age_seconds") is not None
            else (float(env_art_max_age) if env_art_max_age else None)
        )
        extra_args = data.get("extra_run_args") or ()
        if not isinstance(extra_args, (list, tuple)) or not all(isinstance(x, str) for x in extra_args):
            raise NodeConfigError("extra_run_args 必须为字符串列表")
        worker_env = data.get("worker_env") or {}
        secret_provider_mounts = _validate_secret_provider_mounts(data.get("secret_provider_mounts"))
        raw_worker_image = data.get("worker_image")
        if raw_worker_image is not None and not isinstance(raw_worker_image, str):
            raise NodeConfigError("worker_image 必须为字符串")
        return cls(
            node_id=data.get("node_id"),
            deployment_id=data.get("deployment_id"),
            publications_root=data.get("publications_root") or os.environ.get("CONSOLE_PUBLICATIONS", ""),
            log_root=data.get("log_root") or os.environ.get("CONSOLE_LOG_ROOT", ""),
            control_redis=_validate_redis_endpoint(data.get("control_redis")),
            worker_image=raw_worker_image or "",
            capacity=data.get("capacity"),
            log_proxy_token=proxy.get("token", data.get("log_proxy_token")),
            log_proxy_host=proxy.get("host", data.get("log_proxy_host", "0.0.0.0")),
            log_proxy_port=proxy.get("port", data.get("log_proxy_port", 9100)),
            heartbeat_interval_sec=float(data.get("heartbeat_interval_sec", 5.0)),
            reattach_interval_sec=float(data.get("reattach_interval_sec", 5.0)),
            poll_interval_sec=float(data.get("poll_interval_sec", 0.5)),
            docker_bin=str(data.get("docker_bin", "docker")),
            extra_run_args=tuple(extra_args),
            worker_env=dict(worker_env),
            secret_provider_mounts=secret_provider_mounts,
            checks=data.get("checks"),
            checks_file=data.get("checks_file"),
            live_inspect=data.get("live_inspect"),
            health_file=data.get("health_file") or os.environ.get("CONSOLE_NODE_HEALTH_FILE"),
            log_segment_bytes=int(log_cfg.get("segment_bytes", 1048576)),
            log_keep=int(log_cfg.get("keep", 5)),
            log_capacity=int(log_cfg.get("capacity", 256)),
            log_max_total_bytes=(
                int(log_cfg["max_total_bytes"]) if log_cfg.get("max_total_bytes") is not None else None
            ),
            log_max_age_seconds=(
                float(log_cfg["max_age_seconds"]) if log_cfg.get("max_age_seconds") is not None else None
            ),
            gc_interval_sec=float(log_cfg.get("gc_interval_sec", 60.0)),
            owner_lease_seconds=float(data.get("owner_lease_seconds", 30.0)),
            grace_period_seconds=float(data.get("grace_period_seconds", 5.0)),
            reconcile_on_start=bool(data.get("reconcile_on_start", True)),
            verify_docker=bool(data.get("verify_docker", False)),
            metrics_refresh_interval_sec=max(
                0.0, float(data.get("metrics_refresh_interval_sec", 0.0))
            ),
            labels=tuple(data.get("labels") or ()),
            profile_overrides=dict(data.get("profile_overrides") or {}),
            artifact_root=data.get("artifact_root") or os.environ.get("CONSOLE_ARTIFACT_ROOT") or None,
            checkpoint_root=(
                data.get("checkpoint_root")
                or art_cfg.get("checkpoint_root")
                or os.environ.get("CONSOLE_CHECKPOINT_ROOT")
                or None
            ),
            artifact_max_total_bytes=(int(raw_art_max_bytes) if raw_art_max_bytes is not None else None),
            artifact_max_age_seconds=raw_art_max_age,
            artifact_gc_interval_sec=float(art_cfg.get("gc_interval_sec", 300.0)),
            artifact_min_grace_seconds=float(art_cfg.get("min_grace_seconds", 300.0)),
        )

    @classmethod
    def from_file(cls, path: str | Path) -> "NodeConfig":
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise NodeConfigError("节点配置文件必须为 JSON 对象")
        merged = dict(raw)
        if os.environ.get("CONSOLE_NODE_ID"):
            merged["node_id"] = os.environ["CONSOLE_NODE_ID"]
        if os.environ.get("CONSOLE_PUBLICATIONS"):
            merged["publications_root"] = os.environ["CONSOLE_PUBLICATIONS"]
        if os.environ.get("CONSOLE_LOG_ROOT"):
            merged["log_root"] = os.environ["CONSOLE_LOG_ROOT"]
        if os.environ.get("CONSOLE_ARTIFACT_ROOT"):
            merged["artifact_root"] = os.environ["CONSOLE_ARTIFACT_ROOT"]
        if os.environ.get("CONSOLE_CHECKPOINT_ROOT"):
            merged["checkpoint_root"] = os.environ["CONSOLE_CHECKPOINT_ROOT"]
        if os.environ.get("CONSOLE_NODE_HEALTH_FILE"):
            merged["health_file"] = os.environ["CONSOLE_NODE_HEALTH_FILE"]
        if os.environ.get("CONSOLE_NODE_LOG_PROXY_TOKEN"):
            proxy = dict(merged.get("log_proxy") or {})
            proxy["token"] = os.environ["CONSOLE_NODE_LOG_PROXY_TOKEN"]
            merged["log_proxy"] = proxy
        if os.environ.get("CONSOLE_NODE_CONTROL_REDIS_PASSWORD"):
            redis_cfg = dict(merged.get("control_redis") or {})
            redis_cfg["password"] = os.environ["CONSOLE_NODE_CONTROL_REDIS_PASSWORD"]
            merged["control_redis"] = redis_cfg
        raw_verify_docker = os.environ.get("CONSOLE_NODE_VERIFY_DOCKER")
        if raw_verify_docker is not None and raw_verify_docker.strip() != "":
            merged["verify_docker"] = raw_verify_docker.strip().lower() in ("1", "true", "yes", "on")
        raw_metrics_refresh = os.environ.get("CONSOLE_NODE_METRICS_REFRESH_SEC")
        if raw_metrics_refresh is not None and raw_metrics_refresh.strip() != "":
            merged["metrics_refresh_interval_sec"] = float(raw_metrics_refresh.strip())
        return cls.from_dict(merged)


@dataclass(frozen=True)
class DeploymentContext:
    plan: dict[str, Any]
    build: dict[str, Any]
    identity: str
    node_namespace: str
    registry: dict[str, str]


def load_deployment_context(
    publications_root: str | Path,
    deployment_id: str,
    node_id: str,
) -> DeploymentContext:
    """从外部只读交接目录加载并核验远程部署上下文，同时验证已安装 Strider 协议能力。"""
    try:
        installed = probe_installed_strider()
    except DeliveryError as exc:
        raise NodeConfigError(str(exc)) from exc

    root = Path(publications_root)
    try:
        targets = json.loads((root / "targets.json").read_text(encoding="utf-8"))
        artifacts = json.loads((root / "artifacts.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise NodeConfigError(f"无法读取交接目录 {root}: {exc}") from exc

    raw_plan = targets.get(deployment_id) if isinstance(targets, dict) else None
    if not isinstance(raw_plan, dict):
        raise NodeConfigError(f"targets.json 中不存在部署目标 {deployment_id}")
    release_id = raw_plan.get("release_id")
    project_id = raw_plan.get("project_id")
    environment = raw_plan.get("environment")
    raw_build = artifacts.get(release_id) if isinstance(artifacts, dict) and isinstance(release_id, str) else None
    if not isinstance(raw_build, dict):
        raise NodeConfigError(f"artifacts.json 中不存在发布物 {release_id}")

    try:
        build = publications._artifact(release_id, raw_build, project_id, raw_build.get("repository"))
        if build["framework_version"] != installed["installed_version"]:
            raise NodeConfigError("部署指定的 Strider 版本与节点实装版本不匹配")
        plan = publications._target(deployment_id, raw_plan, build, environment)
        if plan.get("backend") != "docker":
            raise NodeConfigError(f"部署 {deployment_id} 不是 docker 远程节点部署")
        node_ns = publications.node_namespace(plan["namespace"], node_id)
        proof = publications.identity(plan, build)
    except publications.Rejected as exc:
        raise NodeConfigError(f"部署上下文校验失败: {exc.reason}") from exc

    return DeploymentContext(
        plan=plan,
        build=build,
        identity=proof,
        node_namespace=node_ns,
        registry=dict(build["registry"]),
    )


def verify_docker_engine(docker_bin: str = "docker", *, command_runner=None) -> str:
    """校验 Docker CLI 可执行且宿主机 Docker Engine 可达，返回 Engine 版本号。"""
    cmd = [docker_bin, "version", "--format", "{{.Server.Version}}"]
    if command_runner is not None:
        try:
            proc = invoke_docker_command_runner(command_runner, cmd, timeout=5.0)
        except Exception as exc:
            raise NodeConfigError(f"Docker Engine 探测异常: {exc}") from exc
        rc = getattr(proc, "returncode", 1)
        out = str(getattr(proc, "stdout", "") or "").strip()
        err = str(getattr(proc, "stderr", "") or "").strip()
        if rc != 0 or not out:
            raise NodeConfigError(f"Docker Engine 不可用: {err or f'exit_code={rc}'}")
        return out
    resolved = shutil.which(docker_bin)
    if not resolved:
        raise NodeConfigError(f"未找到 Docker CLI 可执行文件: {docker_bin!r}（请使用 node-agent.Dockerfile 构建节点镜像）")
    try:
        proc = subprocess.run(
            [resolved, "version", "--format", "{{.Server.Version}}"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise NodeConfigError(f"Docker Engine 连通性探测失败: {exc}") from exc
    version_text = (proc.stdout or "").strip()
    if proc.returncode != 0 or not version_text:
        err = (proc.stderr or "").strip()
        raise NodeConfigError(f"Docker Engine 不可用: {err or f'exit_code={proc.returncode}'}")
    return version_text


def verify_worker_image(
    docker_bin: str,
    worker_image: str,
    *,
    expected_image_id: str,
    command_runner=None,
) -> str:
    """校验宿主机本地 worker_image 实际解析出的不可变镜像 ID 与发布物 validation.image_id 严格一致。"""
    cmd = [docker_bin, "image", "inspect", "--format", "{{.Id}}", worker_image]
    if command_runner is not None:
        try:
            proc = invoke_docker_command_runner(command_runner, cmd, timeout=5.0)
        except Exception as exc:
            raise NodeConfigError(f"worker_image 镜像探测异常: {exc}") from exc
        rc = getattr(proc, "returncode", 1)
        out = str(getattr(proc, "stdout", "") or "").strip()
        err = str(getattr(proc, "stderr", "") or "").strip()
        if rc != 0 or not out:
            raise NodeConfigError(
                f"无法解析 worker_image {worker_image!r}: {err or f'exit_code={rc}'}"
            )
        actual_id = out.splitlines()[0].strip()
    else:
        resolved = shutil.which(docker_bin)
        if not resolved:
            raise NodeConfigError(f"未找到 Docker CLI 可执行文件: {docker_bin!r}")
        try:
            proc = subprocess.run(
                [resolved, "image", "inspect", "--format", "{{.Id}}", worker_image],
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise NodeConfigError(f"worker_image 镜像探测失败: {exc}") from exc
        if proc.returncode != 0 or not (proc.stdout or "").strip():
            err = (proc.stderr or "").strip()
            raise NodeConfigError(
                f"无法解析 worker_image {worker_image!r}: {err or f'exit_code={proc.returncode}'}"
            )
        actual_id = proc.stdout.strip().splitlines()[0].strip()

    if actual_id != expected_image_id:
        raise NodeConfigError(
            f"worker_image_mismatch: 配置镜像 {worker_image!r} 实际 image_id={actual_id} "
            f"与发布物已校验 image_id={expected_image_id} 不符"
        )
    return actual_id


def _verify_seed_worker(docker_bin, image_id, version, *, command_runner=None):
    """用实际镜像读取原生声明。只检查包，不传入业务参数、环境或控制连接。"""
    cmd = [
        docker_bin, "run", "--rm", "--pull=never", "--network", "none", image_id,
        "python", "-B", "-c",
        "import json, sys, importlib.metadata as m; from strider.protocols import console_protocols; "
        "print(json.dumps([sys.version_info[:2], m.version('strider'), console_protocols()]))",
    ]
    try:
        if command_runner is None:
            proc = subprocess.run(cmd, capture_output=True, timeout=15, check=False)
        else:
            proc = invoke_docker_command_runner(command_runner, cmd, timeout=15)
        actual = json.loads(proc.stdout) if not proc.returncode else None
        expected = [[3, 12], version, probe_installed_strider()["protocols"]]
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, DeliveryError) as exc:
        raise NodeConfigError("无法核实 Docker Worker 投种协议") from exc
    if actual != expected:
        raise NodeConfigError("Docker Worker 投种协议与节点实装不一致")


class NodeLogProxyServer:
    """节点侧受控日志代理 HTTP 服务：严格 Bearer 鉴权 + 复用 logs.serve_node_logs 游标协议。"""

    STATE_NEW = "NEW"
    STATE_RUNNING = "RUNNING"
    STATE_CLOSED = "CLOSED"

    def __init__(
        self,
        *,
        host: str,
        port: int,
        token: str,
        log_root: str | Path,
        node_id: str,
        health_provider=None,
        metrics_provider=None,
        artifact_root: str | Path | None = None,
        checkpoint_root: str | Path | None = None,
    ):
        self._token = _validate_token(token)
        self._log_root = Path(log_root)
        self._artifact_root = Path(artifact_root) if artifact_root else None
        self._checkpoint_root = Path(checkpoint_root) if checkpoint_root else None
        self._node_id = node_id
        self._health_provider = health_provider
        self._metrics_provider = metrics_provider
        self._server = self._build_server(host, port)
        self._state_lock = threading.Lock()
        self._state = self.STATE_NEW
        self._thread: threading.Thread | None = None
        self._closed_event = threading.Event()

    @property
    def state(self) -> str:
        with self._state_lock:
            return self._state

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        host = self._server.server_address[0]
        if host in ("0.0.0.0", ""):
            host = "127.0.0.1"
        return f"http://{host}:{self.port}"

    def _build_server(self, host: str, port: int) -> ThreadingHTTPServer:
        expected_auth = f"Bearer {self._token}"
        log_root = self._log_root
        artifact_root = self._artifact_root
        checkpoint_root = self._checkpoint_root
        node_id = self._node_id
        health_provider = self._health_provider
        metrics_provider = self._metrics_provider

        class _ProxyServer(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        class _Handler(BaseHTTPRequestHandler):
            def _write_json(self, status: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "private, no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                if parsed.path == "/healthz":
                    data = health_provider() if callable(health_provider) else {"status": "ok", "node_id": node_id}
                    self._write_json(200, data)
                    return
                if parsed.path == "/metrics":
                    auth = self.headers.get("Authorization") or ""
                    if not hmac.compare_digest(auth, expected_auth):
                        self._write_json(401, {"error": "unauthorized"})
                        return
                    if not callable(metrics_provider):
                        self._write_json(404, {"error": "not_found"})
                        return
                    body = metrics_provider().encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if parsed.path == "/internal/summary":
                    auth = self.headers.get("Authorization") or ""
                    if not hmac.compare_digest(auth, expected_auth):
                        self._write_json(401, {"error": "unauthorized"})
                        return
                    qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                    if set(qs) - _SUMMARY_QUERY_KEYS or any(len(vals) != 1 for vals in qs.values()):
                        self._write_json(400, {"error": "invalid_query"})
                        return
                    control_run_id = (qs.get("control_run_id") or [""])[0]
                    raw_epoch = (qs.get("owner_epoch") or [""])[0]
                    if (
                        not _CONTROL_RUN_ID_RE.fullmatch(control_run_id)
                        or not re.fullmatch(r"[1-9][0-9]{0,17}", raw_epoch)
                    ):
                        self._write_json(400, {"error": "invalid_query"})
                        return
                    summary = logs.read_journal_summary(
                        log_root, control_run_id, int(raw_epoch), node_id=node_id
                    )
                    if summary is None:
                        self._write_json(404, {"error": "not_found"})
                        return
                    self._write_json(200, summary)
                    return
                if parsed.path != "/internal/logs":
                    self._write_json(404, {"error": "not_found"})
                    return

                auth = self.headers.get("Authorization") or ""
                if not hmac.compare_digest(auth, expected_auth):
                    self._write_json(401, {"error": "unauthorized"})
                    return

                qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                if set(qs) - _LOG_QUERY_KEYS or any(len(vals) != 1 for vals in qs.values()):
                    self._write_json(400, {"error": "invalid_query"})
                    return

                control_run_id = (qs.get("control_run_id") or [""])[0]
                execution_id = (qs.get("execution_id") or [""])[0]
                raw_epoch = (qs.get("owner_epoch") or [""])[0]
                raw_limit = (qs.get("limit") or ["100"])[0]
                cursor = qs["cursor"][0] if "cursor" in qs else None

                if (
                    not _CONTROL_RUN_ID_RE.fullmatch(control_run_id)
                    or not _EXEC_ID_RE.fullmatch(execution_id)
                    or not re.fullmatch(r"[1-9][0-9]{0,17}", raw_epoch)
                    or not re.fullmatch(r"[1-9][0-9]{0,4}", raw_limit)
                ):
                    self._write_json(400, {"error": "invalid_query"})
                    return
                owner_epoch = int(raw_epoch)
                limit = int(raw_limit)
                if owner_epoch < 1 or not 1 <= limit <= 500:
                    self._write_json(400, {"error": "invalid_query"})
                    return

                try:
                    page = logs.serve_node_logs(
                        log_root,
                        control_run_id=control_run_id,
                        execution_id=execution_id,
                        owner_epoch=owner_epoch,
                        cursor=cursor,
                        limit=limit,
                        node_id=node_id,
                    )
                except (logs.InvalidCursor, ValueError):
                    self._write_json(400, {"error": "invalid_cursor"})
                    return
                self._write_json(200, page)

            def _write_bytes(
                self,
                status: int,
                raw: bytes,
                *,
                content_type: str = "application/octet-stream",
                extra_headers: dict[str, str] | None = None,
            ) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "private, no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                for hk, hv in (extra_headers or {}).items():
                    self.send_header(hk, hv)
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                if parsed.path not in (
                    "/internal/artifacts/verify",
                    "/internal/artifacts/preview",
                    "/internal/artifacts/download",
                    "/internal/checkpoints/read",
                ):
                    self._write_json(405, {"error": "method_not_allowed"})
                    return
                auth = self.headers.get("Authorization") or ""
                if not hmac.compare_digest(auth, expected_auth):
                    self._write_json(401, {"error": "unauthorized"})
                    return
                raw_len = self.headers.get("Content-Length")
                if raw_len is None or not raw_len.isdecimal():
                    self._write_json(400, {"error": "invalid_request"})
                    return
                content_len = int(raw_len)
                max_req_len = 8192 if parsed.path == "/internal/checkpoints/read" else 65536
                if content_len <= 0 or content_len > max_req_len:
                    self._write_json(413, {"error": "payload_too_large"})
                    return
                try:
                    body = json.loads(self.rfile.read(content_len).decode("utf-8"))
                except (UnicodeDecodeError, ValueError, RecursionError):
                    self._write_json(400, {"error": "invalid_json"})
                    return

                if parsed.path == "/internal/checkpoints/read":
                    cp_root = checkpoints.resolve_checkpoint_root(
                        checkpoint_root, artifact_root=artifact_root
                    )
                    if cp_root is None:
                        self._write_json(503, {"error": "checkpoint_root_unconfigured"})
                        return
                    if not isinstance(body, dict) or body.keys() - {
                        "control_run_id",
                        "owner_epoch",
                        "max_bytes",
                    }:
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    control_run_id = body.get("control_run_id")
                    owner_epoch = body.get("owner_epoch")
                    max_bytes = body.get("max_bytes", 65536)
                    if (
                        not isinstance(control_run_id, str)
                        or not _CONTROL_RUN_ID_RE.fullmatch(control_run_id)
                        or type(owner_epoch) is not int
                        or not 1 <= owner_epoch <= artifact_verifier.MAX_OWNER_EPOCH
                        or type(max_bytes) is not int
                        or not 1024 <= max_bytes <= 262144
                    ):
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    try:
                        run_dir = checkpoints.checkpoint_run_directory(
                            cp_root, control_run_id, owner_epoch, node_id=node_id
                        )
                    except ValueError:
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    report = checkpoints.read_and_validate_checkpoint(run_dir, max_bytes=max_bytes)
                    self._write_json(200, report)
                    return

                if artifact_root is None:
                    self._write_json(503, {"error": "artifact_root_unconfigured"})
                    return

                if parsed.path in ("/internal/artifacts/preview", "/internal/artifacts/download"):
                    allowed_keys = (
                        {"control_run_id", "owner_epoch", "artifact_spec", "max_rows"}
                        if parsed.path == "/internal/artifacts/preview"
                        else {"control_run_id", "owner_epoch", "artifact_spec"}
                    )
                    if not isinstance(body, dict) or body.keys() - allowed_keys:
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    control_run_id = body.get("control_run_id")
                    owner_epoch = body.get("owner_epoch")
                    spec = body.get("artifact_spec")
                    if (
                        not isinstance(control_run_id, str)
                        or not _CONTROL_RUN_ID_RE.fullmatch(control_run_id)
                        or type(owner_epoch) is not int
                        or not 1 <= owner_epoch <= artifact_verifier.MAX_OWNER_EPOCH
                        or not isinstance(spec, dict)
                    ):
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    try:
                        artifact_verifier.validate_frozen_artifact_contract({"artifacts": [spec]})
                        run_dir = artifact_verifier.artifact_run_directory(
                            artifact_root, control_run_id, owner_epoch, node_id=node_id
                        )
                    except ValueError:
                        self._write_json(400, {"error": "invalid_request"})
                        return
                    if parsed.path == "/internal/artifacts/preview":
                        max_rows = body.get("max_rows", artifact_verifier.PREVIEW_MAX_ROWS_DEFAULT)
                        if type(max_rows) is not int or not 1 <= max_rows <= artifact_verifier.PREVIEW_MAX_ROWS_LIMIT:
                            self._write_json(400, {"error": "invalid_request"})
                            return
                        res = artifact_verifier.preview_run_artifact(
                            run_dir, spec, max_rows=max_rows
                        )
                        if not res.get("ok"):
                            self._write_json(
                                int(res.get("status_code") or 400),
                                {"error": res.get("error") or "artifact_preview_failed"},
                            )
                            return
                        self._write_json(200, res)
                        return
                    dl = artifact_verifier.read_run_artifact_bytes(run_dir, spec)
                    if not dl.get("ok"):
                        self._write_json(
                            int(dl.get("status_code") or 400),
                            {"error": dl.get("error") or "artifact_download_failed"},
                        )
                        return
                    self._write_bytes(
                        200,
                        dl["content"],
                        extra_headers={
                            "X-Artifact-SHA256": str(dl["sha256"]),
                            "X-Artifact-Size": str(dl["size_bytes"]),
                            "X-Artifact-Filename": str(dl["filename"]),
                        },
                    )
                    return

                if not isinstance(body, dict) or body.keys() - {
                    "control_run_id",
                    "owner_epoch",
                    "artifact_contract",
                    "time_budget_sec",
                }:
                    self._write_json(400, {"error": "invalid_request"})
                    return
                control_run_id = body.get("control_run_id")
                owner_epoch = body.get("owner_epoch")
                contract = body.get("artifact_contract")
                budget = body.get("time_budget_sec", 8.0)
                if (
                    not isinstance(control_run_id, str)
                    or not _CONTROL_RUN_ID_RE.fullmatch(control_run_id)
                    or type(owner_epoch) is not int
                    or not 1 <= owner_epoch <= artifact_verifier.MAX_OWNER_EPOCH
                    or type(budget) not in (int, float)
                    or not 0.2 <= float(budget) <= 15.0
                ):
                    self._write_json(400, {"error": "invalid_request"})
                    return
                try:
                    artifact_verifier.validate_frozen_artifact_contract(contract)
                    run_dir = artifact_verifier.artifact_run_directory(
                        artifact_root, control_run_id, owner_epoch, node_id=node_id
                    )
                except ValueError:
                    self._write_json(400, {"error": "invalid_request"})
                    return
                report = artifact_verifier.verify_run_artifacts(
                    run_dir, contract, time_budget_sec=float(budget)
                )
                self._write_json(200, report)

            def do_PUT(self) -> None:
                self._write_json(405, {"error": "method_not_allowed"})

            def do_DELETE(self) -> None:
                self._write_json(405, {"error": "method_not_allowed"})

            def log_message(self, fmt: str, *args: Any) -> None:
                LOG.debug("node-log-proxy %s " + fmt, self.address_string(), *args)

        return _ProxyServer((host, port), _Handler)

    def start(self) -> None:
        with self._state_lock:
            if self._state == self.STATE_RUNNING:
                return
            if self._state == self.STATE_CLOSED:
                raise RuntimeError("NodeLogProxyServer 已关闭，不可重新启动")
            thread = threading.Thread(
                target=self._server.serve_forever,
                kwargs={"poll_interval": 0.2},
                name=f"node-log-proxy-{self._node_id}",
                daemon=True,
            )
            thread.start()
            self._thread = thread
            self._state = self.STATE_RUNNING

    def stop(self) -> None:
        with self._state_lock:
            if self._state == self.STATE_CLOSED:
                already_closed = True
                prev_state = self.STATE_CLOSED
                thread = None
            else:
                already_closed = False
                prev_state = self._state
                thread = self._thread
                self._state = self.STATE_CLOSED
                self._thread = None
        if already_closed:
            self._closed_event.wait(timeout=3.0)
            return
        try:
            if prev_state == self.STATE_RUNNING:
                self._server.shutdown()
        finally:
            try:
                self._server.server_close()
                if thread is not None:
                    thread.join(timeout=3.0)
            finally:
                self._closed_event.set()


class NodeAgent:
    """可启动、可运维的远程执行节点代理：集成部署加载、Supervisor、日志采集、心跳上报与重启续采。"""

    def __init__(
        self,
        config: NodeConfig,
        *,
        log_stream_factory=None,
        command_runner=None,
    ):
        self.config = config
        self.context = load_deployment_context(
            config.publications_root, config.deployment_id, config.node_id
        )
        self._log_stream_factory = log_stream_factory
        self._command_runner = command_runner
        self._lifecycle_lock = threading.RLock()
        self._running = False
        self._stop = threading.Event()
        self._loop_thread: threading.Thread | None = None
        self._redis: Redis | None = None
        self.store: RedisRunStore | None = None
        self.command_queue: RedisCommandQueue | None = None
        self.backend: DockerLoggingBackend | None = None
        self.supervisor: WorkerSupervisor | None = None
        self.proxy: NodeLogProxyServer | None = None
        self._metrics_cache = None
        self.reporter = Reporter(
            Path(config.publications_root) / "live" / config.deployment_id / "nodes" / config.node_id,
            self.context.plan,
            self.context.build,
        )
        self._checks: dict[str, Any] | None = None
        self._verified_worker_image_id: str | None = None
        self._reattached_runs = 0
        self._last_heartbeat_at: float = 0.0
        self._last_reattach_at: float = 0.0
        self._last_gc_at: float = 0.0
        self._last_artifact_gc_at: float = 0.0
        self._artifact_pruned_dirs_total: int = 0
        self._artifact_pruned_bytes_total: int = 0
        self._artifact_gc_skipped_last: int = 0

    def _resolve_checks(self) -> dict[str, Any]:
        self.config.validate_secret_provider_contract()
        if self.config.live_inspect is not None:
            spec = self.config.live_inspect
            inspect_env = dict(os.environ)
            if isinstance(spec.get("env"), dict):
                inspect_env.update(spec["env"])
            # Secret Provider 配置必须与 WorkerSupervisor 使用同一份 worker_env。
            # 父进程和 live_inspect.env 中同名变量不能影响 readiness，避免假绿。
            for key in tuple(inspect_env):
                if key.startswith(_SECRET_PROVIDER_ENV_PREFIX):
                    inspect_env.pop(key, None)
            for key, value in self.config.worker_env.items():
                if key.startswith(_SECRET_PROVIDER_ENV_PREFIX):
                    inspect_env[key] = value
            inspect_env.update(
                {
                    key: value
                    for key, value in self.config.worker_env.items()
                    if not key.startswith(_SECRET_PROVIDER_ENV_PREFIX)
                }
            )
            try:
                return inspect_readiness(
                    self.context.plan,
                    self.context.build,
                    image_id=spec["image_id"],
                    baked=spec["baked"],
                    registry=spec.get("registry", self.context.registry),
                    env=inspect_env,
                    runtime_command_runner=spec.get("runtime_command_runner"),
                    session_provider_checks=spec.get("session_provider_checks"),
                )
            except publications.Rejected as exc:
                self.reporter.publish(
                    {},
                    capacity=self.config.capacity,
                    error=exc.reason,
                    node_id=self.config.node_id,
                    namespace=self.context.node_namespace,
                )
                raise NodeConfigError(f"节点就绪预检失败: {exc.reason}") from exc

        checks = self.config.checks
        if checks is None and self.config.checks_file is not None:
            checks = json.loads(Path(self.config.checks_file).read_text(encoding="utf-8"))
        if not isinstance(checks, dict):
            raise NodeConfigError("节点就绪 checks 必须为 JSON 对象")
        expected_image = self.context.build["validation"]["image_id"]
        if checks.get("image_id") != expected_image or checks.get("strict") is not True:
            raise NodeConfigError("节点 checks 与发布物 image_id 或 strict 约束不符")
        if not isinstance(checks.get("strider"), str):
            raise NodeConfigError("节点 checks 缺少 strider 版本")
        return checks

    def health_status(self) -> dict[str, Any]:
        backend = self.backend
        return {
            "status": "ok",
            "node_id": self.config.node_id,
            "deployment_id": self.config.deployment_id,
            "namespace": self.context.node_namespace,
            "backend": "docker",
            "capacity": self.config.capacity,
            "labels": list(self.config.labels),
            "active_collectors": backend.active_collectors if backend is not None else 0,
            "reattached_runs": self._reattached_runs,
            "expected_image_id": self.context.build["validation"]["image_id"],
            "verified_worker_image_id": self._verified_worker_image_id,
            "artifact_gc": {
                "enabled": bool(
                    self.config.artifact_root
                    and (
                        self.config.artifact_max_total_bytes is not None
                        or self.config.artifact_max_age_seconds is not None
                    )
                ),
                "pruned_dirs_total": self._artifact_pruned_dirs_total,
                "pruned_bytes_total": self._artifact_pruned_bytes_total,
                "skipped_protected_last": self._artifact_gc_skipped_last,
            },
        }

    def publish_heartbeat(self) -> None:
        if self._checks is None:
            raise RuntimeError("节点尚未初始化就绪检查")
        self.reporter.publish(
            self._checks,
            capacity=self.config.capacity,
            error=None,
            node_id=self.config.node_id,
            namespace=self.context.node_namespace,
            labels=self.config.labels,
        )
        _touch_health(self.config.health_file)
        self._last_heartbeat_at = time.monotonic()

    def reattach_existing_runs(self) -> list[str]:
        """扫描控制端本节点活跃 Docker 运行并重新关联日志采集，实现节点重启后无缝续采。"""
        if self.store is None or self.backend is None:
            return []
        attached: list[str] = []
        page_size = 200
        for status in (RunStatus.RUNNING, RunStatus.STOPPING):
            offset = 0
            while True:
                records = self.store.list_runs(limit=page_size, offset=offset, status=status)
                for rec in records:
                    if (
                        rec.execution_backend == "docker"
                        and rec.host_id == self.config.node_id
                        and rec.execution_ref
                        and (rec.owner_epoch or 0) >= 1
                    ):
                        if self.backend.reattach(
                            run_id=rec.run_id,
                            owner_epoch=int(rec.owner_epoch),
                            execution_ref=rec.execution_ref,
                        ):
                            attached.append(rec.run_id)
                if len(records) < page_size:
                    break
                offset += page_size
        self._reattached_runs += len(attached)
        self._last_reattach_at = time.monotonic()
        return attached

    def _seed_profile(self, run_id, owner_epoch, target):
        """START 可跨节点重启。使用原模板指针绑定实际派发的部署及预检摘要。"""
        record = self.store.get(run_id)
        raw = self._redis.get(profile_redis_key(self.context.node_namespace, run_id))
        pointer = json.loads(raw) if raw else None
        if (
            not isinstance(pointer, dict) or not record or not record.has_seed_plan
            or record.owner_epoch != owner_epoch or record.host_id != self.config.node_id
            or not record.request_digest or pointer.get("digest") != record.request_digest
            or self.context.registry.get(record.spider_name) != target
            or self._checks.get("docker_seed_protocol") != PROTOCOL_VERSIONS
            or pointer.get("identity") != self.context.identity
            or pointer.get("node_checks") != publications.node_checks(self._checks)
            or pointer.get("profile") not in BUILTIN_PROFILES
        ):
            raise NodeConfigError("Docker 投种命令与当前节点或冻结预检不匹配")
        return pointer["profile"]

    def _resolve_run_profile(self, run_id: str, target: str | None = None) -> str:
        """优先读取并核验控制面写入的白名单模板名与摘要，缺失或不匹配时按角色回退默认模板。"""
        rec = None
        if self.store is not None:
            try:
                rec = self.store.get(run_id)
            except Exception:
                rec = None
        expected_digest = getattr(rec, "request_digest", None) if rec is not None else None
        is_coop_seeder = bool(
            rec is not None
            and getattr(rec, "cooperation", None) is not None
            and getattr(rec.cooperation, "seeder_id", None) == run_id
        )
        if self._redis is not None:
            try:
                raw = self._redis.get(profile_redis_key(self.context.node_namespace, run_id))
                if raw:
                    decoded = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                    data = json.loads(decoded)
                    if isinstance(data, dict) and data.get("profile") in BUILTIN_PROFILES:
                        if expected_digest and data.get("digest") != expected_digest:
                            LOG.warning(
                                "运行 %s 资源模板指针摘要不匹配，已忽略并回退安全默认模板", run_id
                            )
                        else:
                            return str(data["profile"])
            except Exception as exc:
                LOG.warning("读取运行 %s 资源模板指针失败，使用默认模板: %s", run_id, type(exc).__name__)
        if is_coop_seeder:
            return DEFAULT_PROFILE_NAME
        if target and hasattr(self, "_manifest_profile_by_factory"):
            prof = self._manifest_profile_by_factory.get(target)
            if prof in BUILTIN_PROFILES:
                return prof
        return DEFAULT_PROFILE_NAME

    def _resolve_run_directives(self, run_id: str, target: str | None = None) -> dict[str, Any] | None:
        """读取并严格核验控制面写入的运行指令（dry_run / timeout / checkpoint_in）；缺失或摘要不符一律 fail-closed。"""
        required_kind = expected_directive_kind(run_id)
        if self._redis is None:
            if required_kind is not None:
                raise RuntimeError("directive_store_unavailable")
            return None
        raw = self._redis.get(run_directive_redis_key(self.context.node_namespace, run_id))
        if not raw:
            if required_kind is not None:
                raise RuntimeError("missing_required_run_directives")
            return None
        if self.store is None:
            raise RuntimeError("directive_digest_unverifiable")
        rec = self.store.get(run_id)
        expected_digest = getattr(rec, "request_digest", None) if rec is not None else None
        if not isinstance(expected_digest, str) or not expected_digest:
            raise RuntimeError("directive_digest_unverifiable")
        parsed = parse_and_verify_directives(raw, expected_digest=expected_digest)
        assert_required_directives(run_id, parsed)
        return parsed

    def _init_runtime(self, *, with_proxy: bool = True) -> None:
        self.config.validate_secret_provider_contract()
        self._manifest_profile_by_factory: dict[str, str] = {}
        artifact_targets: set[str] = set()
        checkpoint_targets: set[str] = set()
        init_targets: set[str] = set()
        max_script_grace = 0
        native_seed = False
        try:
            parsed_manifest = parse_manifest(
                self.context.build["manifest"],
                framework_version=self.context.build["framework_version"],
            )
            for sp in parsed_manifest.entries.values():
                if not sp.is_script and (sp.cooperative or sp.recovery_modes):
                    native_seed = True
                target_spec = self.context.registry.get(sp.name) if sp.is_script else sp.factory
                if sp.resource_profile and target_spec:
                    self._manifest_profile_by_factory[target_spec] = sp.resource_profile
                if sp.is_script and sp.script is not None:
                    max_script_grace = max(max_script_grace, int(sp.script.grace_period_seconds))
                    if target_spec:
                        init_targets.add(target_spec)
                        if sp.settlement_adapter == "script.artifact_check":
                            artifact_targets.add(target_spec)
                        if sp.capabilities.checkpoint_mode == "file_cursor":
                            checkpoint_targets.add(target_spec)
                elif sp.runtime_stack != "python" and target_spec:
                    init_targets.add(target_spec)
        except (ManifestError, KeyError):
            self._manifest_profile_by_factory = {}
        self._effective_grace_period_seconds = max(
            float(self.config.grace_period_seconds),
            float(max_script_grace) + 5.0 if max_script_grace > 0 else 0.0,
        )
        expected_image_id = self.context.build["validation"]["image_id"]
        configured_image = (self.config.worker_image or "").strip()
        effective_image = (
            expected_image_id
            if (not configured_image or configured_image == "auto")
            else configured_image
        )
        if self.config.verify_docker:
            try:
                verify_docker_engine(self.config.docker_bin, command_runner=self._command_runner)
            except NodeConfigError:
                self.reporter.publish(
                    {},
                    capacity=self.config.capacity,
                    error="docker_unavailable",
                    node_id=self.config.node_id,
                    namespace=self.context.node_namespace,
                )
                raise
            try:
                self._verified_worker_image_id = verify_worker_image(
                    self.config.docker_bin,
                    effective_image,
                    expected_image_id=expected_image_id,
                    command_runner=self._command_runner,
                )
            except NodeConfigError as exc:
                err_code = (
                    "worker_image_mismatch"
                    if "worker_image_mismatch" in str(exc)
                    else "worker_image_unavailable"
                )
                self.reporter.publish(
                    {},
                    capacity=self.config.capacity,
                    error=err_code,
                    node_id=self.config.node_id,
                    namespace=self.context.node_namespace,
                )
                raise
            # 绑定至已校验的不可变镜像 ID，防止可变 tag 漂移导致后续启动与 readiness 不一致的镜像。
            runtime_image = self._verified_worker_image_id
        else:
            runtime_image = effective_image
        self._checks = dict(self._resolve_checks())
        # 预生成的 checks 不能替节点签发新能力。普通部署沿用原启动路径。
        self._checks.pop("docker_seed_protocol", None)
        if native_seed:
            try:
                if not self.config.verify_docker:
                    raise NodeConfigError("Docker 协作或恢复节点必须核验实际 Worker 镜像")
                _verify_seed_worker(
                    self.config.docker_bin, runtime_image, self.context.build["framework_version"],
                    command_runner=self._command_runner,
                )
            except NodeConfigError:
                self.reporter.publish(
                    {}, capacity=self.config.capacity, error="worker_protocol_mismatch",
                    node_id=self.config.node_id, namespace=self.context.node_namespace,
                )
                raise
            self._checks["docker_seed_protocol"] = dict(PROTOCOL_VERSIONS)
        self._redis = Redis(
            **self.config.control_redis,
            decode_responses=False,
            socket_timeout=5,
            socket_connect_timeout=5,
        )
        self.store = RedisRunStore(self._redis, self.context.node_namespace)
        self.command_queue = RedisCommandQueue(self._redis, self.context.node_namespace)
        self.backend = DockerLoggingBackend(
            runtime_image,
            self.config.log_root,
            node_id=self.config.node_id,
            docker_bin=self.config.docker_bin,
            extra_run_args=self.config.extra_run_args,
            segment_bytes=self.config.log_segment_bytes,
            keep=self.config.log_keep,
            capacity=self.config.log_capacity,
            log_stream_factory=self._log_stream_factory,
            command_runner=self._command_runner,
            expected_image_id=expected_image_id,
            verify_container_image=self.config.verify_docker,
            profile_resolver=self._resolve_run_profile,
            seed_profile_resolver=self._seed_profile,
            profile_overrides=self.config.profile_overrides,
            artifact_root=self.config.artifact_root,
            artifact_targets=artifact_targets,
            checkpoint_root=self.config.checkpoint_root,
            checkpoint_targets=checkpoint_targets,
            directive_resolver=self._resolve_run_directives,
            init_targets=init_targets,
            secret_provider_mounts=self.config.secret_provider_mounts,
        )
        self.supervisor = WorkerSupervisor(
            self.store,
            self.command_queue,
            self.context.registry,
            host_id=self.config.node_id,
            max_concurrent_runs=self.config.capacity,
            owner_lease_seconds=self.config.owner_lease_seconds,
            grace_period_seconds=self._effective_grace_period_seconds,
            env=(dict(self.config.worker_env) if self.config.worker_env else None),
            execution_backend=self.backend,
        )
        if with_proxy:
            from strider_console.metrics import MetricsSnapshotCache, collect_node_metrics

            metrics_provider = lambda: collect_node_metrics(self)
            if self.config.metrics_refresh_interval_sec > 0:
                self._metrics_cache = MetricsSnapshotCache(
                    metrics_provider,
                    scope=f"node:{self.config.node_id}",
                    refresh_interval_sec=self.config.metrics_refresh_interval_sec,
                )
                metrics_provider = self._metrics_cache.render
            else:
                self._metrics_cache = None
            self.proxy = NodeLogProxyServer(
                host=self.config.log_proxy_host,
                port=self.config.log_proxy_port,
                token=self.config.log_proxy_token,
                log_root=self.config.log_root,
                node_id=self.config.node_id,
                health_provider=self.health_status,
                metrics_provider=metrics_provider,
                artifact_root=self.config.artifact_root,
                checkpoint_root=self.config.checkpoint_root,
            )
        else:
            self._metrics_cache = None
            self.proxy = None

    def prune_journals(self) -> dict[str, int]:
        if self.config.log_max_total_bytes is None and self.config.log_max_age_seconds is None:
            return {
                "removed_dirs": 0,
                "freed_bytes": 0,
                "remaining_dirs": 0,
                "remaining_bytes": 0,
                "skipped_active": 0,
            }
        result = logs.prune_node_journals(
            self.config.log_root,
            max_total_bytes=self.config.log_max_total_bytes,
            max_age_seconds=self.config.log_max_age_seconds,
        )
        self._last_gc_at = time.monotonic()
        return result

    def _is_artifact_run_protected(self, control_run_id: str, owner_epoch: int) -> bool:
        """判断单运行产物目录是否仍需保护（活跃采集/控制端未终态/控制端探针异常均 fail-closed 保护）。"""
        if self.backend is not None and (control_run_id, owner_epoch) in self.backend.active_run_keys():
            return True
        if self.store is not None:
            try:
                rec = self.store.get_run(control_run_id)
            except Exception:
                return True
            if rec is not None and rec.status not in (
                RunStatus.SUCCEEDED,
                RunStatus.FAILED,
                RunStatus.STOPPED,
            ):
                return True
        return False

    def prune_artifacts(self, *, now: float | None = None) -> dict[str, int]:
        cp_root = checkpoints.resolve_checkpoint_root(
            self.config.checkpoint_root, artifact_root=self.config.artifact_root
        )
        if (not self.config.artifact_root and cp_root is None) or (
            self.config.artifact_max_total_bytes is None
            and self.config.artifact_max_age_seconds is None
        ):
            return {
                "removed_dirs": 0,
                "freed_bytes": 0,
                "remaining_dirs": 0,
                "remaining_bytes": 0,
                "skipped_protected": 0,
            }
        if self.config.artifact_root:
            result = artifact_verifier.prune_artifact_directories(
                self.config.artifact_root,
                node_id=self.config.node_id,
                max_total_bytes=self.config.artifact_max_total_bytes,
                max_age_seconds=self.config.artifact_max_age_seconds,
                min_grace_seconds=self.config.artifact_min_grace_seconds,
                active_checker=self._is_artifact_run_protected,
                now=now,
            )
        else:
            result = {
                "removed_dirs": 0,
                "freed_bytes": 0,
                "remaining_dirs": 0,
                "remaining_bytes": 0,
                "skipped_protected": 0,
            }
        if cp_root is not None:
            cp_result = checkpoints.prune_checkpoint_directories(
                cp_root,
                node_id=self.config.node_id,
                max_total_bytes=self.config.artifact_max_total_bytes,
                max_age_seconds=self.config.artifact_max_age_seconds,
                min_grace_seconds=self.config.artifact_min_grace_seconds,
                active_checker=self._is_artifact_run_protected,
                now=now,
            )
            result["removed_dirs"] = int(result.get("removed_dirs", 0)) + int(
                cp_result.get("removed_dirs", 0)
            )
            result["freed_bytes"] = int(result.get("freed_bytes", 0)) + int(
                cp_result.get("freed_bytes", 0)
            )
            result["remaining_dirs"] = int(result.get("remaining_dirs", 0)) + int(
                cp_result.get("remaining_dirs", 0)
            )
            result["remaining_bytes"] = int(result.get("remaining_bytes", 0)) + int(
                cp_result.get("remaining_bytes", 0)
            )
            result["skipped_protected"] = int(result.get("skipped_protected", 0)) + int(
                cp_result.get("skipped_protected", 0)
            )
        self._artifact_pruned_dirs_total += int(result.get("removed_dirs", 0))
        self._artifact_pruned_bytes_total += int(result.get("freed_bytes", 0))
        self._artifact_gc_skipped_last = int(result.get("skipped_protected", 0))
        self._last_artifact_gc_at = time.monotonic()
        return result

    def _maintenance_loop(self) -> None:
        while not self._stop.wait(self.config.poll_interval_sec):
            now_t = time.monotonic()
            if now_t - self._last_heartbeat_at >= self.config.heartbeat_interval_sec:
                try:
                    self.publish_heartbeat()
                except Exception:
                    LOG.exception("节点心跳上报失败 node_id=%s", self.config.node_id)
            if now_t - self._last_reattach_at >= self.config.reattach_interval_sec:
                try:
                    self.reattach_existing_runs()
                except Exception:
                    LOG.exception("节点日志续采扫描失败 node_id=%s", self.config.node_id)
            if (
                (self.config.log_max_total_bytes is not None or self.config.log_max_age_seconds is not None)
                and now_t - self._last_gc_at >= self.config.gc_interval_sec
            ):
                try:
                    self.prune_journals()
                except Exception:
                    LOG.exception("节点历史日志清理失败 node_id=%s", self.config.node_id)
            if (
                (self.config.artifact_root or self.config.checkpoint_root)
                and (
                    self.config.artifact_max_total_bytes is not None
                    or self.config.artifact_max_age_seconds is not None
                )
                and now_t - self._last_artifact_gc_at >= self.config.artifact_gc_interval_sec
            ):
                try:
                    self.prune_artifacts()
                except Exception:
                    LOG.exception("节点历史产物目录清理失败 node_id=%s", self.config.node_id)

    def run_once(self) -> dict[str, Any]:
        """执行一次初始化、心跳上报、重启续采、Supervisor 单轮处理后安全退出。"""
        with self._lifecycle_lock:
            try:
                self._init_runtime(with_proxy=False)
                self.publish_heartbeat()
                reattached = self.reattach_existing_runs()
                reconciled = 0
                if self.config.reconcile_on_start and self.supervisor is not None:
                    reconciled = self.supervisor.reconcile_runs()
                if self.supervisor is not None:
                    self.supervisor.process_once()
                return {
                    "node_id": self.config.node_id,
                    "deployment_id": self.config.deployment_id,
                    "namespace": self.context.node_namespace,
                    "reattached": reattached,
                    "reconciled": reconciled,
                }
            finally:
                self.stop()

    def start(self, *, start_supervisor: bool = True) -> None:
        with self._lifecycle_lock:
            if self._running and self._loop_thread is not None and self._loop_thread.is_alive():
                return
            if any(
                res is not None
                for res in (self._redis, self.supervisor, self.backend, self.proxy, self._metrics_cache)
            ):
                self.stop()
            self._stop.clear()
            try:
                self._init_runtime(with_proxy=True)
                self.publish_heartbeat()
                if self._metrics_cache is not None:
                    self._metrics_cache.start()
                if self.proxy is not None:
                    self.proxy.start()
                self.reattach_existing_runs()
                if self.config.reconcile_on_start and self.supervisor is not None:
                    self.supervisor.reconcile_runs()
                if start_supervisor and self.supervisor is not None:
                    self.supervisor.start()
                self._loop_thread = threading.Thread(
                    target=self._maintenance_loop,
                    name=f"node-agent-loop-{self.config.node_id}",
                    daemon=True,
                )
                self._loop_thread.start()
                self._running = True
            except BaseException:
                self.stop()
                raise

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._running = False
            self._stop.set()
            # 先停外部读取入口与后台维护循环，再停 Supervisor、刷新采集缓冲、关闭 Redis，
            # 防止停机窗口 /metrics、/healthz 或缓存线程读取已置空的 backend，且确保 BaseException 不跳过剩余清理。
            proxy, self.proxy = self.proxy, None
            metrics_cache, self._metrics_cache = self._metrics_cache, None
            loop_thread, self._loop_thread = self._loop_thread, None
            supervisor, self.supervisor = self.supervisor, None
            backend, self.backend = self.backend, None
            redis_client, self._redis = self._redis, None
            self.store = None
            self.command_queue = None

        steps: list[tuple[str, Any]] = []
        if proxy is not None:
            steps.append(("停止节点日志代理服务", proxy.stop))
        if metrics_cache is not None:
            steps.append(("停止节点指标快照缓存", metrics_cache.stop))
        if loop_thread is not None:
            steps.append(("等待节点维护线程退出", lambda t=loop_thread: t.join(timeout=3.0)))
        if supervisor is not None:
            steps.append(("停止 WorkerSupervisor", supervisor.stop))
        if backend is not None:
            steps.append(("刷新 Docker 日志采集缓冲", lambda b=backend: b.flush(timeout=3.0)))
        if redis_client is not None:
            steps.append(("关闭节点控制 Redis 连接", redis_client.close))

        fatal: BaseException | None = None
        for desc, fn in steps:
            try:
                fn()
            except Exception:
                LOG.exception("%s异常 node_id=%s", desc, self.config.node_id)
            except BaseException as exc:
                if fatal is None:
                    fatal = exc
        if fatal is not None:
            raise fatal
