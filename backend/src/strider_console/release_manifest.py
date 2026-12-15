"""联合发布清单加载、框架制品确定性核验与运行时协议能力矩阵探测。"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import subprocess
import tarfile
import zipfile
from importlib.metadata import PackageNotFoundError, version as pkg_version
from pathlib import Path

VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._+-]{0,63}")
SHA256_RE = re.compile(r"sha256:[0-9a-f]{64}")
GIT_SHA_RE = re.compile(r"[0-9a-f]{40}")
MANIFEST_SCHEMA_VERSION = "1"


class DeliveryError(RuntimeError):
    """交付清单、制品摘要或框架协议能力不满足要求。"""


class IncompatibleStriderError(DeliveryError):
    """已安装的 Strider 缺少 Console 必需的协议能力或版本不匹配。"""

    def __init__(self, message: str, *, missing: tuple[str, ...] = ()):
        self.missing = missing
        super().__init__(message)


def default_manifest_path() -> Path:
    if env := os.environ.get("CONSOLE_RELEASE_MANIFEST"):
        return Path(env)
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / "release-manifest.json"
        if candidate.is_file():
            return candidate
    return Path.cwd() / "release-manifest.json"


def load_release_manifest(path: Path | str | None = None) -> dict:
    manifest_path = Path(path) if path is not None else default_manifest_path()
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise DeliveryError(f"无法读取发布清单 {manifest_path}: {exc}") from exc
    return validate_release_manifest(data)


def validate_release_manifest(data: dict) -> dict:
    if not isinstance(data, dict) or data.get("schema_version") != MANIFEST_SCHEMA_VERSION:
        raise DeliveryError("发布清单 schema_version 无效")
    required_top = {"schema_version", "console", "strider", "protocols", "services"}
    if not required_top <= data.keys():
        raise DeliveryError("发布清单缺少必要顶层字段")

    console = data["console"]
    if (
        not isinstance(console, dict)
        or not isinstance(console.get("repository"), str)
        or not isinstance(console.get("schema_revision"), str)
        or not console["schema_revision"]
        or not isinstance(console.get("python_version"), str)
        or not isinstance(console.get("base_image"), str)
    ):
        raise DeliveryError("发布清单 console 段无效")

    strider = data["strider"]
    if (
        not isinstance(strider, dict)
        or not isinstance(strider.get("repository"), str)
        or not isinstance(strider.get("commit"), str)
        or not GIT_SHA_RE.fullmatch(strider["commit"])
        or not isinstance(strider.get("tag"), str)
        or not strider["tag"]
        or not isinstance(strider.get("version"), str)
        or not VERSION_RE.fullmatch(strider["version"])
        or not isinstance(strider.get("wheel_filename"), str)
        or not strider["wheel_filename"].endswith(".whl")
        or not isinstance(strider.get("wheel_sha256"), str)
        or not SHA256_RE.fullmatch(strider["wheel_sha256"])
        or not isinstance(strider.get("content_sha256"), str)
        or not SHA256_RE.fullmatch(strider["content_sha256"])
        or type(strider.get("file_count")) is not int
        or strider["file_count"] <= 0
        or not isinstance(strider.get("wheel_url"), str)
        or type(strider.get("published")) is not bool
    ):
        raise DeliveryError("发布清单 strider 段无效")

    protocols = data["protocols"]
    if (
        not isinstance(protocols, dict)
        or protocols.get("manifest_api_version") != "strider.console/v1"
        or not isinstance(protocols.get("required_capabilities"), list)
        or not protocols["required_capabilities"]
        or not all(isinstance(c, str) and c for c in protocols["required_capabilities"])
    ):
        raise DeliveryError("发布清单 protocols 段无效")

    services = data["services"]
    if (
        not isinstance(services, dict)
        or not isinstance(services.get("redis_image"), str)
        or not isinstance(services.get("mysql_image"), str)
    ):
        raise DeliveryError("发布清单 services 段无效")
    return data


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _hash_tree(entries: list[tuple[str, bytes]]) -> str:
    h = hashlib.sha256()
    for name, content in sorted(entries, key=lambda item: item[0]):
        h.update(name.encode("utf-8") + b"\0" + str(len(content)).encode("ascii") + b"\0" + content)
    return "sha256:" + h.hexdigest()


def wheel_content_digest(wheel_path: Path | str) -> tuple[str, str, int]:
    """计算 wheel 中全部 strider/ 源码文件的确定性 SHA-256，不受 zip 时间戳影响。"""
    path = Path(wheel_path)
    if not path.is_file():
        raise DeliveryError(f"wheel 文件不存在: {path}")
    try:
        with zipfile.ZipFile(path) as zf:
            names = sorted(
                n for n in zf.namelist() if n.startswith("strider/") and not n.endswith("/")
            )
            if "strider/VERSION" not in names:
                raise DeliveryError("wheel 缺少 strider/VERSION")
            entries = [(n, zf.read(n)) for n in names]
            version = zf.read("strider/VERSION").decode("utf-8").strip()
    except (OSError, zipfile.BadZipFile, UnicodeDecodeError) as exc:
        raise DeliveryError(f"wheel 无法读取或损坏: {exc}") from exc
    return version, _hash_tree(entries), len(entries)


def git_tree_content_digest(repo_path: Path | str, commit: str) -> tuple[str, str, int]:
    """直接读取固定 Git 提交中的 strider/ 树并计算与 wheel 同口径的确定性 SHA-256。"""
    repo = Path(repo_path)
    if not GIT_SHA_RE.fullmatch(commit):
        raise DeliveryError(f"无效的 Git 提交 SHA: {commit}")
    try:
        subprocess.run(
            ["git", "-C", str(repo), "cat-file", "-e", f"{commit}^{{commit}}"],
            check=True,
            capture_output=True,
            text=True,
        )
        raw = subprocess.check_output(["git", "-C", str(repo), "archive", commit, "strider"])
    except (OSError, subprocess.CalledProcessError) as exc:
        raise DeliveryError(f"无法在仓库 {repo} 中读取提交 {commit}") from exc
    with tarfile.open(fileobj=io.BytesIO(raw)) as tf:
        members = [m for m in tf.getmembers() if m.isfile() and m.name.startswith("strider/")]
        entries = [(m.name, tf.extractfile(m).read()) for m in members]
    by_name = dict(entries)
    if "strider/VERSION" not in by_name:
        raise DeliveryError(f"提交 {commit} 缺少 strider/VERSION")
    version = by_name["strider/VERSION"].decode("utf-8").strip()
    return version, _hash_tree(entries), len(entries)


def verify_wheel(
    wheel_path: Path | str,
    manifest: dict | None = None,
    *,
    strider_repo: Path | str | None = None,
    verify_file_sha256: bool = True,
) -> dict:
    """按联合发布清单核验 Strider wheel 的版本、确定性源码内容摘要与整包摘要（默认强制）/Git 提交一致性。"""
    spec = validate_release_manifest(manifest) if manifest is not None else load_release_manifest()
    expected = spec["strider"]
    path = Path(wheel_path)
    actual_version, actual_content, actual_count = wheel_content_digest(path)
    if actual_version != expected["version"]:
        raise DeliveryError(
            f"wheel 版本不匹配：期望 {expected['version']}，实际 {actual_version}"
        )
    if actual_count != expected["file_count"]:
        raise DeliveryError(
            f"wheel 框架文件数不匹配：期望 {expected['file_count']}，实际 {actual_count}"
        )
    if actual_content != expected["content_sha256"]:
        raise DeliveryError(
            f"wheel 源码内容摘要不匹配：期望 {expected['content_sha256']}，实际 {actual_content}"
        )

    actual_wheel_sha = file_sha256(path)
    if verify_file_sha256 and actual_wheel_sha != expected["wheel_sha256"]:
        raise DeliveryError(
            f"wheel 整包摘要不匹配：期望 {expected['wheel_sha256']}，实际 {actual_wheel_sha}"
        )

    git_verified = False
    if strider_repo is not None:
        g_ver, g_content, g_count = git_tree_content_digest(strider_repo, expected["commit"])
        if (g_ver, g_content, g_count) != (actual_version, actual_content, actual_count):
            raise DeliveryError("wheel 内容与固定 Git 提交不一致")
        git_verified = True

    return {
        "wheel_path": str(path),
        "version": actual_version,
        "file_count": actual_count,
        "content_sha256": actual_content,
        "wheel_sha256": actual_wheel_sha,
        "wheel_sha256_matches_manifest": actual_wheel_sha == expected["wheel_sha256"],
        "verification_mode": "full_wheel_sha256" if verify_file_sha256 else "source_tree_rebuild",
        "git_commit": expected["commit"],
        "git_verified": git_verified,
    }


def _capability_checks() -> dict[str, bool]:
    import strider.control as ctrl
    import strider.diagnostics as diag
    import strider.pipelines as pipes

    return {
        "control.create_run_once": callable(getattr(ctrl.RunService, "create_run_once", None)),
        "control.run_context": all(
            hasattr(ctrl, name)
            for name in ("RunContext", "RecoveryPlan", "RecoveryRejectedError")
        ),
        "control.cooperation": all(
            hasattr(ctrl, name) for name in ("CooperationPlan", "RedisCooperation")
        ),
        "control.admin_run_view": hasattr(ctrl, "AdminRunView"),
        "diagnostics.queue_inventory": callable(getattr(diag, "queue_inventory", None)),
        "diagnostics.event_inventory": callable(getattr(diag, "event_inventory", None)),
        "diagnostics.task_inventory": all(
            callable(getattr(diag, name, None))
            for name in ("task_inventory", "run_settlement", "dispatch_inventory")
        ),
        "diagnostics.batch_settlement": callable(getattr(diag, "batch_settlement", None)),
        "pipelines.commit_evidence": callable(getattr(pipes, "resolve_commit_evidence", None)),
    }


def probe_installed_strider(
    manifest: dict | None = None, *, require_exact_version: bool = False
) -> dict:
    """探测当前运行环境安装的 Strider 协议能力矩阵；缺关键能力时快速失败。"""
    spec = validate_release_manifest(manifest) if manifest is not None else None
    try:
        installed = pkg_version("strider")
    except PackageNotFoundError as exc:
        raise IncompatibleStriderError("当前环境未安装 strider 依赖包") from exc

    try:
        matrix = _capability_checks()
    except ImportError as exc:
        raise IncompatibleStriderError(f"当前 Strider 缺少必需模块: {exc}") from exc

    required = (
        spec["protocols"]["required_capabilities"]
        if spec is not None
        else list(matrix.keys())
    )
    missing = tuple(cap for cap in required if not matrix.get(cap, False))
    if missing:
        raise IncompatibleStriderError(
            f"当前 Strider ({installed}) 缺少必需协议能力: {', '.join(missing)}",
            missing=missing,
        )
    if require_exact_version and spec is not None:
        expected_ver = spec["strider"]["version"]
        if installed != expected_ver:
            raise IncompatibleStriderError(
                f"当前 Strider 版本不匹配：期望 {expected_ver}，实际 {installed}"
            )

    return {
        "installed_version": installed,
        "expected_version": spec["strider"]["version"] if spec is not None else None,
        "capabilities": matrix,
        "compatible": True,
    }
