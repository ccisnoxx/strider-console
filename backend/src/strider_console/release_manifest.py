"""联合发布清单加载、框架制品确定性核验与运行时协议能力矩阵探测。"""

from __future__ import annotations

import hashlib
import inspect
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import zipfile
from importlib.metadata import PackageNotFoundError, distribution, version as pkg_version
from pathlib import Path

VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._+-]{0,63}")
SHA256_RE = re.compile(r"sha256:[0-9a-f]{64}")
GIT_SHA_RE = re.compile(r"[0-9a-f]{40}")
MANIFEST_SCHEMA_VERSION = "1"

# Console 独立支持的合同。候选清单和实装声明都不能自行缩减准入条件。
PROTOCOL_VERSIONS = {
    "manifest_api_version": "strider.console/v1",
    "control_protocol_version": "3",
    "evidence_schema_version": "2",
    "storage_schema_version": "3",
    "redis_identity_schema_version": "1",
    "settlement_adapter_version": "2",
}
REQUIRED_CAPABILITIES = (
    "control.create_run_once",
    "control.run_context",
    "control.cooperation",
    "control.admin_run_view",
    "diagnostics.queue_inventory",
    "diagnostics.event_inventory",
    "diagnostics.task_inventory",
    "diagnostics.batch_settlement",
    "pipelines.commit_evidence",
)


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


def _validate_protocols(protocols: dict, source: str) -> None:
    if not isinstance(protocols, dict):
        raise DeliveryError(f"{source} protocols 段无效")
    for key, expected in PROTOCOL_VERSIONS.items():
        if protocols.get(key) != expected:
            raise DeliveryError(f"{source} {key} 不匹配，要求字符串 {expected!r}")
    required = protocols.get("required_capabilities")
    if (
        not isinstance(required, list)
        or not all(isinstance(name, str) for name in required)
        or len(required) != len(REQUIRED_CAPABILITIES)
        or set(required) != set(REQUIRED_CAPABILITIES)
    ):
        raise DeliveryError(f"{source} required_capabilities 必须完整列出九项原生能力且不重复")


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

    _validate_protocols(data["protocols"], "发布清单")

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


def _native_api(owner, name: str, *args, **kwargs) -> bool:
    """按调用方实际用法验证原生接口，拒绝 Console 注入的同名占位符。"""
    fn = getattr(owner, name, None)
    if not callable(fn) or not (getattr(fn, "__module__", "") or "").startswith("strider."):
        return False
    try:
        inspect.signature(fn).bind(*args, **kwargs)
    except (TypeError, ValueError):
        return False
    return True


def _record_capabilities(ctrl) -> dict[str, bool]:
    # 只在内存中走真实模型的序列化与管理视图，绝不创建运行或写入 Redis。
    def round_trip(**fields):
        record = ctrl.RunRecord(run_id="probe", spider_name="sample", **fields)
        return ctrl.RunRecord.from_dict(json.loads(json.dumps(record.to_internal_dict())))

    def creation():
        return (
            _native_api(getattr(ctrl, "RunService", None), "create_run_once",
                        None, "probe", "sample", {}, "a" * 64, recovery_plan=None,
                        previous_control_run_id=None, cooperation=None, before_publish=None, attachments=())
            and _native_api(getattr(ctrl, "RedisRunStore", None), "lookup_creation", None, "probe")
            and all(hasattr(ctrl, name) for name in (
                "RunIdentityConflictError", "RunCreationUnconfirmedError", "RecoveryRejectedError",
                "QuotaExceededError",
            ))
            and round_trip(request_digest="a" * 64).request_digest == "a" * 64
        )

    def context():
        plan = ctrl.RecoveryPlan(mode="checkpoint", binding_id="binding",
                                 snapshot_id="snapshot", seed_count=2)
        ctx = ctrl.RunContext("probe", "probe", plan)
        rec = round_trip(run_context=ctx, seed_cursor=1, seed_complete=False)
        return rec.run_context == ctx and rec.seed_cursor == 1 and rec.seed_complete is False

    def cooperation():
        plan = ctrl.CooperationPlan.from_dict({
            "runtime_run_id": "group", "seeder_id": "probe", "consumer_ids": ["peer"],
            "binding_id": "binding", "snapshot_id": "snapshot", "seed_count": 1,
        })
        return (
            plan.runtime_run_id == "group" and plan.seeder_id == "probe"
            and tuple(plan.consumer_ids) == ("peer",)
            and plan.binding_id == "binding" and plan.snapshot_id == "snapshot"
            and type(plan.seed_count) is int and plan.seed_count == 1
            and round_trip(cooperation=plan).cooperation == plan
            and _native_api(ctrl.RedisCooperation, "prepare", None)
            and _native_api(ctrl.RedisCooperation, "verify_prepared", None, source="process")
            and _native_api(ctrl.RedisCooperation, "settle", None, [])
            and _native_api(ctrl.RedisCooperation, "settlement_view", None, [], expected_cooperation_seal="seal")
        )

    def admin_view():
        common = dict(owner_epoch=1, supervisor_id="supervisor", host_id="host", exit_code=0)
        local = dict(**common, execution_ref="pid:1", pid=1, process_birth_time=1.0)
        docker = dict(**common, execution_ref="docker:" + "b" * 64)
        for backend, identity, proof_type, observed in (
            ("local_process", local, ctrl.LocalExitProof,
             dict(source="local_process.poll", observed_at=2.0)),
            ("docker", docker, ctrl.DockerExitProof,
             dict(source="docker.inspect", observed_at=1798444911.0, finished_at="2026-12-27T08:00:10.432Z")),
        ):
            fields = {"run_id": "probe", **identity, **observed}
            proof = proof_type(**fields)
            rec = round_trip(execution_backend=backend, exit_proof=proof, **identity)
            if rec.exit_proof != proof or ctrl.AdminRunView(rec)["exit_proof"] != fields:
                return False
        return True

    results = {}
    for capability, check in (
        ("control.create_run_once", creation),
        ("control.run_context", context),
        ("control.cooperation", cooperation),
        ("control.admin_run_view", admin_view),
    ):
        try:
            results[capability] = check()
        except (AttributeError, KeyError, TypeError, ValueError):
            # 按能力分别报告模型缺字段、参数不兼容和往返失败。
            results[capability] = False
    return results


def _capability_checks() -> dict[str, bool]:
    import strider.control as ctrl
    import strider.pipelines as pipes
    import strider.exact_view as exact
    import strider.runtime_bindings as bindings
    import strider.pipelines.receipt_progress as progress
    from strider.control import worker_entry
    from strider.pipelines.receipt import MysqlReceiptStore
    try:
        import strider.diagnostics as diag
    except ModuleNotFoundError as exc:
        if exc.name != "strider.diagnostics":
            raise
        diag = None

    return {
        **_record_capabilities(ctrl),
        "diagnostics.queue_inventory": (
            _native_api(diag, "queue_inventory", None) and _native_api(diag, "queue_inventory_guard", None)
        ),
        "diagnostics.event_inventory": _native_api(diag, "event_inventory", None),
        "diagnostics.task_inventory": (
            _native_api(diag, "task_inventory", None)
            and _native_api(diag, "run_settlement", None, "probe")
            and _native_api(diag, "dispatch_inventory", None, "probe")
        ),
        "diagnostics.batch_settlement": _native_api(
            diag, "batch_settlement", None, batch_id="1", batch_epoch=1
        ),
        "pipelines.commit_evidence": (
            _native_api(pipes, "resolve_commit_evidence", None, None)
            and _native_api(MysqlReceiptStore, "read_commits", None, "probe", "sink")
            and _native_api(bindings, "describe_mysql_sinks", None, None)
            and _native_api(bindings, "describe_task_source", None, None, None)
            and _native_api(bindings, "describe_batch", None, None)
            and _native_api(bindings, "verify_task_runner", None)
            and _native_api(bindings, "close_unstarted_worker", None)
            and _native_api(bindings, "standard_not_due_path", None)
            and _native_api(worker_entry, "connect_worker_store", {})
            and _native_api(bindings, "describe_redis", None)
            and _native_api(worker_entry, "load_target", "module:factory")
            and _native_api(bindings, "bind_mysql_writes", None, {})
            and _native_api(bindings, "bind_output_routes", None, [], retain_proof=False)
            and _native_api(progress, "receipt_epoch", None)
            and _native_api(progress, "ReceiptProgress", (), scope=[], total=0, prior=None)
            and _native_api(exact, "exact_view", "probe", send_keys=())
            and _native_api(getattr(exact, "ExactView", None), "verify_send", None)
            and _native_api(exact, "verify_receipt_batches", "probe", "sink", (), ())
        ),
    }


def _installed_content(expected: dict) -> dict:
    """比对实际导入路径和实装内容。压缩包摘要与 Git 来源由交付环节另验。"""
    package = Path(distribution("strider").locate_file("strider")).resolve()
    for name, module in sys.modules.copy().items():
        if name == "strider" or name.startswith("strider."):
            origin = getattr(module, "__file__", None)
            if origin and not Path(origin).resolve().is_relative_to(package):
                raise IncompatibleStriderError(f"Strider 导入来源与安装目录不一致：{name}")
    try:
        entries = [
            (path.relative_to(package.parent).as_posix(), path.read_bytes())
            for path in package.rglob("*")
            if path.is_file() and "__pycache__" not in path.relative_to(package).parts
        ]
    except OSError as exc:
        raise IncompatibleStriderError(f"无法核实 Strider 实装内容：{exc}") from exc
    if len(entries) != expected["file_count"]:
        raise IncompatibleStriderError("Strider 实装文件数与发布清单不匹配")
    content = _hash_tree(entries)
    if content != expected["content_sha256"]:
        raise IncompatibleStriderError("Strider 实装内容摘要与发布清单不匹配")
    return {"file_count": len(entries), "content_sha256": content}


def probe_installed_strider(
    manifest: dict | None = None, *, require_exact_version: bool = True
) -> dict:
    """三入口共用的只读准入检查。保留旧关键字，实装检查始终要求精确版本。"""
    spec = load_release_manifest() if manifest is None else validate_release_manifest(manifest)
    expected = spec["strider"]
    try:
        installed = pkg_version("strider")
    except PackageNotFoundError as exc:
        raise IncompatibleStriderError("当前环境未安装 strider 依赖包") from exc
    if installed != expected["version"]:
        raise IncompatibleStriderError(
            f"当前 Strider 版本不匹配：期望 {expected['version']}，实际 {installed}"
        )

    try:
        matrix = _capability_checks()
    except ImportError as exc:
        raise IncompatibleStriderError(f"当前 Strider 缺少必需模块: {exc}") from exc
    missing = tuple(cap for cap in REQUIRED_CAPABILITIES if matrix.get(cap) is not True)
    if missing:
        raise IncompatibleStriderError(
            f"当前 Strider ({installed}) 缺少必需协议能力: {', '.join(missing)}",
            missing=missing,
        )

    try:
        from strider import protocols as native

        if not _native_api(native, "console_protocols"):
            raise DeliveryError("缺少原生协议声明 console_protocols")
        protocols = native.console_protocols()
        _validate_protocols(protocols, "Strider 原生声明")
    except (ImportError, TypeError, ValueError, DeliveryError) as exc:
        raise IncompatibleStriderError(f"Strider 原生协议声明不兼容：{exc}") from exc
    return {
        "installed_version": installed,
        "expected_version": expected["version"],
        "capabilities": matrix,
        "protocols": protocols,
        **_installed_content(expected),
        "compatible": True,
    }
