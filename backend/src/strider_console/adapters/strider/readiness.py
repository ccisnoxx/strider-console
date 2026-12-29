"""运行于部署镜像的就绪探针。Supervisor 只在预检成功后接收新命令。"""

import hashlib
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import time
from importlib.metadata import distributions, version
from pathlib import Path

from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import parse_manifest, validate_runtime_attestation
from strider_console.services.publications import (
    Rejected,
    _validate_session_provider_checks,
    identity,
)
from strider_console.services.snapshots import request_digest


def installed_lock():
    return "sha256:" + request_digest({d.name: d.version for d in distributions()})


_BROWSER_CANDIDATE_BINS = {
    "chromium": ("chromium", "chromium-browser", "google-chrome", "chrome"),
    "firefox": ("firefox",),
    "webkit": ("webkit", "MiniBrowser"),
}


def _run_probe_cmd(argv: list[str], *, env: dict | None, command_runner=None):
    if callable(command_runner):
        return command_runner(argv, env)
    return subprocess.run(
        argv,
        env=env,
        capture_output=True,
        text=True,
        timeout=5.0,
        check=False,
    )


def _find_browser_binary(engine: str, env: dict | None) -> str | None:
    env_map = env or {}
    explicit = env_map.get("STRIDER_BROWSER_BIN", "").strip()
    if explicit:
        return explicit
    pw_root = env_map.get("PLAYWRIGHT_BROWSERS_PATH", "").strip()
    if pw_root and Path(pw_root).is_dir():
        root = Path(pw_root)
        # 在 Playwright 浏览器目录中定位对应引擎可执行文件（不启动 GUI）
        patterns = {
            "chromium": ("chromium-*/chrome-linux*/chrome", "chromium-*/chrome-mac*/Chromium.app/Contents/MacOS/Chromium"),
            "firefox": ("firefox-*/firefox/firefox",),
            "webkit": ("webkit-*/pw_run.sh", "webkit-*/minibrowser-gtk/MiniBrowser"),
        }.get(engine, ())
        for pat in patterns:
            for match in sorted(root.glob(pat)):
                if match.is_file() and os.access(match, os.X_OK):
                    return str(match)
    path_val = env_map.get("PATH")
    for candidate in _BROWSER_CANDIDATE_BINS.get(engine, ()):
        found = shutil.which(candidate, path=path_val)
        if found:
            return found
    return None


def probe_runtime_environment(
    expected_attestation: dict,
    *,
    env: dict | None = None,
    baked: dict | None = None,
    command_runner=None,
) -> None:
    """实测校验镜像内 Node.js 与 Browser 运行时版本及锁摘要与 runtime_attestation 一致。"""
    stacks = set(expected_attestation.get("stacks") or ())
    needs_node = any("node" in s for s in stacks)
    needs_browser = any("browser" in s for s in stacks)

    if needs_node:
        try:
            proc = _run_probe_cmd(["node", "--version"], env=env, command_runner=command_runner)
        except (OSError, subprocess.SubprocessError) as exc:
            raise Rejected("runtime_mismatch") from exc
        if getattr(proc, "returncode", 1) != 0:
            raise Rejected("runtime_mismatch")
        actual_node = str(getattr(proc, "stdout", "") or "").strip().lstrip("v")
        if actual_node != expected_attestation["node_version"]:
            raise Rejected("runtime_mismatch")
        # 必须实测镜像内 package-lock.json SHA-256（防 symlink、防超限、异常转为 runtime_mismatch）
        lock_path = (baked or {}).get("npm_lock_path")
        if not isinstance(lock_path, str) or not lock_path.strip():
            raise Rejected("runtime_mismatch")
        actual_digest = _hash_regular_file(lock_path, max_bytes=64 * 1024 * 1024)
        if actual_digest != expected_attestation["npm_lock_digest"]:
            raise Rejected("runtime_mismatch")

    if needs_browser:
        engine = expected_attestation["browser_engine"]
        expected_ver = expected_attestation["browser_version"]
        if callable(command_runner):
            browser_bin = (env or {}).get("STRIDER_BROWSER_BIN") or engine
        else:
            browser_bin = _find_browser_binary(engine, env)
        if not browser_bin:
            raise Rejected("runtime_mismatch")
        try:
            proc = _run_probe_cmd([browser_bin, "--version"], env=env, command_runner=command_runner)
        except (OSError, subprocess.SubprocessError) as exc:
            raise Rejected("runtime_mismatch") from exc
        if getattr(proc, "returncode", 1) != 0:
            raise Rejected("runtime_mismatch")
        out = (
            f"{getattr(proc, 'stdout', '') or ''} {getattr(proc, 'stderr', '') or ''}"
        ).strip()
        if not re.search(rf"(?<![0-9.]){re.escape(expected_ver)}(?![0-9])", out):
            raise Rejected("runtime_mismatch")


def _hash_regular_file(path_str: str, *, max_bytes: int) -> str:
    """只读安全哈希单个本地文件：拒绝 symlink/FIFO/目录，限制体积并将任何 IO 异常映射为 runtime_mismatch。"""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path_str, flags)
    except OSError as exc:
        raise Rejected("runtime_mismatch") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
            raise Rejected("runtime_mismatch")
        h = hashlib.sha256()
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise Rejected("runtime_mismatch")
            h.update(chunk)
        return "sha256:" + h.hexdigest()
    except Rejected:
        raise
    except OSError as exc:
        raise Rejected("runtime_mismatch") from exc
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def inspect(
    plan,
    build,
    *,
    image_id,
    baked,
    registry,
    env,
    runtime_command_runner=None,
    session_provider_checks=None,
):
    """image_id 由部署控制器读取实际容器提供；baked 和 registry 来自镜像内。"""
    validation = build["validation"]
    if image_id != validation["image_id"] or baked["id"] != build["id"]:
        raise Rejected("image_mismatch")
    if registry != build["registry"]:
        raise Rejected("registry_mismatch")
    if (
        baked["git_sha"] != build["git_sha"]
        or baked["source_digest"] != validation["source_digest"]
        or baked["manifest"] != build["manifest"]
        or platform.python_version() != validation["python_version"]
        or version("strider") != build["framework_version"]
        or installed_lock() != build["lock_digest"]
    ):
        raise Rejected("runtime_mismatch")

    entries = parse_manifest(
        build["manifest"], framework_version=build["framework_version"]
    ).spiders
    non_python_stacks = {
        entry.runtime_stack for entry in entries.values() if entry.runtime_stack != "python"
    }
    expected_att = validation.get("runtime_attestation")
    if non_python_stacks and expected_att is None:
        raise Rejected("runtime_mismatch")
    if expected_att is not None:
        try:
            expected_att = validate_runtime_attestation(
                expected_att, required_stacks=non_python_stacks
            )
        except ValueError as exc:
            raise Rejected("runtime_mismatch") from exc
        if baked.get("runtime_attestation") != expected_att:
            raise Rejected("runtime_mismatch")
        probe_runtime_environment(
            expected_att,
            env=env,
            baked=baked,
            command_runner=runtime_command_runner,
        )

    kinds = {name: entry.kind for name, entry in entries.items()}
    results = {}
    for name, entry in entries.items():
        try:
            bindings = {key: plan["bindings"][key] for key in entry.connections}
            results[name] = preflight(
                entry,
                {},
                registry=registry,
                bindings=bindings,
                env=env,
                framework_version=build["framework_version"],
            )
        except PreflightError as exc:
            errs = exc.report["errors"]
            secret_reason = next(
                (item.removeprefix("reason:") for item in errs if item.startswith("reason:")),
                None,
            )
            if secret_reason:
                reason = secret_reason
            elif "bindings" in errs:
                reason = "binding_mismatch"
            elif "sink_isolation" in errs:
                reason = "isolation_unverified"
            elif "parquet_verifier_unavailable" in errs:
                reason = "parquet_verifier_unavailable"
            else:
                reason = "preflight_failed"
            raise Rejected(reason) from exc
        except (KeyError, subprocess.TimeoutExpired) as exc:
            raise Rejected("preflight_failed") from exc

    merged_bindings = {}
    merged_targets = {}
    merged_isolation = {}
    entry_targets = {}
    governance = {}
    entry_deliveries = {}
    entry_contracts = {}
    redis_process_ids = {}
    redis_generations = {}
    first_actual = None
    first_strider_actual = None
    task_tables = {}
    batches = {}
    recovery = {}
    cooperation = {}
    pids = {}

    for name, entry in entries.items():
        result = results[name]
        actual = result["actual"]
        pids[name] = result["pid"]
        if first_actual is None:
            first_actual = actual
        for alias, spec in actual["bindings"].items():
            if alias in merged_bindings and merged_bindings[alias] != spec:
                raise Rejected("binding_mismatch")
            merged_bindings[alias] = spec
        if entry.is_script:
            contract = actual.get("script_contract")
            if not isinstance(contract, dict):
                raise Rejected("preflight_failed")
            entry_contracts[name] = contract
            continue
        if first_strider_actual is None:
            first_strider_actual = actual
        for alias, proc_id in (actual.get("redis_process_ids") or {}).items():
            redis_process_ids[alias] = proc_id
        for alias, gen in (actual.get("redis_generations") or {}).items():
            if alias in redis_generations and redis_generations[alias] != gen:
                raise Rejected("binding_mismatch")
            redis_generations[alias] = gen
        if entry.kind != "AirSpider":
            governance[name] = actual["queue_governance"]
        targets = actual["sink_targets"]
        delivery = actual["delivery"]
        if delivery != ["transactional"] * len(targets):
            raise Rejected("preflight_failed")
        entry_targets[name] = targets
        entry_deliveries[name] = delivery
        for sink, table in targets.items():
            if sink in merged_targets and merged_targets[sink] != table:
                raise Rejected("preflight_failed")
            merged_targets[sink] = table
        for sink, spec in (actual.get("sink_isolation") or {}).items():
            if sink in merged_isolation and merged_isolation[sink] != spec:
                raise Rejected("isolation_unverified")
            merged_isolation[sink] = spec
        if entry.kind == "TaskSpider":
            task_tables[name] = actual["task_table"]
        if entry.kind == "BatchSpider":
            batches[name] = actual["batch"]
        if entry.recovery_modes:
            recovery[name] = {
                "modes": list(entry.recovery_modes),
                "plan": actual["recovery_plan"],
            }
        if entry.cooperative:
            cooperation[name] = actual["cooperation_binding"]

    capabilities = {"entries": kinds}
    if plan.get("session_bindings") is not None:
        capabilities["session_providers"] = _validate_session_provider_checks(
            plan["session_bindings"], {"session_providers": session_provider_checks}
        )
    if entry_contracts:
        capabilities["entry_contracts"] = entry_contracts
        secret_providers = {
            name: results[name]["actual"]["secret_provider"]
            for name in entry_contracts
            if isinstance(results[name]["actual"].get("secret_provider"), dict)
        }
        if secret_providers:
            capabilities["secret_providers"] = secret_providers
    if governance:
        capabilities["queue_governance"] = governance
    if task_tables:
        capabilities["task_tables"] = task_tables
    if batches:
        capabilities["batches"] = batches
    if recovery:
        capabilities["recovery"] = recovery
    if cooperation:
        capabilities["cooperation"] = cooperation
    if entry_targets and len({tuple(sorted(t.items())) for t in entry_targets.values()}) > 1:
        capabilities["entry_sink_targets"] = entry_targets
        capabilities["entry_deliveries"] = entry_deliveries

    report = {
        **capabilities,
        **({"runtime_attestation": expected_att} if expected_att is not None else {}),
        "image_id": image_id,
        "python": first_actual["python_version"],
        "strider": first_actual["strider"],
        "registry_digest": request_digest(registry),
        "bindings": merged_bindings,
        **({"redis_process_ids": redis_process_ids} if redis_process_ids else {}),
        **({"redis_generations": redis_generations} if redis_generations else {}),
        "strict": True,
        "preflight_pids": pids,
    }
    if first_strider_actual is not None:
        report.update(
            {
                "pipeline": first_strider_actual["pipeline"],
                "delivery": ["transactional"] * len(merged_targets),
                "sink_targets": merged_targets,
                **({"sink_isolation": merged_isolation} if merged_isolation else {}),
            }
        )
    return report


class Reporter:
    """部署层为每个独立 Supervisor 分配自己的输出目录；整份替换，不读半行。"""

    def __init__(self, directory, plan, build):
        self.path = Path(directory) / "status.json"
        self.identity = identity(plan, build)

    def publish(self, checks, *, capacity, error=None, node_id=None, namespace=None, labels=None):
        report = {
            "identity": self.identity,
            "observed_at": int(time.time()),
            "capacity": capacity,
            "checks": checks,
            "error": error,
        }
        if node_id is not None:
            report.update(node_id=node_id, namespace=namespace, backend="docker")
            if labels is not None:
                report["labels"] = list(labels)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".new")
        tmp.write_text(json.dumps(report), encoding="utf-8")
        os.replace(tmp, self.path)
