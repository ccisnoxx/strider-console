"""CI 构建期确定性脚本入口绑定模块生成器。

输入已校验的 strider.console/v1 清单，输出只读 Python 模块（如 _strider_script_entries.py）
及完整 registry 映射（Strider 入口保留原 factory，PythonScript 入口绑定为 module:entry_name），
使不可变镜像无需改动业务脚本即可通过 worker_entry 启动 PythonScriptRunner。
"""

from __future__ import annotations

import argparse
import json
import keyword
import sys
from pathlib import Path

from strider_console.manifest import SCRIPT_MODULE_RE, Manifest, ManifestError, parse_manifest


def _py_literal(value) -> str:
    return repr(value)


def generate_script_entries_source(
    manifest: Manifest,
    *,
    module_name: str = "_strider_script_entries",
) -> tuple[str, dict[str, str]]:
    """根据已解析清单生成确定性脚本入口绑定源码及全量 registry 字典。"""
    if not isinstance(module_name, str) or not SCRIPT_MODULE_RE.fullmatch(module_name):
        raise ValueError(f"无效的绑定模块名: {module_name!r}")

    registry: dict[str, str] = {}
    script_entries = []
    for name in sorted(manifest.entries):
        entry = manifest.entries[name]
        if entry.is_script:
            if (
                not name.isidentifier()
                or keyword.iskeyword(name)
                or name == "_make_script_factory"
            ):
                raise ManifestError(f"脚本入口名不可作为绑定模块标识符: {name!r}")
            registry[name] = f"{module_name}:{name}"
            script_entries.append(entry)
        else:
            registry[name] = entry.factory

    lines = [
        '"""Auto-generated immutable PythonScript entry bindings for strider-console CI builds."""',
        "",
        "from strider_console.runners.python_script import make_script_factory as _make_script_factory",
        "",
    ]

    for entry in script_entries:
        spec = entry.script
        assert spec is not None
        lines.append(f"{entry.name} = _make_script_factory(")
        lines.append(f"    entry_name={_py_literal(entry.name)},")
        if spec.path is not None:
            lines.append(f"    script_path={_py_literal(spec.path)},")
        if spec.module is not None:
            lines.append(f"    script_module={_py_literal(spec.module)},")
        lines.append(f"    workdir={_py_literal(spec.workdir)},")
        lines.append(f"    arg_mode={_py_literal(spec.arg_mode)},")
        lines.append(f"    timeout_seconds={spec.timeout_seconds},")
        lines.append(f"    grace_period_seconds={spec.grace_period_seconds},")
        lines.append(f"    log_mode={_py_literal(spec.log_mode)},")
        lines.append(f"    runtime_stack={_py_literal(entry.runtime_stack)},")
        if entry.settlement_adapter:
            lines.append(f"    settlement_adapter={_py_literal(entry.settlement_adapter)},")
        if entry.artifacts:
            lines.append(
                f"    artifact_specs={_py_literal(tuple(a.as_dict() for a in entry.artifacts))},"
            )
        if entry.capabilities.session_mode == "shared_ref" and entry.capabilities.session_ref:
            lines.append(f"    session_ref={_py_literal(entry.capabilities.session_ref)},")
        if entry.capabilities.session_restore_strategy is not None:
            lines.append(
                "    session_restore_strategy="
                f"{_py_literal(entry.capabilities.session_restore_strategy)},"
            )
        if entry.capabilities.secret_ref is not None:
            lines.append(f"    secret_ref={_py_literal(entry.capabilities.secret_ref)},")
        if entry.capabilities.checkpoint_mode == "file_cursor":
            cp_max = entry.capabilities.checkpoint_max_bytes or 65536
            lines.append(f"    checkpoint_mode={_py_literal('file_cursor')},")
            lines.append(f"    checkpoint_max_bytes={cp_max},")
        lines.append(")")
        lines.append("")

    if not script_entries:
        lines.append("# Manifest contains no PythonScript entries.")
        lines.append("")

    return "\n".join(lines), registry


def write_script_entries_bundle(
    manifest_text: str,
    output_path: str | Path,
    *,
    module_name: str = "_strider_script_entries",
    framework_version: str | None = None,
) -> dict[str, str]:
    """解析清单并将确定性绑定模块写入目标路径，返回全量 registry 字典。"""
    manifest = parse_manifest(manifest_text, framework_version=framework_version)
    source, registry = generate_script_entries_source(manifest, module_name=module_name)
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(source, encoding="utf-8")
    return registry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate immutable PythonScript entry bindings from a strider-console manifest."
    )
    parser.add_argument("--manifest", required=True, help="Path to manifest.yaml")
    parser.add_argument("--output", required=True, help="Output path for generated Python module")
    parser.add_argument(
        "--module-name",
        default="_strider_script_entries",
        help="Importable module name registered in artifacts.json",
    )
    parser.add_argument("--registry-out", default=None, help="Optional JSON file to write registry map")
    parser.add_argument("--framework-version", default=None, help="Expected Strider framework version")
    args = parser.parse_args(argv)

    manifest_text = Path(args.manifest).read_text(encoding="utf-8")
    registry = write_script_entries_bundle(
        manifest_text,
        args.output,
        module_name=args.module_name,
        framework_version=args.framework_version,
    )
    payload = json.dumps(registry, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.registry_out:
        reg_path = Path(args.registry_out)
        reg_path.parent.mkdir(parents=True, exist_ok=True)
        reg_path.write_text(payload, encoding="utf-8")
    else:
        sys.stdout.write(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
