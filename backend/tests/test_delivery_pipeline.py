"""P1 #3 回归测试：联合发布清单、Strider 制品与协议能力矩阵、交付脚本 CLI、运维 CLI 与生产部署模板一致性。"""

import json
import os
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import yaml
from alembic.config import Config
from alembic.script import ScriptDirectory

from strider_console.adapters.strider.dispatch import Control
from strider_console.db import PLATFORM_SCHEMA_REVISION
from strider_console.dispatcher.__main__ import _touch_health
from strider_console.node_agent import NodeConfigError, load_deployment_context
from strider_console.release_manifest import (
    DeliveryError,
    IncompatibleStriderError,
    file_sha256,
    git_tree_content_digest,
    load_release_manifest,
    probe_installed_strider,
    verify_wheel,
    wheel_content_digest,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_wheel(path: Path, files: dict[str, bytes], *, comment: bytes = b"") -> Path:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in sorted(files.items()):
            zf.writestr(name, content)
        if comment:
            zf.comment = comment
    return path


def _synthetic_manifest(wheel: Path, commit: str, version: str) -> dict:
    ver, content_sha, count = wheel_content_digest(wheel)
    assert ver == version
    return {
        "schema_version": "1",
        "console": {
            "repository": "https://github.com/ccisnoxx/strider-console.git",
            "schema_revision": "0015",
            "python_version": "3.12",
            "base_image": "python:3.12.11-slim-bookworm",
        },
        "strider": {
            "repository": "https://github.com/ccisnoxx/strider.git",
            "commit": commit,
            "tag": "v1.0.0a2-test",
            "version": version,
            "wheel_filename": wheel.name,
            "wheel_sha256": file_sha256(wheel),
            "content_sha256": content_sha,
            "file_count": count,
            "wheel_url": f"https://example.com/{wheel.name}",
            "published": False,
        },
        "protocols": load_release_manifest(REPO_ROOT / "release-manifest.json")["protocols"],
        "services": {
            "redis_image": "redis:7.4.5-bookworm",
            "mysql_image": "mysql:8.4.6",
        },
    }


def test_release_manifest_is_valid_and_matches_installed_strider_capabilities():
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    assert manifest["console"]["schema_revision"] == PLATFORM_SCHEMA_REVISION
    assert len(set(manifest["protocols"]["required_capabilities"])) == 9
    probe = probe_installed_strider(manifest, require_exact_version=True)
    assert probe["compatible"] is True
    assert probe["installed_version"] == manifest["strider"]["version"]
    assert probe["protocols"] == manifest["protocols"]
    assert probe["file_count"] == manifest["strider"]["file_count"]
    assert probe["content_sha256"] == manifest["strider"]["content_sha256"]
    assert Control({}).capabilities == probe["capabilities"]
    for cap in manifest["protocols"]["required_capabilities"]:
        assert probe["capabilities"][cap] is True


_PROTOCOL_FIELDS = (
    "control_protocol_version",
    "evidence_schema_version",
    "storage_schema_version",
    "redis_identity_schema_version",
    "settlement_adapter_version",
)
_PROTOCOL_ERRORS = [
    (key, fault) for key in _PROTOCOL_FIELDS for fault in ("missing", "number", "wrong")
] + [("required_capabilities", "shrink"), ("required_capabilities", "duplicate")]


def _break_protocol(protocols, key, fault):
    if fault == "missing":
        del protocols[key]
    elif fault == "number":
        protocols[key] = int(protocols[key])
    elif fault == "wrong":
        protocols[key] = "1" if protocols[key] == "2" else "2"
    elif fault == "shrink":
        protocols[key].pop()
    else:
        protocols[key].append(protocols[key][0])


def _reject_at_three_entries(tmp_path, monkeypatch, spec, reason):
    override = tmp_path / "release-manifest.json"
    override.write_text(json.dumps(spec), encoding="utf-8")
    monkeypatch.setenv("CONSOLE_RELEASE_MANIFEST", str(override))
    evidence = tmp_path / "result.json"
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts/verify-delivery"), "--installed",
         "--write-evidence", str(evidence)],
        cwd=tmp_path, capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 1 and not evidence.exists(), proc.stdout
    assert reason in json.loads(proc.stderr)["error"]
    with pytest.raises(RuntimeError, match=reason):
        Control({})
    # 校验必须在读取部署、连接 Redis 或启动 Supervisor 之前失败。
    with pytest.raises(NodeConfigError, match=reason):
        load_deployment_context(tmp_path / "not-created", "dep", "node")


@pytest.mark.parametrize(("key", "fault"), _PROTOCOL_ERRORS)
def test_protocol_mismatch_rejected_at_three_entries(tmp_path, monkeypatch, key, fault):
    spec = load_release_manifest(REPO_ROOT / "release-manifest.json")
    _break_protocol(spec["protocols"], key, fault)
    _reject_at_three_entries(tmp_path, monkeypatch, spec, key)


@pytest.mark.parametrize(("key", "fault"), _PROTOCOL_ERRORS)
def test_native_declaration_cannot_downgrade_console_contract(monkeypatch, key, fault):
    from strider import protocols

    bad = protocols.console_protocols()
    _break_protocol(bad, key, fault)

    def incompatible():
        return bad

    incompatible.__module__ = protocols.__name__
    monkeypatch.setattr(protocols, "console_protocols", incompatible)
    with pytest.raises(IncompatibleStriderError, match=key):
        probe_installed_strider()


@pytest.mark.parametrize(("key", "value", "reason"), [
    ("version", "1.0.0a2", "版本不匹配"),
    ("version", "1.0.0a3", "版本不匹配"),
    ("version", "1.0.0a4", "版本不匹配"),
    ("file_count", 1, "实装文件数"),
    ("content_sha256", "sha256:" + "0" * 64, "实装内容摘要"),
])
def test_wrong_installation_rejected_at_three_entries(tmp_path, monkeypatch, key, value, reason):
    # 以当前配对制品为基线，每次只破坏一项，避免先触发另一处不匹配。
    spec = load_release_manifest()
    spec["strider"][key] = value
    _reject_at_three_entries(tmp_path, monkeypatch, spec, reason)


@pytest.mark.parametrize("module", ["strider.runtime_bindings", "strider.pipelines.receipt_progress", "strider.exact_view"])
def test_missing_candidate_module_reaches_startup_checks(tmp_path, module):
    # 进程内已导入的适配器会掩盖旧版在模块加载阶段就失败的问题。
    program = """
import sys
from pathlib import Path
import pytest
sys.modules[sys.argv[1]] = None
from strider_console.adapters.strider.dispatch import Control
from strider_console.node_agent import NodeConfigError, load_deployment_context
from strider_console.release_manifest import IncompatibleStriderError, probe_installed_strider

with pytest.raises(IncompatibleStriderError, match="缺少必需模块"):
    probe_installed_strider()
with pytest.raises(RuntimeError, match="缺少必需模块"):
    Control({})
with pytest.raises(NodeConfigError, match="缺少必需模块"):
    load_deployment_context(Path("not-created"), "dep", "node")
"""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, sys.path)))
    subprocess.run([sys.executable, "-c", program, module], cwd=tmp_path, env=env, check=True)


def test_capability_list_rejects_equal_length_substitution(tmp_path, monkeypatch):
    spec = load_release_manifest(REPO_ROOT / "release-manifest.json")
    spec["protocols"]["required_capabilities"][-1] = "pipelines.unknown"
    _reject_at_three_entries(tmp_path, monkeypatch, spec, "required_capabilities")


def test_incomplete_a2_and_each_missing_capability_are_rejected():
    names = load_release_manifest()["protocols"]["required_capabilities"]
    with patch("strider_console.release_manifest.pkg_version", return_value="1.0.0a2"):
        with pytest.raises(IncompatibleStriderError, match="版本不匹配"):
            probe_installed_strider(require_exact_version=False)
    for missing in [names, *([name] for name in names)]:
        matrix = {name: True for name in names if name not in missing}
        with patch("strider_console.release_manifest._capability_checks", return_value=matrix):
            with pytest.raises(IncompatibleStriderError) as err:
                probe_installed_strider()
        assert err.value.missing == tuple(missing)


def test_installed_probe_rejects_shadowed_import(monkeypatch, tmp_path):
    import strider.control

    monkeypatch.setattr(strider.control, "__file__", str(tmp_path / "strider/control/__init__.py"))
    with pytest.raises(IncompatibleStriderError, match="导入来源"):
        probe_installed_strider()


def test_release_manifest_schema_revision_matches_alembic_head():
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    cfg = Config(str(REPO_ROOT / "backend" / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "backend" / "migrations"))
    heads = ScriptDirectory.from_config(cfg).get_heads()
    assert heads == [PLATFORM_SCHEMA_REVISION]
    assert manifest["console"]["schema_revision"] == heads[0]


@pytest.mark.parametrize("lost", [None, "runtime_run_id", "snapshot_id", "binding_id", "seed_count"])
def test_probe_requires_frozen_cooperation_identity(lost):
    from strider_console.release_manifest import _record_capabilities

    def parse(data):
        return SimpleNamespace(**{**data, **({lost: None} if lost else {})})

    class Record(SimpleNamespace):
        def to_internal_dict(self):
            return {"cooperation": vars(self.cooperation)}

        @classmethod
        def from_dict(cls, data):
            return cls(cooperation=parse(data["cooperation"]))

    class Group:
        def prepare(self): ...
        def verify_prepared(self, *, source): ...
        def settle(self, records): ...
        def settlement_view(self, records, *, expected_cooperation_seal): ...

    for method in (Group.prepare, Group.verify_prepared, Group.settle, Group.settlement_view):
        method.__module__ = "strider.control"
    ctrl = SimpleNamespace(
        RunRecord=Record, CooperationPlan=SimpleNamespace(from_dict=parse), RedisCooperation=Group,
    )
    assert _record_capabilities(ctrl)["control.cooperation"] is (lost is None)


def test_incompatible_strider_fails_fast_in_probe_and_control_init():
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    degraded = {
        "control.create_run_once": True,
        "control.run_context": True,
        "control.cooperation": False,
        "control.admin_run_view": True,
        "diagnostics.queue_inventory": True,
        "diagnostics.event_inventory": True,
        "diagnostics.task_inventory": True,
        "diagnostics.batch_settlement": True,
        "pipelines.commit_evidence": False,
    }
    with patch("strider_console.release_manifest._capability_checks", return_value=degraded):
        with pytest.raises(IncompatibleStriderError) as exc_info:
            probe_installed_strider(manifest)
        assert exc_info.value.missing == ("control.cooperation", "pipelines.commit_evidence")

        # 后台派发器启动时即失败，不允许带着残缺协议运行。
        with pytest.raises(RuntimeError, match="control.cooperation"):
            Control({})

    with patch("strider_console.release_manifest.pkg_version", return_value="1.0.0a1"):
        with pytest.raises(IncompatibleStriderError, match="版本不匹配"):
            probe_installed_strider(manifest, require_exact_version=True)


def test_verify_wheel_detects_tampering_version_mismatch_and_file_sha256(tmp_path):
    files = {
        "strider/VERSION": b"1.0.0a2+test.1\n",
        "strider/__init__.py": b"__all__ = ['x']\n",
        "strider/control.py": b"def create_run_once(): pass\n",
    }
    whl = _make_wheel(tmp_path / "strider-1.0.0a2+test.1-py3-none-any.whl", files)
    manifest = _synthetic_manifest(whl, "a" * 40, "1.0.0a2+test.1")

    verified = verify_wheel(whl, manifest, verify_file_sha256=True)
    assert verified["wheel_sha256_matches_manifest"] is True
    assert verified["file_count"] == 3

    # 同源码重新打包（zip 注释/时间戳不同）或注入 strider/ 外文件：默认整包强校验必须拒绝；仅显式源码重建模式允许跳过整包比对。
    rebuilt = _make_wheel(
        tmp_path / "rebuilt.whl", files, comment=b"rebuilt-different-timestamp"
    )
    with pytest.raises(DeliveryError, match="整包摘要不匹配"):
        verify_wheel(rebuilt, manifest)
    injected = _make_wheel(
        tmp_path / "injected.whl",
        {**files, "malicious.pth": b"import os\n"},
    )
    with pytest.raises(DeliveryError, match="整包摘要不匹配"):
        verify_wheel(injected, manifest)
    rebuilt_res = verify_wheel(rebuilt, manifest, verify_file_sha256=False)
    assert rebuilt_res["wheel_sha256_matches_manifest"] is False
    assert rebuilt_res["verification_mode"] == "source_tree_rebuild"
    with pytest.raises(DeliveryError, match="整包摘要不匹配"):
        verify_wheel(rebuilt, manifest, verify_file_sha256=True)

    # 篡改源码 1 字节：确定性源码摘要立即报错。
    tampered = _make_wheel(
        tmp_path / "tampered.whl",
        {**files, "strider/control.py": b"def create_run_once(): return 1\n"},
    )
    with pytest.raises(DeliveryError, match="源码内容摘要不匹配"):
        verify_wheel(tampered, manifest)

    # 版本号篡改或缺失 VERSION：立即拒绝。
    wrong_ver = _make_wheel(
        tmp_path / "wrong_ver.whl", {**files, "strider/VERSION": b"1.0.0a2+other\n"}
    )
    with pytest.raises(DeliveryError, match="版本不匹配"):
        verify_wheel(wrong_ver, manifest)

    missing_ver = _make_wheel(
        tmp_path / "missing_ver.whl", {"strider/__init__.py": b""}
    )
    with pytest.raises(DeliveryError, match="缺少 strider/VERSION"):
        verify_wheel(missing_ver, manifest)


def test_verify_wheel_matches_git_archive_commit_deterministically(tmp_path):
    repo = tmp_path / "fake-strider"
    (repo / "strider").mkdir(parents=True)
    (repo / "strider" / "VERSION").write_text("1.0.0a2+git.1\n", encoding="utf-8")
    (repo / "strider" / "__init__.py").write_text("VALUE = 42\n", encoding="utf-8")

    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True, env=env)
    commit = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    whl = _make_wheel(
        tmp_path / "strider-1.0.0a2+git.1-py3-none-any.whl",
        {
            "strider/VERSION": b"1.0.0a2+git.1\n",
            "strider/__init__.py": b"VALUE = 42\n",
        },
    )
    manifest = _synthetic_manifest(whl, commit, "1.0.0a2+git.1")
    result = verify_wheel(whl, manifest, strider_repo=repo)
    assert result["git_verified"] is True
    assert git_tree_content_digest(repo, commit) == wheel_content_digest(whl)

    # 若 Git 仓库缺少清单中声明的提交，必须拒绝。
    bad_manifest = {**manifest, "strider": {**manifest["strider"], "commit": "b" * 40}}
    with pytest.raises(DeliveryError):
        verify_wheel(whl, bad_manifest, strider_repo=repo)

    # CLI 核验：默认强制校验整包 wheel_sha256；--allow-source-rebuild 必须搭配 --strider-repo。
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(json.dumps(manifest), encoding="utf-8")
    rebuilt_whl = _make_wheel(
        tmp_path / "rebuilt-strider.whl",
        {
            "strider/VERSION": b"1.0.0a2+git.1\n",
            "strider/__init__.py": b"VALUE = 42\n",
        },
        comment=b"local-rebuild",
    )
    cli_default = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify-delivery"),
            "--manifest",
            str(manifest_file),
            "--wheel",
            str(rebuilt_whl),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_default.returncode == 1
    assert "整包摘要不匹配" in cli_default.stderr

    cli_no_repo = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify-delivery"),
            "--manifest",
            str(manifest_file),
            "--wheel",
            str(rebuilt_whl),
            "--allow-source-rebuild",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_no_repo.returncode == 1
    assert "--strider-repo" in cli_no_repo.stderr

    cli_rebuild_ok = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify-delivery"),
            "--manifest",
            str(manifest_file),
            "--wheel",
            str(rebuilt_whl),
            "--strider-repo",
            str(repo),
            "--allow-source-rebuild",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_rebuild_ok.returncode == 0, cli_rebuild_ok.stderr
    rebuild_report = json.loads(cli_rebuild_ok.stdout)
    assert rebuild_report["wheel_verification"]["git_verified"] is True
    assert rebuild_report["wheel_verification"]["verification_mode"] == "source_tree_rebuild"
    assert rebuild_report["wheel_verification"]["wheel_sha256"] == file_sha256(rebuilt_whl)

    # prepare-delivery --wheel 默认拒绝整包摘要不匹配的离线包（无需额外传 --strict-wheel-sha256）
    prep_bad = subprocess.run(
        [
            str(REPO_ROOT / "scripts" / "prepare-delivery"),
            "--wheel",
            str(rebuilt_whl),
            "--venv",
            str(tmp_path / "prep-venv"),
            "--output-dir",
            str(tmp_path / "prep-out"),
            "--skip-frontend",
            "--skip-tests",
        ],
        env={**os.environ, "CONSOLE_RELEASE_MANIFEST": str(manifest_file)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert prep_bad.returncode != 0
    assert "整包摘要不匹配" in prep_bad.stderr


@pytest.mark.parametrize("project_path", [False, True])
def test_verify_delivery_cli_and_evidence_generation(tmp_path, project_path):
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    if project_path:
        env["PYTHONPATH"] = str(REPO_ROOT / "backend/src")
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    evidence_path = tmp_path / "evidence.json"
    cli = [sys.executable, str(REPO_ROOT / "scripts/verify-delivery"),
           "--write-evidence", str(evidence_path)]
    proc = subprocess.run(
        [*cli, "--installed", "--require-exact-version"],
        env=env, cwd=tmp_path, capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(evidence_path.read_text(encoding="utf-8"))
    assert report["console"]["schema_revision"] == PLATFORM_SCHEMA_REVISION
    if (REPO_ROOT / ".git").exists():
        assert report["console"]["git_sha"]
    else:
        assert report["console"]["git_sha"] is None
    assert report["strider"]["commit"] == manifest["strider"]["commit"]
    assert report["installed_probe"]["compatible"] is True
    assert report["installed_probe"]["installed_version"] == manifest["strider"]["version"]
    assert report["installed_probe"]["content_sha256"] == manifest["strider"]["content_sha256"]


def test_web_api_import_isolation_does_not_load_dispatcher():
    """Web 进程导入 strider_console.api 时绝不得拉入控制派发与执行端模块。"""
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, strider_console.api; "
                "bad = [m for m in ("
                "'strider_console.adapters.strider.dispatch', "
                "'strider_console.adapters.strider.output', "
                "'strider_console.dispatcher'"
                ") if m in sys.modules]; "
                "assert not bad, f'unexpected import: {bad}'"
            ),
        ],
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT / "backend" / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout


def test_prepare_delivery_explains_unpublished_strider_without_local_input(tmp_path):
    clean_env = {k: v for k, v in os.environ.items() if k not in ("STRIDER_WHEEL", "STRIDER_REPO")}
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    manifest["strider"].update(published=False, wheel_url="")
    unpublished = tmp_path / "release-manifest.json"
    unpublished.write_text(json.dumps(manifest), encoding="utf-8")
    clean_env["CONSOLE_RELEASE_MANIFEST"] = str(unpublished)
    proc = subprocess.run(
        [
            str(REPO_ROOT / "scripts" / "prepare-delivery"),
            "--venv",
            str(tmp_path / "venv"),
            "--output-dir",
            str(tmp_path / "out"),
        ],
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "published=false" in proc.stderr
    assert "--wheel" in proc.stderr
    assert "--strider-repo" in proc.stderr


def test_redis_identity_cli_init_show_rotate_across_real_restart(redis_factory):
    redis_inst = redis_factory("cli_ident")
    base_cmd = [
        sys.executable,
        "-m",
        "strider_console.adapters.strider.redis_identity",
        "--host",
        "127.0.0.1",
        "--port",
        str(redis_inst.port),
        "--db",
        "0",
    ]
    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT / "backend" / "src")}

    # 1. 未初始化时 show 必须返回非零退出码。
    missing = subprocess.run([*base_cmd, "show"], env=env, capture_output=True, text=True)
    assert missing.returncode == 1
    assert "queue_identity_missing" in missing.stderr

    # 2. 初始化持久身份。
    init = subprocess.run(
        [*base_cmd, "init", "--dataset-id", "ds_cli_prod", "--generation", "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert init.returncode == 0, init.stderr
    init_data = json.loads(init.stdout)
    assert init_data["dataset_id"] == "ds_cli_prod"
    assert init_data["generation"] == 1

    # 3. 真实重启 Redis：process_run_id 变化，show 返回的 dataset_id 与 generation 保持不变。
    new_proc = redis_inst.restart(save=True)
    assert new_proc != init_data["process_run_id"]
    shown = subprocess.run([*base_cmd, "show"], env=env, capture_output=True, text=True)
    assert shown.returncode == 0, shown.stderr
    shown_data = json.loads(shown.stdout)
    assert shown_data == {
        "dataset_id": "ds_cli_prod",
        "generation": 1,
        "process_run_id": new_proc,
    }

    # 4. 克隆/回档切换后 rotate 递增世代到 2。
    rotated = subprocess.run(
        [*base_cmd, "rotate", "--expected-dataset-id", "ds_cli_prod"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert rotated.returncode == 0, rotated.stderr
    assert json.loads(rotated.stdout)["generation"] == 2


def test_dispatcher_health_file_updates_atomically(tmp_path):
    target = tmp_path / "dispatcher.healthy"
    _touch_health(str(target))
    assert target.is_file()
    stamp = int(target.read_text(encoding="utf-8").strip())
    assert abs(time.time() - stamp) < 5
    assert not target.with_suffix(".healthy.tmp").exists()


def test_platform_engine_enables_pool_pre_ping_and_recycle(monkeypatch):
    from strider_console.db import platform_engine

    monkeypatch.setenv("CONSOLE_MYSQL_HOST", "127.0.0.1")
    monkeypatch.setenv("CONSOLE_MYSQL_PORT", "3306")
    monkeypatch.setenv("CONSOLE_MYSQL_USER", "console_app")
    monkeypatch.setenv("CONSOLE_MYSQL_PASSWORD", "secret")
    monkeypatch.setenv("CONSOLE_MYSQL_DATABASE", "strider_console")
    engine = platform_engine()
    try:
        assert engine.pool._pre_ping is True
        assert engine.pool._recycle == 1800
    finally:
        engine.dispose()


def test_dispatcher_main_exits_cleanly_on_sigterm(tmp_path):
    import signal

    health = tmp_path / "dispatcher.healthy"
    script = f"""
import os, sys
from unittest.mock import MagicMock, patch
import strider_console.dispatcher.__main__ as m

with patch.object(m, "Control", return_value=MagicMock()), \\
     patch.object(m, "platform_engine", return_value=MagicMock()), \\
     patch.object(m, "cycle"), \\
     patch.object(m, "process_one"), \\
     patch.object(m, "process_recovery"):
    sys.argv = ["dispatcher"]
    m.main()
"""
    env = {
        **os.environ,
        "PYTHONPATH": str(REPO_ROOT / "backend" / "src"),
        "CONSOLE_CONTROL_ROUTES": '{"dep_1": {"ready": false}}',
        "CONSOLE_DISPATCHER_HEALTH_FILE": str(health),
    }
    proc = subprocess.Popen([sys.executable, "-c", script], env=env, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.time() + 10
        while not health.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert health.exists(), "dispatcher did not write initial health file"
        t0 = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=5)
        elapsed = time.monotonic() - t0
        assert rc == 0, proc.stderr.read()
        assert elapsed < 2.0, f"SIGTERM exit took too long: {elapsed:.2f}s"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_production_deployment_templates_match_manifest_and_use_wsgi():
    manifest = load_release_manifest(REPO_ROOT / "release-manifest.json")
    dockerfile = (REPO_ROOT / "deploy" / "compose" / "console.Dockerfile").read_text(encoding="utf-8")
    wheel = ".delivery/" + manifest["strider"]["wheel_filename"]
    for path in (
        "deploy/compose/console.Dockerfile", "deploy/compose/node-agent.Dockerfile",
        "deploy/production/compose.yaml", "deploy/production/node-agent.compose.yaml",
        "deploy/production/.env.example",
    ):
        assert wheel in (REPO_ROOT / path).read_text(encoding="utf-8"), path
    assert "gunicorn" in dockerfile
    assert "flask --app" not in dockerfile
    assert "scripts/verify-delivery" in dockerfile
    assert "--verify-file-sha256" in dockerfile
    assert "--require-exact-version" in dockerfile
    assert "/tmp/wheels/" in dockerfile  # 保留 PEP 427 wheel 原文件名
    assert "USER console" in dockerfile

    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    for ignored in (".git/", ".venv/", "frontend/node_modules/", "deploy/production/.env"):
        assert ignored in dockerignore

    compose = yaml.safe_load(
        (REPO_ROOT / "deploy" / "production" / "compose.yaml").read_text(encoding="utf-8")
    )
    services = compose["services"]
    assert set(services) == {"mysql", "migrate", "web", "dispatcher", "proxy"}
    assert services["mysql"]["image"] == manifest["services"]["mysql_image"]
    assert "--log-bin-trust-function-creators=1" in services["mysql"]["command"]
    assert "alembic" in " ".join(services["migrate"]["command"])
    assert "healthcheck" in services["web"]
    assert "healthcheck" in services["dispatcher"]
    assert services["dispatcher"]["environment"]["CONSOLE_DISPATCHER_HEALTH_FILE"] == "/tmp/dispatcher.healthy"
