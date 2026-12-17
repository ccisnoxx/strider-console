"""Phase 2 WP8：独立产物核验引擎、运行器环境变量隔离、Docker 挂载与 NodeAgent 代理测试。"""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.manifest import parse_manifest
from strider_console.node_agent import NodeLogProxyServer
from strider_console.runners.bundler import write_script_entries_bundle
from strider_console.runners.python_script import PythonScriptRunner, make_script_factory
from strider_console.services import artifact_verifier, logs

CONTROL_ID = "run_" + "a" * 32


def _contract(*items: dict) -> dict:
    return {"artifacts": list(items)}


def test_verify_jsonl_csv_json_file_happy_path_and_zero_false_valid(tmp_path):
    run_dir = artifact_verifier.prepare_artifact_run_directory(tmp_path, CONTROL_ID, 1)
    (run_dir / "exports").mkdir(parents=True, exist_ok=True)

    # jsonl 包含 0 与 False，必须被视作合法非空值
    jsonl_bytes = (
        '{"sku_id": 0, "in_stock": false, "name": "item0"}\n'
        '{"sku_id": 1, "in_stock": true, "name": "item1"}\n'
    ).encode("utf-8")
    (run_dir / "exports/prices.jsonl").write_bytes(jsonl_bytes)

    csv_bytes = b"sku_id,price\nA01,0\nA02,19.9\n"
    (run_dir / "exports/prices.csv").write_bytes(csv_bytes)

    json_bytes = json.dumps([{"k": 0}, {"k": False}]).encode("utf-8")
    (run_dir / "exports/summary.json").write_bytes(json_bytes)

    raw_bytes = b"binary-report-payload"
    (run_dir / "exports/raw.bin").write_bytes(raw_bytes)

    report = artifact_verifier.verify_run_artifacts(
        run_dir,
        _contract(
            {
                "id": "p_jsonl",
                "resolved_relative_path": "exports/prices.jsonl",
                "format": "jsonl",
                "required_fields": ["sku_id", "in_stock", "name"],
                "min_records": 2,
                "max_bytes": 1024 * 1024,
            },
            {
                "id": "p_csv",
                "resolved_relative_path": "exports/prices.csv",
                "format": "csv",
                "required_fields": ["sku_id", "price"],
                "min_records": 2,
                "max_bytes": 1024 * 1024,
            },
            {
                "id": "p_json",
                "resolved_relative_path": "exports/summary.json",
                "format": "json",
                "required_fields": ["k"],
                "min_records": 2,
                "max_bytes": 1024 * 1024,
            },
            {
                "id": "p_file",
                "resolved_relative_path": "exports/raw.bin",
                "format": "file",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 1024,
            },
        ),
    )

    assert report["status"] == "passed"
    assert report["failures"] == []
    assert report["gaps"] == []
    by_id = {a["id"]: a for a in report["artifacts"]}
    assert by_id["p_jsonl"]["sha256"] == "sha256:" + hashlib.sha256(jsonl_bytes).hexdigest()
    assert by_id["p_jsonl"]["size_bytes"] == len(jsonl_bytes)
    assert by_id["p_jsonl"]["record_count"] == 2
    assert by_id["p_csv"]["record_count"] == 2
    assert by_id["p_json"]["record_count"] == 2
    assert by_id["p_file"]["record_count"] == 1


def test_verify_failures_missing_fields_malformed_size_limit_and_symlink_escape(tmp_path):
    run_dir = artifact_verifier.prepare_artifact_run_directory(tmp_path, CONTROL_ID, 2)
    outside = tmp_path / "secret.jsonl"
    outside.write_text('{"sku_id":"secret"}\n', encoding="utf-8")

    # 1. 符号链接文件逃逸
    (run_dir / "link.jsonl").symlink_to(outside)
    # 2. 缺失必需字段（空白串）
    (run_dir / "missing_field.jsonl").write_text('{"sku_id": "  "}\n', encoding="utf-8")
    # 3. 超出 max_bytes
    (run_dir / "big.jsonl").write_text('{"sku_id": "1234567890"}\n' * 10, encoding="utf-8")
    # 4. 畸形 CSV（列不匹配）
    (run_dir / "bad.csv").write_text("a,b\n1,2,3\n", encoding="utf-8")
    # 5. 目录伪装普通文件
    (run_dir / "dir_as_file.jsonl").mkdir()

    report = artifact_verifier.verify_run_artifacts(
        run_dir,
        _contract(
            {
                "id": "sym",
                "resolved_relative_path": "link.jsonl",
                "format": "jsonl",
                "required_fields": ["sku_id"],
                "min_records": 1,
                "max_bytes": 4096,
            },
            {
                "id": "mf",
                "resolved_relative_path": "missing_field.jsonl",
                "format": "jsonl",
                "required_fields": ["sku_id"],
                "min_records": 1,
                "max_bytes": 4096,
            },
            {
                "id": "big",
                "resolved_relative_path": "big.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 32,
            },
            {
                "id": "bcsv",
                "resolved_relative_path": "bad.csv",
                "format": "csv",
                "required_fields": ["a"],
                "min_records": 1,
                "max_bytes": 4096,
            },
            {
                "id": "daf",
                "resolved_relative_path": "dir_as_file.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 4096,
            },
            {
                "id": "absent",
                "resolved_relative_path": "no_such_file.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 4096,
            },
        ),
    )

    assert report["status"] == "failed"
    assert set(report["failures"]) == {
        "artifact.sym.path_escape",
        "artifact.mf.missing_required_fields",
        "artifact.big.max_bytes_exceeded",
        "artifact.bcsv.invalid_csv",
        "artifact.daf.not_regular_file",
        "artifact.absent.artifact_missing",
    }
    assert report["gaps"] == []


def test_verify_parquet_unavailable_returns_gap(monkeypatch, tmp_path):
    run_dir = artifact_verifier.prepare_artifact_run_directory(tmp_path, CONTROL_ID, 3)
    (run_dir / "data.parquet").write_bytes(b"PAR1fake")
    monkeypatch.setattr(artifact_verifier, "parquet_support_available", lambda: False)

    report = artifact_verifier.verify_run_artifacts(
        run_dir,
        _contract(
            {
                "id": "pq",
                "resolved_relative_path": "data.parquet",
                "format": "parquet",
                "required_fields": ["sku_id"],
                "min_records": 1,
                "max_bytes": 4096,
            }
        ),
    )
    assert report["status"] == "gap"
    assert report["gaps"] == ["artifact.pq.parquet_verifier_unavailable"]


def test_runner_env_artifact_dir_and_session_ref_isolation(monkeypatch, tmp_path):
    script = tmp_path / "dump_env.py"
    script.write_text(
        "import json, os\n"
        "data = {\n"
        "  'art': os.environ.get('STRIDER_ARTIFACT_DIR'),\n"
        "  'sref': os.environ.get('STRIDER_SESSION_REF'),\n"
        "  'sstrat': os.environ.get('STRIDER_SESSION_RESTORE_STRATEGY'),\n"
        "  'secret': os.environ.get('DB_PASSWORD'),\n"
        "}\n"
        "out = os.environ.get('STRIDER_ARTIFACT_DIR')\n"
        "if out:\n"
        "  with open(os.path.join(out, 'env.json'), 'w', encoding='utf-8') as f:\n"
        "    json.dump(data, f)\n"
        "else:\n"
        "  with open('env_no_art.json', 'w', encoding='utf-8') as f:\n"
        "    json.dump(data, f)\n",
        encoding="utf-8",
    )
    art_dir = tmp_path / "run_artifacts"
    art_dir.mkdir()
    monkeypatch.setenv("STRIDER_ARTIFACT_DIR", str(art_dir))
    monkeypatch.setenv("DB_PASSWORD", "super_secret_pw")

    # 1. process_exit 不透传 STRIDER_ARTIFACT_DIR
    f_plain = make_script_factory(
        entry_name="plain",
        script_path="dump_env.py",
        project_root=tmp_path,
        settlement_adapter="script.process_exit",
    )
    r1 = f_plain(run_id=CONTROL_ID, parameters={}, stop_event=threading.Event())
    r1.run_blocking()
    d1 = json.loads((tmp_path / "env_no_art.json").read_text(encoding="utf-8"))
    assert d1 == {"art": None, "sref": None, "sstrat": None, "secret": None}

    # 2. artifact_check + session_ref 精确透传且不泄露 DB_PASSWORD
    f_art = make_script_factory(
        entry_name="with_art",
        script_path="dump_env.py",
        project_root=tmp_path,
        settlement_adapter="script.artifact_check",
        session_ref="mall_east_session",
        session_restore_strategy="cookie_and_storage",
    )
    r2 = f_art(run_id=CONTROL_ID, parameters={}, stop_event=threading.Event())
    r2.run_blocking()
    d2 = json.loads((art_dir / "env.json").read_text(encoding="utf-8"))
    assert d2 == {
        "art": str(art_dir),
        "sref": "mall_east_session",
        "sstrat": "cookie_and_storage",
        "secret": None,
    }


def test_bundler_generated_module_imports_and_builds_runner(tmp_path):
    manifest_text = """
apiVersion: strider.console/v1
project: demo
framework:
  name: strider
  version: "1.0.0a2+st402.1"
entries:
  - name: price_job
    kind: PythonScript
    script:
      path: run.py
      log_mode: structured_only
    execution:
      mode: oneshot
      replicas: 1
    connections: []
    capabilities:
      session:
        mode: shared_ref
        ref: sess_a
        restore_strategy: cookies_only
    settlement:
      adapter: script.artifact_check
      version: "1"
      artifacts:
        - id: out_jsonl
          relative_path: out.jsonl
          format: jsonl
          min_records: 1
    parameters:
      type: object
      additionalProperties: false
      properties: {}
"""
    mod_file = tmp_path / "_gen_entries.py"
    reg = write_script_entries_bundle(manifest_text, mod_file, module_name="_gen_entries")
    assert reg == {"price_job": "_gen_entries:price_job"}
    spec = importlib.util.spec_from_file_location("_gen_entries", mod_file)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    runner = mod.price_job(run_id=CONTROL_ID, parameters={}, stop_event=threading.Event())
    assert isinstance(runner, PythonScriptRunner)
    assert runner.state == "created"
    assert runner.settlement_adapter == "script.artifact_check"
    assert runner.session_ref == "sess_a"
    assert runner.session_restore_strategy == "cookies_only"
    assert len(runner.artifact_specs) == 1


def test_node_proxy_artifact_verify_endpoint_and_docker_mount(tmp_path):
    log_root = tmp_path / "logs"
    art_root = tmp_path / "artifacts"
    run_dir = artifact_verifier.prepare_artifact_run_directory(
        art_root, CONTROL_ID, 1, node_id="node-1"
    )
    (run_dir / "out.jsonl").write_text('{"id": 1}\n{"id": 2}\n', encoding="utf-8")

    server = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="secret_proxy_token_123",
        log_root=log_root,
        artifact_root=art_root,
        node_id="node-1",
    )
    server.start()
    try:
        contract = _contract(
            {
                "id": "out",
                "resolved_relative_path": "out.jsonl",
                "format": "jsonl",
                "required_fields": ["id"],
                "min_records": 2,
                "max_bytes": 4096,
            }
        )
        # 鉴权失败返回 None（底层 401）
        assert (
            logs.verify_proxy_artifacts(
                {"base_url": server.base_url, "token": "wrong_token"},
                CONTROL_ID,
                1,
                contract,
            )
            is None
        )
        # 正常调用返回核验结果
        res = logs.verify_proxy_artifacts(
            {"base_url": server.base_url, "token": "secret_proxy_token_123"},
            CONTROL_ID,
            1,
            contract,
        )
        assert res is not None
        assert res["status"] == "passed"
        assert res["artifacts"][0]["record_count"] == 2
        assert res["artifacts"][0]["sha256"].startswith("sha256:")

        # 非法契约返回 400
        req = urllib.request.Request(
            f"{server.base_url}/internal/artifacts/verify",
            data=json.dumps(
                {
                    "control_run_id": CONTROL_ID,
                    "owner_epoch": 1,
                    "artifact_contract": {"artifacts": [{"id": "x", "resolved_relative_path": "../etc/passwd", "format": "file", "min_records": 1, "max_bytes": 10}]},
                }
            ).encode("utf-8"),
            headers={
                "Authorization": "Bearer secret_proxy_token_123",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(req)
        assert exc.value.code == 400
    finally:
        server.stop()

    # 验证 DockerLoggingBackend.spawn 为产物脚本追加 --init 与单运行隔离挂载
    captured_cmds: list[list[str]] = []

    def fake_runner(argv, _input=None, _timeout=None):
        captured_cmds.append(list(argv))
        return SimpleNamespace(returncode=0, stdout=("c" * 64) + "\n", stderr="")

    backend = DockerLoggingBackend(
        "sha256:" + "9" * 64,
        log_root,
        node_id="node-1",
        command_runner=fake_runner,
        log_stream_factory=lambda ref: (io.BytesIO(b""), io.BytesIO(b"")),
        artifact_root=art_root,
        artifact_targets={"_strider_script_entries:price_job"},
        init_targets={"_strider_script_entries:price_job"},
    )
    backend.spawn(
        run_id=CONTROL_ID,
        owner_epoch=2,
        target="_strider_script_entries:price_job",
        bootstrap_envelope={"parameters": {}},
        activation_token="tok_2",
        activation_timeout_seconds=10.0,
        env={},
    )
    backend.flush(timeout=2.0)
    run_cmd = next(cmd for cmd in captured_cmds if "run" in cmd)
    assert "--init" in run_cmd
    expected_host_dir = artifact_verifier.artifact_run_directory(
        art_root, CONTROL_ID, 2, node_id="node-1"
    )
    assert f"{expected_host_dir}:/var/strider/artifacts:rw" in run_cmd
    assert "STRIDER_ARTIFACT_DIR=/var/strider/artifacts" in run_cmd
