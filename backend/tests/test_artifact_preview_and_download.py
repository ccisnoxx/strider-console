"""WP31 安全与集成测试：受控产物脱敏预览、RBAC 鉴权下载、节点代理与 SHA-256 防篡改复核。"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    account,
    audit_log,
    crawl_run,
    deployment,
    execution,
    job,
    login_session,
    member,
    project,
    release,
    run_event,
    trigger_record,
)
from strider_console.node_agent import NodeLogProxyServer
from strider_console.services import access, artifact_verifier


def test_artifact_preview_redacts_secrets_and_blocks_symlinks(tmp_path: Path):
    """验证 JSONL/CSV/JSON 脱敏预览屏蔽敏感键与凭据值、二进制格式安全拒绝预览、符号链接拦截。"""
    run_dir = artifact_verifier.prepare_artifact_run_directory(
        tmp_path / "arts", "run_" + "a" * 32, 1
    )
    out_dir = run_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)

    # JSONL 含敏感键名与 Bearer Token 值
    (out_dir / "items.jsonl").write_text(
        json.dumps(
            {
                "sku": "SKU-1",
                "price": 19.9,
                "api_token": "tok_secret_12345",
                "note": "Authorization: Bearer super_secret_jwt",
            }
        )
        + "\n"
        + json.dumps({"sku": "SKU-2", "price": 29.9, "password": "pw_xyz"})
        + "\n"
        + json.dumps({"sku": "SKU-3", "price": 39.9})
        + "\n",
        encoding="utf-8",
    )
    spec_jsonl = {
        "id": "items_jsonl",
        "resolved_relative_path": "out/items.jsonl",
        "format": "jsonl",
        "required_fields": ["sku"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }
    prev = artifact_verifier.preview_run_artifact(run_dir, spec_jsonl, max_rows=2)
    assert prev["ok"] is True
    assert prev["preview_supported"] is True
    assert prev["truncated"] is True
    assert len(prev["rows"]) == 2
    assert prev["rows"][0]["sku"] == "SKU-1"
    assert prev["rows"][0]["api_token"] == "[redacted]"
    assert prev["rows"][0]["note"] == "[redacted]"
    assert prev["rows"][1]["password"] == "[redacted]"

    # CSV 脱敏预览
    (out_dir / "items.csv").write_text(
        "sku,secret_key,remark\nA1,my_secret,ok\nA2,other_secret,Cookie: sid=abc\n",
        encoding="utf-8",
    )
    spec_csv = {
        "id": "items_csv",
        "resolved_relative_path": "out/items.csv",
        "format": "csv",
        "required_fields": ["sku"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }
    prev_csv = artifact_verifier.preview_run_artifact(run_dir, spec_csv, max_rows=10)
    assert prev_csv["ok"] is True
    assert prev_csv["rows"][0]["secret_key"] == "[redacted]"
    assert prev_csv["rows"][1]["remark"] == "[redacted]"

    # 二进制 file 格式不支持在线预览
    (out_dir / "dump.bin").write_bytes(b"\x00\x01\x02")
    spec_bin = {
        "id": "dump_bin",
        "resolved_relative_path": "out/dump.bin",
        "format": "file",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024,
    }
    prev_bin = artifact_verifier.preview_run_artifact(run_dir, spec_bin)
    assert prev_bin["ok"] is True
    assert prev_bin["preview_supported"] is False
    assert prev_bin["reason"] == "binary_format_not_previewable"

    # 符号链接逃逸拦截
    outside = tmp_path / "secret.txt"
    outside.write_text("TOP_SECRET", encoding="utf-8")
    (out_dir / "escape.jsonl").symlink_to(outside)
    spec_esc = {
        "id": "escape_jsonl",
        "resolved_relative_path": "out/escape.jsonl",
        "format": "jsonl",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024,
    }
    esc_prev = artifact_verifier.preview_run_artifact(run_dir, spec_esc)
    assert esc_prev["ok"] is False
    assert esc_prev["error"] == "path_escape"
    esc_dl = artifact_verifier.read_run_artifact_bytes(run_dir, spec_esc)
    assert esc_dl["ok"] is False
    assert esc_dl["error"] == "path_escape"


def test_flask_artifact_preview_download_rbac_proxy_audit_and_tamper_detection(
    console_engine, tmp_path: Path
):
    """端到端校验 Console API + NodeLogProxyServer：RBAC 权限分离、审计落库、防磁盘篡改 409。"""
    art_root = tmp_path / "node_arts"
    log_root = tmp_path / "node_logs"
    log_root.mkdir()
    ctrl_run_id = "run_" + "b" * 32
    run_dir = artifact_verifier.prepare_artifact_run_directory(
        art_root, ctrl_run_id, 1, node_id="node-art-1"
    )
    out_file = run_dir / "out" / "prices.jsonl"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    raw_content = (
        json.dumps({"sku": "B1", "price": 88.5, "access_token": "tok_hidden"}) + "\n"
    ).encode("utf-8")
    out_file.write_bytes(raw_content)
    archived_sha = "sha256:" + hashlib.sha256(raw_content).hexdigest()

    spec = {
        "id": "prices_jsonl",
        "resolved_relative_path": "out/prices.jsonl",
        "format": "jsonl",
        "required_fields": ["sku", "price"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }

    proxy = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="proxy_art_token_1234567890",
        log_root=log_root,
        node_id="node-art-1",
        artifact_root=art_root,
    )
    proxy.start()

    try:
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="proj_art", repository="https://example.invalid/a.git"))
            op_id = access.create_account(conn, "op_art", "OpArtPass12345!")
            vw_id = access.create_account(conn, "vw_art", "VwArtPass12345!")
            conn.execute(
                member.insert(),
                [
                    {"project_id": "proj_art", "environment": "prod", "account_id": op_id, "role": "operator"},
                    {"project_id": "proj_art", "environment": "prod", "account_id": vw_id, "role": "viewer"},
                ],
            )
            op_tok = access.login(conn, "op_art", "OpArtPass12345!")["access_token"]
            vw_tok = access.login(conn, "vw_art", "VwArtPass12345!")["access_token"]

            conn.execute(
                release.insert().values(
                    id="rel_art",
                    project_id="proj_art",
                    git_sha="1" * 40,
                    image_digest="sha256:" + "1" * 64,
                    lock_digest="sha256:" + "2" * 64,
                    manifest="apiVersion: strider.console/v1\n",
                    registry={"export_prices": "m:f"},
                    framework_version="1.0.0a2+st402.1",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id="dep_art",
                    project_id="proj_art",
                    release_id="rel_art",
                    environment="prod",
                    pool="default",
                    control_ref="redis://local",
                    namespace="ns_art",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={"ready": True, "backend": "docker"},
                )
            )
            conn.execute(
                job.insert().values(
                    id="job_art",
                    project_id="proj_art",
                    deployment_id="dep_art",
                    revision=1,
                    entry="export_prices",
                    parameters={},
                    acceptance_rules={},
                    recovery_mode="none",
                    mutex_rules={"overlap": "SKIP"},
                )
            )
            conn.execute(
                trigger_record.insert().values(
                    id="tr_art",
                    job_id="job_art",
                    trigger_key="tk_art",
                    source="manual",
                    caller=op_id,
                    decision="ACCEPTED",
                    request_digest="d_art",
                    response={"decision": "ACCEPTED"},
                )
            )
            snap = {
                "project_id": "proj_art",
                "job_id": "job_art",
                "entry": "export_prices",
                "spider_kind": "PythonScript",
                "deployment": {
                    "id": "dep_art",
                    "environment": "prod",
                    "backend": "docker",
                    "node": {"id": "node-art-1"},
                },
                "artifact_contract": {"root_ref": "run_artifacts", "artifacts": [spec]},
            }
            conn.execute(
                crawl_run.insert().values(
                    id="cr_art_1",
                    trigger_id="tr_art",
                    runtime_run_id=ctrl_run_id,
                    snapshot=snap,
                    acceptance_status="PASSED",
                )
            )
            conn.execute(
                execution.insert().values(
                    id="exec_art_1",
                    crawl_run_id="cr_art_1",
                    attempt=1,
                    role="worker",
                    slot=0,
                    control_ref="redis://local",
                    namespace="ns_art:node:node-art-1",
                    control_run_id=ctrl_run_id,
                    desired_state="RUN",
                    control_status="succeeded",
                    exit_status="VERIFIED",
                    exit_code=0,
                    evidence_status="CONFIRMED",
                    owner_epoch=1,
                    superseded=False,
                )
            )
            conn.execute(
                run_event.insert().values(
                    id="ev_assess_art_1",
                    crawl_run_id="cr_art_1",
                    execution_id="exec_art_1",
                    owner_epoch=1,
                    source="assessment",
                    event_key="assessment:1",
                    occurred_at=datetime.now(UTC).replace(tzinfo=None),
                    payload={
                        "acceptance_status": "PASSED",
                        "artifact_verdicts": [
                            {
                                "id": "prices_jsonl",
                                "status": "passed",
                                "sha256": archived_sha,
                                "size_bytes": len(raw_content),
                                "record_count": 1,
                                "min_records": 1,
                                "missing_fields_count": 0,
                            }
                        ],
                    },
                )
            )

        with patch("strider_console.api.platform_engine", return_value=console_engine):
            app = create_app()
        app.config["CONSOLE_NODE_LOG_PROXIES"] = json.dumps(
            {
                "node-art-1": {
                    "base_url": proxy.base_url,
                    "token": "proxy_art_token_1234567890",
                }
            }
        )
        client = app.test_client()

        # 1. viewer 可查看脱敏预览，但无权下载原始产物
        r_prev = client.get(
            "/api/v1/runs/cr_art_1/artifacts/prices_jsonl/preview?max_rows=5",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        assert r_prev.status_code == 200, r_prev.get_json()
        prev_json = r_prev.get_json()
        assert prev_json["rows"][0]["sku"] == "B1"
        assert prev_json["rows"][0]["access_token"] == "[redacted]"

        r_vw_dl = client.get(
            "/api/v1/runs/cr_art_1/artifacts/prices_jsonl/download",
            headers={"Authorization": f"Bearer {vw_tok}"},
        )
        assert r_vw_dl.status_code == 403

        # 2. operator 可下载且摘要匹配、响应头完整
        r_op_dl = client.get(
            "/api/v1/runs/cr_art_1/artifacts/prices_jsonl/download",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_op_dl.status_code == 200
        assert r_op_dl.data == raw_content
        assert r_op_dl.headers["X-Artifact-SHA256"] == archived_sha
        assert 'filename="prices.jsonl"' in r_op_dl.headers["Content-Disposition"]
        assert r_op_dl.headers["X-Content-Type-Options"] == "nosniff"

        # 校验审计日志落盘 artifact.read 与 artifact.download
        with console_engine.connect() as conn:
            actions = {
                r.action
                for r in conn.execute(
                    sa.select(audit_log).where(audit_log.c.object_id == "cr_art_1")
                ).all()
            }
            assert {"artifact.read", "artifact.download"} <= actions

        # 3. 模拟验收后磁盘文件被篡改 -> 下载接口必须返回 409 artifact_digest_mismatch
        out_file.write_bytes(b'{"sku":"TAMPERED"}\n')
        r_tampered = client.get(
            "/api/v1/runs/cr_art_1/artifacts/prices_jsonl/download",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_tampered.status_code == 409
        assert r_tampered.get_json()["error"] == "artifact_digest_mismatch"
    finally:
        proxy.stop()
