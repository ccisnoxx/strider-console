"""Track D 安全与并发审查回归测试（覆盖全部 7 个 P1、7 个 P2 与 2 个 P3 修复项）。"""

from __future__ import annotations

import hashlib
import importlib.machinery
import importlib.util
import io
import json
import logging
import os
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from strider.core.runtime import HookEvent, RuntimeStats
from strider.queue import QueueStats

from strider_console.api import create_app
from strider_console.models import (
    alert_notification,
    alert_state,
    audit_log,
    crawl_run,
    deployment,
    execution,
    job,
    member,
    project,
    release,
    run_event,
    trigger_record,
)
from strider_console.node_agent import NodeLogProxyServer
from strider_console.runners.browser_session import (
    _normalize_origin,
    build_session_storage_init_script,
    open_restored_browser_context,
)
from strider_console.runners.session_client import (
    RedisCasSessionStore,
    SessionError,
    SessionRecord,
)
from strider_console.services import access, alerts, artifact_verifier, publications, triggers
from strider_console.telemetry import TelemetryEmitter, TelemetryIdentity
from strider_console.telemetry_strider import attach_runtime_telemetry
from tests.test_redis_session_and_browser_bridge import _AtomicLuaFakeRedis
from tests.test_script_checkpoint_recovery import _seed_docker_checkpoint_env


def _load_verify_e2e_module():
    script_path = Path(__file__).resolve().parents[2] / "scripts" / "verify-e2e-live"
    loader = importlib.machinery.SourceFileLoader("verify_e2e_live_mod", str(script_path))
    spec = importlib.util.spec_from_loader("verify_e2e_live_mod", loader)
    assert spec is not None
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# WP31: P1-1, P1-2, P2-6, P2-7, P3-1
# ---------------------------------------------------------------------------


def test_p1_2_read_run_artifact_bytes_single_sha256_prefix(tmp_path: Path):
    """P1-2: read_run_artifact_bytes 返回单前缀 sha256:<64hex>，与 verify_run_artifacts 严格一致。"""
    run_dir = artifact_verifier.prepare_artifact_run_directory(tmp_path / "arts", "run_" + "1" * 32, 1)
    out = run_dir / "out" / "data.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text('{"id":1}\n', encoding="utf-8")
    spec = {
        "id": "data_jsonl",
        "resolved_relative_path": "out/data.jsonl",
        "format": "jsonl",
        "required_fields": ["id"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }
    ver = artifact_verifier.verify_run_artifacts(run_dir, {"artifacts": [spec]})
    dl = artifact_verifier.read_run_artifact_bytes(run_dir, spec)
    assert ver["status"] == "passed"
    assert dl["ok"] is True
    assert dl["sha256"].startswith("sha256:")
    assert not dl["sha256"].startswith("sha256:sha256:")
    assert dl["sha256"] == ver["artifacts"][0]["sha256"]


def test_p2_6_and_p3_1_preview_hardening_bom_long_key_kv_secret_recursion_and_missing(tmp_path: Path):
    """P2-6 & P3-1: CSV BOM/空格列名脱敏、>64字符敏感后缀脱敏、key=value凭据脱敏、深层JSON不500、缺文件返回 artifact_not_found。"""
    run_dir = artifact_verifier.prepare_artifact_run_directory(tmp_path / "arts", "run_" + "2" * 32, 1)
    out_dir = run_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. CSV 带 UTF-8 BOM 与列名首尾空格
    (out_dir / "bom.csv").write_bytes(
        b"\xef\xbb\xbf password , api_token , note\nmy_pw,tok_999,api_key=sk_live_secret_999\n"
    )
    spec_csv = {
        "id": "bom_csv",
        "resolved_relative_path": "out/bom.csv",
        "format": "csv",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024 * 1024,
    }
    prev_csv = artifact_verifier.preview_run_artifact(run_dir, spec_csv)
    assert prev_csv["ok"] is True
    row = prev_csv["rows"][0]
    assert row["password"] == "[redacted]"
    assert row["api_token"] == "[redacted]"
    assert row["note"] == "[redacted]"

    # 2. >64 字符敏感键名（敏感后缀在 64 字符之后）仍必须脱敏
    long_sensitive_key = ("a" * 70) + "_secret"
    (out_dir / "longkey.jsonl").write_text(
        json.dumps({long_sensitive_key: "HIDDEN_VALUE", "msg": "dsn=mysql://u:p@h/db"}) + "\n",
        encoding="utf-8",
    )
    spec_long = {
        "id": "longkey",
        "resolved_relative_path": "out/longkey.jsonl",
        "format": "jsonl",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024 * 1024,
    }
    prev_long = artifact_verifier.preview_run_artifact(run_dir, spec_long)
    assert prev_long["ok"] is True
    assert prev_long["rows"][0][long_sensitive_key[:64]] == "[redacted]"
    assert prev_long["rows"][0]["msg"] == "[redacted]"

    # 3. 极深嵌套 JSON 返回 422 invalid_json 而非未捕获 RecursionError
    (out_dir / "deep.json").write_text("[" * 20000 + "]" * 20000, encoding="utf-8")
    spec_deep = {
        "id": "deep_json",
        "resolved_relative_path": "out/deep.json",
        "format": "json",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024 * 1024,
    }
    prev_deep = artifact_verifier.preview_run_artifact(run_dir, spec_deep)
    assert prev_deep["ok"] is False
    assert prev_deep["status_code"] == 422
    assert prev_deep["error"] == "invalid_json"

    # 3b. JSON 在 fstat 后并发增长超 PREVIEW_MAX_BYTES 返回 preview_supported=False 而非 500
    (out_dir / "grow.json").write_text(json.dumps({"pad": "x" * 1024}), encoding="utf-8")
    spec_grow = {
        "id": "grow_json",
        "resolved_relative_path": "out/grow.json",
        "format": "json",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024 * 1024,
    }
    orig_fstat = os.fstat
    with patch.object(artifact_verifier, "PREVIEW_MAX_BYTES", 128), patch.object(
        os,
        "fstat",
        side_effect=lambda fd: SimpleNamespace(st_size=64, st_mode=orig_fstat(fd).st_mode),
    ):
        prev_grow = artifact_verifier.preview_run_artifact(run_dir, spec_grow)
    assert prev_grow["ok"] is True
    assert prev_grow["preview_supported"] is False
    assert prev_grow["reason"] == "json_preview_too_large"

    # 4. 缺失文件统一映射为 artifact_not_found（不与部署 artifact_missing 冲突）
    spec_missing = {
        "id": "missing_f",
        "resolved_relative_path": "out/not_here.jsonl",
        "format": "jsonl",
        "required_fields": [],
        "min_records": 0,
        "max_bytes": 1024,
    }
    miss_prev = artifact_verifier.preview_run_artifact(run_dir, spec_missing)
    miss_dl = artifact_verifier.read_run_artifact_bytes(run_dir, spec_missing)
    assert miss_prev["status_code"] == 404 and miss_prev["error"] == "artifact_not_found"
    assert miss_dl["status_code"] == 404 and miss_dl["error"] == "artifact_not_found"


def test_p1_1_and_p2_7_download_gate_proxy_401_and_tamper_audit(console_engine, tmp_path: Path):
    """P1-1 & P2-7: 未 passed 产物拒绝下载 409；节点代理 401 映射 503；篡改 409 记录 DENY 而不写 ALLOW。"""
    art_root = tmp_path / "arts"
    log_root = tmp_path / "logs"
    log_root.mkdir()
    ctrl_run_id = "run_" + "c" * 32
    run_dir = artifact_verifier.prepare_artifact_run_directory(
        art_root, ctrl_run_id, 1, node_id="node-audit-1"
    )
    out_file = run_dir / "out" / "export.jsonl"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    raw = b'{"sku":"X1"}\n'
    out_file.write_bytes(raw)
    sha_ok = "sha256:" + hashlib.sha256(raw).hexdigest()

    spec_failed = {
        "id": "failed_art",
        "resolved_relative_path": "out/export.jsonl",
        "format": "jsonl",
        "required_fields": ["sku"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }
    spec_passed = {
        "id": "passed_art",
        "resolved_relative_path": "out/export.jsonl",
        "format": "jsonl",
        "required_fields": ["sku"],
        "min_records": 1,
        "max_bytes": 1024 * 1024,
    }

    proxy = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="correct_proxy_token_1234567890",
        log_root=log_root,
        node_id="node-audit-1",
        artifact_root=art_root,
    )
    proxy.start()
    try:
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="proj_p11", repository="https://example.invalid/p.git"))
            op_id = access.create_account(conn, "op_p11", "OpP11Pass123456!")
            conn.execute(
                member.insert().values(
                    project_id="proj_p11", environment="prod", account_id=op_id, role="operator"
                )
            )
            op_tok = access.login(conn, "op_p11", "OpP11Pass123456!")["access_token"]
            conn.execute(
                release.insert().values(
                    id="rel_p11",
                    project_id="proj_p11",
                    git_sha="1" * 40,
                    image_digest="sha256:" + "1" * 64,
                    lock_digest="sha256:" + "2" * 64,
                    manifest="apiVersion: strider.console/v1\n",
                    registry={"e": "m:f"},
                    framework_version="1.0.0a2+st402.1",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id="dep_p11",
                    project_id="proj_p11",
                    release_id="rel_p11",
                    environment="prod",
                    pool="default",
                    control_ref="redis://local",
                    namespace="ns_p11",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={"ready": True, "backend": "docker"},
                )
            )
            conn.execute(
                job.insert().values(
                    id="job_p11",
                    project_id="proj_p11",
                    deployment_id="dep_p11",
                    revision=1,
                    entry="e",
                    parameters={},
                    acceptance_rules={},
                    recovery_mode="none",
                    mutex_rules={"overlap": "SKIP"},
                )
            )
            conn.execute(
                trigger_record.insert().values(
                    id="tr_p11",
                    job_id="job_p11",
                    trigger_key="tk_p11",
                    source="manual",
                    caller=op_id,
                    decision="ACCEPTED",
                    request_digest="d_p11",
                    response={"decision": "ACCEPTED"},
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id="cr_p11",
                    trigger_id="tr_p11",
                    runtime_run_id=ctrl_run_id,
                    snapshot={
                        "project_id": "proj_p11",
                        "job_id": "job_p11",
                        "entry": "e",
                        "spider_kind": "PythonScript",
                        "deployment": {
                            "id": "dep_p11",
                            "environment": "prod",
                            "backend": "docker",
                            "node": {"id": "node-audit-1"},
                        },
                        "artifact_contract": {
                            "root_ref": "run_artifacts",
                            "artifacts": [spec_failed, spec_passed],
                        },
                    },
                    acceptance_status="FAILED",
                )
            )
            conn.execute(
                execution.insert().values(
                    id="exec_p11",
                    crawl_run_id="cr_p11",
                    attempt=1,
                    role="worker",
                    slot=0,
                    control_ref="redis://local",
                    namespace="ns_p11:node:node-audit-1",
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
                    id="ev_p11",
                    crawl_run_id="cr_p11",
                    execution_id="exec_p11",
                    owner_epoch=1,
                    source="assessment",
                    event_key="assessment:1",
                    occurred_at=datetime.now(UTC).replace(tzinfo=None),
                    payload={
                        "acceptance_status": "FAILED",
                        "artifact_verdicts": [
                            {"id": "failed_art", "status": "failed", "sha256": sha_ok},
                            {"id": "passed_art", "status": "passed", "sha256": sha_ok},
                        ],
                    },
                )
            )

        with patch("strider_console.api.platform_engine", return_value=console_engine):
            app = create_app()
        client = app.test_client()

        # 1. 节点代理 Token 不匹配 -> 401 必须转为 503（绝不能触发浏览器登出）
        app.config["CONSOLE_NODE_LOG_PROXIES"] = json.dumps(
            {"node-audit-1": {"base_url": proxy.base_url, "token": "wrong_token"}}
        )
        r_prev_bad_tok = client.get(
            "/api/v1/runs/cr_p11/artifacts/passed_art/preview",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_prev_bad_tok.status_code == 503
        assert r_prev_bad_tok.get_json()["error"] == "artifact_proxy_unavailable"

        r_dl_bad_tok = client.get(
            "/api/v1/runs/cr_p11/artifacts/passed_art/download",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_dl_bad_tok.status_code == 503
        assert r_dl_bad_tok.get_json()["error"] == "artifact_proxy_unavailable"

        # 恢复正确代理 Token
        app.config["CONSOLE_NODE_LOG_PROXIES"] = json.dumps(
            {"node-audit-1": {"base_url": proxy.base_url, "token": "correct_proxy_token_1234567890"}}
        )

        # 2. P1-1: failed 产物绝不允许下载 -> 409 artifact_not_passed
        r_fail_dl = client.get(
            "/api/v1/runs/cr_p11/artifacts/failed_art/download",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_fail_dl.status_code == 409
        assert r_fail_dl.get_json()["error"] == "artifact_not_passed"

        # 3. P2-7: 篡改磁盘文件后下载 -> 409，只记 DENY/rejected，不记 ALLOW/download
        out_file.write_bytes(b'{"sku":"EVIL"}\n')
        r_tamper = client.get(
            "/api/v1/runs/cr_p11/artifacts/passed_art/download",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert r_tamper.status_code == 409
        assert r_tamper.get_json()["error"] == "artifact_digest_mismatch"

        with console_engine.connect() as conn:
            dl_audits = conn.execute(
                sa.select(audit_log).where(
                    audit_log.c.object_id == "cr_p11",
                    audit_log.c.action == "artifact.download",
                )
            ).all()
            assert len(dl_audits) == 1
            assert dl_audits[0].decision == "DENY"
            assert dl_audits[0].reason == "artifact_digest_mismatch"
            assert dl_audits[0].result == "rejected"
    finally:
        proxy.stop()


# ---------------------------------------------------------------------------
# WP29: P1-3, P1-4, P2-2, P2-3, P2-4
# ---------------------------------------------------------------------------


def test_p1_3_p1_4_p2_2_p2_3_redis_hash_session_store_invariants():
    """P1-3/P1-4/P2-2/P2-3: 人工风控阻断租约与提交、无条件标记清租约、加密空记录可读、保留空数组类型、坏数据截断异常链。"""
    fake_redis = _AtomicLuaFakeRedis()
    xor_key = 0x3C
    enc = lambda b: bytes(x ^ xor_key for x in b)
    dec = lambda b: bytes(x ^ xor_key for x in b)
    now_box = [5000.0]

    # 1. P1-4: 启用信封加密时对未初始化会话调用 flag_manual_intervention -> fetch() 正常返回
    enc_store = RedisCasSessionStore(
        fake_redis, clock=lambda: now_box[0], encrypt_state=enc, decrypt_state=dec
    )
    assert enc_store.flag_manual_intervention("cold_ref", "captcha_required") is True
    rec_cold = enc_store.fetch("cold_ref")
    assert rec_cold is not None
    assert rec_cold.requires_manual_intervention is True
    assert rec_cold.manual_reason == "captcha_required"
    assert rec_cold.state == {}

    # 2. P1-3: 已被人工标记的会话，try_acquire_refresh_lease 与 commit_refresh 均必须拒绝
    assert enc_store.try_acquire_refresh_lease("cold_ref", "w1", 0, 30.0) is False

    # 3. P1-3 + P2-2: 刷新进行中（持租约）被无条件 flag_manual_intervention -> 立即清除租约、阻断 commit_refresh，且保留空数组 []
    plain_store = RedisCasSessionStore(fake_redis, clock=lambda: now_box[0])
    assert plain_store.try_acquire_refresh_lease("pool_arr", "owner_a", 0, 30.0) is True
    v1 = plain_store.commit_refresh(
        "pool_arr", "owner_a", 0, {"cookies": [], "origins": []}, now_box[0] + 60.0
    )
    assert v1 is not None and v1.version == 1

    # 下一轮刷新者取得租约
    assert plain_store.try_acquire_refresh_lease("pool_arr", "owner_b", 1, 30.0) is True
    # 运维侧无条件标记人工介入 -> 必须清掉 owner_b 的租约
    assert plain_store.flag_manual_intervention("pool_arr", "risk_alert") is True
    assert plain_store._keys("pool_arr")[1] not in fake_redis.strings
    # 正在途中的 owner_b 提交刷新必须失败
    assert (
        plain_store.commit_refresh(
            "pool_arr", "owner_b", 1, {"cookies": [{"name": "bypass"}]}, now_box[0] + 600.0
        )
        is None
    )
    # 读回记录时 origins / cookies 仍是空 list，未被 Lua cjson 损坏为 dict
    fetched = plain_store.fetch("pool_arr")
    assert fetched is not None
    assert fetched.requires_manual_intervention is True
    assert fetched.state == {"cookies": [], "origins": []}
    assert isinstance(fetched.state["origins"], list)

    # 4. P2-3: 损坏的 UTF-8 / 加密回调异常 均封装为 SessionError(session_store_corrupted) 且无 __cause__
    rec_key, _ = plain_store._keys("bad_utf8")
    fake_redis.hashes[rec_key] = {
        b"version": b"1",
        b"expires_at": b"9999.0",
        b"state_json": b"\xff\xfe\xfd",
    }
    with pytest.raises(SessionError) as err1:
        plain_store.fetch("bad_utf8")
    assert err1.value.error_code == "session_store_corrupted"
    assert err1.value.__cause__ is None

    def _boom_encrypt(_b: bytes) -> bytes:
        raise RuntimeError("KMS leaked SECRET_TOKEN_123")

    bad_enc_store = RedisCasSessionStore(
        fake_redis, encrypt_state=_boom_encrypt, decrypt_state=dec
    )
    with pytest.raises(SessionError) as err2:
        bad_enc_store._encode_state_json({"cookie": "SECRET_COOKIE_ABC"})
    assert err2.value.error_code == "session_store_corrupted"
    assert "SECRET_TOKEN_123" not in str(err2.value)
    assert "SECRET_COOKIE_ABC" not in str(err2.value)
    assert err2.value.__cause__ is None


def test_p2_4_browser_session_origin_normalization_non_clobber_and_close_on_error():
    """P2-4: origin 大小写与默认端口归一化、init script 不覆写运行期键且 ASCII 转义、异常自动 close context。"""
    assert _normalize_origin("HTTPS://Shop.Example.COM:443/") == "https://shop.example.com"
    assert _normalize_origin("http://API.Example.com:80") == "http://api.example.com"
    assert _normalize_origin("https://shop.example.com:8443") == "https://shop.example.com:8443"
    assert _normalize_origin("https://shop.example.com:99999") is None
    assert _normalize_origin("https://user:pass@shop.example.com") is None
    assert _normalize_origin("https://shop.example.com/path") is None

    js = build_session_storage_init_script(
        {
            "HTTPS://Shop.Example.COM:443": {"csrf": "v1\u2028line"},
            "javascript:alert(1)": {"x": "y"},
        }
    )
    assert '"https://shop.example.com"' in js
    assert "javascript:alert(1)" not in js
    assert "\\u2028" in js
    assert "\u2028" not in js
    assert "window.sessionStorage.getItem(_k)===null" in js

    closed = []

    class _Ctx:
        def add_init_script(self, _s):
            pass

        def close(self):
            closed.append(True)

    class _Browser:
        def new_context(self, **_kw):
            return _Ctx()

    rec = SessionRecord(ref="r", version=1, expires_at=9999999999.0, state={})
    with pytest.raises(RuntimeError, match="custom_boom"):
        open_restored_browser_context(
            _Browser(),
            rec,
            restore_strategy="custom",
            custom_restorer=lambda _c, _r: (_ for _ in ()).throw(RuntimeError("custom_boom")),
        )
    assert closed == [True]


# ---------------------------------------------------------------------------
# WP28: P1-5, P2-5
# ---------------------------------------------------------------------------


def test_p1_5_and_p2_5_lazy_v2_sink_chaining_redaction_race_and_custom_sanitization():
    """P1-5 & P2-5: 真实 Spider 懒构建 _v2_hook_event_sink 不丢不重计数、错误脱敏、start/finish 无线程泄漏、custom 清洗。"""
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p_v2", control_run_id="r_v2"), stream=buf)
    orig_received: list[str] = []

    class _LazySpiderLike:
        """模拟真实 strider.Spider：构造时无 context/executor，仅保存 _v2_hook_event_sink。"""

        def __init__(self) -> None:
            self.context = None
            self.executor = None
            self._v2_hook_event_sink = lambda ev: orig_received.append(ev.event_id)
            self.result = SimpleNamespace(succeeded=3, failed=0, dead=0, uncertain=0, missing_evidence=[])

        def run_blocking(self) -> None:
            # 模拟 _ensure_runtime_adapter 懒构建 RuntimeContext 并传入 self._v2_hook_event_sink
            self.context = SimpleNamespace(_hook_event_sink=self._v2_hook_event_sink)
            self.executor = SimpleNamespace(
                context=self.context,
                stats=lambda: RuntimeStats(
                    status="running",
                    worker_count=1,
                    alive_workers=1,
                    idle_workers=0,
                    seeding_done=True,
                    seeded_count=3,
                    succeeded=3,
                    failed=0,
                    stale=0,
                    uncertain=0,
                    queue=QueueStats(ready=0),
                ),
            )
            # 先触发一次 collect_metrics，验证即使 context 已具象化也不会二次包裹导致双倍计数
            self._telemetry_bridge.collect_metrics()
            self.context._hook_event_sink(
                HookEvent(
                    event_id="ev_ok_1",
                    run_id="r_v2",
                    request_id="req1",
                    parser_name="p_lazy",
                    hook_type="parse_callback",
                    status="succeeded",
                    timestamp=time.time(),
                    details={"duration_ms": 11.0, "items": 2},
                )
            )
            self.context._hook_event_sink(
                HookEvent(
                    event_id="ev_err_secret",
                    run_id="r_v2",
                    request_id="req2",
                    parser_name="p_lazy",
                    hook_type="parse_callback",
                    status="failed",
                    timestamp=time.time(),
                    error=(
                        "Header leak Cookie: sid=AAA; auth=SECRET_COOKIE_2 "
                        "Authorization: Bearer JWT_SECRET_99 "
                        "-----BEGIN RSA PRIVATE KEY-----\nPRIVATE_BODY_XYZ\n-----END RSA PRIVATE KEY-----"
                    ),
                )
            )

    w = _LazySpiderLike()
    attach_runtime_telemetry(
        w,
        emitter=emitter,
        interval_sec=0.5,
        custom_provider=lambda: {
            "valid_metric": 42,
            "api_token": 999,
            "bad key!": 1,
            "nan_val": float("nan"),
            "neg_val": -3,
        },
    )
    w.run_blocking()

    assert orig_received == ["ev_ok_1", "ev_err_secret"]
    raw_out = buf.getvalue()
    assert "SECRET_COOKIE_2" not in raw_out
    assert "JWT_SECRET_99" not in raw_out
    assert "PRIVATE_BODY_XYZ" not in raw_out

    metrics = [
        json.loads(line[len("strider.metric.json ") :])
        for line in raw_out.splitlines()
        if line.startswith("strider.metric.json ")
    ]
    assert metrics
    last = metrics[-1]
    # 严格只计 1 次，绝不双倍计数
    assert last["parsers"]["p_lazy"]["succeeded"] == 1
    assert last["parsers"]["p_lazy"]["errors"] == 1
    assert last["parsers"]["p_lazy"]["items"] == 2
    assert last["custom"] == {"valid_metric": 42}

    # 验证 start() 前调用 finish() 不会泄漏采样线程，且重复 attach_logger 不会泄漏 handler
    buf2 = io.StringIO()
    em2 = TelemetryEmitter(TelemetryIdentity(project="p_v2", control_run_id="r_race"), stream=buf2)
    w2 = _LazySpiderLike()
    attach_runtime_telemetry(w2, emitter=em2, interval_sec=0.05)
    bridge2 = w2._telemetry_bridge
    bridge2.finish()
    bridge2.start()
    assert bridge2._sampler is None

    lname = "test.p25.repeat_attach"
    bridge2.attach_logger(lname)
    bridge2.attach_logger(lname)
    assert len(logging.getLogger(lname).handlers) == 1
    bridge2.detach()
    assert len(logging.getLogger(lname).handlers) == 0


# ---------------------------------------------------------------------------
# WP30: P2-1
# ---------------------------------------------------------------------------


def test_p2_1_stage_alert_no_premature_resolve_on_stale_snapshot_or_missing_telemetry(console_engine):
    """P2-1: 运行中快照、遥测不可用/未接入、未观测写入计数、跨代 execution_id 均不得误消警。"""
    with console_engine.begin() as conn:
        _, jid, op_sess = _seed_docker_checkpoint_env(conn)

    def _node_report_ok(dep, ident, node_id):
        return {
            "namespace": publications.node_namespace("ns_cp_e2e", node_id),
            "capacity": 4,
            "labels": [],
            "observed_at": "2026-12-17T00:00:00Z",
            "checks": {},
        }

    with patch.object(publications, "live", return_value=True), patch.object(
        triggers, "live", return_value=True
    ), patch.object(
        publications, "node_report", side_effect=_node_report_ok
    ), patch.object(publications, "node_checks", return_value=None):
        run1 = triggers.submit(console_engine, op_sess, jid, "p21-r1", {})["crawl_run_id"]

    now = datetime.now(UTC).replace(tzinfo=None)
    with console_engine.begin() as conn:
        w1 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run1)).one()
        conn.execute(
            execution.update()
            .where(execution.c.id == w1.id)
            .values(owner_epoch=1, control_status="succeeded", exit_status="VERIFIED", exit_code=0)
        )
        # 先触发全部三类活跃阶段告警
        alerts.sync_script_stage_alerts(
            conn,
            run_id=run1,
            rbm_values={
                "spider_kind": "PythonScript",
                "is_dry_run": False,
                "control_status": "succeeded",
                "telemetry_completeness": "complete",
                "script_processed": 10,
                "script_written": 0,
                "custom_metrics": {"session_manual_intervention": 1, "node_helper_failures": 1},
            },
            checked_at=now,
            sampled_execution_id=w1.id,
        )

        # 1. rbm_values 仍是 running 快照 -> 不得误消警
        v_running = alerts.sync_script_stage_alerts(
            conn,
            run_id=run1,
            rbm_values={
                "spider_kind": "PythonScript",
                "is_dry_run": False,
                "control_status": "running",
                "telemetry_completeness": "complete",
                "script_processed": 10,
                "script_written": 10,
                "custom_metrics": {},
            },
            checked_at=now,
            sampled_execution_id=w1.id,
        )
        assert v_running == {}

        # 2. telemetry_completeness = not_instrumented / unavailable -> 不得误消警
        for comp in ("not_instrumented", "unavailable"):
            v_no_tel = alerts.sync_script_stage_alerts(
                conn,
                run_id=run1,
                rbm_values={
                    "spider_kind": "PythonScript",
                    "is_dry_run": False,
                    "control_status": "succeeded",
                    "telemetry_completeness": comp,
                    "script_processed": None,
                    "script_written": None,
                    "custom_metrics": None,
                },
                checked_at=now,
                sampled_execution_id=w1.id,
            )
            assert v_no_tel == {}

        # 3. sampled_execution_id 与当前活跃 execution 不一致 -> 直接跳过
        v_mismatch = alerts.sync_script_stage_alerts(
            conn,
            run_id=run1,
            rbm_values={
                "spider_kind": "PythonScript",
                "is_dry_run": False,
                "control_status": "succeeded",
                "telemetry_completeness": "complete",
                "script_processed": 10,
                "script_written": 10,
                "custom_metrics": {},
            },
            checked_at=now,
            sampled_execution_id="exec_stale_other",
        )
        assert v_mismatch == {}

        # 4. complete 遥测但 processed/written 均为 None -> 不能误消 silent_zero_write
        v_partial = alerts.sync_script_stage_alerts(
            conn,
            run_id=run1,
            rbm_values={
                "spider_kind": "PythonScript",
                "is_dry_run": False,
                "control_status": "succeeded",
                "telemetry_completeness": "complete",
                "script_processed": None,
                "script_written": None,
                "custom_metrics": {},
            },
            checked_at=now,
            sampled_execution_id=w1.id,
        )
        assert "silent_zero_write" not in v_partial

        conds = conn.scalar(
            sa.select(alert_state.c.conditions).where(
                alert_state.c.job_id == jid, alert_state.c.environment == "prod"
            )
        )
        assert conds["silent_zero_write"]["active"] is True


# ---------------------------------------------------------------------------
# WP32: P1-6, P3-2
# ---------------------------------------------------------------------------


def test_p1_6_and_p3_2_verify_e2e_live_mysql_env_split_and_password_redaction():
    """P1-6 & P3-2: _check_migrations 通过 CONSOLE_MYSQL_* 环境变量调用子脚本，不传 --mysql-url 且失败不泄密。"""
    mod = _load_verify_e2e_module()
    calls: list[tuple[list[str], dict[str, str] | None]] = []

    def _fake_run(cmd, *, env=None, timeout=90):
        calls.append((list(cmd), env))
        if "--check-sql-offline" in cmd:
            return 0, "ok", ""
        return 1, "", "OperationalError connecting mysql+pymysql://admin:S3cr3tPass!@127.0.0.1:3307/strider_test"

    with patch.object(mod, "_run_subprocess", side_effect=_fake_run):
        with pytest.raises(RuntimeError) as exc_info:
            mod._check_migrations("mysql+pymysql://admin:S3cr3tPass!@127.0.0.1:3307/strider_test")

    assert len(calls) == 2
    live_cmd, live_env = calls[1]
    assert "--mysql-url" not in live_cmd
    assert live_env is not None
    assert live_env["CONSOLE_MYSQL_HOST"] == "127.0.0.1"
    assert live_env["CONSOLE_MYSQL_PORT"] == "3307"
    assert live_env["CONSOLE_MYSQL_USER"] == "admin"
    assert live_env["CONSOLE_MYSQL_PASSWORD"] == "S3cr3tPass!"
    assert live_env["CONSOLE_MYSQL_DATABASE"] == "strider_test"
    assert "S3cr3tPass!" not in str(exc_info.value)
