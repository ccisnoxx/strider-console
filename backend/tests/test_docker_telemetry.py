"""P2 #5 回归测试：Docker 日志与结构化指标采集、脱敏规则、非阻塞容错、受控节点代理与后端能力暴露。"""

import json
import io
import os
import threading
import time
import urllib.parse
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.api import create_app
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    trigger_record,
)
from strider_console.services import access, logs


def test_docker_worker_mounts_secret_provider_metadata_and_value_directory_read_only(tmp_path):
    metadata = tmp_path / "secret-metadata.json"
    metadata.write_text("{}", encoding="utf-8")
    values = tmp_path / "secret-values"
    values.mkdir()
    captured = {}

    backend = DockerLoggingBackend(
        "strider-worker:test",
        tmp_path / "logs",
        node_id="node_secret_mounts",
        log_stream_factory=lambda _ref: (io.BytesIO(), io.BytesIO()),
        secret_provider_mounts=(
            (str(metadata), "/run/strider-secrets/metadata.json"),
            (str(values), "/run/strider-secrets/values"),
        ),
    )

    def _spawn(**kwargs):
        captured["extra_run_args"] = backend.extra_run_args
        return SimpleNamespace(execution_ref="docker:cid_secret_mounts")

    with patch("strider.control.DockerExecutionBackend.spawn", side_effect=_spawn):
        backend.spawn(
            run_id="run_" + "a" * 32,
            owner_epoch=1,
            target="secret.worker:run",
            bootstrap_envelope={},
            activation_token="tok",
            activation_timeout_seconds=10.0,
            env={},
        )

    assert captured["extra_run_args"] == (
        "--mount",
        f"type=bind,src={metadata},dst=/run/strider-secrets/metadata.json,readonly",
        "--mount",
        f"type=bind,src={values},dst=/run/strider-secrets/values,readonly",
    )
    assert backend.flush(timeout=3.0) is True


def test_docker_logging_backend_collects_structured_events_metrics_and_redacts_secrets(tmp_path):
    log_root = tmp_path / "logs"
    run_id = "run_" + "a" * 32
    exec_id = "exec_" + "b" * 32

    stdout_r, stdout_w = os.pipe()
    stderr_r, stderr_w = os.pipe()

    def _stream_factory(_container_ref):
        return os.fdopen(stdout_r, "rb"), os.fdopen(stderr_r, "rb")

    backend = DockerLoggingBackend(
        "strider-worker:test",
        log_root,
        node_id="node_1",
        log_stream_factory=_stream_factory,
    )
    fake_spawn = SimpleNamespace(execution_ref="docker:cid_test_001")
    with patch("strider.control.DockerExecutionBackend.spawn", return_value=fake_spawn):
        res = backend.spawn(
            run_id=run_id,
            owner_epoch=1,
            target="books.workers:build",
            bootstrap_envelope={},
            activation_token="tok",
            activation_timeout_seconds=10.0,
            env={},
        )
    assert res is fake_spawn

    with os.fdopen(stdout_w, "wb") as out_w, os.fdopen(stderr_w, "wb") as err_w:
        out_w.write(
            (
                'strider.event {"level":"INFO","event":"page.parsed","component":"parser",'
                '"message":"loaded https://user:supersecret@db.internal/x Bearer eyJhbGciOiJIUzI1NiJ9.abc",'
                '"fields":{"items":12,"shard":"s1","password":"leak","api_token":"secret123"}}\n'
            ).encode("utf-8")
        )
        out_w.write(
            (
                'strider.metric.json {"sample":1,"succeeded":10,"failed":2,"ready":5,'
                '"processing":1,"custom":{"pages_per_min":42,"secret_key":999}}\n'
            ).encode("utf-8")
        )
        out_w.write(
            'strider.metric.json {"sample":3,"succeeded":15,"failed":3,"ready":0}\n'.encode("utf-8")
        )
        out_w.write(b"strider.metrics.end 3\n")
        err_w.write(b"plain raw stderr with secret=12345\n")

    assert backend.flush(timeout=3.0) is True

    page = logs.serve_node_logs(
        log_root,
        control_run_id=run_id,
        execution_id=exec_id,
        owner_epoch=1,
        cursor=None,
        limit=50,
        node_id="node_1",
    )
    assert page["closed"] is True
    events = page["events"]

    structured_log = next(e for e in events if e["type"] == "log" and e.get("event") == "page.parsed")
    assert structured_log["level"] == "INFO"
    assert structured_log["component"] == "parser"
    assert "supersecret" not in structured_log["message"]
    assert "eyJhbGciOi" not in structured_log["message"]
    assert structured_log["fields"] == {"items": 12, "shard": "s1"}
    assert structured_log["owner_epoch"] == 1
    assert isinstance(structured_log["seq"], int) and structured_log["seq"] >= 1

    plain_err = next(e for e in events if e["type"] == "log" and e.get("stream") == "stderr")
    assert plain_err["message"] == "[redacted]"

    metrics = [e for e in events if e["type"] == "metric"]
    assert len(metrics) == 2
    assert metrics[0]["sample"] == 1
    assert metrics[0]["custom"] == {"pages_per_min": 42}
    assert abs(metrics[0]["success_ratio"] - (10 / 12)) < 1e-6

    missing_gap = next(e for e in events if e["type"] == "gap" and e["reason"] == "metrics_missing")
    assert missing_gap["count"] == 1


def test_docker_logging_collector_failure_never_blocks_worker_spawn(tmp_path):
    log_root = tmp_path / "logs"
    run_id = "run_" + "c" * 32
    exec_id = "exec_" + "d" * 32

    def _failing_stream(_container_ref):
        raise RuntimeError("docker daemon log stream unavailable")

    backend = DockerLoggingBackend(
        "strider-worker:test",
        log_root,
        node_id="node_err",
        log_stream_factory=_failing_stream,
    )
    fake_spawn = SimpleNamespace(execution_ref="docker:cid_err_001")
    with patch("strider.control.DockerExecutionBackend.spawn", return_value=fake_spawn):
        res = backend.spawn(
            run_id=run_id,
            owner_epoch=1,
            target="books.workers:build",
            bootstrap_envelope={},
            activation_token="tok",
            activation_timeout_seconds=10.0,
            env={},
        )
    assert res is fake_spawn
    assert backend.flush(timeout=2.0) is True

    page = logs.serve_node_logs(
        log_root,
        control_run_id=run_id,
        execution_id=exec_id,
        owner_epoch=1,
        cursor=None,
        limit=20,
        node_id="node_err",
    )
    assert any(e["type"] == "gap" and e["reason"] == "collector_interrupted" for e in page["events"])


def test_docker_logging_nonzero_exit_records_interrupted_gap_not_sealed_end(tmp_path):
    """docker logs 非零退出时绝不能写入正常封口 end，必须记录 collector_interrupted 缺口、保留游标并区分 CLI 诊断。"""
    log_root = tmp_path / "logs"

    class _FakeProc:
        def __init__(self, rc: int):
            self.returncode = rc

        def wait(self, timeout=None):
            return self.returncode

        def poll(self):
            return self.returncode

        def terminate(self):
            pass

    # 1. 非零退出（日志驱动不支持读取 / daemon 错误）-> closed=False、有 collector_interrupted 缺口、保留游标且分离 CLI 诊断
    run_fail = "run_" + "e" * 32
    exec_fail = "exec_" + "f" * 32
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()

    backend_fail = DockerLoggingBackend(
        "strider-worker:test",
        log_root,
        node_id="node_fail",
        log_stream_factory=lambda _ref: (_FakeProc(1), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")),
    )
    with patch("strider.control.DockerExecutionBackend.spawn", return_value=SimpleNamespace(execution_ref="docker:cid_fail")):
        backend_fail.spawn(
            run_id=run_fail,
            owner_epoch=1,
            target="demo:build",
            bootstrap_envelope={},
            activation_token="t",
            activation_timeout_seconds=10.0,
            env={},
        )
    with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb") as ew:
        ow.write(b'strider.event {"level":"INFO","event":"boot","message":"worker booted"}\n')
        ew.write(b"Error response from daemon: configured logging driver does not support reading\n")
    assert backend_fail.flush(timeout=3.0) is True

    page_fail = logs.serve_node_logs(
        log_root,
        control_run_id=run_fail,
        execution_id=exec_fail,
        owner_epoch=1,
        cursor=None,
        limit=50,
        node_id="node_fail",
    )
    assert page_fail["closed"] is False
    assert page_fail["gap"] == "collector_interrupted"
    assert page_fail["next_cursor"] is not None
    assert not any(e["type"] == "end" for e in page_fail["events"])
    gap_ev = next(e for e in page_fail["events"] if e["type"] == "gap" and e["reason"] == "collector_interrupted")
    assert gap_ev["source"] == "docker_logs"
    assert gap_ev["exit_code"] == 1
    diag_ev = next(e for e in page_fail["events"] if e["type"] == "log" and e.get("stream") == "collector")
    assert diag_ev["source"] == "docker_cli"
    assert "logging driver" in diag_ev["message"]

    # 2. 退出码为 0 时仍正常封口（closed=True，无 gap，含 end）
    run_ok = "run_" + "9" * 32
    exec_ok = "exec_" + "8" * 32
    ok_out_r, ok_out_w = os.pipe()
    ok_err_r, ok_err_w = os.pipe()
    backend_ok = DockerLoggingBackend(
        "strider-worker:test",
        log_root,
        node_id="node_ok",
        log_stream_factory=lambda _ref: (_FakeProc(0), os.fdopen(ok_out_r, "rb"), os.fdopen(ok_err_r, "rb")),
    )
    with patch("strider.control.DockerExecutionBackend.spawn", return_value=SimpleNamespace(execution_ref="docker:cid_ok")):
        backend_ok.spawn(
            run_id=run_ok,
            owner_epoch=1,
            target="demo:build",
            bootstrap_envelope={},
            activation_token="t",
            activation_timeout_seconds=10.0,
            env={},
        )
    with os.fdopen(ok_out_w, "wb") as ow, os.fdopen(ok_err_w, "wb") as ew:
        ow.write(b'strider.event {"level":"INFO","event":"done","message":"clean exit"}\n')
    assert backend_ok.flush(timeout=3.0) is True

    page_ok = logs.serve_node_logs(
        log_root,
        control_run_id=run_ok,
        execution_id=exec_ok,
        owner_epoch=1,
        cursor=None,
        limit=50,
        node_id="node_ok",
    )
    assert page_ok["closed"] is True
    assert "gap" not in page_ok
    assert page_ok["events"][-1]["type"] == "end"


def test_docker_node_proxy_routing_capabilities_and_revocation(console_engine, tmp_path, monkeypatch):
    node_root = tmp_path / "node_logs"
    run_id = "cr_" + "1" * 32
    exec_id = "exec_" + "2" * 32
    ctrl_id = "run_" + "3" * 32

    # 1. 在节点侧写入真实 Docker 日志与指标段
    stdout_r, stdout_w = os.pipe()
    stderr_r, stderr_w = os.pipe()
    backend = DockerLoggingBackend(
        "strider-worker:test",
        node_root,
        node_id="node_a",
        log_stream_factory=lambda _ref: (os.fdopen(stdout_r, "rb"), os.fdopen(stderr_r, "rb")),
    )
    with patch("strider.control.DockerExecutionBackend.spawn", return_value=SimpleNamespace(execution_ref="docker:c1")):
        backend.spawn(
            run_id=ctrl_id,
            owner_epoch=1,
            target="demo:build",
            bootstrap_envelope={},
            activation_token="t",
            activation_timeout_seconds=10.0,
            env={},
        )
    with os.fdopen(stdout_w, "wb") as ow, os.fdopen(stderr_w, "wb") as ew:
        ow.write(b'strider.event {"level":"INFO","event":"job.start","message":"started"}\n')
        ow.write(b'strider.metric.json {"sample":1,"succeeded":5,"failed":0,"ready":2}\n')
        ow.write(b"strider.metrics.end 1\n")
    assert backend.flush(timeout=3.0) is True

    # 2. 启动受控节点代理 HTTP 服务（要求 Bearer 校验）
    proxy_token = "node-secret-token-123"

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get("Authorization") != f"Bearer {proxy_token}":
                self.send_response(401)
                self.end_headers()
                return
            parsed = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            try:
                data = logs.serve_node_logs(
                    node_root,
                    control_run_id=qs["control_run_id"][0],
                    execution_id=qs["execution_id"][0],
                    owner_epoch=int(qs["owner_epoch"][0]),
                    cursor=qs.get("cursor", [None])[0],
                    limit=int(qs.get("limit", ["100"])[0]),
                    node_id="node_a",
                )
            except logs.InvalidCursor:
                self.send_response(400)
                self.end_headers()
                return
            body = json.dumps(data).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()

    try:
        # 3. 写入最小 Docker 运行快照与操作人会话
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="dockp", repository="https://example.com/dockp.git"))
            admin_uid = access.create_account(conn, "adm_dock", "AdminPass_12345678!", [("dockp", "prod")])
            op_uid = access.create_account(conn, "op_dock", "OperPass_123456789!")
            adm_tok = access.login(conn, "adm_dock", "AdminPass_12345678!")["access_token"]
            adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
            access.set_role(conn, adm_sess, "dockp", "prod", op_uid, "operator")
            op_tok = access.login(conn, "op_dock", "OperPass_123456789!")["access_token"]
            op_sess = access.authenticate(conn, f"Bearer {op_tok}", "run.read")

            conn.execute(
                release.insert().values(
                    id="rel_d1",
                    project_id="dockp",
                    git_sha="1" * 40,
                    image_digest="sha256:" + "1" * 64,
                    lock_digest="sha256:" + "1" * 64,
                    manifest="apiVersion: strider.console/v1",
                    registry={"s": "m:f"},
                    framework_version="1.0.0a2+st402.1",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id="dep_d1",
                    project_id="dockp",
                    release_id="rel_d1",
                    environment="prod",
                    pool="default",
                    control_ref="ctrl_d",
                    namespace="dockp:prod:rel_d1:default:dep_d1",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={"ready": True, "backend": "docker"},
                )
            )
            conn.execute(
                job.insert().values(
                    id="job_d1",
                    project_id="dockp",
                    deployment_id="dep_d1",
                    revision=1,
                    entry="s",
                    parameters={},
                    mutex_rules=[],
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )
            snap = {
                "project_id": "dockp",
                "job_id": "job_d1",
                "job_revision": 1,
                "entry": "s",
                "spider_kind": "Spider",
                "parameters": {},
                "resource_keys": [],
                "acceptance_rules": {},
                "recovery_mode": "none",
                "release": {
                    "id": "rel_d1",
                    "git_sha": "1" * 40,
                    "image_digest": "sha256:" + "1" * 64,
                    "framework_version": "1.0.0a2+st402.1",
                },
                "deployment": {
                    "id": "dep_d1",
                    "environment": "prod",
                    "pool": "default",
                    "backend": "docker",
                    "control_ref": "ctrl_d",
                    "namespace": "dockp:prod:rel_d1:default:dep_d1:node:node_a",
                    "config_revision": "c1",
                    "binding_revision": "b1",
                    "node": {"id": "node_a", "slot": 0, "capacity": 2},
                },
                "trigger_id": "tr_d1",
                "crawl_run_id": run_id,
                "runtime_run_id": ctrl_id,
                "execution_id": exec_id,
                "control_run_id": ctrl_id,
            }
            conn.execute(
                trigger_record.insert().values(
                    id="tr_d1",
                    job_id="job_d1",
                    trigger_key="k1",
                    source="manual",
                    caller=op_uid,
                    request_digest="d" * 64,
                    decision="ACCEPTED",
                    response={"crawl_run_id": run_id},
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id=run_id, trigger_id="tr_d1", runtime_run_id=ctrl_id, snapshot=snap
                )
            )
            conn.execute(
                execution.insert().values(
                    id=exec_id,
                    crawl_run_id=run_id,
                    control_run_id=ctrl_id,
                    role="worker",
                    slot=0,
                    attempt=1,
                    control_ref="ctrl_d",
                    namespace=snap["deployment"]["namespace"],
                    desired_state="RUN",
                    control_status="running",
                    owner_epoch=1,
                    observed_at=datetime.now(UTC).replace(tzinfo=None),
                )
            )
            conn.execute(
                dispatch_outbox.insert().values(
                    id="st_d1",
                    execution_id=exec_id,
                    action="START",
                    request_digest="d" * 64,
                    phase="CONFIRMED",
                )
            )

        headers = {"Authorization": f"Bearer {op_tok}"}

        # 4a. 未配置中央存储与节点代理：详情明确返回 remote_logs_unconfigured，接口返回 503
        monkeypatch.delenv("CONSOLE_LOG_ROOT", raising=False)
        monkeypatch.delenv("CONSOLE_NODE_LOG_PROXIES", raising=False)
        with patch("strider_console.api.platform_engine", return_value=console_engine):
            app_unconf = create_app()
        client_unconf = app_unconf.test_client()
        det = client_unconf.get(f"/api/v1/runs/{run_id}", headers=headers).get_json()
        assert det["capabilities"]["execution_backend"] == "docker"
        assert det["capabilities"]["logs"] == {
            "available": False,
            "mode": "unconfigured",
            "reason": "remote_logs_unconfigured",
        }
        r503 = client_unconf.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1", headers=headers
        )
        assert r503.status_code == 503 and r503.get_json() == {"error": "remote_logs_unconfigured"}

        # 4b. 接入受控节点代理：详情显示 node_proxy，日志与指标分页及无效游标行为完全一致
        proxies_json = json.dumps({"node_a": {"base_url": f"http://127.0.0.1:{port}", "token": proxy_token}})
        monkeypatch.setenv("CONSOLE_NODE_LOG_PROXIES", proxies_json)
        with patch("strider_console.api.platform_engine", return_value=console_engine):
            app_proxy = create_app()
        client = app_proxy.test_client()

        det2 = client.get(f"/api/v1/runs/{run_id}", headers=headers).get_json()
        assert det2["capabilities"]["logs"] == {"available": True, "mode": "node_proxy", "reason": None}

        # 分页 limit=1 走完全部事件（log + metric + end）
        collected = []
        cursor = None
        for _ in range(10):
            q = f"execution_id={exec_id}&owner_epoch=1&limit=1" + (f"&cursor={cursor}" if cursor else "")
            resp = client.get(f"/api/v1/runs/{run_id}/logs?{q}", headers=headers)
            assert resp.status_code == 200
            data = resp.get_json()
            collected.extend(data["events"])
            cursor = data["next_cursor"]
            if data["closed"]:
                break
        assert any(e["type"] == "log" and e.get("event") == "job.start" for e in collected)
        assert any(e["type"] == "metric" and e["succeeded"] == 5 for e in collected)

        # 指标接口过滤仅返回 metric/gap/end
        m_resp = client.get(
            f"/api/v1/runs/{run_id}/metrics?execution_id={exec_id}&owner_epoch=1", headers=headers
        )
        assert m_resp.status_code == 200
        assert all(e["type"] in ("metric", "gap", "end") for e in m_resp.get_json()["events"])

        # 非法游标返回 400
        bad = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1&cursor=bad",
            headers=headers,
        )
        assert bad.status_code == 400

        # 撤权/登出后立即返回 401
        with console_engine.begin() as conn:
            access.logout(conn, op_sess)
        revoked = client.get(
            f"/api/v1/runs/{run_id}/logs?execution_id={exec_id}&owner_epoch=1", headers=headers
        )
        assert revoked.status_code == 401
    finally:
        server.shutdown()
