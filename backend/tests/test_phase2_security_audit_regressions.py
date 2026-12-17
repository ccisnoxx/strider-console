"""RFC-002 Phase 2 安全与回归审计（P0–P2）定向回归测试。"""

from __future__ import annotations

import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
from importlib.metadata import version
from types import ModuleType, SimpleNamespace

import pytest

from strider_console.adapters.strider import output, readiness
from strider_console.manifest import (
    ArtifactSpec,
    ManifestError,
    parse_manifest,
)
from strider_console.node_agent import NodeLogProxyServer
from strider_console.runners.bundler import generate_script_entries_source
from strider_console.services import artifact_verifier, publications
from strider_console.services.publications import Rejected
from strider_console.telemetry import TelemetryEmitter

FW = version("strider")


def test_p0_fifo_does_not_hang_and_intermediate_dir_symlink_blocked(tmp_path):
    """P0 #1: FIFO 不得阻塞核验线程；多级中间目录 symlink 必须通过 dir_fd 阻断。"""
    run_dir = tmp_path / "run_fifo"
    run_dir.mkdir()
    fifo_path = run_dir / "pipe.jsonl"
    os.mkfifo(fifo_path)

    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.jsonl").write_text('{"id":1}\n', encoding="utf-8")
    os.symlink(outside, run_dir / "sub")

    contract = {
        "schema_version": 1,
        "adapter": "script.artifact_check",
        "artifacts": [
            {
                "id": "fifo_out",
                "resolved_relative_path": "pipe.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 1024,
            },
            {
                "id": "sym_dir",
                "resolved_relative_path": "sub/secret.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 1024,
            },
        ],
    }

    t0 = time.monotonic()
    report = artifact_verifier.verify_run_artifacts(run_dir, contract, time_budget_sec=2.0)
    elapsed = time.monotonic() - t0
    assert elapsed < 1.0
    by_id = {item["id"]: item for item in report["artifacts"]}
    assert by_id["fifo_out"]["status"] == "failed"
    assert by_id["fifo_out"]["error_code"] == "not_regular_file"
    assert by_id["sym_dir"]["status"] == "failed"
    assert by_id["sym_dir"]["error_code"] == "path_escape"


def test_p1_parquet_uses_open_fd_and_scans_when_stats_missing(tmp_path, monkeypatch):
    """P1 #2: Parquet 必须复用已打开 fd（非按路径重开），且列统计缺失时 fail-closed 扫描空值。"""
    run_dir = tmp_path / "run_pq"
    run_dir.mkdir()
    pq_file = run_dir / "data.parquet"
    pq_file.write_bytes(b"PAR1fake_parquet_payloadPAR1")

    seen_sources: list[object] = []

    class _FakeColMeta:
        def __init__(self, stats):
            self.statistics = stats

    class _FakeRowGroup:
        def __init__(self, stats):
            self._stats = stats

        def column(self, _idx):
            return _FakeColMeta(self._stats)

    class _FakeMeta:
        num_rows = 3
        num_row_groups = 1

        def row_group(self, _idx):
            # 模拟 write_statistics=False 导致 statistics=None
            return _FakeRowGroup(None)

    class _FakeColumn:
        null_count = 2

    class _FakeTable:
        def column(self, _idx):
            return _FakeColumn()

    class _FakeParquetFile:
        def __init__(self, source):
            seen_sources.append(source)
            self.metadata = _FakeMeta()
            self.schema_arrow = SimpleNamespace(names=["sku_id"])

        def read_row_group(self, rg_idx, columns=None):
            assert rg_idx == 0
            assert columns == ["sku_id"]
            return _FakeTable()

    fake_pyarrow = ModuleType("pyarrow")
    fake_pq = ModuleType("pyarrow.parquet")
    fake_pq.ParquetFile = _FakeParquetFile  # type: ignore[attr-defined]
    fake_pyarrow.parquet = fake_pq  # type: ignore[attr-defined]

    monkeypatch.setattr(artifact_verifier, "parquet_support_available", lambda: True)
    monkeypatch.setitem(sys.modules, "pyarrow", fake_pyarrow)
    monkeypatch.setitem(sys.modules, "pyarrow.parquet", fake_pq)

    contract = {
        "schema_version": 1,
        "adapter": "script.artifact_check",
        "artifacts": [
            {
                "id": "pq_out",
                "resolved_relative_path": "data.parquet",
                "format": "parquet",
                "required_fields": ["sku_id"],
                "min_records": 1,
                "max_bytes": 1024,
            }
        ],
    }
    report = artifact_verifier.verify_run_artifacts(run_dir, contract, time_budget_sec=2.0)
    assert len(seen_sources) == 1
    assert isinstance(seen_sources[0], io.IOBase)
    item = report["artifacts"][0]
    assert item["status"] == "failed"
    assert item["error_code"] == "missing_required_fields"
    assert item["missing_fields_count"] == 2


def test_p1_deeply_nested_json_caught_without_recursion_crash(tmp_path):
    """P1 #3: 深层嵌套 JSON 在核验器、节点代理与遥测解析中均不得抛出未捕获 RecursionError。"""
    deep = "[" * 10000 + "]" * 10000

    # 1. 遥测解析不崩溃
    assert output._parse_script_metric("strider.script_metric.json " + deep) is None
    assert output._parse_structured_event("strider.event.json " + deep) is None
    assert output._parse_structured_metric("strider.metric.json " + deep) is None

    # 2. JSON / JSONL 核验器不崩溃
    run_dir = tmp_path / "run_deep"
    run_dir.mkdir()
    (run_dir / "a.json").write_text(deep, encoding="utf-8")
    (run_dir / "b.jsonl").write_text(deep + "\n", encoding="utf-8")
    contract = {
        "schema_version": 1,
        "adapter": "script.artifact_check",
        "artifacts": [
            {
                "id": "deep_json",
                "resolved_relative_path": "a.json",
                "format": "json",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 65536,
            },
            {
                "id": "deep_jsonl",
                "resolved_relative_path": "b.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 65536,
            },
        ],
    }
    report = artifact_verifier.verify_run_artifacts(run_dir, contract, time_budget_sec=2.0)
    by_id = {item["id"]: item for item in report["artifacts"]}
    assert by_id["deep_json"]["error_code"] == "invalid_json"
    assert by_id["deep_jsonl"]["error_code"] == "invalid_jsonl"

    # 3. NodeLogProxyServer /internal/artifacts/verify 返回 400 invalid_json 且不崩溃
    token = "secret_token_for_recursion_test_123456"
    proxy = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token=token,
        log_root=tmp_path / "logs",
        artifact_root=tmp_path / "arts",
        node_id="node-rec",
    )
    proxy.start()
    try:
        req = urllib.request.Request(
            f"{proxy.base_url}/internal/artifacts/verify",
            data=deep.encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
        )
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(req, timeout=2.0)
        assert exc_info.value.code == 400
        assert json.loads(exc_info.value.read().decode("utf-8"))["error"] == "invalid_json"
    finally:
        proxy.stop()


def test_p1_spider_resolve_validates_artifact_path_template_early():
    """P1 #4: Spider.resolve 提前校验产物模板渲染，非法参数不得逃逸到快照阶段挂死调度器。"""
    manifest_text = f"""
apiVersion: strider.console/v1
project: tpl_proj
framework:
  name: strider
  version: "{FW}"
entries:
  - name: export_job
    kind: PythonScript
    script:
      path: scripts/export.py
    execution:
      mode: oneshot
      replicas: 1
    connections: []
    settlement:
      adapter: script.artifact_check
      version: "1"
      artifacts:
        - id: out
          relative_path: "out/{{region}}/{{shard}}.jsonl"
          format: jsonl
    parameters:
      type: object
      additionalProperties: false
      properties:
        region:
          type: string
          minLength: 1
          maxLength: 32
          default: east
        shard:
          type: integer
          minimum: -5
          maximum: 10
          default: 1
"""
    entry = parse_manifest(manifest_text, framework_version=FW).entries["export_job"]
    assert entry.resolve({"region": "east", "shard": 2}) == {"region": "east", "shard": 2}
    # 含路径穿越字符或前导点号的字符串参数必须在 resolve() 阶段被拦截
    with pytest.raises(ManifestError):
        entry.resolve({"region": "../evil", "shard": 1})
    with pytest.raises(ManifestError):
        entry.resolve({"region": ".hidden", "shard": 1})
    # 负数导致渲染段以 '-' 开头违反路径段白名单，也必须在 resolve() 阶段被拦截
    with pytest.raises(ManifestError):
        entry.resolve({"region": "east", "shard": -1})


def test_p2_jsonl_overlong_line_and_csv_wide_columns_bounded(tmp_path, monkeypatch):
    """P2 #6: 超长 JSONL 无换行行与超宽 CSV 列必须被拒绝而非触发 OOM。"""
    run_dir = tmp_path / "run_oom"
    run_dir.mkdir()
    (run_dir / "long.jsonl").write_text('{"a":"' + ("x" * 2048) + '"}', encoding="utf-8")
    (run_dir / "wide.csv").write_text(",".join(f"c{i}" for i in range(60)) + "\n", encoding="utf-8")

    monkeypatch.setattr(artifact_verifier, "MAX_JSONL_LINE_CHARS", 512)
    monkeypatch.setattr(artifact_verifier, "MAX_CSV_COLUMNS", 32)

    contract = {
        "schema_version": 1,
        "adapter": "script.artifact_check",
        "artifacts": [
            {
                "id": "long_jsonl",
                "resolved_relative_path": "long.jsonl",
                "format": "jsonl",
                "required_fields": [],
                "min_records": 1,
                "max_bytes": 1024 * 1024,
            },
            {
                "id": "wide_csv",
                "resolved_relative_path": "wide.csv",
                "format": "csv",
                "required_fields": [],
                "min_records": 0,
                "max_bytes": 1024 * 1024,
            },
        ],
    }
    report = artifact_verifier.verify_run_artifacts(run_dir, contract, time_budget_sec=2.0)
    by_id = {item["id"]: item for item in report["artifacts"]}
    assert by_id["long_jsonl"]["error_code"] == "invalid_jsonl"
    assert by_id["wide_csv"]["error_code"] == "invalid_csv"


def test_p2_script_metric_bigint_upper_bound_and_owner_epoch_cap(tmp_path):
    """P2 #7 & #10: script_metric 计数限制在 signed 64-bit 范围内；owner_epoch 超界被拒绝。"""
    huge = 10**25
    buf = io.StringIO()
    emitter = TelemetryEmitter(stream=buf)
    payload = emitter.emit_script_metric(
        stage="write",
        processed=0,
        written=huge,
        errors=9223372036854775807,
        artifact_reports=[{"id": "out", "reported_records": huge}],
    )
    assert payload["processed"] == 0
    assert "written" not in payload
    assert payload["errors"] == 9223372036854775807
    assert "artifact_reports" not in payload

    parsed = output._parse_script_metric(
        'strider.script_metric.json {"sample":1,"processed":'
        + str(huge)
        + ',"written":0,"artifact_reports":[{"id":"a","reported_records":'
        + str(huge)
        + "}]}"
    )
    assert parsed is not None
    assert "processed" not in parsed[1]
    assert parsed[1]["written"] == 0
    assert "artifact_reports" not in parsed[1]

    # 超大 owner_epoch 不得触发 OSError(ENAMETOOLONG)，必须抛 ValueError
    with pytest.raises(ValueError, match="invalid_owner_epoch"):
        artifact_verifier.artifact_run_directory(tmp_path, "run_" + "a" * 32, 10**300)


def test_p2_heartbeat_preserves_parquet_verifier_unavailable(tmp_path, monkeypatch):
    """P2 #8: Docker 多节点部署下 heartbeat() 必须保留 parquet_verifier_unavailable 精确原因。"""
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(tmp_path))
    node_dir = tmp_path / "live" / "dep_pq" / "nodes" / "node-1"
    node_dir.mkdir(parents=True)
    (node_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": "proof_1",
                "node_id": "node-1",
                "backend": "docker",
                "observed_at": int(time.time()),
                "capacity": 2,
                "error": "parquet_verifier_unavailable",
                "checks": {"strider": FW},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(Rejected) as exc:
        publications.heartbeat("dep_pq", "proof_1")
    assert exc.value.reason == "parquet_verifier_unavailable"


def test_p2_readiness_npm_lock_required_and_browser_version_boundary(tmp_path):
    """P2 #9: python-node 缺失或符号链接 npm_lock_path 均拒；浏览器版本使用边界正则防子串伪造。"""
    att_node = {
        "stacks": ["python-node"],
        "node_version": "22.14.0",
        "npm_lock_digest": "sha256:" + "a" * 64,
    }
    ok_node = lambda argv, _env: SimpleNamespace(returncode=0, stdout="v22.14.0\n", stderr="")

    # 1. 缺省 npm_lock_path 不允许静默跳过
    with pytest.raises(Rejected) as exc1:
        readiness.probe_runtime_environment(att_node, baked={}, command_runner=ok_node)
    assert exc1.value.reason == "runtime_mismatch"

    # 2. symlink npm_lock_path 被拒绝
    real_lock = tmp_path / "real-lock.json"
    real_lock.write_text("{}", encoding="utf-8")
    sym_lock = tmp_path / "sym-lock.json"
    os.symlink(real_lock, sym_lock)
    with pytest.raises(Rejected) as exc2:
        readiness.probe_runtime_environment(
            att_node, baked={"npm_lock_path": str(sym_lock)}, command_runner=ok_node
        )
    assert exc2.value.reason == "runtime_mismatch"

    # 3. 浏览器版本 "120.0" 不能被 "Chromium 1120.0.1" 子串伪造绕过
    att_browser = {
        "stacks": ["python-browser"],
        "browser_engine": "chromium",
        "browser_version": "120.0",
    }
    spoof_browser = lambda argv, _env: SimpleNamespace(
        returncode=0, stdout="Chromium 1120.0.1\n", stderr=""
    )
    with pytest.raises(Rejected) as exc3:
        readiness.probe_runtime_environment(att_browser, command_runner=spoof_browser)
    assert exc3.value.reason == "runtime_mismatch"

    valid_browser = lambda argv, _env: SimpleNamespace(
        returncode=0, stdout="Chromium 120.0.6099.109\n", stderr=""
    )
    readiness.probe_runtime_environment(att_browser, command_runner=valid_browser)


def test_p2_bundler_rejects_python_keywords_and_aliases_factory():
    """P2 #11: bundler 拒绝 Python 关键字入口名，且使用私有别名防止 make_script_factory 重名覆盖。"""
    kw_manifest = f"""
apiVersion: strider.console/v1
project: kw_proj
framework:
  name: strider
  version: "{FW}"
entries:
  - name: class
    kind: PythonScript
    script:
      path: scripts/a.py
    execution:
      mode: oneshot
      replicas: 1
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""
    parsed_kw = parse_manifest(kw_manifest, framework_version=FW)
    with pytest.raises(ManifestError):
        generate_script_entries_source(parsed_kw)

    shadow_manifest = f"""
apiVersion: strider.console/v1
project: shadow_proj
framework:
  name: strider
  version: "{FW}"
entries:
  - name: make_script_factory
    kind: PythonScript
    script:
      path: scripts/a.py
    execution:
      mode: oneshot
      replicas: 1
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
  - name: z_other
    kind: PythonScript
    script:
      path: scripts/b.py
    execution:
      mode: oneshot
      replicas: 1
    connections: []
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
"""
    parsed_shadow = parse_manifest(shadow_manifest, framework_version=FW)
    src, reg = generate_script_entries_source(parsed_shadow)
    assert "make_script_factory as _make_script_factory" in src
    ns: dict = {}
    exec(compile(src, "<bundle>", "exec"), ns)
    assert callable(ns["make_script_factory"])
    assert callable(ns["z_other"])
    assert reg["z_other"] == "_strider_script_entries:z_other"


def test_p2_local_logging_backend_uses_strict_artifact_target_allowlist(tmp_path, monkeypatch):
    """P2 #12: 本地 LoggingBackend 默认不向非白名单入口建产物目录或注入 STRIDER_ARTIFACT_DIR。"""
    captured_env: dict = {}

    def fake_spawn(self, *, run_id, owner_epoch, **kwargs):
        captured_env.update(kwargs.get("env") or {})
        return SimpleNamespace(pid=12345)

    monkeypatch.setattr(output.LocalProcessExecutionBackend, "spawn", fake_spawn)
    art_root = tmp_path / "arts"
    backend = output.LoggingBackend(tmp_path / "logs", artifact_root=art_root)
    backend.spawn(run_id="run_" + "b" * 32, owner_epoch=1, target="pkg.spiders:demo_spider")
    assert "STRIDER_ARTIFACT_DIR" not in captured_env
    assert not art_root.exists()


def test_p1_metrics_endpoint_includes_script_metric_events(console_engine, tmp_path, monkeypatch):
    """P1 #5: GET /runs/<run_id>/metrics 必须保留 script_metric 事件。"""
    from strider_console.adapters.strider.output import Capture, Journal
    from strider_console.api import create_app
    from strider_console.models import crawl_run, deployment, execution, job, project, release, trigger_record
    from strider_console.services import access

    log_root = tmp_path / "logs"
    monkeypatch.setenv("CONSOLE_LOG_ROOT", str(log_root))

    run_id = "cr_" + "1" * 24
    ctrl_id = "run_" + "2" * 32
    exec_id = "exec_" + "3" * 24
    j = Journal(output.directory(log_root, ctrl_id, 1), 65536, 3)
    j.reserve()
    cap = Capture(j, 64, owner_epoch=1, control_run_id=ctrl_id)
    with j.writing():
        cap.record("stdout", b"hello\n", 1700000000.0)
        cap.record(
            "stdout",
            b'strider.script_metric.json {"sample":1,"stage":"fetch","processed":12}\n',
            1700000001.0,
        )
        j.write_summary(cap.summary.export(1700000002.0))
    j.release_reservation()

    with console_engine.begin() as conn:
        access.create_account(conn, "metrics_admin", "StrongAdminPass_123!", [("mp", "test")])
        tok = access.login(conn, "metrics_admin", "StrongAdminPass_123!")["access_token"]
        conn.execute(project.insert().values(id="mp", repository="https://example.com/mp.git"))
        conn.execute(
            release.insert().values(
                id="rel_m",
                project_id="mp",
                git_sha="1" * 40,
                image_digest="sha256:" + "1" * 64,
                lock_digest="sha256:" + "2" * 64,
                framework_version=FW,
                manifest="",
                registry={},
                validation={},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_m",
                project_id="mp",
                environment="test",
                release_id="rel_m",
                pool="default",
                control_ref="ctrl_local",
                namespace="mp:test:dep_m",
                config_revision="c1",
                binding_revision="b1",
                bindings={},
                readiness={},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_m",
                project_id="mp",
                deployment_id="dep_m",
                revision=1,
                entry="script_a",
                parameters={},
                mutex_rules={"overlap": "SKIP"},
                recovery_mode="none",
                acceptance_rules={},
                metadata_revision=1,
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="trg_m",
                job_id="job_m",
                trigger_key="manual:rk_m",
                source="manual",
                caller="metrics_admin",
                request_digest="0" * 64,
                decision="ACCEPTED",
                response={"trigger_id": "trg_m", "decision": "ACCEPTED", "crawl_run_id": run_id},
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id=run_id,
                trigger_id="trg_m",
                runtime_run_id=ctrl_id,
                snapshot={
                    "project_id": "mp",
                    "entry": "script_a",
                    "spider_kind": "PythonScript",
                    "deployment": {"id": "dep_m", "environment": "test", "control_ref": "ctrl_local"},
                },
                acceptance_status="NOT_CONFIGURED",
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
                control_ref="ctrl_local",
                namespace="mp:test:dep_m",
                desired_state="RUN",
                control_status="succeeded",
                owner_epoch=1,
                exit_status="VERIFIED",
                exit_code=0,
                evidence_status="CONFIRMED",
            )
        )

    import strider_console.api as api_mod

    monkeypatch.setattr(api_mod, "platform_engine", lambda: console_engine)
    app = create_app()
    client = app.test_client()
    resp = client.get(
        f"/api/v1/runs/{run_id}/metrics?execution_id={exec_id}&owner_epoch=1",
        headers={"Authorization": f"Bearer {tok}"},
    )
    assert resp.status_code == 200
    data = resp.get_json()
    types = [ev["type"] for ev in data["events"]]
    assert "script_metric" in types
    assert "log" not in types
    sm = next(ev for ev in data["events"] if ev["type"] == "script_metric")
    assert sm["stage"] == "fetch"
    assert sm["processed"] == 12
