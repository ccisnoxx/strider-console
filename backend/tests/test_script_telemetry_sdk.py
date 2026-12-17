"""Phase 2 WP11：Telemetry v2.1 无队列脚本指标 SDK、output.py 采集解析与续采恢复测试。"""

from __future__ import annotations

import io
import json
import threading

from strider_console.adapters.strider.output import Capture, RunTelemetrySummary, _parse_script_metric
from strider_console.runners.python_script import make_script_factory
from strider_console.services.logs import Journal, directory, inspect_journal_state, read_journal_summary
from strider_console.telemetry import SCRIPT_METRIC_PREFIX, TelemetryEmitter, TelemetryIdentity


def test_emit_script_metric_omits_unset_counts_and_filters_sensitive_keys():
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="demo"), stream=buf)

    p1 = emitter.emit_script_metric(
        stage="session_prepare",
        stage_status="running",
        custom={"api_calls": 12, "auth_token": 999, "bad_neg": -1},
    )
    assert p1["sample"] == 1
    assert p1["stage"] == "session_prepare"
    assert "processed" not in p1
    assert "written" not in p1
    assert "errors" not in p1
    assert p1["custom"] == {"api_calls": 12}

    p2 = emitter.emit_script_metric(
        stage="write",
        stage_status="ok",
        processed=100,
        written=0,
        errors=2,
        last_progress_at=1797440000.5,
        artifact_reports=[
            {"id": "price_jsonl", "reported_records": 0},
            {"id": "price_jsonl", "reported_records": 999},  # 去重
            {"id": "bad/id", "reported_records": 5},  # 拦截非法 ID
        ],
    )
    assert p2["sample"] == 2
    assert p2["processed"] == 100
    assert p2["written"] == 0
    assert p2["errors"] == 2
    assert p2["artifact_reports"] == [{"id": "price_jsonl", "reported_records": 0}]
    emitter.end_metrics()

    lines = buf.getvalue().splitlines()
    assert len(lines) == 3
    assert lines[0].startswith(SCRIPT_METRIC_PREFIX)
    assert lines[1].startswith(SCRIPT_METRIC_PREFIX)
    assert lines[2] == "strider.metrics.end 2"


def test_parse_script_metric_and_capture_summary_persistence(tmp_path):
    run_id = "run_" + "b" * 32
    jdir = directory(tmp_path, run_id, 1)
    journal = Journal(jdir, 1024 * 1024, 3)
    journal.reserve()
    cap = Capture(journal, 64, owner_epoch=1, control_run_id=run_id)

    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(), stream=buf)
    emitter.emit_script_metric(
        stage="fetch",
        stage_status="running",
        processed=50,
        written=48,
        errors=2,
        last_progress_at=1797440010.25,
        custom={"api_calls": 10},
        artifact_reports=[{"id": "price_jsonl", "reported_records": 48}],
    )
    # 故意跳过 sample=2 直接写 sample=3 验证缺口检测
    raw_lines = buf.getvalue().splitlines()
    raw_lines.append(
        SCRIPT_METRIC_PREFIX
        + json.dumps(
            {
                "sample": 3,
                "stage": "finalize",
                "stage_status": "ok",
                "processed": 120,
                "written": 118,
                "errors": 2,
                "custom": {"api_calls": 25, "password_leak": 1},
            }
        )
    )
    raw_lines.append("strider.metrics.end 3")

    with journal.writing():
        for line in raw_lines:
            cap.record("stdout", (line + "\n").encode("utf-8"), 1797440020.0)
        journal.write_summary(cap.summary.export(1797440020.0))
    journal.release_reservation()

    summary = read_journal_summary(tmp_path, run_id, 1)
    assert summary is not None
    assert summary["schema_version"] == 2
    assert summary["has_gaps"] is True  # sample 2 缺失触发 gap
    sm = summary["script_metric"]
    assert sm["stage"] == "finalize"
    assert sm["processed"] == 120
    assert sm["written"] == 118
    assert sm["errors"] == 2
    assert sm["custom"] == {"api_calls": 25}

    # 校验续采状态恢复：RunTelemetrySummary.load_from 与 inspect_journal_state 正确恢复 last_metric_sample
    restored = RunTelemetrySummary(summary)
    assert restored.latest_script_metric == sm
    state = inspect_journal_state(jdir)
    assert state["last_metric_sample"] == 3


def test_python_script_runner_passthroughs_script_metric_lines(tmp_path):
    script = tmp_path / "emit_sdk.py"
    script.write_text(
        "import json\n"
        "print('strider.script_metric.json ' + json.dumps({'sample': 1, 'stage': 'parse', 'processed': 7}), flush=True)\n"
        "print('strider.metrics.end 1', flush=True)\n",
        encoding="utf-8",
    )
    out = io.StringIO()
    factory = make_script_factory(
        entry_name="sdk_script",
        script_path="emit_sdk.py",
        project_root=tmp_path,
        log_mode="structured_only",
    )
    runner = factory(run_id="run_" + "c" * 32, parameters={}, stop_event=threading.Event())
    runner._emitter._stream = out
    runner.run_blocking()
    text = out.getvalue()
    assert 'strider.script_metric.json {"sample": 1, "stage": "parse", "processed": 7}' in text
    assert "strider.metrics.end 1" in text
    parsed = _parse_script_metric(
        'strider.script_metric.json {"sample": 1, "stage": "parse", "processed": 7}'
    )
    assert parsed == (1, {"stage": "parse", "processed": 7})
