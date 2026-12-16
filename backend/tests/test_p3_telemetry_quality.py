"""P3 / WP1 回归测试：清单 monitoring 声明、严格字段质量追踪（0/False 合法、守恒与有界截断）、Capture 汇总与节点代理 /internal/summary。"""

from __future__ import annotations

import io
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from strider_console.adapters.strider.output import DockerLoggingBackend
from strider_console.manifest import ManifestError, parse_manifest
from strider_console.node_agent import NodeLogProxyServer
from strider_console.services import logs
from strider_console.telemetry import (
    FieldQualityTracker,
    FieldRule,
    TelemetryEmitter,
    TelemetryIdentity,
)


def _manifest_with_monitoring(block: str) -> str:
    return f"""apiVersion: strider.console/v1
project: p3_mon
framework:
  name: strider
  version: 1.0.0a2+st402.1
spiders:
  - name: books
    kind: Spider
    factory: p3_mon.workers:build_books
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections:
      - app_redis
      - app_mysql
    parameters:
      type: object
      additionalProperties: false
      properties: {{}}
{block}
"""


def test_manifest_monitoring_schema_valid_and_rejects_abuse():
    ok_doc = _manifest_with_monitoring(
        """    monitoring:
      custom_metrics:
        - name: sku_filtered
          label: "过滤 SKU 数"
          kind: counter
          unit: "条"
          group: "商品清洗"
          chart: bar
      field_expectations:
        - target: books_sink
          field: price
          type: number
          nullable: false
          allow_empty: false
          min_valid_ratio: 0.98
        - target: books_sink
          field: in_stock
          type: boolean
          min_valid_ratio: 1.0
      sla:
        expected_duration_seconds: 1800
        stall_timeout_seconds: 300
"""
    )
    sp = parse_manifest(ok_doc).spiders["books"]
    assert len(sp.monitoring.custom_metrics) == 1
    assert sp.monitoring.custom_metrics[0].name == "sku_filtered"
    assert len(sp.monitoring.field_expectations) == 2
    assert sp.monitoring.expected_duration_seconds == 1800
    assert sp.monitoring.stall_timeout_seconds == 300

    # 敏感自定义指标名拒绝
    bad_secret_metric = _manifest_with_monitoring(
        """    monitoring:
      custom_metrics:
        - name: api_token_count
          label: "令牌"
"""
    )
    with pytest.raises(ManifestError):
        parse_manifest(bad_secret_metric)

    # 超过 16 项自定义指标拒绝
    too_many = "\n".join(
        f'        - name: m_{i}\n          label: "指标{i}"' for i in range(17)
    )
    with pytest.raises(ManifestError):
        parse_manifest(_manifest_with_monitoring(f"    monitoring:\n      custom_metrics:\n{too_many}"))

    # min_valid_ratio 越界拒绝
    with pytest.raises(ManifestError):
        parse_manifest(
            _manifest_with_monitoring(
                """    monitoring:
      field_expectations:
        - target: books_sink
          field: price
          type: number
          min_valid_ratio: 1.5
"""
            )
        )


def test_field_quality_tracker_strict_types_zero_false_valid_and_conservation():
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p3_mon"), stream=buf)
    rules = [
        FieldRule("price", field_type="number", nullable=False),
        FieldRule("qty", field_type="integer", nullable=False),
        FieldRule("in_stock", field_type="boolean", nullable=False),
        FieldRule("title", field_type="string", nullable=False, allow_empty=False),
        FieldRule("tags", field_type="array", nullable=True, allow_empty=False),
        FieldRule("score", field_type="integer", validator=lambda v: v >= 0),
    ]
    tracker = FieldQualityTracker(
        "books_sink", rules, stage="validate", sample_rate=1.0, emitter=emitter
    )

    # 1. 合法 0 / 0.0 / False 必须 100% 计入 valid_count（修正 feapder int(bool(v)) 缺陷）
    tracker.observe_record(
        {"price": 0.0, "qty": 0, "in_stock": False, "title": "免费样书", "tags": None, "score": 0},
        parser="parse_detail",
        record_key="item-1",
    )
    snap1 = {row["field"]: row for row in tracker.snapshot()}
    assert snap1["price"]["valid_count"] == 1
    assert snap1["qty"]["valid_count"] == 1
    assert snap1["in_stock"]["valid_count"] == 1
    assert snap1["tags"]["valid_count"] == 1  # nullable=True 时 None 合法
    assert snap1["score"]["valid_count"] == 1
    assert tracker.samples() == []

    # 2. 分别触发 missing / null / type_mismatch(bool 冒充 int) / empty / rule_failed
    tracker.observe_record(
        {
            # price missing
            "qty": False,  # bool 不能冒充 integer -> type_error
            "in_stock": None,  # nullable=False -> null_count
            "title": "   ",  # allow_empty=False -> empty_count
            "tags": [],  # allow_empty=False -> empty_count
            "score": -5,  # validator 失败 -> rule_error
        },
        parser="parse_detail",
        record_key="item-2",
    )
    snap2 = {row["field"]: row for row in tracker.snapshot()}
    assert snap2["price"]["missing_count"] == 1
    assert snap2["qty"]["type_error_count"] == 1
    assert snap2["in_stock"]["null_count"] == 1
    assert snap2["title"]["empty_count"] == 1
    assert snap2["tags"]["empty_count"] == 1
    assert snap2["score"]["rule_error_count"] == 1
    # 六项互斥计数严格守恒
    for row in snap2.values():
        assert (
            row["valid_count"]
            + row["missing_count"]
            + row["null_count"]
            + row["empty_count"]
            + row["type_error_count"]
            + row["rule_error_count"]
            == row["total_records"]
        )
    samples = tracker.samples()
    assert len(samples) == 6
    assert all(len(s["record_fingerprint"]) == 16 for s in samples)
    assert all("raw_value" not in s for s in samples)


def test_capture_summary_bounds_redaction_and_node_proxy_summary_endpoint(tmp_path: Path):
    log_root = tmp_path / "logs"
    backend = DockerLoggingBackend("strider-worker:test", log_root, node_id="node-p3")
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(project="p3_mon", environment="prod"), stream=buf)

    emitter.emit_metric(
        succeeded=120,
        failed=4,
        ready=10,
        parse_errors=3,
        retries=7,
        avg_latency_ms=142.5,
        p95_latency_ms=380.2,
        items_extracted=118,
        items_validated=115,
        custom={"sku_filtered": 12, "api_token": 999},  # api_token 应被丢弃
        parsers={
            "parse_list": {"succeeded": 40, "errors": 1, "items": 0, "avg_latency_ms": 80.0},
            "parse_detail": {"succeeded": 80, "errors": 2, "items": 118, "avg_latency_ms": 210.5},
        },
    )
    # 发射 70 个字段，验证采集侧严格截断到 64 并标记 truncated=True
    many_fields = [
        {
            "field": f"f_{i}",
            "field_type": "integer",
            "total_records": 10,
            "valid_count": 10,
            "missing_count": 0,
            "null_count": 0,
            "empty_count": 0,
            "type_error_count": 0,
            "rule_error_count": 0,
        }
        for i in range(70)
    ]
    emitter.emit_field_quality("books_sink", many_fields, stage="validate", sample_rate=0.5)
    # 发射 25 条异常样本（含凭据提示词），验证硬上限 20 且脱敏
    for i in range(25):
        emitter.emit_quality_sample(
            target="books_sink",
            field="price",
            error_code="type_mismatch",
            stage="validate",
            parser="parse_detail",
            expected_type="number",
            actual_type="str",
            safe_hint=f"idx={i} DB_PASSWORD=SuperSecret_{i} Bearer tok_{i}",
        )
    emitter.end_metrics()

    run_id = "run_" + "f" * 32
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    backend._log_stream_factory = lambda _ref: (os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb"))
    with patch(
        "strider.control.DockerExecutionBackend.spawn",
        return_value=SimpleNamespace(execution_ref=f"docker:{run_id}"),
    ):
        backend.spawn(
            run_id=run_id,
            owner_epoch=1,
            target="p3_mon:build",
            bootstrap_envelope={},
            activation_token="t",
            activation_timeout_seconds=10.0,
            env={},
        )
    with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb") as ew:
        ow.write(buf.getvalue().encode("utf-8"))
    assert backend.flush(timeout=3.0) is True

    # 1. 本地目录直接可读 summary.json
    summary = logs.read_journal_summary(log_root, run_id, 1, node_id="node-p3")
    assert summary is not None
    assert summary["schema_version"] == 2
    assert summary["truncated"] is True
    assert summary["metric"]["parse_errors"] == 3
    assert summary["metric"]["avg_latency_ms"] == 142.5
    assert summary["metric"]["custom"] == {"sku_filtered": 12}
    assert len(summary["field_quality"]) == 64
    assert len(summary["samples"]) == 20
    for s in summary["samples"]:
        assert "SuperSecret" not in (s.get("safe_hint") or "")
        assert "tok_" not in (s.get("safe_hint") or "")

    # 2. 通过 NodeLogProxyServer /internal/summary 验证鉴权与拉取
    srv = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="proxy_secret_tok",
        log_root=log_root,
        node_id="node-p3",
    )
    srv.start()
    try:
        assert (
            logs.fetch_proxy_summary(
                {"base_url": srv.base_url, "token": "wrong_tok"}, run_id, 1
            )
            is None
        )
        remote = logs.fetch_proxy_summary(
            {"base_url": srv.base_url, "token": "proxy_secret_tok"}, run_id, 1
        )
        assert remote is not None
        assert remote["metric"]["items_validated"] == 115
        assert len(remote["field_quality"]) == 64

        # 3. 超长十进制 owner_epoch 返回 400 而非 ValueError 500
        import urllib.error
        import urllib.request

        bad_req = urllib.request.Request(
            f"{srv.base_url}/internal/summary?control_run_id={run_id}&owner_epoch={'9' * 5000}",
            headers={"Authorization": "Bearer proxy_secret_tok"},
        )
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(bad_req, timeout=2.0)
        assert exc_info.value.code == 400
    finally:
        srv.stop()


def test_p3_audit_regressions_redaction_rounding_truncation_and_reattach():
    # 1. 极小抽样率不得经四位舍入归零
    buf = io.StringIO()
    emitter = TelemetryEmitter(TelemetryIdentity(), stream=buf)
    with pytest.raises(ValueError, match="sample_rate"):
        FieldQualityTracker("t", [FieldRule("f", "string")], sample_rate=1e-5)
    with pytest.raises(ValueError, match="sample_rate"):
        emitter.emit_field_quality("t", [], sample_rate=1e-5)

    # 2. 引号带空格密码、Cookie 与 128 字符边界 JWT 须先脱敏再截断
    hint_with_secret = (
        'password="my secret pass" Cookie: sid=abc; tok=def '
        + ("a" * 70)
        + " eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig"
    )
    sample = emitter.emit_quality_sample(
        target="items",
        field="title",
        error_code="rule_failed",
        safe_hint=hint_with_secret,
    )
    assert "secret pass" not in sample["safe_hint"]
    assert "sid=abc" not in sample["safe_hint"]
    assert "eyJ" not in sample["safe_hint"]

    # 3. >64 条 FieldRule 经 FieldQualityTracker.flush() 透传 truncated=True
    buf2 = io.StringIO()
    em2 = TelemetryEmitter(TelemetryIdentity(), stream=buf2)
    tracker = FieldQualityTracker(
        "wide_tbl", [FieldRule(f"col_{i}", "integer") for i in range(70)], emitter=em2
    )
    tracker.observe_record({f"col_{i}": i for i in range(70)})
    flushed = tracker.flush()
    assert flushed.get("truncated") is True
    assert '"truncated":true' in buf2.getvalue()

    # 4. 自定义指标敏感键与 manifest 口径一致：放行 urls_crawled / author_count / key_items
    from strider_console.adapters.strider.output import RunTelemetrySummary, _parse_structured_metric

    parsed = _parse_structured_metric(
        'strider.metric.json {"sample":1,"succeeded":5,"failed":0,"ready":0,'
        '"custom":{"urls_crawled":10,"author_count":3,"key_items":2,"api_key":9,"password":8}}'
    )
    assert parsed is not None
    assert parsed[1]["custom"] == {"urls_crawled": 10, "author_count": 3, "key_items": 2}

    # 5. RunTelemetrySummary.load_from 保留重启前已落盘摘要（防止 reattach 清空历史）
    prior = RunTelemetrySummary()
    prior.record_field_quality(
        {
            "fields": [
                {
                    "target_name": "books",
                    "field_name": "price",
                    "field_type": "number",
                    "stage": "extract",
                    "sample_rate": 1.0,
                    "total_records": 10,
                    "valid_count": 10,
                    "missing_count": 0,
                    "null_count": 0,
                    "empty_count": 0,
                    "type_error_count": 0,
                    "rule_error_count": 0,
                }
            ],
            "truncated": False,
        }
    )
    exported = prior.export(1000.0)
    reattached = RunTelemetrySummary(exported)
    assert ("books", "price", "extract") in reattached.field_quality
    assert reattached.should_flush(1010.0) is False
