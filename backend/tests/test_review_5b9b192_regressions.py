"""审查基线 5b9b192 全量问题回归测试（7 项主要问题 R1-R7 + 2 项次要问题 4.1-4.2）。

本套件严格按真实外部契约构造替身：
- R1：使用虚拟时钟模拟慢前置 sink 耗尽整轮时间预算与双慢未完成 sink，验证跨轮轮转、三阶段分离与轻量复核；
- R2：使用真正执行 start/end/limit/direction 与 LogQL 运行身份过滤的严格 Loki 替身，验证无 end 缺号拦截、
  乱序源时间小分页零漏显、write_failed/collector_interrupted 身份封装与永久缺失语义；
- R3：在 GC 扫描与删除空窗内注入并发 reattach/写锁，验证排他重锁、inode 校验与原子改名墓碑协议；
- R4：覆盖 NodeLogProxyServer 初始化即停、正常启停、重复 stop、run_once/--once 退出、代理启动前失败 5 类生命周期；
- R5：以旧版 {generation, active} 持久化 JSON 作为输入，覆盖通知恢复、job/run 回填、孤立缺失显式报错与 60s 冷却；
- R6：通过 SQL 执行监听验证 diagnostics.process_one 严格遵循 session -> operation 锁序，并验证 1213 死锁重试；
- R7：统计平台侧 delivery_commit 查询次数与读回行数，验证中间分页零全量读回、封口流式 digest 一致与旧运行升级重建；
- 4.1：验证普通 dispatch_starts / reconcile / send 本地早退返回 OUTCOME_NOOP，绝不清除半开退避状态；
- 4.2：验证前端 LogViewport 将 loki_ingestion_incomplete 归类为自动退避等待态而非永久缺口。
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import Counter
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
from redis.exceptions import RedisError

from strider_console import dispatcher
from strider_console.adapters.strider import commits as sink_commits
from strider_console.adapters.strider.dispatch import Conflict
from strider_console.adapters.strider.output import Capture, DockerLoggingBackend
from strider_console.dispatcher import diagnostics
from strider_console.dispatcher.isolation import (
    OUTCOME_NOOP,
    OUTCOME_REMOTE_SUCCESS,
    OUTCOME_TRANSPORT_FAILURE,
    DispatchPolicy,
    RouteTracker,
    normalize_route_outcome,
)
from strider_console.metrics import MetricsServer
from strider_console.models import (
    alert_notification,
    alert_state,
    crawl_run,
    deployment,
    diagnostic_operation,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    run_event,
)
from strider_console.node_agent import NodeAgent, NodeConfig, NodeLogProxyServer
from strider_console.services import access, alerts, commits, logs
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.test_batch3_architecture import (
    _insert_biz_commits,
    _make_fake_biz_mysql_engine,
    _seed_console_run_for_sinks,
)
from tests.test_node_agent import _prepare_remote_publication
from tests.fixtures_settlement import freeze_transaction
from tests.test_review_be50ae3_regressions import _seed_basic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# R1: 多 sink 跨轮公平调度、三阶段分离与轻量已封口复核
# ---------------------------------------------------------------------------


def test_r1_slow_front_sink_does_not_starve_subsequent_sink_across_rounds(console_engine, monkeypatch):
    """复现审查核心场景：sink_a 首轮页查 0.1s + receipts 核对 2.5s 吃光时间预算；
    第 2 轮必须优先推进未完成的 sink_b，且 sink_a 走轻量已封口复核不再重复拉全量 receipts，两轮收敛。
    """
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_r1_slow_front"
        runtime_id = "run_" + "1" * 32
        sink_targets = {"sink_a": "items_a", "sink_b": "items_b"}
        _insert_biz_commits(biz_engine, runtime_id, "sink_a", "items_a", count=10, offset=0)
        _insert_biz_commits(biz_engine, runtime_id, "sink_b", "items_b", count=10, offset=100)

        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)

        clock = [1000.0]
        calls: list[tuple[str, str]] = []
        orig_page = sink_commits._read_commit_page
        orig_receipts = sink_commits._read_bounded_receipts
        orig_seal_stats = sink_commits._read_commit_seal_stats
        orig_receipt_count = sink_commits._read_receipt_count

        def fake_page(conn, run, sink, *, after_commit_id, batch_limit):
            calls.append(("page", sink))
            clock[0] += 0.1
            return orig_page(conn, run, sink, after_commit_id=after_commit_id, batch_limit=batch_limit)

        def fake_receipts(conn, run, sink, *, max_receipt_rows, known_total=None):
            calls.append(("receipts", sink))
            clock[0] += 2.5 if sink == "sink_a" else 0.05
            return orig_receipts(conn, run, sink, max_receipt_rows=max_receipt_rows, known_total=known_total)

        def fake_seal_stats(conn, run, sink):
            calls.append(("seal_stats", sink))
            clock[0] += 0.05
            return orig_seal_stats(conn, run, sink)

        def fake_receipt_count(conn, run, sink):
            calls.append(("receipt_count", sink))
            clock[0] += 0.05
            return orig_receipt_count(conn, run, sink)

        monkeypatch.setattr(sink_commits.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(sink_commits, "_read_commit_page", fake_page)
        monkeypatch.setattr(sink_commits, "_read_bounded_receipts", fake_receipts)
        monkeypatch.setattr(sink_commits, "_read_commit_seal_stats", fake_seal_stats)
        monkeypatch.setattr(sink_commits, "_read_receipt_count", fake_receipt_count)

        # 第 1 轮：sink_a 完成提交扫描与慢收据核对（总耗时 2.6s >= 2.5s），sink_b 预算耗尽并记录 next_sink='sink_b'
        with console_engine.begin() as conn:
            wm1 = commits.archived_watermarks(conn, run_id)
        with biz_engine.connect() as bconn:
            inp1 = sink_commits.read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm1, batch_limit=50, time_budget_sec=2.5
            )
        assert calls[:3] == [("page", "sink_a"), ("seal_stats", "sink_a"), ("receipts", "sink_a")]
        assert ("page", "sink_b") not in calls
        assert inp1["sink_b"]["seal"]["budget_exhausted"] is True
        assert inp1["sink_b"]["commits"] == []
        assert inp1.next_sink == "sink_b"

        with console_engine.begin() as conn:
            sums1 = {s["sink_id"]: s for s in commits.summarize(conn, snap, inp1, persist=True)}
        assert sums1["sink_a"]["coverage"]["complete"] is True
        assert sums1["sink_b"]["coverage"]["complete"] is False

        # 第 2 轮：未完成的 sink_b 优先运行并完成封口；sink_a 仅执行轻量聚合复核，绝不再执行慢 receipts 全量拉取
        calls.clear()
        with console_engine.begin() as conn:
            wm2 = commits.archived_watermarks(conn, run_id)
            assert wm2.next_sink == "sink_b"
            assert wm2.sink_states["sink_a"]["stage"] == "sealed_recheck"
        with biz_engine.connect() as bconn:
            inp2 = sink_commits.read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm2, batch_limit=50, time_budget_sec=2.5
            )
        assert calls[0] == ("page", "sink_b")
        assert ("receipts", "sink_b") in calls
        assert ("receipts", "sink_a") not in calls
        assert inp2["sink_a"]["recheck_unchanged"] is True

        with console_engine.begin() as conn:
            sums2 = {s["sink_id"]: s for s in commits.summarize(conn, snap, inp2, persist=True)}
        assert sums2["sink_a"]["coverage"]["complete"] is True
        assert sums2["sink_a"]["commit_count"] == 10
        assert sums2["sink_b"]["coverage"]["complete"] is True
        assert sums2["sink_b"]["commit_count"] == 10
    finally:
        biz_engine.dispose()


def test_r1_two_slow_unfinished_sinks_rotate_fairly_across_rounds(console_engine, monkeypatch):
    """两个未完成 sink 每轮读一页即耗尽时间预算时，必须跨轮严格轮转推进直至全部收敛。"""
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_r1_two_slow"
        runtime_id = "run_" + "2" * 32
        sink_targets = {"sink_a": "items_a", "sink_b": "items_b"}
        _insert_biz_commits(biz_engine, runtime_id, "sink_a", "items_a", count=10, offset=0)
        _insert_biz_commits(biz_engine, runtime_id, "sink_b", "items_b", count=10, offset=100)

        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)

        clock = [2000.0]
        round_first_sink: list[str] = []
        orig_page = sink_commits._read_commit_page

        def slow_page(conn, run, sink, *, after_commit_id, batch_limit):
            round_first_sink.append(sink)
            # 每读一页花费 2.6s，超出 2.5s 单轮预算，迫使同轮另一 sink 顺延到下一轮
            clock[0] += 2.6
            return orig_page(conn, run, sink, after_commit_id=after_commit_id, batch_limit=batch_limit)

        monkeypatch.setattr(sink_commits.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(sink_commits, "_read_commit_page", slow_page)

        for _ in range(10):
            with console_engine.begin() as conn:
                wm = commits.archived_watermarks(conn, run_id)
            with biz_engine.connect() as bconn:
                inp = sink_commits.read_inputs(
                    bconn, snap, "srv_b3", "biz_b3", watermarks=wm, batch_limit=10, time_budget_sec=2.5
                )
            with console_engine.begin() as conn:
                sums = {s["sink_id"]: s for s in commits.summarize(conn, snap, inp, persist=True)}
            if all(s["coverage"]["complete"] for s in sums.values()):
                break

        # 两个 sink 必须交替取得进度并最终全部收敛
        assert round_first_sink[:2] == ["sink_a", "sink_b"]
        assert sums["sink_a"]["coverage"]["complete"] is True
        assert sums["sink_b"]["coverage"]["complete"] is True
    finally:
        biz_engine.dispose()


# ---------------------------------------------------------------------------
# R2: Loki 连续序号水位、乱序时间分页与统一异常 gap 身份封装
# ---------------------------------------------------------------------------


class _StrictLokiServer:
    """严格遵循 Loki query_range 协议的内存 HTTP 替身：执行 start/end/limit/direction、运行身份与可选 seq >= 过滤。"""

    def __init__(self, rows: list[tuple[int, str]], *, support_seq_filter: bool = True):
        self.rows = rows
        self.support_seq_filter = support_seq_filter
        self.requests: list[dict] = []
        outer = self

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                query = qs.get("query", [""])[0]
                start = int(qs.get("start", ["0"])[0])
                end = int(qs.get("end", [str(1 << 62)])[0])
                limit = int(qs.get("limit", ["100"])[0])
                direction = qs.get("direction", ["FORWARD"])[0].upper()
                outer.requests.append(
                    {"query": query, "start": start, "end": end, "limit": limit, "direction": direction}
                )
                m_run = re.search(r'control_run_id="([^"]+)"', query)
                m_ep = re.search(r'owner_epoch="([^"]+)"', query)
                m_seq = re.search(r"\|\s*seq\s*>=\s*(\d+)", query)
                want_run = m_run.group(1) if m_run else None
                want_ep = m_ep.group(1) if m_ep else None
                min_seq = int(m_seq.group(1)) if (m_seq and outer.support_seq_filter) else None

                matched: list[tuple[int, str]] = []
                for ts_ns, raw_line in outer.rows:
                    if not (start <= ts_ns <= end):
                        continue
                    try:
                        obj = json.loads(raw_line)
                    except ValueError:
                        obj = None
                    if want_run is not None:
                        if not isinstance(obj, dict) or str(obj.get("control_run_id", "")) != want_run:
                            continue
                    if want_ep is not None:
                        if not isinstance(obj, dict) or str(obj.get("owner_epoch", "")) != want_ep:
                            continue
                    if min_seq is not None:
                        if not isinstance(obj, dict) or not isinstance(obj.get("seq"), int) or obj["seq"] < min_seq:
                            continue
                    matched.append((ts_ns, raw_line))

                matched.sort(key=lambda item: item[0], reverse=(direction == "BACKWARD"))
                selected = matched[:limit]
                body = json.dumps(
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [{"stream": {}, "values": [[str(ts), line] for ts, line in selected]}],
                        },
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3.0)


def test_r2_loki_late_arrival_without_end_never_skipped_and_completes_after_catchup():
    """无 end 的缺号页（可见 seq 1、3）绝不越过 seq 2 推进游标；晚到 seq 2（含更早时间戳）入库后完整补齐封口。"""
    ctrl_id = "run_" + "a" * 32
    exec_id = "exec_" + "b" * 32
    base_ns = 1700000100_000_000_000
    rows = [
        (
            base_ns + 1_000_000_000,
            json.dumps({"type": "log", "seq": 1, "message": "m1", "control_run_id": ctrl_id, "owner_epoch": 1}),
        ),
        (
            base_ns + 3_000_000_000,
            json.dumps({"type": "log", "seq": 3, "message": "m3", "control_run_id": ctrl_id, "owner_epoch": 1}),
        ),
    ]
    srv = _StrictLokiServer(rows)
    try:
        reader = logs.LokiReader(
            {"base_url": srv.base_url},
            ctrl_id,
            exec_id,
            1,
            run_created_at=datetime.fromtimestamp(1700000090, UTC).replace(tzinfo=None),
        )
        # 时刻 1：可见 1、3（无 end）-> 仅交付 seq 1，游标停在 seq 1，明确返回摄取未齐
        p1 = reader.page(None, 50)
        assert [e["seq"] for e in p1["events"]] == [1]
        assert p1["confirmed_seq"] == 1
        assert p1["highest_seen_seq"] == 3
        assert p1["closed"] is False
        assert p1["source_ended"] is False
        assert p1["ingestion_complete"] is False
        assert p1["history_complete"] is False
        assert p1["gap"] == "loki_ingestion_incomplete"

        # 时刻 2：seq 2 晚到（且源时间早于 seq 1！），seq 4 为 end -> 回查运行起始窗并完整按序交付 2, 3, 4
        rows.append(
            (
                base_ns - 500_000_000,
                json.dumps({"type": "log", "seq": 2, "message": "m2_late", "control_run_id": ctrl_id, "owner_epoch": 1}),
            )
        )
        rows.append(
            (
                base_ns + 4_000_000_000,
                json.dumps({"type": "end", "seq": 4, "control_run_id": ctrl_id, "owner_epoch": 1}),
            )
        )
        p2 = reader.page(p1["next_cursor"], 50)
        assert [e["seq"] for e in p2["events"]] == [2, 3, 4]
        assert p2["events"][0]["message"] == "m2_late"
        assert p2["closed"] is True
        assert p2["source_ended"] is True
        assert p2["ingestion_complete"] is True
        assert p2["history_complete"] is True
        assert p2["permanent_gaps"] == []
        assert "gap" not in p2
    finally:
        srv.close()


def test_r2_loki_out_of_order_source_timestamps_with_small_limit_never_drops_events():
    """复现审查第二组校验：源时间顺序为 seq 2、3、1、4 且 limit=2，在严格分页契约下零漏显。"""
    ctrl_id = "run_" + "c" * 32
    exec_id = "exec_" + "d" * 32
    base_ns = 1700000200_000_000_000
    rows = [
        (base_ns + 1_000_000_000, json.dumps({"type": "log", "seq": 2, "message": "m2", "control_run_id": ctrl_id, "owner_epoch": 1})),
        (base_ns + 2_000_000_000, json.dumps({"type": "log", "seq": 3, "message": "m3", "control_run_id": ctrl_id, "owner_epoch": 1})),
        (base_ns + 3_000_000_000, json.dumps({"type": "log", "seq": 1, "message": "m1", "control_run_id": ctrl_id, "owner_epoch": 1})),
        (base_ns + 4_000_000_000, json.dumps({"type": "end", "seq": 4, "control_run_id": ctrl_id, "owner_epoch": 1})),
    ]
    srv = _StrictLokiServer(rows)
    try:
        reader = logs.LokiReader(
            {"base_url": srv.base_url},
            ctrl_id,
            exec_id,
            1,
            run_created_at=datetime.fromtimestamp(1700000190, UTC).replace(tzinfo=None),
        )
        p1 = reader.page(None, 2)
        assert [e["seq"] for e in p1["events"]] == [1, 2]
        assert p1["closed"] is False
        assert p1["ingestion_complete"] is True

        p2 = reader.page(p1["next_cursor"], 2)
        assert [e["seq"] for e in p2["events"]] == [3, 4]
        assert p2["closed"] is True
        assert p2["source_ended"] is True
        assert p2["ingestion_complete"] is True
        assert p2["history_complete"] is True
        assert "gap" not in p2
    finally:
        srv.close()


def test_r2_write_failed_and_collector_interrupted_preserve_identity_and_permanent_seq_range(tmp_path):
    """写盘失败补写的 write_failed 与采集异常兜底 collector_interrupted 必须统一携带运行身份，
    并在严格按身份过滤的 LokiReader 中明确表达永久缺失区间（history_complete=False）。
    """
    ctrl_id = "run_" + "e" * 32
    exec_id = "exec_" + "f" * 32
    jpath = logs.directory(tmp_path / "logs", ctrl_id, 1)
    journal = logs.Journal(jpath, 65536, 4)
    cap = Capture(journal, 32, execution_id=exec_id, owner_epoch=1, control_run_id=ctrl_id)

    orig_append = journal._append
    disk_full = [False]

    def flaky_append(ev):
        if disk_full[0]:
            raise OSError("simulated disk full")
        return orig_append(ev)

    journal._append = flaky_append
    with journal.writing():
        cap._emit({"type": "log", "message": "ok1", "at": 1700000301.0})
        disk_full[0] = True
        cap._emit({"type": "log", "message": "lost2", "at": 1700000302.0})
        cap._emit({"type": "log", "message": "lost3", "at": 1700000303.0})
        disk_full[0] = False
        cap._emit({"type": "end", "at": 1700000304.0})

    # 校验落盘 JSON 行与 inspect_journal_state 均保留完整身份和 lost_seq_from..lost_seq_to
    written_lines = []
    for seg in sorted(jpath.glob("*.jsonl"), key=lambda p: int(p.stem)):
        for raw in seg.read_text(encoding="utf-8").splitlines():
            written_lines.append(raw)
    parsed = [json.loads(line) for line in written_lines]
    gap_ev = next(e for e in parsed if e["type"] == "gap" and e["reason"] == "write_failed")
    assert gap_ev["control_run_id"] == ctrl_id
    assert gap_ev["execution_id"] == exec_id
    assert gap_ev["owner_epoch"] == 1
    assert gap_ev["permanent"] is True
    assert gap_ev["seq"] == 2
    assert gap_ev["lost_seq_from"] == 2
    assert gap_ev["lost_seq_to"] == 3
    assert gap_ev["count"] == 2

    state = logs.inspect_journal_state(jpath)
    assert state["last_seq"] == 4

    # 将真实落盘行送入严格过滤 control_run_id & owner_epoch 的 Loki 替身
    loki_rows = [(int(json.loads(line)["ts_ns"]), line) for line in written_lines]
    srv = _StrictLokiServer(loki_rows)
    try:
        reader = logs.LokiReader(
            {"base_url": srv.base_url},
            ctrl_id,
            exec_id,
            1,
            run_created_at=datetime.fromtimestamp(1700000290, UTC).replace(tzinfo=None),
        )
        page = reader.page(None, 50)
        assert page["closed"] is True
        assert page["source_ended"] is True
        assert page["ingestion_complete"] is True
        assert page["history_complete"] is False
        assert page["permanent_gaps"] == [{"reason": "write_failed", "from_seq": 2, "to_seq": 3, "count": 2}]
        assert "gap" not in page
    finally:
        srv.close()

    # 验证 DockerLoggingBackend._collect 异常兜底写入的 collector_interrupted 也经过统一身份封装
    err_run = "run_" + "5" * 32

    def boom_stream(_ref, *, since=None):
        raise RuntimeError("docker stream open failed")

    backend = DockerLoggingBackend(
        "worker:test",
        tmp_path / "docker_logs",
        node_id="node_r2",
        log_stream_factory=boom_stream,
    )
    assert backend.reattach(run_id=err_run, owner_epoch=1, execution_ref="docker:cid_err") is True
    assert backend.flush(timeout=3.0) is True
    err_dir = logs.directory(tmp_path / "docker_logs", err_run, 1, node_id="node_r2")
    err_events = [
        json.loads(line)
        for seg in sorted(err_dir.glob("*.jsonl"), key=lambda p: int(p.stem))
        for line in seg.read_text(encoding="utf-8").splitlines()
    ]
    assert len(err_events) == 1
    assert err_events[0]["type"] == "gap"
    assert err_events[0]["reason"] == "collector_interrupted"
    assert err_events[0]["control_run_id"] == err_run
    assert err_events[0]["owner_epoch"] == 1
    assert err_events[0]["seq"] == 1


# ---------------------------------------------------------------------------
# R3: Journal GC 共享生命周期协议（扫描后并发 reattach 不得删除恢复中目录）
# ---------------------------------------------------------------------------


def test_r3_gc_aborts_deletion_when_reattach_acquires_write_lock_after_scan(tmp_path, monkeypatch):
    """在 prune_node_journals 扫描完毕释放读锁后、进入删除前并发启动 reattach；
    GC 必须因无法获得排他写锁而放弃删除，且恢复写入的 2.jsonl 完整落盘。
    """
    log_root = tmp_path / "gc_race"
    run_id = "run_" + "3" * 32
    d = logs.directory(log_root, run_id, 1, node_id="node_r3")
    pre = logs.Journal(d, 65536, 5)
    with pre.writing():
        pre.emit({"type": "log", "seq": 1, "message": "before_restart", "at": 1700000000.0})

    now_ts = time.time()
    old_mtime = now_ts - 7200
    for f in d.iterdir():
        os.utime(f, (old_mtime, old_mtime))
    os.utime(d, (old_mtime, old_mtime))

    # 同时放置一个历史残留墓碑目录，验证 GC 会清理无锁墓碑
    stale_tombstone = d.parent / ".gc-deleting-99-deadbeef"
    stale_tombstone.mkdir(parents=True)
    (stale_tombstone / "1.jsonl").write_text("{}\n", encoding="utf-8")

    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    release_stream = threading.Event()

    class _Proc:
        returncode = 0

        def wait(self, timeout=None):
            release_stream.wait(timeout=timeout)
            return 0

        def poll(self):
            return 0 if release_stream.is_set() else None

        def terminate(self):
            release_stream.set()

    backend = DockerLoggingBackend(
        "worker:test",
        log_root,
        node_id="node_r3",
        log_stream_factory=lambda _ref, *, since=None: (_Proc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")),
    )

    # 钩住 _dir_size_and_mtime：第 1 次调用在扫描阶段（锁内），扫描完成后立即触发 reattach 抢占写锁
    orig_size_mtime = logs._dir_size_and_mtime
    call_count = [0]
    reattach_started = [False]

    def hook_size_mtime(target: Path):
        res = orig_size_mtime(target)
        call_count[0] += 1
        return res

    # 在 os.open(target, ...) 进入 _delete_dir 之前通过钩子模拟“扫描结束 -> 写者启动 -> GC 删除”交错
    orig_iter = logs._iter_journal_dirs

    def iter_then_reattach(root):
        dirs = list(orig_iter(root))
        for item in dirs:
            yield item
        # 扫描循环刚刚结束（_lease 已释放），此时立即调用 reattach 同步获取目录写锁
        if not reattach_started[0]:
            reattach_started[0] = True
            assert backend.reattach(run_id=run_id, owner_epoch=1, execution_ref="docker:cid_r3") is True

    monkeypatch.setattr(logs, "_iter_journal_dirs", iter_then_reattach)
    monkeypatch.setattr(logs, "_dir_size_and_mtime", hook_size_mtime)

    try:
        gc_res = logs.prune_node_journals(log_root, max_age_seconds=3600, now=now_ts)
        assert gc_res["removed_dirs"] == 0
        assert gc_res["skipped_active"] >= 1
        assert d.is_dir()
        assert (d / "1.jsonl").is_file()
        assert not stale_tombstone.exists()

        with os.fdopen(out_w, "wb") as ow, os.fdopen(err_w, "wb") as ew:
            ow.write(b'strider.event {"level":"INFO","message":"recovered_line"}\n')
        release_stream.set()
        assert backend.flush(timeout=3.0) is True
        assert (d / "2.jsonl").is_file()
    finally:
        release_stream.set()
        backend.flush(timeout=3.0)


# ---------------------------------------------------------------------------
# R4: NodeLogProxyServer 与 NodeAgent 停止生命周期（覆盖全部 5 类场景）
# ---------------------------------------------------------------------------


def test_r4_node_log_proxy_and_agent_stop_lifecycle_all_five_cases(redis_factory, tmp_path):
    """覆盖：初始化即停、正常启停、重复 stop、run_once/--once 正常退出、代理启动前抛错清理。"""
    log_root = tmp_path / "r4_logs"
    log_root.mkdir()

    # 1. 初始化后未启动直接停止（NEW -> CLOSED），绝不死锁
    proxy_new = NodeLogProxyServer(
        host="127.0.0.1", port=0, token="r4-token-1", log_root=log_root, node_id="node_r4_new"
    )
    assert proxy_new.state == NodeLogProxyServer.STATE_NEW
    t0 = time.monotonic()
    proxy_new.stop()
    assert time.monotonic() - t0 < 1.0
    assert proxy_new.state == NodeLogProxyServer.STATE_CLOSED
    # 3a. 重复停止幂等
    proxy_new.stop()
    with pytest.raises(RuntimeError):
        proxy_new.start()

    # 2 & 3b. 正常启动后停止及重复停止
    proxy_run = NodeLogProxyServer(
        host="127.0.0.1", port=0, token="r4-token-2", log_root=log_root, node_id="node_r4_run"
    )
    proxy_run.start()
    assert proxy_run.state == NodeLogProxyServer.STATE_RUNNING
    t0 = time.monotonic()
    proxy_run.stop()
    proxy_run.stop()
    assert time.monotonic() - t0 < 2.0
    assert proxy_run.state == NodeLogProxyServer.STATE_CLOSED

    # 4 & 5. NodeAgent.run_once()、CLI --once 与代理启动前失败
    pub_root = tmp_path / "r4_pub"
    pub_root.mkdir()
    ctrl_redis = redis_factory("r4_ctrl")
    biz_redis = redis_factory("r4_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="r4p", entry="r4_sync", target_id="dep_r4_1"
    )
    cfg = NodeConfig(
        node_id="node_r4_once",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="strider-worker:test",
        capacity=2,
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        log_proxy_token="r4-agent-token",
        checks=meta["checks"],
        reconcile_on_start=False,
    )

    # 4a. Python API run_once() 快速退出且释放资源
    agent_once = NodeAgent(cfg)
    t0 = time.monotonic()
    res = agent_once.run_once()
    assert time.monotonic() - t0 < 3.0
    assert res["node_id"] == "node_r4_once"
    assert agent_once.proxy is None
    assert agent_once._redis is None

    # 4b. CLI `--once` 正常返回 0 且不挂起
    checks_file = tmp_path / "r4_checks.json"
    checks_file.write_text(json.dumps(meta["checks"]), encoding="utf-8")
    cfg_file = tmp_path / "r4_node.json"
    cfg_file.write_text(
        json.dumps(
            {
                "node_id": "node_r4_cli",
                "deployment_id": meta["target_id"],
                "publications_root": str(pub_root),
                "log_root": str(log_root),
                "worker_image": "strider-worker:test",
                "capacity": 2,
                "control_redis": ctrl_redis.endpoint,
                "log_proxy": {"host": "127.0.0.1", "port": 0, "token": "r4-cli-tok"},
                "checks_file": str(checks_file),
                "reconcile_on_start": False,
            }
        ),
        encoding="utf-8",
    )
    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT / "backend" / "src")}
    proc = subprocess.run(
        [sys.executable, "-m", "strider_console.node_agent", "--config", str(cfg_file), "--once"],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr

    # 5. start() 在 proxy.start() 之前（publish_heartbeat 阶段）失败：清理不挂死，未启动代理正确关闭
    agent_fail = NodeAgent(cfg)
    with patch.object(agent_fail, "publish_heartbeat", side_effect=RuntimeError("heartbeat boom")):
        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="heartbeat boom"):
            agent_fail.start(start_supervisor=False)
        assert time.monotonic() - t0 < 2.0
    assert agent_fail.proxy is None
    assert agent_fail._redis is None


# ---------------------------------------------------------------------------
# R5: 旧告警 JSON 升级迁移、身份与首次时间恢复、冷却生效与残缺报错
# ---------------------------------------------------------------------------


def test_r5_legacy_v1_alert_state_upgrade_identity_cooldown_and_incomplete_reporting(console_engine):
    received: list[list[dict]] = []

    class _AMHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            received.append(json.loads(self.rfile.read(length).decode("utf-8")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _AMHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    try:
        # 场景 A：旧版 {generation, active} + 历史 alert_notification -> 精确恢复 project_id 与原始 startsAt
        orig_started = "2026-12-10T08:00:00Z"
        with console_engine.begin() as conn:
            conn.execute(
                alert_state.insert().values(
                    job_id="job_legacy_notif",
                    environment="prod",
                    conditions={"exit_unverified": {"generation": 3, "active": True}},
                )
            )
            conn.execute(
                alert_notification.insert().values(
                    job_id="job_legacy_notif",
                    environment="prod",
                    reason="exit_unverified",
                    payload={
                        "job_id": "job_legacy_notif",
                        "environment": "prod",
                        "project_id": "proj_legacy_a",
                        "reason": "exit_unverified",
                        "transition": "firing",
                        "event_id": "ev_v1_001",
                        "crawl_run_id": "cr_v1_001",
                        "execution_id": "exec_v1_001",
                        "owner_epoch": 2,
                        "job_generation": 3,
                        "checked_at": orig_started,
                    },
                )
            )

        # 场景 B：旧版 {generation, active} 无通知记录，但有 job/crawl_run 事实 -> 回填项目身份与稳定首次时间
        run_b = "cr_leg_b_" + uuid4().hex[:12]
        exec_b = "exec_leg_b_" + uuid4().hex[:12]
        _seed_basic_run(
            console_engine,
            project_id="proj_legacy_b",
            job_id="job_legacy_run",
            run_id=run_b,
            exec_id=exec_b,
            ctrl_id="run_" + uuid4().hex,
            control_status="failed",
            exit_status="UNVERIFIED",
        )
        with console_engine.begin() as conn:
            conn.execute(
                alert_state.insert().values(
                    job_id="job_legacy_run",
                    environment="prod",
                    conditions={"run_failed": {"generation": 1, "active": True}},
                )
            )

        # 场景 C：孤立旧活跃告警（无通知、无 job、无 run）-> 必须标记 migration_status='incomplete'，绝不发空 project_id 告警
        with console_engine.begin() as conn:
            conn.execute(
                alert_state.insert().values(
                    job_id="job_orphan_v1",
                    environment="prod",
                    conditions={"delivery_abnormal": {"generation": 1, "active": True}},
                )
            )

        hook = alerts.Webhook(
            f"http://127.0.0.1:{port}/api/v2/alerts",
            format="alertmanager",
            resync_interval_sec=60.0,
            alert_ttl_sec=240.0,
        )
        t0 = datetime(2026, 12, 15, 10, 0, 0)
        synced = hook.sync_alertmanager(console_engine, now_utc=t0, monotonic_now=100.0)
        assert synced == 2  # 仅 A、B 发送，孤立 C 跳过并显式报告
        assert hook.legacy_entries_migrated_total == 2
        assert hook.legacy_migration_failures_total == 1
        assert len(hook.incomplete_migrations) == 1
        assert hook.incomplete_migrations[0][:3] == ("job_orphan_v1", "prod", "delivery_abnormal")

        sent_by_job = {a["labels"]["job_id"]: a for batch in received for a in batch}
        assert set(sent_by_job) == {"job_legacy_notif", "job_legacy_run"}
        assert sent_by_job["job_legacy_notif"]["labels"]["project_id"] == "proj_legacy_a"
        assert sent_by_job["job_legacy_notif"]["startsAt"] == orig_started
        assert sent_by_job["job_legacy_run"]["labels"]["project_id"] == "proj_legacy_b"
        assert sent_by_job["job_legacy_run"]["startsAt"]

        # 冷却验证：连续两秒再次同步均命中 60s 冷却，返回 0（不再每秒刷屏）
        assert hook.sync_alertmanager(console_engine, now_utc=t0 + timedelta(seconds=1), monotonic_now=101.0) == 0
        assert hook.sync_alertmanager(console_engine, now_utc=t0 + timedelta(seconds=2), monotonic_now=102.0) == 0

        # 持久化验证：alert_state 已落盘 v2 结构，孤立条目已标记 incomplete
        with console_engine.connect() as conn:
            cond_a = conn.scalar(sa.select(alert_state.c.conditions).filter_by(job_id="job_legacy_notif", environment="prod"))
            cond_c = conn.scalar(sa.select(alert_state.c.conditions).filter_by(job_id="job_orphan_v1", environment="prod"))
        assert cond_a["exit_unverified"]["schema_version"] == 2
        assert cond_a["exit_unverified"]["starts_at"] == orig_started
        assert cond_a["exit_unverified"]["payload"]["project_id"] == "proj_legacy_a"
        assert cond_c["delivery_abnormal"]["migration_status"] == "incomplete"

        # 场景 D：scan() 重评同代同状态的旧 v1 条目时原地补齐 v2，不发重复 alert_notification
        with console_engine.begin() as conn:
            conn.execute(
                alert_state.update()
                .filter_by(job_id="job_legacy_run", environment="prod")
                .values(conditions={"run_failed": {"generation": 1, "active": True}})
            )
            conn.execute(
                execution.update()
                .where(execution.c.id == exec_b)
                .values(alert_due_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=1))
            )
            notif_before = conn.scalar(
                sa.select(sa.func.count())
                .select_from(alert_notification)
                .where(alert_notification.c.job_id == "job_legacy_run", alert_notification.c.reason == "run_failed")
            )
        alerts.scan(console_engine)
        with console_engine.connect() as conn:
            cond_b = conn.scalar(sa.select(alert_state.c.conditions).filter_by(job_id="job_legacy_run", environment="prod"))
            notif_after = conn.scalar(
                sa.select(sa.func.count())
                .select_from(alert_notification)
                .where(alert_notification.c.job_id == "job_legacy_run", alert_notification.c.reason == "run_failed")
            )
        assert cond_b["run_failed"]["schema_version"] == 2
        assert cond_b["run_failed"]["payload"]["project_id"] == "proj_legacy_b"
        assert notif_after == notif_before
    finally:
        srv.shutdown()
        srv.server_close()


# ---------------------------------------------------------------------------
# R6: 诊断领取统一 session -> diagnostic_operation 锁序与 1213 死锁有界重试
# ---------------------------------------------------------------------------


def test_r6_diagnostics_claim_locks_session_before_operation_and_retries_deadlock(console_engine):
    run_id = "cr_r6_" + uuid4().hex[:16]
    exec_id = "exec_r6_" + uuid4().hex[:16]
    ctrl_id = "run_" + uuid4().hex
    _seed_basic_run(
        console_engine,
        project_id="r6p",
        job_id="job_r6",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id=ctrl_id,
    )
    with console_engine.begin() as conn:
        access.create_account(conn, "r6_adm", "AdminPass_12345678!", [("r6p", "prod")])
        adm_tok = access.login(conn, "r6_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        uid = access.create_account(conn, "r6_op", "StrongPass_12345678!")
        access.set_role(conn, adm_sess, "r6p", "prod", uid, "operator")
        tok = access.login(conn, "r6_op", "StrongPass_12345678!")["access_token"]
        sess = access.authenticate(conn, f"Bearer {tok}", "diagnosis.read")
        op_id = "diag_" + uuid4().hex[:16]
        conn.execute(
            diagnostic_operation.insert().values(
                id=op_id,
                crawl_run_id=run_id,
                account_id=sess.caller,
                session_ref=sess.token_hash,
                kind="uncertain",
                state="PENDING",
            )
        )

    # 通过拦截 access.authorize 与执行顺序确认：authorize() 必须在锁定 diagnostic_operation 之前调用
    events_order: list[str] = []
    orig_authorize = access.authorize
    orig_execute = sa.engine.Connection.execute
    deadlock_injected = [False]

    def traced_authorize(conn, *args, **kwargs):
        events_order.append("authorize_session")
        return orig_authorize(conn, *args, **kwargs)

    def traced_execute(self, statement, *args, **kwargs):
        if isinstance(statement, sa.sql.Select):
            for_update = getattr(statement, "_for_update_arg", None)
            sql_text = str(statement)
            if "FROM diagnostic_operation" in sql_text:
                if for_update is not None:
                    events_order.append("lock_diagnostic_operation")
                    # 首次加锁时注入 InnoDB 1213 死锁，验证自动有界重试
                    if not deadlock_injected[0]:
                        deadlock_injected[0] = True
                        raise sa.exc.OperationalError(
                            "SELECT ... FOR UPDATE",
                            {},
                            Exception(1213, "Deadlock found when trying to get lock"),
                        )
                else:
                    events_order.append("unlocked_candidate_read")
        return orig_execute(self, statement, *args, **kwargs)

    with (
        patch.object(access, "authorize", side_effect=traced_authorize),
        patch.object(sa.engine.Connection, "execute", traced_execute),
        patch.object(diagnostics, "inspect_object", return_value=("DONE", "ok", {"items": []})),
    ):
        diagnostics.process_one(console_engine, control=object())

    # 校验首次与重试均严格满足：无锁读候选 -> 锁 session (authorize) -> 锁 diagnostic_operation
    first_auth = events_order.index("authorize_session")
    first_op_lock = events_order.index("lock_diagnostic_operation")
    assert events_order[0] == "unlocked_candidate_read"
    assert first_auth < first_op_lock
    assert deadlock_injected[0] is True

    with console_engine.connect() as conn:
        row = conn.execute(
            sa.select(diagnostic_operation.c.state, diagnostic_operation.c.reason).where(
                diagnostic_operation.c.id == op_id
            )
        ).one()
    assert row.state == "DONE"

    # 额外验证：注销后（session 删除且外键置空）领取工单保守拒绝
    op_id2 = "diag_" + uuid4().hex[:16]
    with console_engine.begin() as conn:
        conn.execute(
            diagnostic_operation.insert().values(
                id=op_id2,
                crawl_run_id=run_id,
                account_id=sess.caller,
                session_ref=sess.token_hash,
                kind="uncertain",
                state="PENDING",
            )
        )
        access.logout(conn, sess)
    diagnostics.process_one(console_engine, control=object())
    with console_engine.connect() as conn:
        row2 = conn.execute(
            sa.select(diagnostic_operation.c.state, diagnostic_operation.c.reason).where(
                diagnostic_operation.c.id == op_id2
            )
        ).one()
    assert row2.state == "REJECTED"


# ---------------------------------------------------------------------------
# R7: 平台侧增量投影（中间分页零全量读回，封口流式计算一致）
# ---------------------------------------------------------------------------


def test_r7_incremental_summarize_avoids_full_history_reads_until_seal(console_engine):
    run_id = "cr_r7_proj"
    runtime_id = "run_" + "7" * 32
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, {"sink_a": "items_a"})

    all_rows = [
        {
            "run_id": runtime_id,
            "sink_id": "sink_a",
            "target_table": "items_a",
            "evidence_source": "sink_commit",
            "ok": True,
            "status": "committed",
            "write_policy": "strict",
            "commit_id": f"{i:032x}",
            "request_id": f"req_{i:04d}",
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 2,
            "committed_count": 2,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": 2,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": 2,
        }
        for i in range(1, 251)
    ]
    receipts = Counter({(f"req_{i:04d}", 1): 2 for i in range(1, 251)})
    min_id, max_id = all_rows[0]["commit_id"], all_rows[-1]["commit_id"]

    evidence_full_scans: list[str] = []

    @sa.event.listens_for(console_engine, "before_cursor_execute")
    def _track_sql(_conn, _cursor, statement, _params, _ctx, _executemany):
        normalized = " ".join(statement.lower().split())
        if "from delivery_commit" in normalized and "evidence" in normalized and " in (" not in normalized:
            evidence_full_scans.append(normalized)

    try:
        # 批次 1..4（每批 50 条，未封口）：绝不允许任何无 IN 过滤的 delivery_commit.evidence 回读
        for batch_idx in range(4):
            batch = all_rows[batch_idx * 50 : (batch_idx + 1) * 50]
            with console_engine.begin() as conn:
                s = commits.summarize(
                    conn,
                    snap,
                    {
                        "sink_a": {
                            "receipts": None,
                            "commits": batch,
                            "incremental": True,
                            "seal": {
                                "source_count": 250,
                                "min_commit_id": min_id,
                                "max_commit_id": max_id,
                                "has_more": True,
                                "page_last_commit_id": batch[-1]["commit_id"],
                            },
                        }
                    },
                    persist=True,
                )[0]
            expected_n = (batch_idx + 1) * 50
            assert s["commit_count"] == expected_n
            assert s["inserted_count"] == expected_n * 2
            assert s["commit_range"] == {"first": min_id, "last": batch[-1]["commit_id"]}
            assert s["commit_digest"] is None
            assert s["watermark"]["sealed"] is False

        assert evidence_full_scans == [], f"中间分页不应全量读回历史 evidence: {evidence_full_scans}"

        # 批次 5（最终封口 + 收据校验）：单次流式分块计算规范 digest 并核对全部 250 条收据
        with console_engine.begin() as conn:
            s_final = commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": receipts,
                        "commits": all_rows[200:],
                        "incremental": True,
                        "seal": {
                            "source_count": 250,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": max_id,
                        },
                    }
                },
                persist=True,
            )[0]
        assert s_final["commit_count"] == 250
        assert s_final["inserted_count"] == 500
        assert s_final["commit_digest"] == commits._digest_ids([r["commit_id"] for r in all_rows])
        assert s_final["coverage"]["complete"] is True
        assert s_final["coverage"]["covered"] == 500
        assert len(evidence_full_scans) == 1  # 250 < LOOKUP_CHUNK(500)，仅流式分块 1 次

        # 批次 6（已封口轻量复核 recheck_unchanged）：零 evidence 回读
        evidence_full_scans.clear()
        with console_engine.begin() as conn:
            s_recheck = commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": None,
                        "commits": [],
                        "incremental": True,
                        "recheck_unchanged": True,
                        "seal": {
                            "source_count": 250,
                            "min_commit_id": min_id,
                            "max_commit_id": max_id,
                            "has_more": False,
                            "page_last_commit_id": max_id,
                            "receipt_count": 500,
                        },
                    }
                },
                persist=True,
            )[0]
        assert evidence_full_scans == []
        assert s_recheck["coverage"]["complete"] is True
        assert s_recheck["commit_digest"] == s_final["commit_digest"]
    finally:
        sa.event.remove(console_engine, "before_cursor_execute", _track_sql)


# ---------------------------------------------------------------------------
# 次要问题 4.1: 普通路由任务 NOOP 不得清除半开退避状态（含同步/异步与 send 本地早退）
# ---------------------------------------------------------------------------


def test_4_1_normal_dispatch_and_reconcile_noop_preserve_route_backoff(console_engine):
    now = [100.0]
    policy = DispatchPolicy(
        max_workers=2,
        route_failure_threshold=2,
        route_backoff_base_sec=5.0,
        route_backoff_max_sec=30.0,
    )
    tracker = RouteTracker(policy, clock=lambda: now[0])
    route = ("ctrl_flaky_41", "ns_41")

    try:
        # 触发 2 次传输故障进入退避，并推进到半开探测窗
        for i in range(2):
            assert tracker.try_acquire(route, item_id=f"fail_{i}", now=now[0])
            tracker.release(route, outcome=OUTCOME_TRANSPORT_FAILURE, item_id=f"fail_{i}", now=now[0])
        assert tracker.snapshot()[route]["consecutive_failures"] == 2
        now[0] = 106.0  # 退避到期进入半开探测

        # 1. _observe_ticket 对不存在/已失效工单返回 OUTCOME_NOOP -> 不清除退避
        assert dispatcher._observe_ticket(console_engine, control=object(), ticket=("missing_outbox", 1)) == OUTCOME_NOOP
        fut, err = tracker.submit(
            "normal",
            route,
            item_id="obs:missing_outbox",
            fn=lambda: dispatcher._observe_ticket(console_engine, control=object(), ticket=("missing_outbox", 1)),
            now=now[0],
        )
        assert err is None and fut is not None
        fut.result(timeout=2.0)
        assert tracker.snapshot()[route]["consecutive_failures"] == 2
        assert tracker.snapshot()[route]["probing"] is False

        # 2. send() 本地早退（找不到 CLAIMED 票据）返回 OUTCOME_NOOP -> 不清除退避
        assert dispatcher.send(console_engine, control=object(), ticket=dispatcher.Claim("missing_start", 1)) == OUTCOME_NOOP
        fut2, err2 = tracker.submit(
            "normal",
            route,
            item_id="start:missing",
            fn=lambda: dispatcher.send(console_engine, control=object(), ticket=dispatcher.Claim("missing_start", 1)),
            now=now[0],
        )
        assert err2 is None and fut2 is not None
        fut2.result(timeout=2.0)
        assert tracker.snapshot()[route]["consecutive_failures"] == 2

        # 3. 同步模式（max_workers=1，无线程池）_run_route_budget 同样保留 OUTCOME_NOOP，绝不误判为 bool("noop")==True
        sync_tracker = RouteTracker(
            DispatchPolicy(max_workers=1, route_failure_threshold=2, route_backoff_base_sec=5.0),
            clock=lambda: now[0],
        )
        try:
            assert sync_tracker.try_acquire(route, item_id="sf1", now=now[0])
            sync_tracker.release(route, outcome=OUTCOME_TRANSPORT_FAILURE, item_id="sf1", now=now[0])
            dispatcher._run_route_budget(
                [(route, ("missing_sync", 1))],
                tracker=sync_tracker,
                time_budget_sec=1.0,
                item_id_fn=lambda it: f"sync:{it[0]}",
                worker_fn=lambda _r, _it: OUTCOME_NOOP,
            )
            assert sync_tracker.snapshot()[route]["consecutive_failures"] == 1
        finally:
            sync_tracker.close(wait=True)
    finally:
        tracker.close(wait=True)


# ---------------------------------------------------------------------------
# 次要问题 4.2: 前端 LogViewport 将暂时摄取延迟与永久缺口、用户暂停解耦
# ---------------------------------------------------------------------------


def test_4_2_frontend_log_viewport_separates_transient_ingestion_lag_from_permanent_gaps():
    vue_src = (REPO_ROOT / "frontend" / "src" / "components" / "shared" / "LogViewport.vue").read_text(
        encoding="utf-8"
    )
    runs_ts = (REPO_ROOT / "frontend" / "src" / "api" / "runs.ts").read_text(encoding="utf-8")

    # 1. 暂时性摄取延迟与传输层暂不可达均不污染永久 logGapCounts
    assert "TRANSIENT_INGESTION_GAPS = new Set(['loki_ingestion_incomplete'])" in vue_src
    assert "TRANSIENT_TRANSPORT_GAPS = new Set([" in vue_src
    assert "'loki_unavailable'" in vue_src
    assert "if (TRANSIENT_INGESTION_GAPS.has(reason))" in vue_src
    # 2. 独立补采等待态、指数退避重试、手动暂停清等待态与恢复重置退避
    assert "ingestionWaiting.value = true" in vue_src
    assert "ingestionWaiting.value = false" in vue_src
    assert "'catching_up'" in vue_src
    assert "function resumeFollow()" in vue_src
    assert '@click="resumeFollow"' in vue_src
    assert 'v-if="ingestionWaiting && !paused && !error && !closed"' in vue_src
    assert 'v-else-if="!ingestionComplete && (paused || error) && !closed"' in vue_src
    # 3. SSE 消费日志帧，并将永久缺口范围去重展示（含无序号游标键、非永久/永久分离与瞬时传输不污染）
    assert "historyComplete" in vue_src
    assert "subscribeLogs" in vue_src
    assert "Accept: 'text/event-stream'" in runs_ts
    assert "reconnectAttempt = Math.min(reconnectAttempt + 1, 5)" in vue_src
    assert "timer = window.setTimeout(follow, delay)" in vue_src
    assert "let keepIngestionWaiting = false" in vue_src
    assert "if (!keepIngestionWaiting)" in vue_src
    assert "hasHistoryIncomplete" in vue_src
    assert "PERMANENT_LOG_GAP_REASONS = new Set([" in vue_src
    assert "(!closed.value && !ingestionComplete.value)" in vue_src
    assert "if (TRANSIENT_TRANSPORT_GAPS.has(event.reason))" in vue_src
    assert "`cur:${event.cursor}`" in vue_src
    assert "permanent_gaps?: PermanentLogGap[]" in runs_ts
    assert "lost_seq_from?: number" in runs_ts
    assert "permanentGapDetails" in vue_src


# ---------------------------------------------------------------------------
# 二轮独立复核（P1 -> P2 -> P3）针对性回归测试
# ---------------------------------------------------------------------------


def test_r1_r7_p1_recheck_unchanged_survives_20_deferred_rounds_and_rejects_missing_receipts(console_engine):
    """P1 #1: verified_sealed_revision 跨越 >16 轮 recheck_deferred 仍精准恢复首轮封口摘要；
    且 receipts=None 或 recheck_unchanged 失配时绝不允许误判 coverage.complete=True。
    """
    run_id = "cr_p1_recheck20"
    runtime_id = "run_" + "8" * 32
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, {"sink_a": "items_a", "sink_b": "items_b"})

    rows_a = [
        {
            "run_id": runtime_id,
            "sink_id": "sink_a",
            "target_table": "items_a",
            "evidence_source": "sink_commit",
            "ok": True,
            "status": "committed",
            "write_policy": "strict",
            "commit_id": f"{i:032x}",
            "request_id": f"req_a_{i}",
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 2,
            "committed_count": 2,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": 2,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": 2,
        }
        for i in range(1, 6)
    ]
    receipts_a = Counter({(f"req_a_{i}", 1): 2 for i in range(1, 6)})
    min_a, max_a = rows_a[0]["commit_id"], rows_a[-1]["commit_id"]

    # 直接传入 receipts=None 且未封口复核：必须拒绝 complete=True
    with console_engine.begin() as conn:
        s_norec = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": None,
                    "commits": rows_a,
                    "incremental": True,
                    "seal": {"source_count": 5, "min_commit_id": min_a, "max_commit_id": max_a, "has_more": False},
                },
                "sink_b": {"receipts": None, "commits": [], "incremental": True, "seal": {"has_more": True}},
            },
            persist=False,
        )[0]
    assert s_norec["coverage"]["complete"] is False
    assert "evidence_scan_incomplete" in s_norec["coverage"]["gaps"]

    # 第 1 轮：sink_a 完整封口（rev 1），sink_b 仍在进行中
    with console_engine.begin() as conn:
        s1 = {
            s["sink_id"]: s
            for s in commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": receipts_a,
                        "commits": rows_a,
                        "incremental": True,
                        "seal": {
                            "source_count": 5,
                            "min_commit_id": min_a,
                            "max_commit_id": max_a,
                            "has_more": False,
                            "page_last_commit_id": max_a,
                        },
                    },
                    "sink_b": {"receipts": None, "commits": [], "incremental": True, "seal": {"has_more": True}},
                },
                persist=True,
            )
        }
    assert s1["sink_a"]["coverage"]["complete"] is True
    rev1_digest = s1["sink_a"]["commit_digest"]
    assert rev1_digest is not None

    # 连续 20 轮（>16）sink_a 均为 recheck_deferred，持续推进修订号
    for _ in range(20):
        with console_engine.begin() as conn:
            sd = {
                s["sink_id"]: s
                for s in commits.summarize(
                    conn,
                    snap,
                    {
                        "sink_a": {
                            "receipts": None,
                            "commits": [],
                            "incremental": True,
                            "recheck_deferred": True,
                            "seal": {"budget_exhausted": True, "has_more": False},
                        },
                        "sink_b": {"receipts": None, "commits": [], "incremental": True, "seal": {"has_more": True}},
                    },
                    persist=True,
                )
            }
        assert sd["sink_a"]["coverage"]["complete"] is False

    # 第 22 轮：sink_a 走 recheck_unchanged -> 精准通过 verified_sealed_revision 恢复 rev 1 完整封口结果
    with console_engine.begin() as conn:
        s_ok = {
            s["sink_id"]: s
            for s in commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": None,
                        "commits": [],
                        "incremental": True,
                        "recheck_unchanged": True,
                        "seal": {
                            "source_count": 5,
                            "min_commit_id": min_a,
                            "max_commit_id": max_a,
                            "has_more": False,
                            "receipt_count": 10,
                        },
                    },
                    "sink_b": {"receipts": None, "commits": [], "incremental": True, "seal": {"has_more": True}},
                },
                persist=True,
            )
        }
    assert s_ok["sink_a"]["coverage"]["complete"] is True
    assert s_ok["sink_a"]["coverage"]["receipts"] == 10
    assert s_ok["sink_a"]["commit_digest"] == rev1_digest

    # 若 recheck_unchanged 携带失配的 receipt_count，必须保守降级为不完整而非伪造 complete=True
    with console_engine.begin() as conn:
        s_bad = {
            s["sink_id"]: s
            for s in commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": None,
                        "commits": [],
                        "incremental": True,
                        "recheck_unchanged": True,
                        "seal": {
                            "source_count": 5,
                            "min_commit_id": min_a,
                            "max_commit_id": max_a,
                            "has_more": False,
                            "receipt_count": 999,
                        },
                    },
                    "sink_b": {"receipts": None, "commits": [], "incremental": True, "seal": {"has_more": True}},
                },
                persist=True,
            )
        }
    assert s_bad["sink_a"]["coverage"]["complete"] is False
    assert "evidence_scan_incomplete" in s_bad["sink_a"]["coverage"]["gaps"]


def test_r1_p1_unvisited_starved_sink_takes_priority_over_partial_front_sink(console_engine, monkeypatch):
    """P1 #2: 前置 sink_a 扫完提交页后恰好耗尽预算（进入 verify_receipts），sink_b 0 查询挨饿；
    第 2 轮 next_sink 必须优先调度未访问的 sink_b，且 sink_a 在被延迟轮次中不得丢掉 commits_sealed 状态。
    """
    biz_engine = _make_fake_biz_mysql_engine()
    try:
        run_id = "cr_r1_p1_unvisited"
        runtime_id = "run_" + "9" * 32
        sink_targets = {"sink_a": "items_a", "sink_b": "items_b"}
        _insert_biz_commits(biz_engine, runtime_id, "sink_a", "items_a", count=6, offset=0)
        _insert_biz_commits(biz_engine, runtime_id, "sink_b", "items_b", count=6, offset=100)

        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, sink_targets)

        clock = [3000.0]
        calls: list[tuple[str, str]] = []
        orig_page = sink_commits._read_commit_page
        orig_receipts = sink_commits._read_bounded_receipts

        def timed_page(conn, run, sink, *, after_commit_id, batch_limit):
            calls.append(("page", sink))
            # 首次页查耗时 2.6s 耗尽单轮时间预算，迫使本轮跳过 receipts 与另一 sink
            clock[0] += 2.6
            return orig_page(conn, run, sink, after_commit_id=after_commit_id, batch_limit=batch_limit)

        def timed_receipts(conn, run, sink, *, max_receipt_rows, known_total=None):
            calls.append(("receipts", sink))
            clock[0] += 0.2
            return orig_receipts(conn, run, sink, max_receipt_rows=max_receipt_rows, known_total=known_total)

        monkeypatch.setattr(sink_commits.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(sink_commits, "_read_commit_page", timed_page)
        monkeypatch.setattr(sink_commits, "_read_bounded_receipts", timed_receipts)

        # 第 1 轮：sink_a 扫完 commits 后超时（pending receipts），sink_b 0 访问 -> next_sink 必须选 sink_b
        with console_engine.begin() as conn:
            wm1 = commits.archived_watermarks(conn, run_id)
        with biz_engine.connect() as bconn:
            inp1 = sink_commits.read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm1, batch_limit=50, time_budget_sec=2.5
            )
        assert inp1["sink_a"]["seal"]["receipts_pending"] is True
        assert inp1["sink_b"]["seal"]["budget_exhausted"] is True
        assert inp1.next_sink == "sink_b"
        with console_engine.begin() as conn:
            commits.summarize(conn, snap, inp1, persist=True)
            wm2 = commits.archived_watermarks(conn, run_id)
        assert wm2.next_sink == "sink_b"
        assert wm2.sink_states["sink_a"]["stage"] == "verify_receipts"

        # 第 2 轮：sink_b 优先推进；sink_a 被跳过后仍保持 verify_receipts（不退回重扫 commits）
        calls.clear()
        with biz_engine.connect() as bconn:
            inp2 = sink_commits.read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm2, batch_limit=50, time_budget_sec=2.5
            )
        assert calls[0] == ("page", "sink_b")
        assert inp2["sink_a"]["seal"]["budget_exhausted"] is True
        with console_engine.begin() as conn:
            commits.summarize(conn, snap, inp2, persist=True)
            wm3 = commits.archived_watermarks(conn, run_id)
        assert wm3.sink_states["sink_a"]["stage"] == "verify_receipts"
        assert wm3.sink_states["sink_b"]["stage"] == "verify_receipts"

        # 第 3 轮：两个 sink 均只补收据校验即收敛
        with biz_engine.connect() as bconn:
            inp3 = sink_commits.read_inputs(
                bconn, snap, "srv_b3", "biz_b3", watermarks=wm3, batch_limit=50, time_budget_sec=2.5
            )
        with console_engine.begin() as conn:
            sums3 = {s["sink_id"]: s for s in commits.summarize(conn, snap, inp3, persist=True)}
        assert sums3["sink_a"]["coverage"]["complete"] is True
        assert sums3["sink_b"]["coverage"]["complete"] is True
    finally:
        biz_engine.dispose()


def test_r7_p1_commit_missing_streams_reserved_and_unavailable_preserves_projection(console_engine):
    """P1 #6 + P2: commit_missing 且有 receipts 时必须流式汇总 reserved，避免伪造 receipt_mismatch / covered=0；
    遇到瞬时 unavailable (commits=None) 必须保留既有增量 projection，恢复时零全量重建。
    """
    run_id = "cr_r7_p1_missing"
    runtime_id = "run_" + "6" * 32
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, {"sink_a": "items_a"})

    rows = [
        {
            "run_id": runtime_id,
            "sink_id": "sink_a",
            "target_table": "items_a",
            "evidence_source": "sink_commit",
            "ok": True,
            "status": "committed",
            "write_policy": "strict",
            "commit_id": f"{i:032x}",
            "request_id": f"req_m_{i}",
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 2,
            "committed_count": 2,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": 0,
            "inserted_count": 2,
            "updated_count": 0,
            "ignored_count": 0,
            "affected_rows": 2,
        }
        for i in range(1, 11)
    ]
    receipts = Counter({(f"req_m_{i}", 1): 2 for i in range(1, 11)})

    # 1. 归档 10 条但源端仅剩 8 条（source_count=8 < archived_count=10）-> 触发 commit_missing，
    #    但 receipts 与已归档 10 条一致，必须流式汇总 reserved，绝不能误报 receipt_mismatch 或 covered=0
    with console_engine.begin() as conn:
        s_miss = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": receipts,
                    "commits": rows,
                    "incremental": True,
                    "seal": {
                        "source_count": 8,
                        "min_commit_id": rows[0]["commit_id"],
                        "max_commit_id": rows[-1]["commit_id"],
                        "has_more": False,
                    },
                }
            },
            persist=True,
        )[0]
    assert s_miss["coverage"]["covered"] == 20
    assert s_miss["coverage"]["receipts"] == 20
    assert s_miss["coverage"]["complete"] is False
    assert "commit_missing" in s_miss["coverage"]["gaps"]
    assert "receipt_mismatch" not in s_miss["coverage"]["gaps"]
    with console_engine.connect() as conn:
        wm = commits.archived_watermarks(conn, run_id)
    assert wm.sink_states["sink_a"]["stage"] != "verify_receipts"

    # 2. 瞬时 unavailable (commits=None, receipts=None) 后，下一轮增量批次不得触发全表 evidence 重建
    with console_engine.begin() as conn:
        s_unavail = commits.summarize(
            conn,
            snap,
            {"sink_a": {"receipts": None, "commits": None, "incremental": True, "seal": {"unavailable": True}}},
            persist=True,
        )[0]
    assert s_unavail["coverage"]["complete"] is False

    evidence_full_scans: list[str] = []

    @sa.event.listens_for(console_engine, "before_cursor_execute")
    def _track_sql(_conn, _cursor, statement, _params, _ctx, _executemany):
        norm = " ".join(statement.lower().split())
        if "from delivery_commit" in norm and "evidence" in norm and " in (" not in norm:
            evidence_full_scans.append(norm)

    try:
        extra_row = {**rows[-1], "commit_id": f"{11:032x}", "request_id": "req_m_11"}
        with console_engine.begin() as conn:
            s_rec = commits.summarize(
                conn,
                snap,
                {
                    "sink_a": {
                        "receipts": None,
                        "commits": [extra_row],
                        "incremental": True,
                        "seal": {
                            "source_count": 12,
                            "min_commit_id": rows[0]["commit_id"],
                            "max_commit_id": extra_row["commit_id"],
                            "has_more": True,
                            "page_last_commit_id": extra_row["commit_id"],
                        },
                    }
                },
                persist=True,
            )[0]
        assert s_rec["commit_count"] == 11
        assert evidence_full_scans == []
    finally:
        sa.event.remove(console_engine, "before_cursor_execute", _track_sql)


def test_r2_p1_large_2500_late_arrival_pushdown_backward_cross_page_gap_and_stream_retry():
    """P1 #3 + P2: 2500 行大运行在 seq=2400 晚到且时间戳偏早时，LogQL seq>= 下推与 BACKWARD 兜底均无活锁；
    跨页永久缺口通过 :g1 透传保持最终 history_complete=False；stream() 对摄取延迟自动退避续传不断流。
    """
    ctrl_id = "run_" + "7" * 32
    exec_id = "exec_" + "7" * 32
    base_ns = 1700001000_000_000_000
    created_at = datetime.fromtimestamp(1700000900, UTC).replace(tzinfo=None)

    def _build_rows() -> list[tuple[int, str]]:
        out = []
        for s in range(1, 2501):
            if s == 2400:
                # 晚到且源时间早于前 120 秒（远超 60s 窗口）
                ts = base_ns + 1_000_000
            else:
                ts = base_ns + s * 100_000_000
            ev = (
                {"type": "end", "seq": s, "control_run_id": ctrl_id, "owner_epoch": 1}
                if s == 2500
                else {"type": "log", "seq": s, "message": f"line-{s}", "control_run_id": ctrl_id, "owner_epoch": 1}
            )
            out.append((ts, json.dumps(ev)))
        return out

    # A1. 真实 Loki 支持 `| seq >= N` 下推：从 confirmed_seq=2399 一步定点捞回 seq=2400..2500
    rows_2500 = _build_rows()
    srv_pushdown = _StrictLokiServer(rows_2500, support_seq_filter=True)
    try:
        reader = logs.LokiReader({"base_url": srv_pushdown.base_url}, ctrl_id, exec_id, 1, run_created_at=created_at)
        cursor_2399 = f"{reader.prefix}{base_ns + 2399 * 100_000_000}:0:s2399"
        p = reader.page(cursor_2399, 200)
        assert p["events"][0]["seq"] == 2400
        assert p["events"][-1]["seq"] == 2500
        assert p["closed"] is True
        assert p["history_complete"] is True
        assert any("| seq >= 2400" in req["query"] for req in srv_pushdown.requests)
    finally:
        srv_pushdown.close()

    # A2. 即使后端替身忽略 `| seq >= N`，当 seq=2400 位于前 2397 行之后（超出 FORWARD 上限）且早于 seq=2399 时，
    #     BACKWARD 反向翻页兜底仍能跨 2400 行捞回 seq=2400 并完整封口
    rows_2500_backward = []
    for s in range(1, 2501):
        if s == 2400:
            ts = base_ns + 2398 * 100_000_000 - 50_000_000
        else:
            ts = base_ns + s * 100_000_000
        ev = (
            {"type": "end", "seq": s, "control_run_id": ctrl_id, "owner_epoch": 1}
            if s == 2500
            else {"type": "log", "seq": s, "message": f"line-{s}", "control_run_id": ctrl_id, "owner_epoch": 1}
        )
        rows_2500_backward.append((ts, json.dumps(ev)))

    srv_fallback = _StrictLokiServer(rows_2500_backward, support_seq_filter=False)
    try:
        reader2 = logs.LokiReader({"base_url": srv_fallback.base_url}, ctrl_id, exec_id, 1, run_created_at=created_at)
        cursor_2399 = f"{reader2.prefix}{base_ns + 2399 * 100_000_000}:0:s2399"
        p2 = reader2.page(cursor_2399, 200)
        assert p2["events"][0]["seq"] == 2400
        assert p2["events"][-1]["seq"] == 2500
        assert p2["closed"] is True
        assert p2["history_complete"] is True
        assert any(req["direction"] == "BACKWARD" for req in srv_fallback.requests)
    finally:
        srv_fallback.close()

    # B. 跨页永久缺口：第 1 页含 write_failed 永久缺口，第 2 页仅含 end -> 游标携带 :g1，终页 history_complete=False
    gap_rows = [
        (base_ns + 10, json.dumps({"type": "log", "seq": 1, "message": "m1", "control_run_id": ctrl_id, "owner_epoch": 1})),
        (
            base_ns + 20,
            json.dumps(
                {
                    "type": "gap",
                    "reason": "write_failed",
                    "permanent": True,
                    "seq": 2,
                    "lost_seq_from": 2,
                    "lost_seq_to": 3,
                    "count": 2,
                    "control_run_id": ctrl_id,
                    "owner_epoch": 1,
                }
            ),
        ),
        (base_ns + 30, json.dumps({"type": "end", "seq": 4, "control_run_id": ctrl_id, "owner_epoch": 1})),
    ]
    srv_gap = _StrictLokiServer(gap_rows)
    try:
        reader_gap = logs.LokiReader({"base_url": srv_gap.base_url}, ctrl_id, exec_id, 1, run_created_at=created_at)
        pg1 = reader_gap.page(None, 2)
        assert pg1["closed"] is False
        assert ":g1" in (pg1["next_cursor"] or "")
        pg2 = reader_gap.page(pg1["next_cursor"], 2)
        assert pg2["closed"] is True
        assert pg2["ingestion_complete"] is True
        assert pg2["history_complete"] is False
    finally:
        srv_gap.close()

    # C. LokiReader.stream() 遇到暂时性 loki_ingestion_incomplete 时持续退避等待，补齐后不断流交付到 end
    stream_rows = [
        (base_ns + 100, json.dumps({"type": "log", "seq": 1, "message": "s1", "control_run_id": ctrl_id, "owner_epoch": 1})),
        (base_ns + 300, json.dumps({"type": "log", "seq": 3, "message": "s3", "control_run_id": ctrl_id, "owner_epoch": 1})),
    ]
    srv_stream = _StrictLokiServer(stream_rows)
    try:
        def _inject_late():
            time.sleep(0.15)
            stream_rows.append(
                (base_ns + 200, json.dumps({"type": "log", "seq": 2, "message": "s2", "control_run_id": ctrl_id, "owner_epoch": 1}))
            )
            stream_rows.append(
                (base_ns + 400, json.dumps({"type": "end", "seq": 4, "control_run_id": ctrl_id, "owner_epoch": 1}))
            )

        injector = threading.Thread(target=_inject_late, daemon=True)
        injector.start()
        reader_s = logs.LokiReader({"base_url": srv_stream.base_url}, ctrl_id, exec_id, 1, run_created_at=created_at)
        first_page = reader_s.page(None, 50)
        assert first_page["gap"] == "loki_ingestion_incomplete"
        chunks = list(reader_s.stream(first_page, 50))
        injector.join(timeout=2.0)
        delivered_seqs = []
        for raw in chunks:
            for line in raw.splitlines():
                if line.startswith("data: "):
                    ev = json.loads(line[len("data: ") :])
                    if "seq" in ev:
                        delivered_seqs.append(ev["seq"])
        assert delivered_seqs == [1, 2, 3, 4]
        assert any("event: end" in raw for raw in chunks)
    finally:
        srv_stream.close()


def test_r3_p1_spawn_error_writes_interrupted_reattach_nonblocking_and_phase2_mtime_guard(tmp_path, monkeypatch):
    """P1 #4: spawn(resume=False) 采集异常重入 writing() 不得抛 FileExistsError 吞掉 collector_interrupted；
    P1 #5: 另一进程/FD 持有目录写锁时 reattach() 必须非阻塞立即返回 False；
    P2: Phase 2 容量淘汰时若目录在扫描后 mtime 推进，必须中止删除。
    """
    # A. P1 #4: spawn() 路径中途抛错仍能重入 writing() 写入 collector_interrupted
    run_spawn = "run_" + "a" * 32
    spawn_root = tmp_path / "spawn_err"
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    os.close(out_w)
    os.close(err_w)

    class _DummyProc:
        returncode = 1

        def wait(self, timeout=None):
            return 1

        def poll(self):
            return 1

    backend_spawn = DockerLoggingBackend(
        "worker:test",
        spawn_root,
        node_id="node_spawn",
        log_stream_factory=lambda _ref, *, since=None: (_DummyProc(), os.fdopen(out_r, "rb"), os.fdopen(err_r, "rb")),
    )
    jdir_spawn = logs.directory(spawn_root, run_spawn, 1, node_id="node_spawn")
    journal_spawn = logs.Journal(jdir_spawn, 65536, 4, resume=False)
    journal_spawn.reserve()
    cap_spawn = Capture(journal_spawn, 32, execution_id=run_spawn, owner_epoch=1, control_run_id=run_spawn)
    with patch.object(cap_spawn, "persist", side_effect=RuntimeError("midstream boom")):
        backend_spawn._collect(cap_spawn, "docker:cid_spawn", reattached=False)
    spawn_events = [
        json.loads(line)
        for seg in sorted(jdir_spawn.glob("*.jsonl"), key=lambda p: int(p.stem))
        for line in seg.read_text(encoding="utf-8").splitlines()
    ]
    assert any(e.get("type") == "gap" and e.get("reason") == "collector_interrupted" for e in spawn_events)

    # B. P1 #5: 外部 FD 持有目录排他锁时 reattach() 必须非阻塞立即返回 False
    run_locked = "run_" + "b" * 32
    lock_root = tmp_path / "lock_nonblock"
    jdir_locked = logs.directory(lock_root, run_locked, 1, node_id="node_nb")
    jdir_locked.mkdir(parents=True)
    lock_fd = os.open(jdir_locked, os.O_RDONLY)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        backend_nb = DockerLoggingBackend("worker:test", lock_root, node_id="node_nb")
        t0 = time.monotonic()
        attached = backend_nb.reattach(run_id=run_locked, owner_epoch=1, execution_ref="docker:cid_nb")
        elapsed = time.monotonic() - t0
        assert attached is False
        assert elapsed < 0.3
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)

    # C. P2: Phase 2 容量淘汰前检测到 mtime 推进 -> 必须放弃删除
    gc_root = tmp_path / "gc_phase2"
    d1 = logs.directory(gc_root, "run_" + "c" * 32, 1, node_id="node_gc2")
    d2 = logs.directory(gc_root, "run_" + "d" * 32, 1, node_id="node_gc2")
    for idx, d in enumerate((d1, d2)):
        j = logs.Journal(d, 65536, 4)
        with j.writing():
            j.emit({"type": "log", "seq": 1, "message": "x" * 200, "at": 1700000000.0 + idx})
    base_t = time.time() - 5000
    for offset, d in ((0, d1), (100, d2)):
        for f in d.iterdir():
            os.utime(f, (base_t + offset, base_t + offset))
        os.utime(d, (base_t + offset, base_t + offset))

    orig_iter = logs._iter_journal_dirs
    bumped = [False]

    def iter_and_bump_d1(root):
        items = list(orig_iter(root))
        for item in items:
            yield item
        if not bumped[0]:
            bumped[0] = True
            # 模拟扫描后有新写者向 d1 追写并释放锁，推进 d1 的 mtime
            fresh_t = time.time()
            (d1 / "2.jsonl").write_text('{"type":"log"}\n', encoding="utf-8")
            os.utime(d1 / "2.jsonl", (fresh_t, fresh_t))
            os.utime(d1, (fresh_t, fresh_t))

    monkeypatch.setattr(logs, "_iter_journal_dirs", iter_and_bump_d1)
    res = logs.prune_node_journals(gc_root, max_total_bytes=1, max_age_seconds=None, now=time.time())
    assert d1.is_dir(), "Phase 2 容量淘汰不得删除扫描后 mtime 已推进的目录"
    assert not d2.exists()
    assert res["removed_dirs"] == 1
    assert res["skipped_active"] >= 1


def test_r5_p2_multi_gen_notifications_skip_inactive_scan_self_heal_and_strict_sync_ts(console_engine):
    """P2 (R5): 多代通知严禁串用旧周期或把 resolved 当 starts_at；非活跃旧告警跳过 crawl_run 扫描；
    incomplete 条目在元数据恢复后周期自愈且不重复累增失败计数；部分批次失败不推进 last_sync_success_at。
    """
    fail_post_on: set[int] = set()
    post_count = [0]
    received: list[list[dict]] = []

    class _AMHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            post_count[0] += 1
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if post_count[0] in fail_post_on:
                self.send_response(500)
                self.end_headers()
                return
            received.append(body)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _AMHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        now_t = datetime(2026, 12, 15, 12, 0, 0)
        # 1. 多代通知：gen=1 firing + gen=1 resolved，而当前 state 为 gen=2 active=True（gen=2 firing 丢失）
        with console_engine.begin() as conn:
            conn.execute(project.insert().values(id="proj_mg", repository="https://example.com/mg.git"))
            conn.execute(
                release.insert().values(
                    id="rel_mg",
                    project_id="proj_mg",
                    git_sha="a" * 40,
                    image_digest="sha256:" + "a" * 64,
                    lock_digest="sha256:" + "a" * 64,
                    manifest="apiVersion: strider.console/v1",
                    registry={},
                    framework_version="1.0.0",
                    validation={"verified": True},
                )
            )
            conn.execute(
                deployment.insert().values(
                    id="dep_mg",
                    project_id="proj_mg",
                    release_id="rel_mg",
                    environment="prod",
                    pool="default",
                    control_ref="ctrl_mg",
                    namespace="ns_mg",
                    config_revision="c1",
                    binding_revision="b1",
                    bindings={},
                    readiness={"strict": True},
                )
            )
            conn.execute(
                job.insert().values(
                    id="job_mg",
                    project_id="proj_mg",
                    deployment_id="dep_mg",
                    revision=1,
                    entry="s",
                    parameters={},
                    mutex_rules={},
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )
            conn.execute(
                alert_notification.insert().values(
                    job_id="job_mg",
                    environment="prod",
                    reason="run_failed",
                    payload={
                        "job_id": "job_mg",
                        "environment": "prod",
                        "project_id": "proj_mg",
                        "reason": "run_failed",
                        "transition": "firing",
                        "job_generation": 1,
                        "checked_at": "2026-12-01T00:00:00Z",
                    },
                )
            )
            conn.execute(
                alert_notification.insert().values(
                    job_id="job_mg",
                    environment="prod",
                    reason="run_failed",
                    payload={
                        "job_id": "job_mg",
                        "environment": "prod",
                        "project_id": "proj_mg",
                        "reason": "run_failed",
                        "transition": "resolved",
                        "job_generation": 1,
                        "checked_at": "2026-12-02T00:00:00Z",
                    },
                )
            )
            conn.execute(
                alert_state.insert().values(
                    job_id="job_mg",
                    environment="prod",
                    conditions={
                        "run_failed": {"generation": 2, "active": True},
                        "start_overdue": {"generation": 1, "active": False},
                    },
                )
            )

        # 监听 SQL：升级非活跃 start_overdue（无通知、有 job.project_id）时不得扫描 crawl_run
        crawl_run_queries: list[str] = []

        @sa.event.listens_for(console_engine, "before_cursor_execute")
        def _watch_sql(_conn, _cursor, statement, _params, _ctx, _executemany):
            if "from crawl_run" in " ".join(statement.lower().split()):
                crawl_run_queries.append(statement)

        try:
            with console_engine.begin() as conn:
                entry_inactive, st_inact = alerts._recover_legacy_entry(
                    conn, "job_mg", "prod", "start_overdue", {"generation": 1, "active": False}, now_utc=now_t
                )
                assert st_inact == "migrated"
                assert entry_inactive["payload"]["project_id"] == "proj_mg"
                assert crawl_run_queries == []

                entry_active, st_act = alerts._recover_legacy_entry(
                    conn, "job_mg", "prod", "run_failed", {"generation": 2, "active": True}, now_utc=now_t
                )
                assert st_act == "migrated"
                # 绝不能借用 gen 1 的 firing 或 resolved 时间
                assert entry_active["starts_at"] == "2026-12-15T12:00:00Z"
                assert entry_active["payload"]["job_generation"] == 2
        finally:
            sa.event.remove(console_engine, "before_cursor_execute", _watch_sql)

        # 2. 孤立 incomplete 告警：不推进 last_sync_success_at、不因迁移其他行而重复计数、恢复 job 后自动自愈
        with console_engine.begin() as conn:
            conn.execute(alert_state.delete())
            conn.execute(
                alert_state.insert().values(
                    job_id="job_heal_v1",
                    environment="prod",
                    conditions={"delivery_abnormal": {"generation": 1, "active": True}},
                )
            )
        hook = alerts.Webhook(
            f"http://127.0.0.1:{port}/api/v2/alerts",
            format="alertmanager",
            resync_interval_sec=60.0,
            incomplete_retry_interval_sec=300.0,
        )
        assert hook.sync_alertmanager(console_engine, now_utc=now_t, monotonic_now=100.0) == 0
        assert hook.legacy_migration_failures_total == 1
        assert hook.last_sync_success_at is None  # 存在 incomplete 且无已同步告警时不可宣称同步成功

        # 新增另一条可迁移旧告警，再次同步时 job_heal_v1 不应重复累增 failures_total
        with console_engine.begin() as conn:
            conn.execute(
                alert_state.insert().values(
                    job_id="job_mg",
                    environment="prod",
                    conditions={"run_failed": {"generation": 2, "active": True}},
                )
            )
        assert hook.sync_alertmanager(console_engine, now_utc=now_t + timedelta(seconds=10), monotonic_now=110.0) == 1
        assert hook.legacy_migration_failures_total == 1

        # 恢复 job_heal_v1 元数据，跨越 incomplete_retry_interval_sec 后自动自愈并成功续报
        with console_engine.begin() as conn:
            conn.execute(
                job.insert().values(
                    id="job_heal_v1",
                    project_id="proj_mg",
                    deployment_id="dep_mg",
                    revision=1,
                    entry="s",
                    parameters={},
                    mutex_rules={},
                    acceptance_rules={},
                    recovery_mode="none",
                )
            )
        t_heal = now_t + timedelta(seconds=420)
        synced_heal = hook.sync_alertmanager(console_engine, now_utc=t_heal, monotonic_now=520.0)
        assert synced_heal == 2
        assert hook.incomplete_migrations == []
        assert hook.last_sync_success_at == t_heal

        # 3. 部分批次失败（batch_size=1，第 2 批返回 500）不得推进 last_sync_success_at
        post_count[0] = 0
        fail_post_on.add(2)
        t_partial = t_heal + timedelta(seconds=120)
        synced_partial = hook.sync_alertmanager(
            console_engine, now_utc=t_partial, monotonic_now=640.0, batch_size=1
        )
        assert synced_partial == 1
        assert hook.last_sync_success_at == t_heal  # 维持上一次全量成功时间
    finally:
        srv.shutdown()
        srv.server_close()


def test_r6_p2_diagnostics_skips_locked_head_op_and_claims_second_op(console_engine):
    """P2 (R6): 当队首 PENDING 诊断工单正被另一并发事务锁定时，process_one 必须推进游标领取第 2 条工单，避免队头阻塞。"""
    run_id = "cr_r6_hol_" + uuid4().hex[:12]
    exec_id = "exec_r6_hol_" + uuid4().hex[:12]
    _seed_basic_run(
        console_engine,
        project_id="r6p_hol",
        job_id="job_r6_hol",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id="run_" + uuid4().hex,
    )
    t_base = datetime(2026, 12, 15, 11, 0, 0)
    op1_id = "diag_hol_1_" + uuid4().hex[:8]
    op2_id = "diag_hol_2_" + uuid4().hex[:8]
    with console_engine.begin() as conn:
        access.create_account(conn, "r6_hol_adm", "AdminPass_12345678!", [("r6p_hol", "prod")])
        adm_tok = access.login(conn, "r6_hol_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        uid = access.create_account(conn, "r6_hol_op", "StrongPass_12345678!")
        access.set_role(conn, adm_sess, "r6p_hol", "prod", uid, "operator")
        tok = access.login(conn, "r6_hol_op", "StrongPass_12345678!")["access_token"]
        sess = access.authenticate(conn, f"Bearer {tok}", "diagnosis.read")
        conn.execute(
            diagnostic_operation.insert().values(
                [
                    {
                        "id": op1_id,
                        "crawl_run_id": run_id,
                        "account_id": sess.caller,
                        "session_ref": sess.token_hash,
                        "kind": "uncertain",
                        "state": "PENDING",
                        "created_at": t_base,
                    },
                    {
                        "id": op2_id,
                        "crawl_run_id": run_id,
                        "account_id": sess.caller,
                        "session_ref": sess.token_hash,
                        "kind": "uncertain",
                        "state": "PENDING",
                        "created_at": t_base + timedelta(seconds=1),
                    },
                ]
            )
        )

    orig_execute = sa.engine.Connection.execute

    class _EmptyRes:
        def first(self):
            return None

    def skip_locked_head(self, statement, *args, **kwargs):
        if (
            isinstance(statement, sa.sql.Select)
            and getattr(statement, "_for_update_arg", None) is not None
            and "FROM diagnostic_operation" in str(statement)
        ):
            params = statement.compile().params
            if op1_id in params.values():
                # 模拟 op1 正被其他 Dispatcher 持有 FOR UPDATE，SKIP LOCKED 返回空行
                return _EmptyRes()
        return orig_execute(self, statement, *args, **kwargs)

    with (
        patch.object(sa.engine.Connection, "execute", skip_locked_head),
        patch.object(diagnostics, "inspect_object", return_value=("DONE", "ok", {"items": []})),
    ):
        diagnostics.process_one(console_engine, control=object())

    with console_engine.connect() as conn:
        states = dict(
            conn.execute(
                sa.select(diagnostic_operation.c.id, diagnostic_operation.c.state).where(
                    diagnostic_operation.c.id.in_([op1_id, op2_id])
                )
            ).all()
        )
    assert states[op1_id] == "PENDING"
    assert states[op2_id] == "DONE"


def test_4_1_p1_send_redis_error_local_bind_conflict_and_strict_normalizer(console_engine):
    """P1 #7 + P2 + P3 (4.1): send 恢复预检遇 RedisError 必须返回 OUTCOME_TRANSPORT_FAILURE；
    本地 _bind() 抛 Conflict（未触及远端）在 send/_observe/_deliver_stop 中均返回 OUTCOME_NOOP；
    normalize_route_outcome 对未知字符串显式抛 ValueError。
    """
    # 1. P3: 严格 outcome 校验（兼容历史 bool transport_failed：True->TRANSPORT_FAILURE, False->REMOTE_SUCCESS）
    assert normalize_route_outcome(None) == OUTCOME_NOOP
    assert normalize_route_outcome(True) == OUTCOME_TRANSPORT_FAILURE
    assert normalize_route_outcome(False) == OUTCOME_REMOTE_SUCCESS
    with pytest.raises(ValueError):
        normalize_route_outcome("typo_outcome")

    # 构造带 recovery 的 CLAIMED START 票据
    run_id = "cr_41_p1_" + uuid4().hex[:12]
    prev_exec = "exec_41_prev_" + uuid4().hex[:8]
    curr_exec = "exec_41_curr_" + uuid4().hex[:8]
    _seed_basic_run(
        console_engine,
        project_id="p41",
        job_id="job_41",
        run_id=run_id,
        exec_id=prev_exec,
        ctrl_id="run_" + "1" * 32,
        exit_status="VERIFIED",
        control_status="failed",
    )
    from strider_console.services.snapshots import effective, request_digest

    start_id = "out_41_start_" + uuid4().hex[:8]
    stop_id = "out_41_stop_" + uuid4().hex[:8]
    recovery_cfg = {
        "previous_execution_id": prev_exec, "mode": "checkpoint",
        "previous_control_run_id": "run_" + "1" * 32, "resume_from": 0,
    }
    from strider_console.services.run_directives import new_control_run_id

    curr_ctrl = new_control_run_id(spider=True)
    with console_engine.begin() as conn:
        base_snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        # 先通过当前版本的本地 START 校验，才能触发本例要检验的前序控制读取失败。
        base_snap["release"]["framework_version"] = CURRENT_STRIDER_VERSION
        from strider_console.models import resource_claim
        from strider_console.services.resources import redis_key

        namespace = f"{base_snap['entry']}:{base_snap['runtime_run_id']}"
        locks = [redis_key("ds", 0, kind, namespace, generation=1) for kind in ("queue", "outbox")]
        base_snap["resource_keys"].extend(locks)
        for key in locks:
            conn.execute(resource_claim.insert().values(
                resource_key=key, crawl_run_id=run_id, generation=1, reason="active",
            ))
        base_snap["deployment"]["sink_targets"] = {"main": "tbl_job_41"}
        base_snap["deployment"]["bindings"] = {"biz": "srv1"}
        base_snap["resource_policy"] = {"sink_lock": "exclusive_table"}
        base_snap["recovery_mode"] = "checkpoint"
        base_snap["recovery_plan"] = {
            "mode": "checkpoint", "binding_id": "orders", "snapshot_id": "sample", "seed_count": 1,
        }
        freeze_transaction(base_snap)
        conn.execute(crawl_run.update().where(crawl_run.c.id == run_id).values(snapshot=base_snap))
        conn.execute(dispatch_outbox.update().where(
            dispatch_outbox.c.execution_id == prev_exec, dispatch_outbox.c.action == "START"
        ).values(request_digest=request_digest(base_snap)))
        eff_snap = effective(base_snap, curr_exec, curr_ctrl, recovery_cfg)
        start_digest = request_digest(eff_snap)
        conn.execute(
            execution.insert().values(
                id=curr_exec,
                crawl_run_id=run_id,
                control_run_id=curr_ctrl,
                role="solo",
                slot=0,
                attempt=2,
                control_ref="ctrl_main",
                namespace="ns_main",
                desired_state="RUN",
                recovery=recovery_cfg,
            )
        )
        prev_claims = conn.scalar(
            sa.select(run_event.c.payload).where(
                run_event.c.execution_id == prev_exec,
                run_event.c.source == "console",
                run_event.c.event_key.endswith("intent:START"),
            )
        )
        assert prev_claims is not None
        prev_claims["claims"].update({key: 1 for key in locks})
        conn.execute(
            run_event.insert().values(
                id="ev_41_curr_" + uuid4().hex[:8],
                crawl_run_id=run_id,
                execution_id=curr_exec,
                source="console",
                owner_epoch=0,
                event_key="0:intent:START",
                occurred_at=datetime.now(UTC).replace(tzinfo=None),
                payload=prev_claims,
            )
        )
        conn.execute(
            dispatch_outbox.insert().values(
                [
                    {
                        "id": start_id,
                        "execution_id": curr_exec,
                        "action": "START",
                        "phase": "CLAIMED",
                        "request_digest": start_digest,
                        "claim_epoch": 1,
                    },
                    {
                        "id": stop_id,
                        "execution_id": curr_exec,
                        "action": "STOP",
                        "phase": "SENDING",
                        "request_digest": "c" * 64,
                        "claim_epoch": 1,
                    },
                ]
            )
        )

    class _FakeServiceRedisErr:
        store = SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None))

        def get_run(self, _ctrl_id):
            raise RedisError("redis connection dropped")

    class _FakeControlRedisErr:
        routes = {"dep_job_41": SimpleNamespace(redis=object())}

        def bind(self, _snapshot, *, sending=False):
            return _FakeServiceRedisErr()

        def retention(self, _snapshot):
            return timedelta(hours=1)

    # 2. P1 #7: send() 阶段 2 恢复预检 _read_previous_control 遇 RedisError -> OUTCOME_TRANSPORT_FAILURE
    out_redis = dispatcher.send(
        console_engine, _FakeControlRedisErr(), dispatcher.Claim(start_id, 1)
    )
    assert out_redis == OUTCOME_TRANSPORT_FAILURE

    # 3. P2: 本地 _bind() 抛 Conflict（零远端 I/O）-> send / _observe / _deliver_stop 均返回 OUTCOME_NOOP
    with console_engine.begin() as conn:
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.id == start_id)
            .values(phase="CLAIMED", claim_epoch=2)
        )

    class _FakeControlConflict:
        routes = {}

        def bind(self, _snapshot, *, sending=False):
            raise Conflict("local identity conflict")

        def inspect_settlement(self, *_a, **_kw):
            return None

        def retention(self, _snapshot):
            return timedelta(hours=1)

    assert dispatcher.send(console_engine, _FakeControlConflict(), dispatcher.Claim(start_id, 2)) == OUTCOME_NOOP

    with console_engine.connect() as conn:
        row = dispatcher._intent(conn, dispatcher.Claim(start_id, 2))
        assert row is not None
    assert dispatcher._observe(console_engine, _FakeControlConflict(), row, None, sending=False) == OUTCOME_NOOP
    assert (
        dispatcher._deliver_stop(
            console_engine, _FakeControlConflict(), row, dispatcher.Claim(stop_id, 1)
        )
        == OUTCOME_NOOP
    )


def test_r4_p3_metrics_server_unstarted_and_concurrent_stop_and_run_once_no_cache(redis_factory, tmp_path):
    """P2/P3 (R4): MetricsServer 未启动即 stop 不死锁；并发 stop 等待关闭完成；NodeAgent.run_once 不实例化 _metrics_cache。"""
    # 1. MetricsServer NEW -> CLOSED 不死锁
    srv_new = MetricsServer(host="127.0.0.1", port=0, collector=lambda: "# ok\n", refresh_interval_sec=0.0)
    assert srv_new.state == MetricsServer.STATE_NEW
    t0 = time.monotonic()
    srv_new.stop()
    srv_new.stop()
    assert time.monotonic() - t0 < 1.0
    assert srv_new.state == MetricsServer.STATE_CLOSED
    with pytest.raises(RuntimeError):
        srv_new.start()

    # 2. NodeLogProxyServer 并发 stop() 均安全返回
    log_root = tmp_path / "r4_conc"
    log_root.mkdir()
    proxy = NodeLogProxyServer(
        host="127.0.0.1", port=0, token="r4-conc-tok", log_root=log_root, node_id="node_r4_conc"
    )
    proxy.start()
    barrier = threading.Barrier(3)
    errs: list[BaseException] = []

    def _stopper():
        try:
            barrier.wait(timeout=3.0)
            proxy.stop()
        except BaseException as exc:
            errs.append(exc)

    threads = [threading.Thread(target=_stopper) for _ in range(3)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=5.0)
        assert not th.is_alive()
    assert not errs
    assert proxy.state == NodeLogProxyServer.STATE_CLOSED

    # 3. NodeAgent.run_once() 全程不实例化 _metrics_cache
    pub_root = tmp_path / "r4_once_pub"
    pub_root.mkdir()
    ctrl_redis = redis_factory("r4_once_ctrl")
    biz_redis = redis_factory("r4_once_biz")
    meta = _prepare_remote_publication(
        pub_root, biz_redis, project_id="r4p2", entry="r4_sync2", target_id="dep_r4_2"
    )
    cfg = NodeConfig(
        node_id="node_r4_nocache",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="strider-worker:test",
        capacity=1,
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        log_proxy_token="r4-nc-tok",
        checks=meta["checks"],
        reconcile_on_start=False,
        metrics_refresh_interval_sec=5.0,
    )
    agent = NodeAgent(cfg)
    seen_cache_during_run = []
    orig_hb = agent.publish_heartbeat

    def _check_no_cache():
        seen_cache_during_run.append(agent._metrics_cache)
        return orig_hb()

    with patch.object(agent, "publish_heartbeat", side_effect=_check_no_cache):
        agent.run_once()
    assert seen_cache_during_run == [None]


# ---------------------------------------------------------------------------
# 三轮并发、恢复与数据一致性对抗复核专项回归测试
# ---------------------------------------------------------------------------


def test_round3_p1_incremental_commit_conflict_and_invalid_evidence_never_falsely_seal(console_engine):
    """P1 (commits): 增量扫描/跨页补扫检出 commit_conflict 或 invalid_evidence 时，
    绝不能置 sealed=True 或推进到 verify_receipts，跨页延续冲突直到从头完整复扫干净。
    """
    run_id = "cr_r3_conflict"
    runtime_id = "run_" + "f" * 32
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, {"sink_a": "items_a"})

    def _row(idx: int, *, inserted: int = 2, updated: int = 0, failed: int = 0) -> dict:
        committed = inserted + updated if failed == 0 else 0
        return {
            "run_id": runtime_id,
            "sink_id": "sink_a",
            "target_table": "items_a",
            "evidence_source": "sink_commit",
            "ok": failed == 0,
            "status": "committed" if failed == 0 else "failed",
            "write_policy": "strict",
            "commit_id": f"{idx:032x}",
            "request_id": f"req_c_{idx}",
            "fencing_token": 1,
            "breakdown_ambiguous": False,
            "receipt_reserved_count": 2,
            "committed_count": committed,
            "duplicate_count": 0,
            "warning_count": 0,
            "failed_count": failed,
            "inserted_count": inserted,
            "updated_count": updated,
            "ignored_count": 0,
            "affected_rows": inserted + updated,
        }

    r1, r2, r3 = _row(1), _row(2), _row(3)
    # 合法结构但证据明细分拆被篡改（inserted=1, updated=1 != 原归档 inserted=2, updated=0），精确触发 commit_conflict
    r1_tampered = _row(1, inserted=1, updated=1)
    receipts_all = Counter({(f"req_c_{i}", 1): 2 for i in (1, 2, 3)})

    # 先归档 r1、r3
    with console_engine.begin() as conn:
        commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": None,
                    "commits": [r1, r3],
                    "incremental": True,
                    "after_commit_id": None,
                    "seal": {
                        "source_count": 3,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r3["commit_id"],
                        "has_more": True,
                        "page_last_commit_id": r3["commit_id"],
                    },
                }
            },
            persist=True,
        )

    # 路径 A（单页/末页补扫命中冲突）：r1 在源端被篡改，archived_count==source_count==3 且 has_more=False
    with console_engine.begin() as conn:
        s_a = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": receipts_all,
                    "commits": [r1_tampered, r2, r3],
                    "incremental": True,
                    "after_commit_id": None,
                    "seal": {
                        "source_count": 3,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r3["commit_id"],
                        "has_more": False,
                        "page_last_commit_id": r3["commit_id"],
                    },
                }
            },
            persist=True,
        )[0]
        wm_a = commits.archived_watermarks(conn, run_id)
    assert s_a["coverage"]["complete"] is False
    assert "commit_conflict" in s_a["coverage"]["gaps"]
    assert s_a["watermark"]["sealed"] is False
    assert s_a["watermark"].get("rescan_required") is True
    assert s_a["watermark"]["cursor"] is None
    assert wm_a.sink_states["sink_a"]["stage"] == "scan_commits"

    # 路径 B（跨页补扫第 1 页命中冲突，第 2 页行干净且携带匹配收据）：必须延续冲突，绝不封口放行
    with console_engine.begin() as conn:
        s_p1 = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": None,
                    "commits": [r1_tampered, r2],
                    "incremental": True,
                    "after_commit_id": None,
                    "seal": {
                        "source_count": 3,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r3["commit_id"],
                        "has_more": True,
                        "page_last_commit_id": r2["commit_id"],
                    },
                }
            },
            persist=True,
        )[0]
        assert "commit_conflict" in s_p1["coverage"]["gaps"]
        s_p2 = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": receipts_all,
                    "commits": [r3],
                    "incremental": True,
                    "after_commit_id": r2["commit_id"],
                    "seal": {
                        "source_count": 3,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r3["commit_id"],
                        "has_more": False,
                        "page_last_commit_id": r3["commit_id"],
                    },
                }
            },
            persist=True,
        )[0]
        wm_p2 = commits.archived_watermarks(conn, run_id)
    assert s_p2["coverage"]["complete"] is False
    assert "commit_conflict" in s_p2["coverage"]["gaps"]
    assert s_p2["watermark"]["sealed"] is False
    assert s_p2["watermark"].get("rescan_required") is True
    assert wm_p2.sink_states["sink_a"]["stage"] == "scan_commits"

    # 路径 C：源端冲突消除后，新一轮从 after_commit_id=None 完整复扫可正常封口
    with console_engine.begin() as conn:
        s_clean = commits.summarize(
            conn,
            snap,
            {
                "sink_a": {
                    "receipts": receipts_all,
                    "commits": [r1, r2, r3],
                    "incremental": True,
                    "after_commit_id": None,
                    "seal": {
                        "source_count": 3,
                        "min_commit_id": r1["commit_id"],
                        "max_commit_id": r3["commit_id"],
                        "has_more": False,
                        "page_last_commit_id": r3["commit_id"],
                    },
                }
            },
            persist=True,
        )[0]
    assert s_clean["coverage"]["complete"] is True
    assert s_clean["watermark"]["sealed"] is True


def test_round3_p1_alerts_clock_skew_clamps_starts_le_resolved_and_invalid_generation_survives(console_engine):
    """P1+P3 (alerts): 跨时钟源导致 starts_at > resolved_at 时，_record / format_alertmanager_payload / sync_alertmanager
    均强制钳制 startsAt <= endsAt；畸形 generation=None/'bad' 条目标记 incomplete 绝不击穿 monitor 线程。
    """
    run_id = "cr_r3_skew_" + uuid4().hex[:10]
    exec_id = "exec_r3_skew_" + uuid4().hex[:10]
    _seed_basic_run(
        console_engine,
        project_id="proj_skew",
        job_id="job_skew",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id="run_" + uuid4().hex,
        control_status="succeeded",
        exit_status="VERIFIED",
    )
    future_start = (datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=30)).isoformat() + "Z"
    with console_engine.begin() as conn:
        conn.execute(
            alert_state.insert().values(
                [
                    {
                        "job_id": "job_skew",
                        "environment": "prod",
                        "conditions": {
                            "run_failed": {
                                "schema_version": 2,
                                "generation": 1,
                                "active": True,
                                "starts_at": future_start,
                                "resolved_at": None,
                                "payload": {
                                    "job_id": "job_skew",
                                    "environment": "prod",
                                    "project_id": "proj_skew",
                                    "reason": "run_failed",
                                    "transition": "firing",
                                    "starts_at": future_start,
                                },
                            }
                        },
                    },
                    {
                        "job_id": "job_bad_gen",
                        "environment": "prod",
                        "conditions": {
                            "run_failed": {"generation": None, "active": True},
                            "exit_unverified": {"generation": "not_an_int", "active": True},
                        },
                    },
                ]
            )
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_id)
            .values(alert_due_at=datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=1))
        )

    # 1. _record 解除告警时即使旧 starts_at 比 DB checked_at 晚 30s，也必须钳制 starts_at <= resolved_at
    alerts.scan(console_engine)
    with console_engine.connect() as conn:
        cond = conn.scalar(sa.select(alert_state.c.conditions).filter_by(job_id="job_skew", environment="prod"))
        notif = conn.scalar(
            sa.select(alert_notification.c.payload)
            .where(alert_notification.c.job_id == "job_skew", alert_notification.c.reason == "run_failed")
            .order_by(alert_notification.c.id.desc())
            .limit(1)
        )
    assert cond["run_failed"]["active"] is False
    assert cond["run_failed"]["starts_at"] == cond["run_failed"]["resolved_at"]
    am_payload = alerts.format_alertmanager_payload(notif)[0]
    assert am_payload["startsAt"] <= am_payload["endsAt"]

    # 2. 畸形 generation 字段不会抛 TypeError/ValueError 击穿迁移与同步
    mig = alerts.migrate_legacy_alert_states(console_engine)
    assert mig["incomplete"] >= 2
    with console_engine.connect() as conn:
        bad_cond = conn.scalar(sa.select(alert_state.c.conditions).filter_by(job_id="job_bad_gen", environment="prod"))
    assert bad_cond["run_failed"]["migration_status"] == "incomplete"
    assert bad_cond["run_failed"]["migration_error"] == "invalid_generation"
    assert bad_cond["exit_unverified"]["migration_error"] == "invalid_generation"


def test_round3_p2_batch_not_due_overflow_reports_output_conflict_and_persists_watermarks(console_engine):
    """P2 (delivery): BatchSpider origin='not_due' 发生超批(has_more=True)或收据顺延(receipts_pending=True)
    的真实违规写入时，必须立即上报 batch.output_conflict 并放行 delivery_summaries 持久化归档，绝不活锁。
    """
    from strider_console.services import delivery

    run_id = "cr_r3_notdue"
    runtime_id = "run_" + "d" * 32
    with console_engine.begin() as conn:
        snap = _seed_console_run_for_sinks(conn, run_id, runtime_id, {"sink_a": "items_a"})
        snap["spider_kind"] = "BatchSpider"
        snap["deployment"]["batch"] = {
            "source": "tasks", "table": "batches", "name": "daily", "runs_table": "batch_runs",
        }
        freeze_transaction(snap, version="1")
        worker = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run_id)).one()

    illegal_row = {
        "run_id": runtime_id,
        "sink_id": "sink_a",
        "target_table": "items_a",
        "evidence_source": "sink_commit",
        "ok": True,
        "status": "committed",
        "write_policy": "strict",
        "commit_id": "1" * 32,
        "request_id": "req_illegal",
        "fencing_token": 1,
        "breakdown_ambiguous": False,
        "receipt_reserved_count": 1,
        "committed_count": 1,
        "duplicate_count": 0,
        "warning_count": 0,
        "failed_count": 0,
        "inserted_count": 1,
        "updated_count": 0,
        "ignored_count": 0,
        "affected_rows": 1,
    }
    inputs = {
        "tasks": {"origin": "not_due", "batch_id": None},
        "sink_a": {
            "receipts": None,
            "commits": [illegal_row],
            "incremental": True,
            "seal": {
                "source_count": 501,
                "min_commit_id": "1" * 32,
                "max_commit_id": "f" * 32,
                "has_more": True,
                "page_last_commit_id": "1" * 32,
            },
        },
    }
    from contextlib import nullcontext
    from strider_console.adapters.strider import batches as batch_adapter

    risks = delivery._Risks()
    storage_inputs: dict = {}
    snap_batch = {
        **snap,
        "deployment": {
            **snap["deployment"],
            "mysql_server_uuid": "srv_b3",
            "mysql_database": "biz_b3",
        },
    }

    class _FakeStorageConn:
        def exec_driver_sql(self, _sql):
            return SimpleNamespace(one=lambda: ("biz_b3", "srv_b3"))

    fake_storage = SimpleNamespace(connect=lambda: nullcontext(_FakeStorageConn()))
    with (
        patch.object(delivery, "_matches_mysql_binding", return_value=True),
        patch.object(batch_adapter, "read_batch", return_value=inputs["tasks"]),
        patch.object(sink_commits, "read_inputs", return_value={"sink_a": inputs["sink_a"]}),
    ):
        delivery._read_storage(fake_storage, snap_batch, risks, storage_inputs, tasks_only=False)
    assert "batch.output_conflict" in risks.gaps
    assert "evidence_scan_incomplete" in risks.gaps

    # 验证 delivery_summaries 放行归档而非空列表短路
    with console_engine.begin() as conn:
        sums = delivery.delivery_summaries(
            conn, snap, {"inputs": inputs, "check": {"gaps": sorted(risks.gaps)}}, persist=True
        )
    assert len(sums) == 1
    assert sums[0]["commit_count"] == 1


def test_round3_p2_manual_review_retries_on_concurrent_advance_without_corrupting_sealed_sink(console_engine):
    """P2 (manual_review): 外部只读期间并发对账已将 sink 封口并推进修订时，
    process_manual_review 必须丢弃过时外部读数（绝不覆盖已封口摘要），自动以最新水位重读。
    """
    from strider_console.dispatcher import manual_review
    from strider_console.models import run_operation
    from strider_console.services.snapshots import effective, request_digest

    run_id = "cr_r3_mr_" + uuid4().hex[:10]
    exec_id = "exec_r3_mr_" + uuid4().hex[:10]
    runtime_id = "run_" + "e" * 32
    _seed_basic_run(
        console_engine,
        project_id="p_mr3",
        job_id="job_mr3",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id=runtime_id,
        control_status="succeeded",
        exit_status="VERIFIED",
        owner_epoch=1,
    )
    with console_engine.begin() as conn:
        base_snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        snap = {
            **base_snap,
            "deployment": {**base_snap["deployment"], "sink_targets": {"sink_a": "items_a"}},
        }
        # 此例重查 a2 历史记录，必须使用当时的显式 v1 描述。
        freeze_transaction(snap, version="1")
        eff_snap = effective(snap, exec_id, runtime_id, None)
        conn.execute(crawl_run.update().where(crawl_run.c.id == run_id).values(snapshot=snap))
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == exec_id, dispatch_outbox.c.action == "START")
            .values(request_digest=request_digest(eff_snap), phase="CONFIRMED")
        )
        conn.execute(
            execution.update()
            .where(execution.c.id == exec_id)
            .values(evidence_status="CONFIRMED")
        )
        access.create_account(conn, "r3_mr_adm", "AdminPass_12345678!", [("p_mr3", "prod")])
        adm_tok = access.login(conn, "r3_mr_adm", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        uid = access.create_account(conn, "r3_mr_op", "StrongPass_12345678!")
        access.set_role(conn, adm_sess, "p_mr3", "prod", uid, "operator")
        tok = access.login(conn, "r3_mr_op", "StrongPass_12345678!")["access_token"]
        sess = access.authenticate(conn, f"Bearer {tok}", "run.manual_review")
        op_id = "op_mr_" + uuid4().hex[:10]
        conn.execute(
            run_operation.insert().values(
                id=op_id,
                crawl_run_id=run_id,
                execution_id=exec_id,
                request_key="rk_mr_" + uuid4().hex[:8],
                account_id=sess.caller,
                session_ref=sess.token_hash,
                kind="manual_review",
                state="PENDING",
                response={"request": {"mode": "reverify", "reason": "check"}},
            )
        )

    full_row = {
        "run_id": runtime_id,
        "sink_id": "sink_a",
        "target_table": "items_a",
        "evidence_source": "sink_commit",
        "ok": True,
        "status": "committed",
        "write_policy": "strict",
        "commit_id": "1" * 32,
        "request_id": "req_mr_1",
        "fencing_token": 1,
        "breakdown_ambiguous": False,
        "receipt_reserved_count": 2,
        "committed_count": 2,
        "duplicate_count": 0,
        "warning_count": 0,
        "failed_count": 0,
        "inserted_count": 2,
        "updated_count": 0,
        "ignored_count": 0,
        "affected_rows": 2,
    }
    now_iso = datetime.now(UTC).replace(tzinfo=None).isoformat() + "Z"
    valid_obs = {
        "activation_stage": "activated",
        "identity": {"execution_id": exec_id},
        "exit_code": 0,
        "launch_pending": False,
        "termination_unverified": False,
        "finished_at": now_iso,
        "exit_proof": {"exit_code": 0, "observed_at": now_iso},
        "receipt": None,
    }
    seen_calls: list[dict | None] = []

    def fake_observe_external(_control, _snapshot, _digest, _members, *, watermarks=None):
        seen_calls.append(dict(watermarks.sink_states) if watermarks is not None else None)
        if len(seen_calls) == 1:
            # 模拟并发主派发器在外部读期间已将 sink_a 完整封口并推进 delivery_summary 修订
            with console_engine.begin() as c:
                commits.summarize(
                    c,
                    snap,
                    {
                        "sink_a": {
                            "receipts": Counter({("req_mr_1", 1): 2}),
                            "commits": [full_row],
                            "incremental": True,
                            "seal": {
                                "source_count": 1,
                                "min_commit_id": "1" * 32,
                                "max_commit_id": "1" * 32,
                                "has_more": False,
                            },
                        }
                    },
                    persist=True,
                )
            # 返回过时读数（source_count=0 -> 若未被护栏拦截将写出虚假 commit_missing 并覆盖已封口阶段）
            return {
                "single": (
                    {"status": "succeeded", "owner_epoch": 1, "observation": valid_obs},
                    {
                        "inventory": None,
                        "gaps": [],
                        "check": {
                            "inputs": {
                                "sink_a": {
                                    "receipts": None,
                                    "commits": [],
                                    "incremental": True,
                                    "seal": {"source_count": 0, "has_more": False},
                                }
                            },
                            "gaps": [],
                            "failures": [],
                        },
                    },
                )
            }
        # 第 2 次重试收到的水位已包含已封口状态
        return {
            "single": (
                {"status": "succeeded", "owner_epoch": 1, "observation": valid_obs},
                {
                    "inventory": None,
                    "gaps": [],
                    "check": {
                        "inputs": {
                            "sink_a": {
                                "receipts": None,
                                "commits": [],
                                "incremental": True,
                                "recheck_unchanged": True,
                                "seal": {
                                    "source_count": 1,
                                    "min_commit_id": "1" * 32,
                                    "max_commit_id": "1" * 32,
                                    "has_more": False,
                                    "receipt_count": 2,
                                },
                            }
                        },
                        "gaps": [],
                        "failures": [],
                    },
                },
            )
        }

    with patch.object(manual_review, "_observe_external", side_effect=fake_observe_external):
        manual_review.process_manual_review(console_engine, control=object())

    # 必须触发重读，且第 2 次拿到的 watermark 已为 sealed=True，且 sink_a 从未被过时读数降级
    assert len(seen_calls) == 2
    assert seen_calls[1]["sink_a"]["sealed"] is True
    assert seen_calls[1]["sink_a"]["stage"] == "sealed_recheck"
    with console_engine.connect() as conn:
        wm_after = commits.archived_watermarks(conn, run_id)
    assert wm_after.sink_states["sink_a"]["stage"] == "sealed_recheck"
    assert wm_after.sink_states["sink_a"]["sealed"] is True


def test_round3_p1_reattach_failed_reserve_never_rmdirs_active_writer_and_spawn_cleans_writers(tmp_path):
    """P1+P2 (output/logs): reattach() 抢锁失败（reserve=False）时绝不能无锁 rmdir 活跃写者的空目录；
    spawn()/reattach() 启动线程失败时不残留未启动 capture 到 _writers，flush() 不崩溃且锁 FD 释放。
    """
    # A. 模拟竞态：reattach 检查 existed_before=False 后，活跃写者 B 建空目录并持 LOCK_EX；
    #    reattach 随后 reserve(nonblocking=True) 失败返回 False，绝不能 rmdir 删除 B 的空目录！
    root = tmp_path / "r3_reattach_race"
    run_id = "run_" + "a" * 32
    target_dir = logs.directory(root, run_id, 1, node_id="node_r3_race")
    holder_fd: list[int] = []
    orig_reserve = logs.Journal.reserve

    def _race_reserve(self, *, nonblocking=False):
        if not holder_fd:
            target_dir.mkdir(parents=True, exist_ok=True)
            fd = os.open(target_dir, os.O_RDONLY)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            holder_fd.append(fd)
        return orig_reserve(self, nonblocking=nonblocking)

    backend = DockerLoggingBackend("worker:test", root, node_id="node_r3_race")
    try:
        with patch.object(logs.Journal, "reserve", _race_reserve):
            ok = backend.reattach(run_id=run_id, owner_epoch=1, execution_ref="docker:cid_b")
        assert ok is False
        assert target_dir.is_dir(), "未获锁的 reattach 绝不能删除其他活跃写者已持锁的空目录！"
    finally:
        for fd in holder_fd:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    # B. reattach() 中 thread.start() 抛异常：_writers 零泄漏、flush() 正常返回、目录锁 FD 已释放
    run_fail = "run_" + "b" * 32
    backend2 = DockerLoggingBackend("worker:test", tmp_path / "r3_thread_fail", node_id="node_tf")
    with patch.object(threading.Thread, "start", side_effect=RuntimeError("thread limit")):
        ok2 = backend2.reattach(run_id=run_fail, owner_epoch=1, execution_ref="docker:cid_tf")
    assert ok2 is False
    assert backend2.active_collectors == 0
    assert backend2.flush(timeout=1.0) is True
    # 锁已释放，新 Journal 可立即非阻塞获取排他锁
    j_check = logs.Journal(
        logs.directory(tmp_path / "r3_thread_fail", run_fail, 1, node_id="node_tf"), 65536, 4, resume=True
    )
    assert j_check.reserve(nonblocking=True) is True
    j_check.release_reservation()


def test_round3_p1_loki_same_timestamp_full_page_expands_limit_and_iter_dirs_tolerates_gc(tmp_path):
    """P1 (Loki): 同时间戳超过 limit 条事件且高序号排前时，_collect_window 必须倍增 chunk_limit 越过前缀，
    不得因 added_any==False 提前 break 陷入永久活锁；
    P2 (logs): _iter_journal_dirs 容忍并发 GC 删除空父目录，journal_disk_usage 不抛 FileNotFoundError。
    """
    ctrl_id = "run_" + "c" * 32
    exec_id = "exec_" + "c" * 32
    t0_ns = 1700005000_000_000_000
    created_at = datetime.fromtimestamp(1700004900, UTC).replace(tzinfo=None)

    # 150 条事件全部共享同一时间戳 t0_ns，且 seq 51..150 排在 seq 1..50 之前
    rows = [
        (t0_ns, json.dumps({"type": "log", "seq": s, "message": f"hi-{s}", "control_run_id": ctrl_id, "owner_epoch": 1}))
        for s in range(51, 151)
    ] + [
        (t0_ns, json.dumps({"type": "log", "seq": s, "message": f"lo-{s}", "control_run_id": ctrl_id, "owner_epoch": 1}))
        for s in range(1, 51)
    ]
    srv = _StrictLokiServer(rows, support_seq_filter=True)
    try:
        reader = logs.LokiReader({"base_url": srv.base_url}, ctrl_id, exec_id, 1, run_created_at=created_at)
        page = reader.page(None, 50)
        assert [e["seq"] for e in page["events"]] == list(range(1, 51))
        assert page["ingestion_complete"] is True
        assert "gap" not in page
    finally:
        srv.close()

    # P2: _iter_journal_dirs 在 run_dir 并发消失时不崩溃
    gc_root = tmp_path / "r3_iter_gc"
    d_ok = logs.directory(gc_root, "run_" + "1" * 32, 1, node_id="node_a")
    d_vanish = logs.directory(gc_root, "run_" + "2" * 32, 1, node_id="node_a")
    d_ok.mkdir(parents=True)
    (d_ok / "1.jsonl").write_text("{}\n", encoding="utf-8")
    d_vanish.mkdir(parents=True)
    orig_iterdir = Path.iterdir

    def _flaky_iterdir(self):
        if self == d_vanish.parent:
            raise FileNotFoundError("removed by concurrent GC")
        return orig_iterdir(self)

    with patch.object(Path, "iterdir", _flaky_iterdir):
        dir_count, total_bytes = logs.journal_disk_usage(gc_root)
    assert dir_count == 1
    assert total_bytes > 0


def test_round3_p2_diagnostics_snapshot_binding_locks_claims_in_claim_lock_order(console_engine):
    """P2 (diagnostics): BatchSpider 同时持有 batch/job/mysql 资源占用时，
    _snapshot_binding 必须按全局 claim_lock_order (job -> mysql -> batch) 顺序加共享锁，绝不按字典序反转。
    """
    from strider_console.models import resource_claim
    from strider_console.services import resources

    run_id = "cr_r3_lockord_" + uuid4().hex[:8]
    exec_id = "exec_r3_lockord_" + uuid4().hex[:8]
    _seed_basic_run(
        console_engine,
        project_id="p_lo",
        job_id="job_lo",
        run_id=run_id,
        exec_id=exec_id,
        ctrl_id="run_" + "4" * 32,
    )
    k_batch = resources.batch_key("srv1", "biz_db", "coord1", "orders_batch")
    k_job = resources.job_slot("job_lo")
    k_mysql = resources.mysql_key("srv1", "biz_db", "tbl_job_lo")
    # 确认字典序确实与 claim_lock_order 相反
    assert sorted([k_batch, k_job, k_mysql])[0] == k_batch
    expected_order = sorted([k_batch, k_job, k_mysql], key=resources.claim_lock_order)
    assert expected_order[0] == k_job and expected_order[-1] == k_batch

    with console_engine.begin() as conn:
        snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
        snap2 = {**snap, "resource_keys": sorted([k_batch, k_job, k_mysql])}
        conn.execute(crawl_run.update().where(crawl_run.c.id == run_id).values(snapshot=snap2))
        from strider_console.services.snapshots import effective, request_digest

        eff = effective(snap2, exec_id, snap2["control_run_id"], None)
        conn.execute(
            dispatch_outbox.update()
            .where(dispatch_outbox.c.execution_id == exec_id, dispatch_outbox.c.action == "START")
            .values(request_digest=request_digest(eff), phase="CONFIRMED")
        )
        conn.execute(
            resource_claim.insert().values(
                resource_key=k_batch, generation=1, crawl_run_id=run_id, reason="test"
            )
        )
        conn.execute(
            run_event.update()
            .where(run_event.c.execution_id == exec_id, run_event.c.event_key.endswith("intent:START"))
            .values(payload={"claims": {k_batch: 1, k_job: 1, k_mysql: 1}})
        )

    locked_keys: list[str] = []

    @sa.event.listens_for(console_engine, "before_cursor_execute")
    def _trace_lock(_conn, _cursor, statement, params, _ctx, _executemany):
        if "FROM resource_claim" in statement and "resource_claim.resource_key =" in statement:
            vals = params.values() if isinstance(params, dict) else params
            for val in vals:
                if isinstance(val, str) and val.startswith("["):
                    locked_keys.append(val)

    fake_job = SimpleNamespace(crawl_run_id=run_id, kind="delayed")
    try:
        with console_engine.begin() as conn:
            binding = diagnostics._snapshot_binding(conn, fake_job, snap2)
    finally:
        sa.event.remove(console_engine, "before_cursor_execute", _trace_lock)
    assert binding["held_ok"] is True
    assert locked_keys == expected_order


def test_round3_p1_p2_metrics_server_lockfree_refresh_and_node_agent_base_exception_stop(redis_factory, tmp_path):
    """P1+P2 (metrics/node_agent/send):
    1) MetricsServer.start() 在锁外执行 _cache.start()，collector 阻塞且读取 srv.state 不自死锁，并发 stop() 立即返回零线程泄漏；
    2) NodeAgent.stop() 先停 proxy/_metrics_cache 再刷 backend，且中间遇 KeyboardInterrupt 仍释放其余资源；
    3) send() 中 prepare_group()（业务 Redis）抛 Conflict 返回 OUTCOME_NOOP 而非 OUTCOME_REMOTE_SUCCESS。
    """
    # 1. MetricsServer 锁外刷新与并发 stop 零死锁/零线程泄漏
    entered = threading.Event()
    release = threading.Event()
    observed_states: list[str] = []
    srv_holder: list[MetricsServer] = []

    def _slow_collector() -> str:
        observed_states.append(srv_holder[0].state)
        entered.set()
        release.wait(timeout=5.0)
        return "# ok\n"

    msrv = MetricsServer(host="127.0.0.1", port=0, collector=_slow_collector, refresh_interval_sec=5.0)
    srv_holder.append(msrv)
    t_start = threading.Thread(target=msrv.start, daemon=True)
    t_start.start()
    assert entered.wait(timeout=2.0)
    assert observed_states == [MetricsServer.STATE_STARTING]

    # 并发 stop() 绝不卡死在 _state_lock
    t0 = time.monotonic()
    msrv.stop()
    assert time.monotonic() - t0 < 1.0
    release.set()
    t_start.join(timeout=3.0)
    assert not t_start.is_alive()
    assert msrv.state == MetricsServer.STATE_CLOSED
    assert msrv._cache is not None and msrv._cache._thread is None

    # 2. NodeAgent.stop() 先停 proxy/_metrics_cache 再 flush backend，且遇 KeyboardInterrupt 仍执行后续清理
    pub_root = tmp_path / "r3_na_pub"
    log_root = tmp_path / "r3_na_log"
    pub_root.mkdir()
    log_root.mkdir()
    ctrl_redis = redis_factory("r3_na_ctrl")
    biz_redis = redis_factory("r3_na_biz")
    meta = _prepare_remote_publication(pub_root, biz_redis, project_id="r3p", entry="r3_s", target_id="dep_r3_1")
    cfg = NodeConfig(
        node_id="node_r3_stop",
        deployment_id=meta["target_id"],
        publications_root=str(pub_root),
        log_root=str(log_root),
        control_redis=ctrl_redis.endpoint,
        worker_image="strider-worker:test",
        capacity=1,
        log_proxy_host="127.0.0.1",
        log_proxy_port=0,
        log_proxy_token="r3-stop-tok",
        checks=meta["checks"],
        reconcile_on_start=False,
    )
    agent = NodeAgent(cfg)
    order: list[str] = []

    class _StepStub:
        def __init__(self, name: str, *, interrupt: bool = False):
            self.name = name
            self.interrupt = interrupt

        def stop(self):
            order.append(self.name)
            if self.interrupt:
                raise KeyboardInterrupt("simulated ctrl-c")

        def flush(self, timeout=3.0):
            order.append(self.name)

        def close(self):
            order.append(self.name)

    agent.proxy = _StepStub("proxy")
    agent._metrics_cache = _StepStub("cache")
    agent.supervisor = _StepStub("supervisor", interrupt=True)
    agent.backend = _StepStub("backend")
    agent._redis = _StepStub("redis")
    with pytest.raises(KeyboardInterrupt):
        agent.stop()
    assert order == ["proxy", "cache", "supervisor", "backend", "redis"]
    assert agent.proxy is None and agent.backend is None and agent._redis is None

    # 3. 4.1 P3: send() 中 prepare_group 抛 Conflict（业务 Redis 冲突，未触及控制 Redis）必须返回 OUTCOME_NOOP
    from tests._sqlite_compat import make_sqlite_engine
    from strider_console.services.snapshots import request_digest

    eng = make_sqlite_engine()
    try:
        run_id = "cr_r3_coop_" + uuid4().hex[:8]
        exec_id = "exec_r3_coop_" + uuid4().hex[:8]
        _seed_basic_run(eng, project_id="p_coop", job_id="job_coop", run_id=run_id, exec_id=exec_id, ctrl_id="run_" + "5" * 32)
        with eng.begin() as conn:
            snap = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run_id))
            snap_coop = {**snap, "cooperation": {"group_id": "g1"}}
            conn.execute(crawl_run.update().where(crawl_run.c.id == run_id).values(snapshot=snap_coop))
            out_id = conn.scalar(
                sa.select(dispatch_outbox.c.id).where(
                    dispatch_outbox.c.execution_id == exec_id, dispatch_outbox.c.action == "START"
                )
            )
            conn.execute(
                dispatch_outbox.update()
                .where(dispatch_outbox.c.id == out_id)
                .values(phase="CLAIMED", claim_epoch=1, request_digest=request_digest(snap_coop))
            )

        class _FakeCoopControl:
            routes = {}

            def bind(self, _snapshot, *, sending=False):
                return SimpleNamespace(store=SimpleNamespace(redis_client=SimpleNamespace(close=lambda: None)))

            def prepare_group(self, _snapshot):
                raise Conflict("biz redis identity conflict")

        outcome = dispatcher.send(eng, _FakeCoopControl(), dispatcher.Claim(out_id, 1))
        assert outcome == OUTCOME_NOOP
    finally:
        eng.dispose()
