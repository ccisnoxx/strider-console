"""C06 同版联验。仅在显式指定的私有 MySQL socket 创建本例独占的临时库。"""

import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from types import SimpleNamespace
from uuid import uuid4

import pymysql
import pytest
import sqlalchemy as sa
from strider import AirSpider, InMemoryEventOutboxStore
from strider.queue import InMemoryLeaseQueue
from strider.db.mysqldb import MysqlDB
from strider.pipelines import mysql_pipeline, resolve_commit_evidence
from strider.pipelines.commit_evidence import CommitEvidenceError, DmlCursor
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore, SinkExecutionContext
from strider.pipelines.sink_router import _SinkRouter

from strider_console.adapters.strider.commits import read_inputs
from strider_console.adapters.strider.evidence import settlement
from strider_console.adapters.strider.preflight import _observe
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.models import delivery_commit, delivery_summary
from strider_console.services import commits, resources
from tests.fixtures_settlement import freeze_transaction
from tests.test_batch3_architecture import _seed_console_run_for_sinks

MAIN, AUX = "default:main", "default:aux"
TARGETS = {MAIN: "orders", AUX: "audit_log"}
SOCKET = os.getenv("CONSOLE_C06_MYSQL_SOCKET")
# 独占夹具只信任本次实例的 CA，避免每次建连解析全部系统根证书。业务读端仍使用原配置。
_CA = os.getenv("CONSOLE_C06_MYSQL_CA")
_FIXTURE_TLS = {"ssl_ca": _CA, "ssl_verify_cert": True} if _CA else {}
pytestmark = pytest.mark.skipif(not SOCKET, reason="需提供 C06 独占 MySQL socket")


@contextmanager
def private_database():
    name = "c06_" + uuid4().hex
    with closing(pymysql.connect(**_FIXTURE_TLS, unix_socket=SOCKET, user="root")) as admin, admin.cursor() as cur:
        cur.execute(f"CREATE DATABASE {name}")
        try:
            yield name
        finally:
            cur.execute(f"DROP DATABASE {name}")


@contextmanager
def transaction_store():
    with private_database() as name:
        args = dict(ip="localhost", user_name="root", user_pass="", db=name, unix_socket=SOCKET, **_FIXTURE_TLS)
        with closing(MysqlDB(**args)) as db, closing(MysqlDB(**args)) as reader:
            store = MysqlReceiptStore(db)
            store.ensure_schema()
            for table in TARGETS.values():
                db.execute(f"CREATE TABLE {table}(id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB")
            server = db.find("SELECT @@server_uuid")[0][0]
            config = {"username": "root", "database": name, "query": {"unix_socket": SOCKET}}
            yield SimpleNamespace(
                db=db, store=store, native=MysqlReceiptStore(reader), reader=reader,
                route={"business": {"mysql": config}}, server=server, name=name,
            )


@pytest.fixture
def ledger(console_engine):
    with transaction_store() as store:
        server, name = store.server, store.name
        with console_engine.begin() as conn:
            snap = _seed_console_run_for_sinks(conn, "c06", "Run", TARGETS)
            snap["spider_kind"] = "AirSpider"
            snap["resource_keys"] = [resources.mysql_key(server, name, t) for t in TARGETS.values()]
            snap["acceptance_rules"] = {"min_inserted": {MAIN: 1}}
            freeze_transaction(snap)
        store.snap = snap
        yield store


def _pipe(ledger, sink, policy="strict"):
    return MysqlPipeline(db=ledger.db, target_table=TARGETS[sink],
                         pipeline_id=sink.split(":")[1], insert_policy=policy)


def _write(ledger, *ids, sink=MAIN, run="Run", request="order", token=3, policy="strict",
           operation="save", prefix="", value=1):
    return _pipe(ledger, sink, policy).commit_with_receipts(
        TARGETS[sink], [{"id": i, "v": value} for i in ids], item_keys=[prefix + str(i) for i in ids],
        operation=operation, receipt_store=ledger.store, pipeline_name=sink,
        execution_context=SinkExecutionContext(run, request, token),
    )


def _details(ledger, snapshot):
    # C06 独立核对逐行解码与归档。C11 的准入读端仅交付封存，不把明细带出事务。
    from strider_console.services.delivery import storage_observation

    config = ledger.route["business"]["mysql"]
    engine = sa.create_engine(sa.URL.create("mysql+pymysql", **config), isolation_level="REPEATABLE READ",
                              connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"})
    try:
        return storage_observation(engine, snapshot)["inputs"]
    finally:
        engine.dispose()


def _inputs(ledger, **options):
    if not options:
        return _details(ledger, ledger.snap)
    return settlement(ledger.route, ledger.snap, **options)["check"]["inputs"]


def _observe_air(ledger, *, router_attr="_sink_router"):
    pipes = [_pipe(ledger, sink) for sink in TARGETS]
    router = _SinkRouter(pipes, spider_name="orders", receipt_store=ledger.store)
    ctx = SimpleNamespace(
        pipelines=pipes, receipt_store=ledger.store, queue=InMemoryLeaseQueue(),
        event_outbox=InMemoryEventOutboxStore(), queue_namespace="orders:Run", run_id="Run",
        config=SimpleNamespace(spider_name="orders", thread_count=1, strict_run_id=True, keep_alive=False),
    )
    setattr(ctx, router_attr, router)
    worker = SimpleNamespace(
        context=ctx, pipeline=pipes[0],
        registry=SimpleNamespace(shared_parsers=lambda: [("orders", object.__new__(AirSpider))]),
        executor=SimpleNamespace(stats=lambda: SimpleNamespace(status="created", seeded_count=0, enqueue_attempted=0)),
    )
    try:
        return _observe(worker, {"biz": {"kind": "mysql"}})
    finally:
        router.close()


def test_preflight_depends_only_on_public_route_description(ledger, monkeypatch):
    from strider import runtime_bindings

    baseline = _observe_air(ledger)
    describe = runtime_bindings.describe_mysql_sinks

    def describe_new_layout(context, pipeline):
        # 模拟框架迁移路由槽。仅描述入口认识新布局，Console 看不到原字段。
        assert not hasattr(context, "_sink_router")
        view = SimpleNamespace(**vars(context), _sink_router=context.routes)
        return describe(view, pipeline)

    monkeypatch.setattr(runtime_bindings, "describe_mysql_sinks", describe_new_layout)
    assert _observe_air(ledger, router_attr="routes") == baseline
    assert _counts(ledger) == [0] * 4


def _change(ledger, sql, *params):
    with closing(pymysql.connect(**_FIXTURE_TLS, unix_socket=SOCKET, user="root", database=ledger.name,
                                 autocommit=True)) as conn, conn.cursor() as cursor:
        assert cursor.execute(sql, params) == 1


def _counts(ledger):
    return [ledger.reader.find(f"SELECT COUNT(*) FROM {table}")[0][0] for table in
            ("orders", "strider_task_fences", "strider_sink_receipts", "strider_sink_commits")]


def test_preflight_empty_and_missing_schema(ledger, console_engine):
    if _CA:
        assert ledger.db.find("SHOW SESSION STATUS LIKE 'Ssl_cipher'")[0][1]
        assert ledger.reader.find("SHOW SESSION STATUS LIKE 'Ssl_cipher'")[0][1]
    assert resolve_commit_evidence(_pipe(ledger, MAIN), ledger.store)
    ledger.db.execute("ALTER TABLE strider_sink_receipts ADD KEY by_request(request_id)")
    observed = _observe_air(ledger)
    assert observed["sink_targets"] == TARGETS and observed["delivery"] == ["transactional"] * 2
    assert _counts(ledger) == [0] * 4
    with console_engine.connect() as conn:
        facts = settlement(ledger.route, ledger.snap, admission=True)
        _validate_business_facts(conn, ledger.snap, facts, fresh=True)
        assert all(not s["coverage"]["complete"]
                   for s in commits.summarize(conn, ledger.snap, _inputs(ledger), persist=False))
    ledger.db.execute("ALTER TABLE strider_task_fences DROP COLUMN seed_batch_size")
    with pytest.raises(ValueError, match="证据表"):
        _observe_air(ledger)
    assert _inputs(ledger)[MAIN]["error"] == "missing_schema"
    ledger.db.execute("DROP TABLE strider_sink_commits")
    assert _inputs(ledger)[MAIN]["error"] == "missing_schema"
    assert not ledger.reader.find("SHOW TABLES LIKE 'strider_sink_commits'")


@pytest.mark.parametrize("point", ["receipts", "business", "evidence", "reply"])
def test_transaction_interruption_and_retry(ledger, point, monkeypatch):
    hits = []

    def interrupt():
        hits.append(point)
        raise ConnectionError("C06 注入中断")

    with monkeypatch.context() as patch:
        if point in ("receipts", "business"):
            execute = DmlCursor.executemany

            def dml(self, sql, args):
                if point == "business":
                    execute(self, sql, args)
                interrupt()

            patch.setattr(DmlCursor, "executemany", dml)
        elif point == "evidence":
            record = mysql_pipeline.record_commit

            def before_commit(*args):
                record(*args)
                interrupt()

            patch.setattr(mysql_pipeline, "record_commit", before_commit)
        else:
            connect = ledger.db.get_connection

            def lose_reply():
                conn, cursor = connect()
                commit = conn.commit

                def commit_then_interrupt():
                    commit()
                    interrupt()

                conn.commit = commit_then_interrupt
                return conn, cursor

            patch.setattr(ledger.db, "get_connection", lose_reply)
        assert not _write(ledger, 1).ok and hits == [point]
    assert _counts(ledger) == [int(point == "reply")] * 4
    before = _inputs(ledger)[MAIN]["commits"]
    assert len(before) == int(point == "reply")
    assert _write(ledger, 1).ok and _write(ledger, 1).status == "duplicate"
    after = _inputs(ledger)[MAIN]["commits"]
    assert after == ledger.native.read_commits("Run", MAIN) and len(after) == 1
    assert before == (after if point == "reply" else [])
    assert _counts(ledger) == [1] * 4


def test_split_retry_fence_multiple_sinks_and_pages(ledger, console_engine, monkeypatch):
    monkeypatch.setenv("CONSOLE_EVIDENCE_BATCH_LIMIT", "1")
    with ThreadPoolExecutor(4) as pool:
        retries = list(pool.map(lambda _: _write(ledger, 1), range(4)))
    assert all(r.ok for r in retries) and sum(r.committed_count for r in retries) == 1
    assert _write(ledger, 2, token=2).status == "stale_fence"
    assert _write(ledger, 1, 2, 2).duplicate_count == 2
    assert _write(ledger, 3).ok
    assert _write(ledger, 1, 2, sink=AUX).ok and _write(ledger, 3, sink=AUX).ok
    assert _write(ledger, 4, run="run").ok
    before = _counts(ledger)
    native = {sink: ledger.native.read_commits("Run", sink) for sink in TARGETS}
    assert [len(native[k]) for k in (MAIN, AUX)] == [3, 2]
    assert len({r["first_receipt_id"] for r in native[MAIN]}) == 3
    assert {r["request_id"] for r in native[MAIN]} == {"order"}
    assert {r["fencing_token"] for r in native[MAIN]} == {3}
    exact = _inputs(ledger)
    assert all(exact[k]["commits"] == native[k] for k in TARGETS)
    with console_engine.begin() as conn:
        for turn in range(8):
            wm = commits.archived_watermarks(conn, "c06")
            inputs = _inputs(ledger, watermarks=wm, batch_limit=1)
            assert sum(len(t["commits"]) for t in inputs.values()) <= 1
            rows = commits.summarize(conn, ledger.snap, inputs, persist=True)
            if all(r["coverage"]["complete"] for r in rows):
                break
        assert 4 <= turn < 7 and all(r["coverage"]["complete"] for r in rows), rows
        assert {r["sink_id"]: r["commit_count"] for r in rows} == {MAIN: 3, AUX: 2}
        assert all(r["inserted_count"] == r["coverage"]["receipts"] == 3 for r in rows)
        wm = commits.archived_watermarks(conn, "c06")
        stable = _inputs(ledger, watermarks=wm, batch_limit=1)
        repeated = commits.summarize(conn, ledger.snap, stable, persist=True)
        assert all(r["coverage"]["complete"] for r in repeated)
        assert conn.scalar(sa.select(sa.func.count()).select_from(delivery_commit)) == 5
        assert _counts(ledger) == before
        _change(ledger, "UPDATE strider_sink_commits SET result=JSON_SET(result,'$.warning_count',1) "
                        "WHERE commit_id=%s", native[MAIN][1]["commit_id"])
        changed = _inputs(ledger, watermarks=wm, batch_limit=1)
        summaries = commits.summarize(conn, ledger.snap, changed, persist=True)
        assert {s["sink_id"]: s["coverage"]["complete"] for s in summaries} == {MAIN: False, AUX: True}
        _change(ledger, "DELETE FROM strider_sink_commits WHERE commit_id=%s", native[MAIN][-1]["commit_id"])
        missing = _inputs(ledger)[MAIN]
        assert missing["error"] == "receipt_mismatch"
        with pytest.raises(CommitEvidenceError):
            ledger.native.read_commits("Run", MAIN)


def test_actual_dml_and_unknown_breakdown(ledger, console_engine, monkeypatch):
    assert _write(ledger, 1, 2).ok
    assert _write(ledger, 1, operation="update", prefix="update", value=2).ok
    monkeypatch.setattr(DmlCursor, "max_stmt_length", 1)
    assert _write(ledger, 1, 2, 3, policy="ignore_duplicate", prefix="partial").ok
    assert _write(ledger, 3, policy="ignore_duplicate", prefix="ignored").ok
    before = _inputs(ledger)
    rows = before[MAIN]["commits"]
    assert rows == ledger.native.read_commits("Run", MAIN)
    partial, = [r for r in rows if r["status"] == "partial_ignored"]
    assert partial["statement_sizes"] == [1, 1, 1] and partial["warning_count"] == 2
    assert [tuple(r) for r in ledger.reader.find("SELECT id,v FROM orders ORDER BY id")] == [(1, 2), (2, 1), (3, 1)]
    with console_engine.begin() as conn:
        views = {r["sink_id"]: r for r in commits.summarize(conn, ledger.snap, before, persist=False)}
        result = views[MAIN]
        assert result["coverage"]["complete"] and result["min_inserted"]["verdict"] == "PASSED"
        assert (result["inserted_count"], result["updated_count"], result["ignored_count"]) == (3, 1, 3)
        assert result["affected_rows"] == 5 and result["receipt_reserved_count"] == 7
        assert not views[AUX]["coverage"]["complete"]
        ledger.db.execute(
            "UPDATE strider_sink_commits SET result=JSON_SET(result,"
            "'$.breakdown_ambiguous',CAST('true' AS JSON),'$.inserted_count',NULL,"
            "'$.updated_count',NULL,'$.ignored_count',NULL) WHERE write_policy='upsert'"
        )
        unknown = _inputs(ledger)
        assert unknown[MAIN]["commits"] == ledger.native.read_commits("Run", MAIN)
        result = next(r for r in commits.summarize(conn, ledger.snap, unknown, persist=True) if r["sink_id"] == MAIN)
        assert result["inserted_count"] is None and result["affected_rows"] == 5
        assert result["min_inserted"]["verdict"] == "UNKNOWN"


@pytest.mark.parametrize("damage", ["legacy_receipt", "no_source", "duplicate_first", "wrong_fence", "no_receipt"])
def test_incomplete_v2_cannot_pass_admission_or_settle(ledger, console_engine, damage):
    assert _write(ledger, 1).ok and _write(ledger, 2).ok
    if damage == "legacy_receipt":
        ledger.db.execute("DELETE FROM strider_sink_commits")
    elif damage == "no_source":
        ledger.db.execute("UPDATE strider_sink_commits SET result=JSON_REMOVE(result,'$.evidence_source')")
    elif damage == "duplicate_first":
        ledger.db.execute("UPDATE strider_sink_commits SET result=JSON_SET(result,'$.first_receipt_id',1)")
    elif damage == "wrong_fence":
        ledger.db.execute("UPDATE strider_sink_receipts SET fencing_token=2 WHERE id=1")
    else:
        ledger.db.execute("DELETE FROM strider_sink_receipts WHERE id=1")
    before = _counts(ledger)
    with pytest.raises(CommitEvidenceError):
        ledger.native.read_commits("Run", MAIN)
    facts = settlement(ledger.route, ledger.snap, admission=True)
    evidence = _inputs(ledger)
    assert evidence[MAIN]["error"] == ("receipt_mismatch" if damage == "legacy_receipt" else "invalid_evidence")
    assert "error" not in evidence[AUX]
    with console_engine.begin() as conn:
        with pytest.raises(Blocked, match="target_unverified"):
            _validate_business_facts(conn, ledger.snap, facts, fresh=True)
        row = next(r for r in commits.summarize(conn, ledger.snap, evidence, persist=False) if r["sink_id"] == MAIN)
        assert not row["coverage"]["complete"] and row["min_inserted"]["verdict"] == "UNKNOWN"
    assert _counts(ledger) == before


def test_history_and_filtered_reads(ledger):
    assert _write(ledger, 1).ok and _write(ledger, 2, request="Order").ok
    config = ledger.route["business"]["mysql"]
    engine = sa.create_engine(
        sa.URL.create("mysql+pymysql", **config), isolation_level="REPEATABLE READ",
        connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"},
    )
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT @@transaction_read_only").scalar() == 1
            filtered = read_inputs(conn, ledger.snap, ledger.server, ledger.name, request_ids={"order"})
            assert [r["request_id"] for r in filtered[MAIN]["commits"]] == ["order"]
            ledger.db.execute("UPDATE strider_sink_commits SET result=JSON_REMOVE(result, "
                              "'$.evidence_source','$.first_receipt_id','$.statement_sizes','$.statement_count')")
            same = read_inputs(conn, ledger.snap, ledger.server, ledger.name, request_ids={"order"})
            assert same == filtered
        assert _inputs(ledger)[MAIN]["error"] == "invalid_evidence"
        legacy = freeze_transaction(dict(ledger.snap), version="1")
        history = settlement(ledger.route, legacy, admission=True)["check"]["inputs"]
        assert "error" not in history[MAIN] and len(history[MAIN]["commits"]) == 2
        assert all("first_receipt_id" not in row for row in history[MAIN]["commits"])
        ledger.db.execute("DELETE FROM strider_sink_commits")
        rows = settlement(ledger.route, legacy, admission=True)["check"]["inputs"][MAIN]
        assert rows["commits"] == [] and sum(rows["receipts"].values()) == 2
    finally:
        engine.dispose()


@pytest.mark.parametrize("change", [
    "ALTER TABLE strider_sink_commits DROP INDEX by_sink",
    "ALTER TABLE strider_sink_receipts ADD UNIQUE KEY short_key(run_id,request_id,pipeline_name)",
    "ALTER TABLE strider_task_fences ADD UNIQUE KEY short_key(run_id)",
    "ALTER TABLE strider_sink_receipts MODIFY item_key VARCHAR(1) NOT NULL",
    "ALTER TABLE strider_sink_receipts DROP INDEX uniq_sink_receipt",
    "ALTER TABLE strider_task_fences ENGINE=MyISAM",
    "ALTER TABLE strider_sink_commits MODIFY run_id VARCHAR(128) COLLATE utf8mb4_general_ci NOT NULL",
])
def test_schema_drift_is_not_empty(ledger, console_engine, change):
    ledger.db.execute(change)
    with pytest.raises((ValueError, TypeError)):
        _observe_air(ledger)
    facts = settlement(ledger.route, ledger.snap, admission=True)
    assert _inputs(ledger)[MAIN]["error"] == "missing_schema"
    with console_engine.connect() as conn, pytest.raises(Blocked, match="target_unverified"):
        _validate_business_facts(conn, ledger.snap, facts, fresh=True)


def test_changed_first_page_before_finalization_and_budget(ledger, console_engine):
    for item in (1, 2, 3):
        assert _write(ledger, item).ok
    assert _write(ledger, 1, sink=AUX).ok
    with console_engine.begin() as conn:
        first = _inputs(ledger, batch_limit=2)
        earlier, = first[MAIN]["commits"]
        assert first[MAIN]["seal"]["has_more"]
        commits.summarize(conn, ledger.snap, first, persist=True)
        _change(ledger, "UPDATE strider_sink_commits SET result=JSON_SET(result,'$.duplicate_count',1) "
                        "WHERE commit_id=%s", earlier["commit_id"])
        wm = commits.archived_watermarks(conn, "c06")
        page = _inputs(ledger, batch_limit=2, watermarks=wm)
        assert not page[MAIN]["seal"]["has_more"]
        result = commits.summarize(conn, ledger.snap, page, persist=True)
        bad = next(r for r in result if r["sink_id"] == MAIN)
        assert not bad["coverage"]["complete"] and "commit_conflict" in bad["coverage"]["gaps"]
        assert bad["watermark"]["rescan_required"] and not bad["watermark"]["sealed"]
        assert MAIN not in commits.archived_watermarks(conn, "c06")
        limited = _inputs(ledger, batch_limit=2, watermarks=wm, time_budget_sec=0)
        assert all(row["seal"]["budget_exhausted"] for row in limited.values())
        assert not any(row["coverage"]["complete"] for row in commits.summarize(
            conn, ledger.snap, limited, persist=False,
        ))


def test_late_writes_do_not_mix_frozen_sink_scan_with_new_batches(ledger, monkeypatch):
    from strider_console.adapters.strider import commits as reader

    ledger.snap["deployment"]["sink_targets"] = {MAIN: "orders"}
    freeze_transaction(ledger.snap)
    assert _write(ledger, 1).ok
    check = reader._snapshot_receipt_counts

    def write_after_scan(cursor, run, sinks):
        counts = check(cursor, run, sinks)
        assert counts == {MAIN: 1}
        assert _write(ledger, 2).ok and _write(ledger, 3, sink=AUX).ok
        return counts

    with monkeypatch.context() as scope:
        scope.setattr(reader, "_snapshot_receipt_counts", write_after_scan)
        old = _inputs(ledger, batch_limit=4)
        assert len(old[MAIN]["commits"]) == 1 and old[MAIN]["receipts"] == {("order", 3): 1}
    assert _inputs(ledger, batch_limit=4)[MAIN]["error"] == "unexpected_sink"
    assert len(ledger.native.read_commits("Run", MAIN)) == 2
    _change(ledger, "DELETE FROM strider_sink_commits WHERE sink_id=%s", AUX)
    assert _inputs(ledger)[MAIN]["error"] == "unexpected_sink"
    assert _inputs(ledger, batch_limit=4)[MAIN]["error"] == "unexpected_sink"


@pytest.mark.parametrize("damage", ["commit", "receipt", "both"])
def test_unlisted_sink_is_not_an_empty_run(ledger, console_engine, damage):
    from strider_console.adapters.strider.commits import _snapshot_receipt_counts

    def check_counts(expected):
        # 两种统计都须区分 Run 和 run，拒绝大小写不同的目标。
        for sinks in ((MAIN, AUX), (AUX, MAIN, "other")):
            # 单行聚合或越界检查可能提前返回。先关闭流式游标，读完包尾再归还连接。
            conn, cursor = ledger.reader.get_connection()
            try:
                counts = _snapshot_receipt_counts(cursor, "Run", sinks)
                if counts is not None:
                    counts = {sink: n for sink, n in counts.items() if n}
                assert counts == expected
            finally:
                ledger.reader.close_connection(conn, cursor)

    assert _write(ledger, 1, sink=AUX).ok
    assert _write(ledger, 2, sink=AUX, run="run").ok
    check_counts({AUX: 1})
    if damage != "receipt":
        _change(ledger, "UPDATE strider_sink_commits SET sink_id='default:Aux' WHERE run_id=%s", "Run")
    if damage != "commit":
        _change(ledger, "UPDATE strider_sink_receipts SET pipeline_name='default:Aux' WHERE run_id=%s", "Run")
    check_counts(None)
    before = _counts(ledger)
    facts = settlement(ledger.route, ledger.snap, admission=True)
    with console_engine.connect() as conn:
        with pytest.raises(Blocked, match="target_unverified"):
            _validate_business_facts(conn, ledger.snap, facts, fresh=True)
        for inputs in (_inputs(ledger), _inputs(ledger, batch_limit=1)):
            rows = commits.summarize(conn, ledger.snap, inputs, persist=False)
            assert {row["sink_id"] for row in rows} == set(TARGETS)
            assert all("unexpected_sink" in row["coverage"]["gaps"]
                       and not row["coverage"]["complete"] for row in rows)
    other = dict(ledger.snap, runtime_run_id="run")
    clean = _details(ledger, other)
    assert len(clean[AUX]["commits"]) == 1 and all("error" not in item for item in clean.values())
    assert _counts(ledger) == before


@pytest.mark.parametrize("change", ["same", "missing", "extra", "retarget", "policy", "database", "params"])
def test_named_route_checked_before_run(ledger, change):
    from strider_console.adapters.strider.sink_guard import checked_factory
    from strider_console.services.run_directives import frozen_sink_directive

    snap = ledger.snap
    snap.update(parameters={"number": 1}, resource_policy={"sink_lock": "exclusive_table"})
    snap["deployment"].update(
        bindings={"db": ledger.server}, sink_targets={MAIN: "orders", "audit:aux": "audit_log"},
    )
    expected = frozen_sink_directive(snap)["sink_digest"]
    if change == "database":
        snap["resource_keys"] = [resources.mysql_key(ledger.server, "other", t) for t in TARGETS.values()]
        expected = frozen_sink_directive(snap)["sink_digest"]
    closed = []

    def factory(**kwargs):
        pipe = _pipe(ledger, MAIN)
        routes = {"audit": [_pipe(ledger, AUX)]}
        if change == "missing":
            routes.clear()
        elif change == "extra":
            routes["other"] = [_pipe(ledger, AUX)]
        elif change == "retarget":
            routes["audit"][0].target_table = "orders"
        router = _SinkRouter([pipe], spider_name="orders", receipt_store=ledger.store, pipeline_routes=routes)
        ctx = SimpleNamespace(
            run_id=kwargs["run_id"], _sink_router=router, pipelines=router.default_pipelines,
            receipt_store=ledger.store, queue=InMemoryLeaseQueue(), event_outbox=InMemoryEventOutboxStore(),
        )

        def close():
            router.close()
            closed.append(True)

        return SimpleNamespace(context=ctx, pipeline=pipe, close=close, registry=SimpleNamespace(
            shared_parsers=lambda: [("orders", object.__new__(AirSpider))]))

    factory.__strider_cooperation_binding__ = {"binding_id": "orders"}
    build = checked_factory(factory, expected, "upsert" if change == "policy" else None, verify_resources=True)
    assert build.__strider_cooperation_binding__ is factory.__strider_cooperation_binding__
    kwargs = dict(run_id="Run", parameters={"number": 2 if change == "params" else 1})
    if change == "same":
        worker = build(**kwargs)
        assert not closed
        worker.close()
    else:
        with pytest.raises(ValueError, match="worker_sink_binding_mismatch"):
            build(**kwargs)
    assert closed == [True] and _counts(ledger) == [0] * 4


def test_guard_reads_transaction_pool_identity(ledger, monkeypatch):
    """同端点不同池，声明管线连接即使留在旧实例也不能用它代替实际收据库。"""
    from strider_console.adapters.strider.sink_guard import verify_worker
    from strider_console.services.run_directives import sink_digest

    pipe = MysqlPipeline(db=ledger.reader, target_table="orders", pipeline_id="main", insert_policy="strict")
    router = _SinkRouter([pipe], spider_name="orders", receipt_store=ledger.store)
    ctx = SimpleNamespace(
        run_id="Run", _sink_router=router, pipelines=router.default_pipelines, receipt_store=ledger.store,
    )
    worker = SimpleNamespace(context=ctx, pipeline=pipe)

    def other_instance():
        return None, SimpleNamespace(execute=lambda _: None, fetchall=lambda: [(ledger.name, "old")])

    monkeypatch.setattr(ledger.reader, "get_connection", other_instance)
    monkeypatch.setattr(ledger.reader, "close_connection", lambda *_: None)
    try:
        expected = sink_digest("Run", {}, ledger.server, ledger.name, {MAIN: "orders"}, None)
        verify_worker(worker, "Run", {}, expected, None)
        stale = sink_digest("Run", {}, "old", ledger.name, {MAIN: "orders"}, None)
        with pytest.raises(ValueError, match="worker_sink_binding_mismatch"):
            verify_worker(worker, "Run", {}, stale, None)
    finally:
        router.close()


def test_batch_overlap_after_seal_and_independent_snapshot(ledger, console_engine):
    from strider.diagnostics import InventoryUnavailable
    from strider.exact_view import ReadBudget, exact_view

    assert _write(ledger, 1, 2).ok and _write(ledger, 3).ok
    assert _write(ledger, 4, sink=AUX, request="other").ok
    with console_engine.begin() as conn:
        summaries = commits.summarize(conn, ledger.snap, _inputs(ledger), persist=True)
        assert all(s["coverage"]["complete"] for s in summaries)
        wm = commits.archived_watermarks(conn, "c06")
    engine = sa.create_engine(sa.URL.create("mysql+pymysql", **ledger.route["business"]["mysql"]),
                              isolation_level="REPEATABLE READ",
                              connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"})
    try:
        with engine.connect() as conn:
            before = read_inputs(conn, ledger.snap, ledger.server, ledger.name)
            assert "error" not in before[MAIN]
            ledger.db.execute("UPDATE strider_sink_commits SET result=JSON_SET(result,'$.first_receipt_id',2) "
                              "WHERE JSON_EXTRACT(result,'$.first_receipt_id')=3")
            with pytest.raises(InventoryUnavailable, match="overlapping_batch"), exact_view(
                "Run", receipt_store=ledger.native, sink_ids=(MAIN, AUX), page_size=1,
            ) as view:
                cursor = None
                while not (page := view.read(cursor, budget=ReadBudget())).complete:
                    cursor = page.cursor
            assert read_inputs(conn, ledger.snap, ledger.server, ledger.name) == before
    finally:
        engine.dispose()
    for evidence in (_inputs(ledger), _inputs(ledger, watermarks=wm, batch_limit=1)):
        assert evidence[MAIN].get("error") == "invalid_evidence"
        assert evidence[MAIN]["receipts"] is None
        assert "error" not in evidence[AUX]
        with console_engine.begin() as conn:
            rows = commits.summarize(conn, ledger.snap, evidence, persist=True)
            assert {s["sink_id"]: s["coverage"]["complete"] for s in rows} == {MAIN: False, AUX: True}
            ds = delivery_summary.c
            basis = conn.scalar(sa.select(ds.basis).where(ds.sink_id == MAIN).order_by(ds.revision.desc()))
            assert basis["receipt_count"] is None and basis["receipt_digest"] is None


@pytest.mark.parametrize("n", [49999, 50000, 50001])
def test_background_pages_receipts_across_default_limit(ledger, console_engine, n):
    assert _write(ledger, 1, sink=AUX, request="small").ok
    for start in range(1, n + 1, 2000):
        assert _write(ledger, *range(start, min(n + 1, start + 2000))).ok
    from strider.core.runtime_results import RunResult
    from strider_console.models import crawl_run, execution, resource_claim
    from strider_console.services.evidence import Archive, _assess_and_release
    from strider_console.services.triggers import attach_claims

    snap = ledger.snap
    snap["resource_keys"].append(resources.job_slot(snap["job_id"]))
    with console_engine.begin() as conn:
        conn.execute(execution.update().values(exit_code=0))
        worker = conn.execute(sa.select(execution)).one()
        conn.execute(crawl_run.update().values(snapshot=snap))
        generations = resources.reserve(conn, snap["job_id"], snap["resource_keys"])
        attach_claims(conn, "c06", worker.id, generations, 1)
        receipt = {
            "run_id": worker.control_run_id, "owner_epoch": 1, "status": "succeeded", "exit_code": 0,
            "run_result": RunResult("succeeded", "complete").to_dict(),
        }
        for _ in range(2):
            wm = commits.archived_watermarks(conn, "c06")
            facts = settlement(ledger.route, snap, watermarks=wm)
            evidence = facts["check"]["inputs"]
            assert not evidence[MAIN].get("error"), (n, evidence[MAIN].get("error"))
            _assess_and_release(Archive(conn, worker, 1), worker, snap, receipt, facts, [], False)
            events = Archive(conn, worker, 1).events
            latest = events["assessment"][-1]
            assert latest["settled"] and latest["acceptance_status"] == "PASSED", latest["risks"]
            assert sorted(event["kind"] for event in events["release"]) == ["business", "compute"]
            assert not conn.scalar(sa.select(sa.func.count()).select_from(resource_claim).where(
                resource_claim.c.crawl_run_id == "c06"))
            summaries = commits.summarize(conn, snap, evidence, persist=False)
            assert all(s["coverage"]["complete"] for s in summaries), [s["coverage"] for s in summaries]
            assert {s["sink_id"]: s["inserted_count"] for s in summaries} == {MAIN: n, AUX: 1}
        assert ledger.reader.find("SELECT COUNT(*) FROM orders")[0][0] == n
        assert sum(c["receipt_reserved_count"] for c in ledger.native.read_commits("Run", MAIN)) == n
        assert ledger.reader.find("SELECT COUNT(*) FROM audit_log")[0][0] == 1
    if n <= 50000:
        return
    engine = sa.create_engine(sa.URL.create("mysql+pymysql", **ledger.route["business"]["mysql"]),
                              isolation_level="REPEATABLE READ",
                              connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"})
    try:
        with engine.connect() as conn:
            capped = read_inputs(conn, ledger.snap, ledger.server, ledger.name, max_receipt_rows=50000)
            assert capped[MAIN]["error"] == "receipt_budget_exceeded"
            assert "error" not in capped[AUX]
    finally:
        engine.dispose()


def test_nonpositive_receipt_cannot_disappear_on_recheck(ledger, console_engine):
    assert _write(ledger, 1, 2).ok
    with console_engine.begin() as conn:
        commits.summarize(conn, ledger.snap, _inputs(ledger), persist=True)
        wm = commits.archived_watermarks(conn, "c06")
        _change(ledger, "UPDATE strider_sink_receipts SET id=-1 WHERE id=2")
        for data in (_inputs(ledger), _inputs(ledger, watermarks=wm, batch_limit=1)):
            assert data[MAIN]["error"] == "invalid_evidence"
            rows = commits.summarize(conn, ledger.snap, data, persist=True)
            assert not next(row for row in rows if row["sink_id"] == MAIN)["coverage"]["complete"]


@pytest.mark.parametrize("fault", ["orphan", "negative_only", "temporary_storage"])
def test_unreadable_or_partial_coverage_stays_unknown(ledger, console_engine, monkeypatch, fault):
    import sqlite3

    if fault == "temporary_storage":
        def fail_open(*args, **kwargs):
            raise sqlite3.OperationalError("temporary storage unavailable")

        monkeypatch.setattr("strider.exact_view.sqlite3.connect", fail_open)
    else:
        if fault == "orphan":
            assert _write(ledger, 1).ok
        else:
            ledger.snap["spider_kind"] = "Spider"
            ledger.snap["recovery_mode"] = "none"
            freeze_transaction(ledger.snap)
        _change(ledger, "INSERT INTO strider_sink_receipts VALUES (%s,'Run','other','item',%s,1,0)",
                -1 if fault == "negative_only" else 2, MAIN)
    inputs = _inputs(ledger, batch_limit=2)
    reason = {"orphan": "receipt_mismatch", "negative_only": "invalid_evidence",
              "temporary_storage": "unavailable"}[fault]
    assert inputs[MAIN]["error"] == reason and inputs[MAIN]["receipts"] is None
    assert "run_fence" not in inputs[MAIN]
    with console_engine.begin() as conn:
        rows = commits.summarize(conn, ledger.snap, inputs, persist=True)
        coverage = next(row for row in rows if row["sink_id"] == MAIN)["coverage"]
        assert not coverage["complete"] and "commit_conflict" not in coverage["gaps"]


@pytest.mark.parametrize("fault", [
    "surrogate", "wrong", "missing", "mixed", "update", "valid", "valid_update", "valid_ignore",
    "valid_strict", "partial_replay", "mixed_replay", "trigger_shard", "trigger_id", "trigger_update",
])
def test_scoped_dml_is_checked_inside_receipt_transaction(ledger, fault, monkeypatch):
    from strider.pipelines.receipt import sink_execution_context
    from strider_console.adapters.strider.sink_guard import checked_factory
    from strider_console.services.run_directives import frozen_sink_directive

    ledger.db.execute("ALTER TABLE orders MODIFY id INT AUTO_INCREMENT, ADD shard INT NOT NULL, "
                      "ADD UNIQUE KEY scoped(shard,v)")
    ledger.db.execute("INSERT INTO orders(id,v,shard) VALUES(100,4,2)")
    snap = ledger.snap
    snap.update(parameters={"partition": 1}, job_id="job")
    snap["deployment"].update(bindings={"db": ledger.server}, sink_targets={MAIN: "orders"})
    if fault in ("update", "valid_ignore"):
        snap["resource_policy"] = {"sink_lock": "concurrent_write", "write_policy": "ignore_duplicate"}
        snap["resource_keys"] = [resources.mysql_concurrent_key(ledger.server, ledger.name, "orders", "job")]
    else:
        snap["resource_policy"] = dict(sink_lock="partition_mutex", partition_param="partition",
                                       partition_column="shard", partition_value=1)
        snap["resource_keys"] = [resources.mysql_partition_key(ledger.server, ledger.name, "orders", "shard", 1)]
    directive = frozen_sink_directive(snap)
    pipe = _pipe(ledger, MAIN, "strict" if fault == "valid_strict" else directive.get("write_policy", "upsert"))
    router = _SinkRouter([pipe], spider_name="orders", receipt_store=ledger.store)
    ctx = SimpleNamespace(run_id="Run", _sink_router=router, pipelines=router.default_pipelines,
                          receipt_store=ledger.store)
    ctx.queue, ctx.event_outbox = InMemoryLeaseQueue(), InMemoryEventOutboxStore()
    worker = SimpleNamespace(context=ctx, pipeline=pipe, close=router.close, registry=SimpleNamespace(
        shared_parsers=lambda: [("orders", object.__new__(AirSpider))]))
    try:
        factory = checked_factory(lambda **kwargs: worker, directive["sink_digest"], directive.get("write_policy"),
                                  verify_resources=directive["verify_resources"], partition=directive.get("partition"))
        if fault.startswith("trigger_"):
            from strider_console.adapters.strider.preflight import probe_mysql_sink_isolation

            change = "NEW.id=100" if fault == "trigger_id" else "NEW.shard=2"
            event = "UPDATE" if fault == "trigger_update" else "INSERT"
            ledger.db.execute(f"CREATE TRIGGER reroute BEFORE {event} ON orders FOR EACH ROW SET {change}")
            with pytest.raises(ValueError, match="worker_sink_isolation_mismatch: partition_trigger_unverified"):
                factory(run_id="Run", parameters=snap["parameters"])
            with pymysql.connect(**_FIXTURE_TLS, unix_socket=SOCKET, user="root", database=ledger.name) as conn, conn.cursor() as cur:
                assert probe_mysql_sink_isolation(cur, ledger.name, "orders", policy=snap["resource_policy"])[
                    "error"] == "partition_trigger_unverified"
                cur.execute("SELECT id,v,shard FROM orders")
                assert cur.fetchall() == ((100, 4, 2),)
                cur.execute("SELECT (SELECT COUNT(*) FROM strider_sink_receipts), "
                            "(SELECT COUNT(*) FROM strider_task_fences)")
                assert cur.fetchone() == (0, 0)
            assert not ledger.native.read_commits("Run", MAIN)
            return
        factory(run_id="Run", parameters=snap["parameters"])
        target, = router.default_pipelines
        valid = {"v": 5, "shard": 1}
        rows = {"surrogate": [dict(valid, id=100)], "wrong": [dict(valid, shard=2)], "missing": [{"v": 5}],
                "mixed": [valid, {"v": 6, "shard": 2}]}.get(fault, [valid])
        write = target.update_items if fault in ("update", "valid_update") else target.save_items
        before = _counts(ledger)
        with sink_execution_context(run_id="Run", request_id="req", fencing_token=1):
            if fault in ("partial_replay", "mixed_replay"):
                assert write("orders", [valid])
                assert _counts(ledger) == [2, 1, 1, 1]
                if fault == "partial_replay":
                    assert write("orders", [valid, dict(valid, v=6)])
                    assert _counts(ledger) == [3, 1, 2, 2]
                else:
                    assert write("orders", [valid, dict(valid, v=6, shard=2)]) is False
                    assert _counts(ledger) == [2, 1, 1, 1]
            elif fault.startswith("valid"):
                assert write("orders", rows)
                assert write("orders", rows)
                assert _counts(ledger) == [2, 1, 1, 1]
            else:
                dml = []
                monkeypatch.setattr(DmlCursor, "executemany", lambda *args: dml.append(True))
                assert write("orders", rows) is False
                assert not dml
                assert _counts(ledger) == before
        assert ledger.db.find("SELECT v,shard FROM orders WHERE id=100") == [(4, 2)]
    finally:
        router.close()


@pytest.mark.parametrize("definition,value", [
    ("INT NOT NULL", "01"), ("VARCHAR(8) COLLATE utf8mb4_0900_ai_ci NOT NULL", "A"),
    ("INT NOT NULL AUTO_INCREMENT", 0), ("TINYINT NOT NULL", 128),
])
def test_partition_keys_must_not_collapse_in_mysql(ledger, definition, value):
    from strider_console.adapters.strider.preflight import probe_mysql_sink_isolation

    ledger.db.execute(f"CREATE TABLE parts(shard {definition}, v INT, PRIMARY KEY(shard,v)) ENGINE=InnoDB")
    conn, cursor = ledger.reader.get_connection()
    try:
        result = probe_mysql_sink_isolation(cursor, ledger.name, "parts", policy={
            "sink_lock": "partition_mutex", "partition_column": "shard", "partition_value": value,
        })
        assert result["unique_constraint"] is False
    finally:
        ledger.reader.close_connection(conn, cursor)


def _install_epoch(ledger):
    from strider.pipelines.receipt_progress import install_receipt_epoch, receipt_epoch

    with closing(pymysql.connect(**_FIXTURE_TLS, unix_socket=SOCKET, user="root", database=ledger.name,
                                 autocommit=True)) as conn, conn.cursor() as cursor:
        assert receipt_epoch(cursor) is None
        install_receipt_epoch(cursor)
        assert receipt_epoch(cursor)


@pytest.mark.parametrize("change", [
    "stable", "replacement", "lost_version", "interrupted", "invalid_cursor",
    "after_stats", "commit_recheck", "replace_after_stats",
])
def test_durable_receipt_progress(ledger, console_engine, monkeypatch, change):
    from strider_console.adapters.strider import commits as reader

    def redundant_scan(*args):
        pytest.fail("同一快照已核对全部目标，不应逐目标重扫收据总数")

    monkeypatch.setattr(reader, "_read_receipt_count", redundant_scan)
    _install_epoch(ledger)
    assert _write(ledger, 1, sink=AUX).ok
    assert _write(ledger, *range(1, 152)).ok
    assert _write(ledger, *range(152, 206)).ok
    monkeypatch.setenv("CONSOLE_EVIDENCE_MAX_RECEIPTS", "100")

    def step(**options):
        with console_engine.begin() as conn:
            wm = commits.archived_watermarks(conn, "c06")
            if change == "invalid_cursor" and (wm.sink_states.get(MAIN) or {}).get("receipt_progress"):
                wm.sink_states[MAIN]["receipt_progress"]["after"] = 9999
            inputs = _inputs(ledger, watermarks=wm, batch_limit=4, **options)
            summaries = commits.summarize(conn, ledger.snap, inputs, persist=True)
            return inputs[MAIN], {row["sink_id"]: row["coverage"] for row in summaries}

    first, coverage = step()
    assert first["receipt_progress"]["seen"] == 100 and not coverage[MAIN]["complete"]
    assert coverage[AUX]["complete"] and first["receipts"] is None
    if change == "replacement":
        _change(ledger, "UPDATE strider_sink_receipts SET item_key='changed' WHERE id=2")
    elif change == "lost_version":
        ledger.db.execute("DROP TRIGGER strider_receipts_changed")
    elif change == "interrupted":
        expired, partial = step(time_budget_sec=0)
        assert expired["seal"]["budget_exhausted"] and not partial[MAIN]["complete"]
    elif change in ("after_stats", "commit_recheck", "replace_after_stats"):
        from time import monotonic

        now = monotonic()
        clock = SimpleNamespace(monotonic=lambda: now)
        name = "_commit_pages" if change == "commit_recheck" else "_read_commit_seal_stats"
        original = getattr(reader, name)

        def interrupt_pages(conn, run, sink, bounds, limit, deadline):
            pages = original(conn, run, sink, bounds, 1, deadline)
            if sink == MAIN:
                first = next(pages)
                assert first[1]["has_more"]
                yield first
                clock.monotonic = lambda: now + 100
            yield from pages

        def expire(conn, run, sink, *args, **kwargs):
            result = original(conn, run, sink, *args, **kwargs)
            if sink == MAIN:
                clock.monotonic = lambda: now + 100
            return result

        with monkeypatch.context() as scoped:
            scoped.setattr(reader, "time", clock)
            scoped.setattr(reader, name, interrupt_pages if change == "commit_recheck" else expire)
            expired, partial = step()
            assert expired["seal"]["source_count"] == 2 and not partial[MAIN]["complete"]
        if change == "replace_after_stats":
            _change(ledger, "UPDATE strider_sink_receipts SET item_key='changed' WHERE id=2")
    second, coverage = step()
    if change == "lost_version":
        assert "receipt_progress" not in second and coverage[MAIN]["complete"]
        return
    if change in ("replacement", "invalid_cursor", "replace_after_stats"):
        assert second["receipt_progress"]["seen"] == 100 and not coverage[MAIN]["complete"]
        return
    assert second["receipt_progress"]["seen"] == 200 and not coverage[MAIN]["complete"]
    final, coverage = step()
    assert coverage[MAIN]["complete"] and final["receipts"] == {("order", 3): 205}
    assert step()[1][MAIN]["complete"]
    _change(ledger, "UPDATE strider_sink_receipts SET fencing_token=99 WHERE id=2")
    damaged, coverage = step()
    assert damaged["error"] == "invalid_evidence" and not coverage[MAIN]["complete"]


def _compare_full_ledger(ledger, console_engine, sink):
    """独立按物理 ID 全读，使用 F11 检查拆批。此对照不使用平台续读水位。"""
    from collections import Counter
    from hashlib import sha256
    from strider.exact_view import verify_receipt_batches

    original = ledger.native.read_commits("Run", sink)
    counts = Counter()

    def rows():
        with pymysql.connect(**_FIXTURE_TLS, unix_socket=SOCKET, user="root", database=ledger.name) as db:
            with db.cursor(pymysql.cursors.SSCursor) as cur:
                cur.execute("SELECT id,request_id,fencing_token,item_key FROM strider_sink_receipts "
                            "WHERE run_id='Run' AND pipeline_name=%s ORDER BY id", (sink,))
                for rid, req, fence, item in cur:
                    counts[req, fence] += 1
                    yield dict(run_id="Run", sink_id=sink, receipt_id=rid, request_id=req,
                               fencing_token=fence, item_key=item)

    verify_receipt_batches("Run", sink, original, rows())
    expected = [(row["commit_id"], commits.commit_evidence(row, "2")) for row in original]
    dc, ds = delivery_commit.c, delivery_summary.c
    with console_engine.connect() as conn:
        stored = conn.execute(sa.select(dc.commit_id, dc.evidence).where(
            dc.crawl_run_id == "c06", dc.sink_id == sink).order_by(dc.commit_id)).all()
        summary = conn.scalar(sa.select(ds.summary).where(
            ds.crawl_run_id == "c06", ds.sink_id == sink, ds.scope == "run").order_by(ds.revision.desc()))
    assert stored == expected
    digest = sha256()
    for cid, evidence in expected:
        commits.update_evidence_digest(digest, cid, evidence)
    assert summary["commit_digest"] == commits._digest_ids([cid for cid, _ in expected])
    assert summary["commit_count"] == len(expected)
    coverage = summary["coverage"]
    assert coverage["complete"] and coverage["receipts"] == coverage["covered"] == sum(counts.values())
    print("FULL_ORDERED", sink, len(expected), sum(counts.values()), digest.hexdigest(), coverage)
    return counts, digest.hexdigest()


@pytest.mark.parametrize("n,seconds,batch_size", [
    (205, None, 150),
    *(pytest.param(500001, seconds, size, marks=pytest.mark.skipif(
        os.getenv("CONSOLE_A09_SCALE") != "1", reason="独立收据容量入口"
    )) for size in (2000, 100) for seconds in (None, 20.0)),
])
def test_receipt_rounds_through_release(ledger, console_engine, monkeypatch, n, seconds, batch_size):
    import resource
    from pathlib import Path
    from time import monotonic

    from strider.core.runtime_results import RunResult
    from strider_console.io_deadline import operation_deadline
    from strider_console.models import crawl_run, execution, resource_claim
    from strider_console.services.evidence import Archive, _assess_and_release
    from strider_console.services.triggers import attach_claims

    _install_epoch(ledger)
    if n == 205:
        monkeypatch.setenv("CONSOLE_EVIDENCE_MAX_RECEIPTS", "100")
    assert _write(ledger, 1, sink=AUX, request="small").ok
    for start in range(1, n + 1, batch_size):
        assert _write(ledger, *range(start, min(n + 1, start + batch_size))).ok
    snap = ledger.snap
    snap["resource_keys"].append(resources.job_slot(snap["job_id"]))
    with console_engine.begin() as conn:
        conn.execute(execution.update().values(exit_code=0))
        worker = conn.execute(sa.select(execution)).one()
        conn.execute(crawl_run.update().values(snapshot=snap))
        generations = resources.reserve(conn, snap["job_id"], snap["resource_keys"])
        attach_claims(conn, "c06", worker.id, generations, 1)
    receipt = {
        "run_id": worker.control_run_id, "owner_epoch": 1, "status": "succeeded", "exit_code": 0,
        "run_result": RunResult("succeeded", "complete").to_dict(),
    }
    now = [0]
    original = commits._stream_seal_digest_and_reserved
    update_digest = commits.update_evidence_digest
    emitted = []

    def expire_in_chunk(digest, cid, evidence):
        update_digest(digest, cid, evidence)
        emitted.append(cid)
        now[0] = 1000

    def cross_deadline(conn, key, **options):
        result = original(conn, key, **options)
        if key["sink_id"] == MAIN:
            now[0] = 1000
        return result

    started = monotonic()
    seen, elapsed, archived = [], [], []
    for attempt in range(40):
        tick = monotonic()
        with console_engine.begin() as conn:
            wm = commits.archived_watermarks(conn, "c06")
        now[0] = 0
        deadline = operation_deadline(6, clock=lambda: now[0]) if n == 205 else operation_deadline(seconds or 6)
        with deadline:
            facts = settlement(ledger.route, snap, watermarks=wm, time_budget_sec=seconds)
            read_end = monotonic()
            data = facts["check"]["inputs"][MAIN]
            assert not data.get("error"), data.get("error")
            seen.append(data.get("receipt_progress", {}).get("seen", 0))
            with console_engine.begin() as conn, monkeypatch.context() as scope:
                if n == 205 and attempt == 2:
                    scope.setattr(commits, "LOOKUP_CHUNK", 1)
                    scope.setattr(commits, "update_evidence_digest", expire_in_chunk)
                if n == 205 and attempt == 3:
                    scope.setattr(commits, "_stream_seal_digest_and_reserved", cross_deadline)
                _assess_and_release(Archive(conn, worker, 1), worker, snap, receipt, facts, [], False)
                state = commits.archived_watermarks(conn, "c06").sink_states[MAIN]
                archived.append((state["stage"], state["commit_count"]))
                events = Archive(conn, worker, 1).events
                latest = events["assessment"][-1]
                held = conn.scalar(sa.select(sa.func.count()).select_from(resource_claim).where(
                    resource_claim.c.crawl_run_id == "c06"))
                if n == 205 and attempt in (2, 3):
                    assert len(emitted) == 1
                    assert not latest["settled"] and now[0] == 1000
                    assert commits.archived_watermarks(conn, "c06").sink_states[MAIN]["stage"] == "verify_receipts"
                if not latest["settled"]:
                    assert held == 2 and [e["kind"] for e in events["release"]] == ["compute"]
                else:
                    assert latest["acceptance_status"] == "PASSED" and not held
                    assert sorted(e["kind"] for e in events["release"]) == ["business", "compute"]
        elapsed.append((round(read_end - tick, 4), round(monotonic() - read_end, 4)))
        if latest["settled"]:
            break
    duration = monotonic() - started
    assert latest["settled"] and seen[-1] == n, (seen, archived, elapsed, latest["risks"])
    assert seen == sorted(seen)
    if n == 205:
        assert seen == [100, 200, 205, 205, 205]
    assert ledger.reader.find("SELECT COUNT(*) FROM orders")[0][0] == n
    assert archived[-1][1] == (n + batch_size - 1) // batch_size
    for sink in TARGETS:
        expected, digest = _compare_full_ledger(ledger, console_engine, sink)
        actual = facts["check"]["inputs"][sink]
        assert expected == actual["receipts"]
        assert digest == actual["evidence_digest"]
    if n > 500000:
        datadir = Path(ledger.reader.find("SELECT @@datadir")[0][0]) / ledger.name
        if datadir.is_dir():
            disk = {"directory_bytes": sum(f.stat().st_size for f in datadir.iterdir() if f.is_file())}
        else:
            # 分容器时只能读取服务端表空间大小，不能用控制器文件系统推断库目录大小。
            size = ledger.reader.find(
                "SELECT SUM(FILE_SIZE) FROM information_schema.INNODB_TABLESPACES "
                "WHERE SUBSTRING_INDEX(NAME, '/', 1) = DATABASE()"
            )[0][0]
            assert size and size > 0
            disk = {"tablespace_bytes": int(size)}
        print("A09", n, seconds, seen, archived, elapsed, duration, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, disk)


def test_resume_in_new_process_and_discard_disconnected_read(ledger, console_engine, monkeypatch):
    import json
    import subprocess
    import sys

    _install_epoch(ledger)
    monkeypatch.setenv("CONSOLE_EVIDENCE_MAX_RECEIPTS", "100")
    assert _write(ledger, *range(1, 251)).ok
    assert _write(ledger, 1, sink=AUX).ok
    with console_engine.begin() as conn:
        first = _inputs(ledger, batch_limit=4)
        commits.summarize(conn, ledger.snap, first, persist=True)
    with console_engine.connect() as conn:
        wm = commits.archived_watermarks(conn, "c06")
    assert wm.sink_states[MAIN]["receipt_progress"]["seen"] == 100
    script = """
import json, sys
from strider_console.adapters.strider.evidence import settlement
from strider_console.services.commits import ArchivedWatermarks
route, snapshot, marks, states = json.load(sys.stdin)
data = settlement(route, snapshot, watermarks=ArchivedWatermarks(marks, sink_states=states))
print(data['check']['inputs']['default:main']['receipt_progress']['seen'])
"""
    child = subprocess.run([sys.executable, "-c", script], input=json.dumps([
        ledger.route, ledger.snap, wm, wm.sink_states,
    ]), text=True, capture_output=True, timeout=20, check=True)
    assert child.stdout.strip() == "200"

    def disconnect(conn, cursor, statement, params, context, many):
        if statement.startswith("SELECT id,request_id,fencing_token,item_key") and params.get("sink") == MAIN:
            cursor.connection.close()

    sa.event.listen(sa.engine.Engine, "before_cursor_execute", disconnect)
    try:
        observed = settlement(ledger.route, ledger.snap, watermarks=wm)
    finally:
        sa.event.remove(sa.engine.Engine, "before_cursor_execute", disconnect)
    data = observed["check"]["inputs"].get(MAIN, {})
    assert data.get("error") == "unavailable" or "storage_unavailable" in observed["check"]["gaps"]
    assert not data.get("receipt_progress") and data.get("receipts") is None
