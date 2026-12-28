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
from strider_console.models import delivery_commit
from strider_console.services import commits, resources
from tests.fixtures_settlement import freeze_transaction
from tests.test_batch3_architecture import _seed_console_run_for_sinks

MAIN, AUX = "default:main", "default:aux"
TARGETS = {MAIN: "orders", AUX: "audit_log"}
SOCKET = os.getenv("CONSOLE_C06_MYSQL_SOCKET")
pytestmark = pytest.mark.skipif(not SOCKET, reason="需提供 C06 独占 MySQL socket")


@contextmanager
def transaction_store():
    name = "c06_" + uuid4().hex
    with closing(pymysql.connect(unix_socket=SOCKET, user="root")) as admin, admin.cursor() as cur:
        cur.execute(f"CREATE DATABASE {name}")
        try:
            args = dict(ip="localhost", user_name="root", user_pass="", db=name, unix_socket=SOCKET)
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
        finally:
            cur.execute(f"DROP DATABASE {name}")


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


def _observe_air(ledger):
    pipes = [_pipe(ledger, sink) for sink in TARGETS]
    ctx = SimpleNamespace(
        pipelines=pipes, receipt_store=ledger.store, queue=InMemoryLeaseQueue(),
        event_outbox=InMemoryEventOutboxStore(), queue_namespace="orders:Run", run_id="Run",
        config=SimpleNamespace(spider_name="orders", thread_count=1, strict_run_id=True, keep_alive=False),
        _sink_router=_SinkRouter(pipes, spider_name="orders", receipt_store=ledger.store),
    )
    worker = SimpleNamespace(
        context=ctx, pipeline=pipes[0],
        registry=SimpleNamespace(shared_parsers=lambda: [("orders", object.__new__(AirSpider))]),
        executor=SimpleNamespace(stats=lambda: SimpleNamespace(status="created", seeded_count=0, enqueue_attempted=0)),
    )
    try:
        return _observe(worker, {"biz": {"kind": "mysql"}})
    finally:
        ctx._sink_router.close()


def _change(ledger, sql, *params):
    with closing(pymysql.connect(unix_socket=SOCKET, user="root", database=ledger.name,
                                 autocommit=True)) as conn, conn.cursor() as cursor:
        assert cursor.execute(sql, params) == 1


def _counts(ledger):
    return [ledger.reader.find(f"SELECT COUNT(*) FROM {table}")[0][0] for table in
            ("orders", "strider_task_fences", "strider_sink_receipts", "strider_sink_commits")]


def test_preflight_empty_and_missing_schema(ledger, console_engine):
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


@pytest.mark.parametrize("damage", ["commit", "receipt", "both"])
def test_unlisted_sink_is_not_an_empty_run(ledger, console_engine, damage):
    assert _write(ledger, 1, sink=AUX).ok
    assert _write(ledger, 2, sink=AUX, run="run").ok
    if damage != "receipt":
        _change(ledger, "UPDATE strider_sink_commits SET sink_id='default:Aux' WHERE run_id=%s", "Run")
    if damage != "commit":
        _change(ledger, "UPDATE strider_sink_receipts SET pipeline_name='default:Aux' WHERE run_id=%s", "Run")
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
            receipt_store=ledger.store,
        )

        def close():
            router.close()
            closed.append(True)

        return SimpleNamespace(context=ctx, pipeline=pipe, close=close)

    factory.__strider_cooperation_binding__ = {"binding_id": "orders"}
    build = checked_factory(factory, expected, "upsert" if change == "policy" else None)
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
