"""C10 复用 C06 私有 MySQL socket 和每例新库，读端与 a3 写端使用不同连接。"""

from contextlib import contextmanager
from copy import deepcopy

import pytest
import sqlalchemy as sa
from strider import BatchSpider, Item, RedisEventOutboxStore, TaskSpider
from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.batches import read_batch
from strider_console.adapters.strider.evidence import settlement
from strider_console.adapters.strider.preflight import _observe
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.adapters.strider.tasks import read_tasks
from strider_console.dispatcher.manual_review import _inventory_work_state
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.services import delivery, resources
from strider_console.services.snapshots import request_digest
from tests.fixtures_settlement import freeze_transaction
from tests.test_c06_mysql import MAIN, SOCKET, _change, _pipe, _write, ledger as ledger
from tests.test_core_contracts import _worker

pytestmark = pytest.mark.skipif(not SOCKET, reason="需提供 CONSOLE_C06_MYSQL_SOCKET 独占 MySQL socket")
BINDINGS = {"biz": {"kind": "mysql"}, "events": {"kind": "redis"}}
BATCH = {"source": "jobs", "table": "calendar", "name": "daily",
         "runs_table": "strider_batch_runs", "not_due_parameters_digest": request_digest({})}
IDLE = dict(active=0, unsettled=0, pending_nodes=0)


class Order(Item):
    __table_name__ = "orders"


class Orders:
    name = "orders"

    def start_requests(self, task):
        if task["id"] == 13:
            raise ValueError("本例的第二个任务无法投种")
        yield Order(id=task["id"], v=1)


class Tasks(Orders, TaskSpider):
    pass


class Batches(Orders, BatchSpider):
    pass


@pytest.fixture
def site(ledger, redis_factory):
    db = ledger.db
    db.execute("CREATE TABLE jobs(id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
    ledger.source = MysqlTaskSource("jobs", ["id"], mysqldb=db, auto_migrate_schema=True)
    ledger.source.ensure_schema()
    ledger.source.prepare_run_results()
    ledger.dispatch = ledger.source.create_default_dispatch_store()
    ledger.coord = MysqlBatchCoordinator("calendar", "daily", mysqldb=db)
    ledger.coord.ensure_schema()
    redis = ledger.redis = redis_factory()
    ledger.route["business"]["redis"] = redis.endpoint
    with redis.client() as client:
        ledger.client = client
        ledger.identity = ensure_redis_identity(client)
        yield ledger


def _snap(site, *, batch=False, run="Run"):
    snap = deepcopy(site.snap)
    snap.update(entry="orders", runtime_run_id=run, acceptance_rules={},
                spider_kind="BatchSpider" if batch else "TaskSpider")
    dep = snap["deployment"]
    dep["sink_targets"] = {MAIN: "orders"}
    dep["redis_identity"] = vars(site.identity).copy()
    keys = [resources.mysql_key(site.server, site.name, t) for t in ("orders", "jobs")]
    if batch:
        dep["batch"] = BATCH.copy()
        keys.append(resources.batch_key(site.server, site.name, "calendar", "daily"))
    else:
        dep["task_table"] = "jobs"
    keys.extend(resources.redis_key(site.identity.dataset_id, 0, k, "orders:" + run, generation=1)
                for k in ("queue", "outbox"))
    snap["resource_keys"] = keys
    return freeze_transaction(snap)


@contextmanager
def _worker_factory(site, snap, *, batch_type=Batches, **callbacks):
    batch = snap["spider_kind"] == "BatchSpider"
    run = snap["runtime_run_id"]
    namespace = "orders:" + run
    pipeline = _pipe(site, MAIN)
    worker = (batch_type if batch else Tasks)(
        task_table="jobs", task_keys=["id"], task_source=site.source, dispatch_store=site.dispatch,
        run_id=run, thread_count=1, check_task_interval=0.01, keep_alive=False, max_dispatch_retries=1,
        queue=RedisLeaseQueue(namespace, redis_client=site.client),
        event_outbox=RedisEventOutboxStore(namespace, redis_client=site.client),
        pipelines=[pipeline], receipt_store=site.store, **callbacks,
        **({"batch_coordinator": site.coord, "max_batches": 1, "batch_record_table": "calendar",
            "batch_name": "daily"} if batch else {}),
    )
    # 部署工厂先装配真实 Runner，再向只读预检暴露其上下文和写端。
    worker.runner = worker._ensure_task_runner()
    worker.context = worker.runner.context
    worker.pipeline = pipeline
    try:
        yield worker
    finally:
        worker.context.close()


def _assert_collision_keeps_claims(conn, snap, facts, result):
    from strider_console.models import crawl_run, execution, resource_claim
    from strider_console.services.evidence import Archive, _assess_and_release
    from strider_console.services.triggers import attach_claims

    conn.execute(execution.update().values(exit_code=0))
    worker = conn.execute(sa.select(execution)).one()
    conn.execute(crawl_run.update().values(snapshot=snap))
    generations = resources.reserve(conn, snap["job_id"], snap["resource_keys"])
    attach_claims(conn, worker.crawl_run_id, worker.id, generations, 1)
    receipt = dict(run_id=worker.control_run_id, owner_epoch=1, status="succeeded", exit_code=0,
                   run_result=result.to_dict())
    _assess_and_release(Archive(conn, worker, 1), worker, snap, receipt, facts, [], False)
    assessment = Archive(conn, worker, 1).events["assessment"][-1]
    assert not assessment["settled"] and "queue_evidence_lost" in assessment["risks"]
    held = conn.execute(sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
        resource_claim.c.crawl_run_id == worker.crawl_run_id)).all()
    assert dict(held) == generations


def _assess(conn, snap, facts, result):
    worker = _worker()
    receipt = dict(run_id=worker.control_run_id, owner_epoch=1, status="succeeded", exit_code=0,
                   run_result=result.to_dict())
    summaries = delivery.delivery_summaries(conn, snap, facts["check"], persist=False)
    return delivery.assess_observation(
        worker, snap, receipt, facts["check"], facts["gaps"], summaries=summaries, inventory=facts["inventory"],
    )


@pytest.mark.parametrize("mode", ["empty", "task", "batch", "not_due"])
def test_worker_from_preflight_to_settlement(site, console_engine, mode):
    batch = mode in ("batch", "not_due")
    snap = _snap(site, batch=batch)
    if mode != "empty":
        site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    if mode == "not_due":
        prev = site.coord.open_batch(task_source=site.source)
        assert site.coord.close_batch(prev.batch_id, expected_batch_epoch=prev.batch_epoch)
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        actual = _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        assert actual["kind"] == snap["spider_kind"] and actual["sink_targets"] == {MAIN: "orders"}
        if batch:
            assert actual["batch"] == BATCH
        else:
            assert actual["task_table"] == "jobs"
        fresh = settlement(site.route, snap, admission=True)
        _validate_business_facts(conn, snap, fresh, fresh=True)
        worker.run_blocking()
        result = worker.result
        assert result.is_complete, result
        facts = settlement(site.route, snap)
        assert not facts["gaps"]
        tasks = facts["check"]["tasks"]
        assert tasks["dispatch"]["counts"] == IDLE
        if batch:
            assert tasks["origin"] == ("not_due" if mode == "not_due" else "new")
            if mode == "batch":
                assert tasks["closed_by"] == "local"
        else:
            assert tasks["settlement"]["counts"]["succeeded"] == int(mode == "task")
        view, gaps = _assess(conn, snap, facts, result)
        assert not gaps, (gaps, view["risks"])
        assert view["acceptance_status"] == ("NOT_APPLICABLE" if mode == "not_due" else "PASSED")
        assert len(site.reader.find("SELECT * FROM orders") or ()) == int(mode in ("task", "batch"))
        with pytest.raises(Blocked):
            _validate_business_facts(conn, snap, settlement(site.route, snap, admission=True), fresh=True)


def _facts(site, snap):
    return settlement(site.route, snap, tasks_only=True)["check"]["tasks"]


@pytest.mark.parametrize("batch", [False, True])
def test_worker_partial_failure_does_not_count_as_success(site, console_engine, batch):
    site.db.execute("INSERT INTO jobs(id) VALUES(1),(13)")
    snap = _snap(site, batch=batch)
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        worker.run_blocking()
        result = worker.result
        assert result.delivery_status == "partial_failure"
        assert (result.source_succeeded, result.source_failed) == (1, 1)
        facts = settlement(site.route, snap)
        view, gaps = _assess(conn, snap, facts, result)
        monitor = view["batch_monitor" if batch else "task_monitor"]
        assert monitor["confirmed"] and monitor["settlement"]["failed"] == 1
        assert "source_failed" in gaps and view["acceptance_status"] == "FAILED"
        assert list(site.reader.find("SELECT id FROM orders")) == [(1,)]


def test_run_and_source_isolation_partial_failure_and_receipt_loss(site, console_engine):
    from strider.core.runtime_results import RunResult

    src = site.source
    snap = _snap(site)
    site.db.execute("INSERT INTO jobs(id) VALUES (1),(2),(3)")
    src.restore_run_results("Run:runner")
    a, b = src.claim_tasks(limit=2, owner_id="Run:runner")
    active = _facts(site, snap)
    assert active["stock"]["counts"] == dict(total=3, todo=1, doing=2, done=0, succeeded=0, failed=0)
    assert active["settlement"]["missing"] == "unsettled_run"
    with _worker_factory(site, snap) as worker, pytest.raises(TypeError, match="未通过预检"):
        _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
    assert src.ack_task(a.task_id, lease_token=a.lease_token)
    assert src.nack_task(b.task_id, lease_token=b.lease_token, permanent=True)
    src.restore_run_results("run:runner")
    c, = src.claim_tasks(owner_id="run:runner")
    assert src.ack_task(c.task_id, lease_token=c.lease_token)
    assert src.finish_run_results("Run:runner")["done"] == 2
    assert src.finish_run_results("run:runner")["done"] == 1
    site.db.execute("CREATE TABLE other LIKE jobs")
    other = MysqlTaskSource("other", ["id"], mysqldb=site.db)
    other.prepare_run_results()
    other.restore_run_results("Run:runner")
    assert other.finish_run_results("Run:runner")["done"] == 0
    assert _facts(site, _snap(site, run="run"))["settlement"]["counts"]["done"] == 1
    assert _facts(site, _snap(site, run="RUN"))["settlement"]["missing"] == "no_run_receipts"
    result = RunResult("succeeded", "partial_failure", source_succeeded=1, source_failed=1)
    _write(site, 1)
    with console_engine.connect() as conn:
        facts = settlement(site.route, snap)
        view, gaps = _assess(conn, snap, facts, result)
        assert view["acceptance_status"] == "FAILED" and "source_failed" in gaps
        assert view["task_monitor"]["stock"]["done"] == 3
        assert view["task_monitor"]["settlement"] == dict(done=2, succeeded=1, failed=1)
        assert _facts(site, snap) == facts["check"]["tasks"]
        _change(site, "DELETE FROM strider_task_run_results WHERE source_table='jobs' "
                      "AND claim_owner='Run:runner' AND outcome=-1")
        lost = settlement(site.route, snap)
        view, gaps = _assess(conn, snap, lost, result)
        assert "task.invalid_run_receipts" in gaps and not view["task_monitor"]["confirmed"]


def test_dispatch_pending_and_terminal_identity(site):
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    src, store = site.source, site.dispatch
    src.restore_run_results("Run:runner")
    task, = src.claim_tasks(owner_id="Run:runner")
    token = task.lease_token
    store.stage_dispatch(TaskDispatchRecord(
        "dispatch", "Run", "", task.task_id, task.stable_key, token, TaskDispatchStatus.STAGED,
        request_events=({"request_id": "root"},),
    ))
    snap = _snap(site)
    facts = settlement(site.route, snap)
    assert facts["inventory"]["task_dispatch"] == dict(active=1, unsettled=0, pending_nodes=1)
    assert _inventory_work_state(snap, facts) == "BUSY"
    assert _facts(site, _snap(site, run="run"))["dispatch"]["counts"] == IDLE
    assert store.mark_publishing("dispatch", claim_token=token)
    store.mark_published("dispatch", claim_token=token)
    assert store.finish_node("Run", "root", "succeeded", expected_dispatch_id="dispatch").action == "ack"
    assert _facts(site, snap)["dispatch"]["counts"] == dict(active=0, unsettled=1, pending_nodes=0)
    assert src.ack_task(task.task_id, lease_token=token)
    assert store.mark_source_settled("dispatch")
    assert src.finish_run_results("Run:runner")["done"] == 1
    assert _inventory_work_state(snap, settlement(site.route, snap)) == "IDLE"
    assert _facts(site, _snap(site, batch=True))["dispatch"]["missing"] == "dispatch_identity_mismatch"
    _change(site, "UPDATE strider_task_dispatches SET task_table='other'")
    site.db.execute("INSERT INTO strider_task_run_settlements VALUES ('other','Run:runner',1,0)")
    mixed = settlement(site.route, snap)
    assert mixed["check"]["tasks"]["dispatch"]["missing"] == "dispatch_identity_mismatch"
    assert _inventory_work_state(snap, mixed) == "UNKNOWN"
    _change(site, "DELETE FROM strider_task_dispatches")
    assert _facts(site, snap)["dispatch"]["missing"] == "dispatch_identity_mismatch"


def test_takeover_peer_close_and_next_generation(site, console_engine):
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    first = _snap(site, batch=True, run="run")
    second = _snap(site, batch=True)
    batch = site.coord.open_batch(task_source=site.source, runtime_run_id="run")
    assert _facts(site, first)["missing"] == "batch_not_closed"
    with _worker_factory(site, second) as worker, console_engine.connect() as conn:
        assert _observe(worker, BINDINGS, resolved_parameters=second["parameters"])["batch"] == BATCH
        worker.run_blocking()
        assert worker.result.is_complete
        actual = settlement(site.route, second)
        local, peer = actual["check"]["tasks"], _facts(site, first)
        assert (local["origin"], local["closed_by"]) == ("takeover", "local")
        assert (peer["origin"], peer["closed_by"]) == ("new", "peer")
        assert local["settlement"] == peer["settlement"] == dict(total=1, done=1, succeeded=1, failed=0)
        view, gaps = _assess(conn, second, actual, worker.result)
        assert view["acceptance_status"] == "PASSED" and not gaps
        # 同伴的封批不能替原运行证明业务写入。
        assert not settlement(site.route, first)["check"]["inputs"][MAIN]["commits"]
    following = site.coord.open_batch(task_source=site.source, runtime_run_id="next", now=batch.started_at + 90000)
    assert following.batch_epoch == batch.batch_epoch + 1
    assert _facts(site, first) == peer
    assert _facts(site, _snap(site, batch=True, run="next"))["missing"] == "batch_not_closed"
    _change(site, "UPDATE strider_task_dispatches SET batch_epoch=batch_epoch+1 WHERE BINARY run_id='Run'")
    assert _facts(site, second)["dispatch"]["missing"] == "dispatch_batch_mismatch"


@pytest.mark.parametrize("change,reason", [
    ("source_table='other'", "invalid_opening"), ("coordinator='Calendar'", "invalid_opening"),
    ("batch_name='DAILY'", "invalid_opening"), ("batch_epoch=batch_epoch+1", "missing_batch"),
    ("closed_by='peer'", "invalid_opening"), ("origin='takeover'", "invalid_opening"),
    ("duplicate", "invalid_opening"), ("absent", "no_opening"),
])
def test_batch_opening_identity_and_closure(site, change, reason):
    snap = _snap(site, batch=True)
    b = site.coord.open_batch(task_source=site.source, runtime_run_id="Run")
    assert site.coord.close_batch(b.batch_id, expected_batch_epoch=b.batch_epoch, runtime_run_id="Run")
    assert _facts(site, snap)["settlement"]["total"] == 0
    if change == "duplicate":
        site.db.execute("INSERT INTO strider_batch_runs SELECT runtime_run_id,coordinator,'other',source_table,"
                        "origin,batch_id,batch_epoch,closed_by FROM strider_batch_runs")
    elif change == "absent":
        _change(site, "DELETE FROM strider_batch_runs")
    else:
        _change(site, "UPDATE strider_batch_runs SET " + change)
    assert _facts(site, snap)["missing"] == reason


@pytest.mark.parametrize("conflict", ["commit", "receipt_only", "source_claim", "queue", "missing_table"])
def test_not_due_requires_no_execution_and_no_output(site, console_engine, conflict):
    snap = _snap(site, batch=True)
    previous = site.coord.open_batch(task_source=site.source)
    assert site.coord.close_batch(previous.batch_id, expected_batch_epoch=previous.batch_epoch)
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        assert worker.result.is_complete
        if conflict in ("commit", "receipt_only"):
            _write(site, 1)
            if conflict == "receipt_only":
                _change(site, "DELETE FROM strider_sink_commits")
        elif conflict == "source_claim":
            site.db.execute("INSERT INTO jobs(id) VALUES(1)")
            assert site.source.claim_tasks(owner_id="Run:runner")
        elif conflict == "queue":
            site.client.zadd(worker.context.queue.key_completed, {"other": 1})
        else:
            site.db.execute("DROP TABLE strider_sink_receipts")
        facts = settlement(site.route, snap)
        view, gaps = _assess(conn, snap, facts, worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and gaps
        assert not view["batch_monitor"]["confirmed"]


def _contents(site):
    # 每例独占库，逐表比较全部行，同时包含没有业务数据的空表。
    return {table: sorted(site.reader.find(f"SELECT * FROM `{table}`") or (), key=repr)
            for table, in site.reader.find("SHOW TABLES")}


@pytest.mark.parametrize("batch", [False, True])
def test_snapshot_and_preflight_are_read_only(site, batch):
    snap = _snap(site, batch=batch)
    reader = read_batch if batch else read_tasks
    with _worker_factory(site, snap) as worker:
        before = _contents(site)
        assert _observe(worker, BINDINGS, resolved_parameters=snap["parameters"]) == _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        assert _facts(site, snap) == _facts(site, snap)
        assert _contents(site) == before
        engine = sa.create_engine(
            sa.URL.create("mysql+pymysql", **site.route["business"]["mysql"]),
            isolation_level="REPEATABLE READ", connect_args={"init_command": "SET SESSION TRANSACTION READ ONLY"},
        )
        try:
            with engine.connect() as conn:
                def observe():
                    return reader(conn, snap, site.server, site.name)

                assert conn.exec_driver_sql("SELECT @@transaction_read_only").scalar() == 1
                savepoint = conn.begin_nested()
                start = observe()
                if batch:
                    site.coord.open_batch(task_source=site.source, runtime_run_id="Run")
                else:
                    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
                changed = _contents(site)
                assert changed != before and observe() == start
                savepoint.commit()  # 如果读端提交或回滚了调用方事务，这里就无法释放同一保存点。
                conn.rollback()
                assert observe() != start
                assert _contents(site) == changed
                assert reader(conn, snap, site.server, "other") == {"missing": "binding_mismatch"}
        finally:
            engine.dispose()


@pytest.mark.parametrize("batch,ddl", [
    (False, "DROP TABLE strider_task_run_settlements"),
    (False, "ALTER TABLE strider_task_run_results MODIFY claim_owner VARCHAR(100) NOT NULL"),
    (False, "DROP TABLE strider_task_tree_nodes"),
    (True, "ALTER TABLE strider_batch_runs DROP COLUMN source_table"),
    (True, "ALTER TABLE strider_batch_runs DROP PRIMARY KEY"),
    (True, "DROP TABLE calendar"),
    (True, "ALTER TABLE calendar DROP COLUMN create_time"),
    (False, "ALTER TABLE strider_task_tree_nodes MODIFY status VARCHAR(16) NULL"),
])
def test_missing_or_legacy_schema_is_never_repaired(site, batch, ddl, console_engine):
    import pymysql

    snap = _snap(site, batch=batch)
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        site.db.execute(ddl)
        before = _contents(site)
        with pytest.raises((TypeError, pymysql.MySQLError)):
            _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        facts = settlement(site.route, snap, admission=True)
        with pytest.raises(Blocked, match="settlement_unverified"):
            _validate_business_facts(conn, snap, facts, fresh=True)
        assert _contents(site) == before


def test_run_bound_outbox_and_frozen_decision_identity(site):
    snap = _snap(site, batch=True)
    with _worker_factory(site, snap) as worker:
        bound = worker.context.event_outbox
        worker.context.event_outbox = RedisEventOutboxStore("orders:Run", redis_client=site.client).for_run("run")
        with pytest.raises(TypeError, match="任务事件"):
            _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        worker.context.event_outbox = bound
        site.coord.open_batch(task_source=site.source, runtime_run_id="Run")
        with pytest.raises(TypeError, match="未通过预检"):
            _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])
        snap["deployment"]["batch"]["runs_table"] = "other_runs"
        assert _facts(site, freeze_transaction(snap))["missing"] == "binding_mismatch"


def test_not_due_ignores_a_different_owner(site):
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    b = site.coord.open_batch(task_source=site.source)
    assert site.coord.close_batch(b.batch_id, expected_batch_epoch=b.batch_epoch)
    assert site.coord.open_batch(task_source=site.source, runtime_run_id="Run") is None
    assert site.source.claim_tasks(owner_id="run:runner")
    assert _facts(site, _snap(site, batch=True))["origin"] == "not_due"


def test_historical_not_due_requires_explicit_hook_evidence(site, console_engine):
    from strider_console.services.settlement import UnsupportedSettlement, require_start_settlement

    prior = site.coord.open_batch(task_source=site.source)
    assert site.coord.close_batch(prior.batch_id, expected_batch_epoch=prior.batch_epoch)
    snap = _snap(site, batch=True)
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        del snap["deployment"]["batch"]["not_due_parameters_digest"]
        assert settlement(site.route, snap)["gaps"] == ["unsupported_settlement"]
        for version in ("1", "2"):
            freeze_transaction(snap, version=version)
            with pytest.raises(UnsupportedSettlement):
                require_start_settlement(snap)
            facts = settlement(site.route, snap)
            assert facts["check"]["tasks"]["origin"] == "not_due"
            view, gaps = _assess(conn, snap, facts, worker.result)
            assert view["acceptance_status"] == "UNKNOWN" and "batch.hooks_unverified" in gaps


@pytest.mark.parametrize("hook", ["add_task", "begin_callback", "end_callback"])
def test_not_due_after_custom_hook_keeps_unverified_write(site, console_engine, hook):
    def insert():
        site.db.execute("INSERT INTO jobs(id) VALUES(8)")

    class Feed(Batches):
        def add_task(self):
            insert()

    options = {"batch_type": Feed} if hook == "add_task" else {hook: insert}

    b = site.coord.open_batch(task_source=site.source)
    assert site.coord.close_batch(b.batch_id, expected_batch_epoch=b.batch_epoch)
    snap = _snap(site, batch=True)
    with _worker_factory(site, snap, **options) as worker, console_engine.connect() as conn:
        snap["deployment"]["batch"] = _observe(worker, BINDINGS, resolved_parameters=snap["parameters"])["batch"]
        freeze_transaction(snap)
        worker.run_blocking()
        assert snap["deployment"]["batch"]["not_due_parameters_digest"] is None
        assert worker.result.is_complete and worker.runner.tasks_claimed == 0
        assert list(site.reader.find("SELECT id,state FROM jobs")) == [(8, 0)]
        facts = settlement(site.route, snap)
        assert facts["check"]["tasks"]["origin"] == "not_due"
        view, gaps = _assess(conn, snap, facts, worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and "batch.hooks_unverified" in gaps
        assert not view["batch_monitor"]["confirmed"]


def test_nullable_settled_flag_cannot_hide_outstanding_dispatch(site, console_engine):
    snap = _snap(site)
    site.db.execute("INSERT INTO jobs(id) VALUES(1)")
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        site.db.execute("ALTER TABLE strider_task_dispatches MODIFY source_settled TINYINT NULL")
        _change(site, "UPDATE strider_task_dispatches SET source_settled=NULL WHERE status='COMPLETED'")
        facts = settlement(site.route, snap)
        view, gaps = _assess(conn, snap, facts, worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and "task.incompatible_schema" in gaps
        assert not view["task_monitor"]["confirmed"]
        assert _inventory_work_state(snap, facts) == "UNKNOWN"


def test_not_due_cannot_reuse_preflight_for_other_parameters(site, console_engine):
    b = site.coord.open_batch(task_source=site.source)
    assert site.coord.close_batch(b.batch_id, expected_batch_epoch=b.batch_epoch)
    snap = _snap(site, batch=True)
    with _worker_factory(site, snap) as preview:
        snap["deployment"]["batch"] = _observe(preview, BINDINGS, resolved_parameters=snap["parameters"])["batch"]
    snap["parameters"] = {"feed": True}
    freeze_transaction(snap)
    options = {"begin_callback": lambda: site.db.execute("INSERT INTO jobs(id) VALUES(8)")}
    with _worker_factory(site, snap, **options) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        assert worker.result.is_complete and worker.runner.tasks_claimed == 0
        assert list(site.reader.find("SELECT id,state FROM jobs")) == [(8, 0)]
        view, gaps = _assess(conn, snap, settlement(site.route, snap), worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and "batch.hooks_unverified" in gaps


@pytest.mark.parametrize("batch,field", [(False, "pending_root_acks"), (True, "prior_failures")])
def test_task_queue_requires_native_evidence(site, console_engine, batch, field):
    snap = _snap(site, batch=batch)
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        assert worker.result.is_complete
        queue = RedisLeaseQueue("orders:Run", redis_client=site.client)
        key = getattr(queue, "key_" + field)
        assert site.client.hset(key, "unfinished", "1") == 1
        facts = settlement(site.route, snap)
        assert facts["inventory"]["queue"][field] == 1
        view, gaps = _assess(conn, snap, facts, worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and "queue." + field in gaps
        if field == "pending_root_acks":
            assert _inventory_work_state(snap, facts) == "BUSY"
        assert site.client.hdel(key, "unfinished") == 1
        assert site.client.set(key, "wrong_type", nx=True)
        unavailable = settlement(site.route, snap)
        assert unavailable["inventory"] is None and "queue_unavailable" in unavailable["gaps"]


@pytest.mark.parametrize("batch", [False, True])
def test_seed_items_need_same_redis_process_without_claim_baseline(site, console_engine, batch):
    snap = _snap(site, batch=batch)
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    with _worker_factory(site, snap) as worker, console_engine.connect() as conn:
        worker.run_blocking()
        facts = settlement(site.route, snap)
        inv = facts["inventory"]
        assert inv["before_first_claim"] and "tombstone_evictions" not in inv["queue"]
        assert _assess(conn, snap, facts, worker.result)[0]["acceptance_status"] == "PASSED"
        assert site.redis.restart(save=True) != site.identity.process_run_id
        facts = settlement(site.route, snap)
        assert facts["inventory"]["identity"]["restarted"]
        view, gaps = _assess(conn, snap, facts, worker.result)
        assert view["acceptance_status"] == "UNKNOWN" and "queue_evidence_lost" in gaps


@pytest.mark.parametrize("batch", [False, True])
def test_fresh_task_requires_current_preflight_after_redis_restart(site, console_engine, batch):
    old = _snap(site, batch=batch)
    assert site.redis.restart(save=True) != site.identity.process_run_id
    with console_engine.connect() as conn:
        stale = settlement(site.route, old, admission=True)
        assert "queue_unverified" in stale["gaps"]
        with pytest.raises(Blocked):
            _validate_business_facts(conn, old, stale, fresh=True)
        with site.redis.client() as client:
            site.identity = ensure_redis_identity(client)
        fresh = _snap(site, batch=batch)
        _validate_business_facts(conn, fresh, settlement(site.route, fresh, admission=True), fresh=True)


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("mode", ["mixed", "request", "zero", "retry", "same_id", "same_id_empty"])
def test_task_queue_obligations_after_restart(site, console_engine, monkeypatch, batch, mode):
    from strider import Request, Response
    from strider.core.task_identity import compute_deterministic_seed_request_id
    from strider.core.task_runtime import get_task_execution_context

    class LocalDownloader:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            return Response(url=request.url, status_code=200, content=b"ok")

        def close(self, response=None):
            pass

    attempts = []

    collision = mode in ("same_id", "same_id_empty")

    def start_requests(self, task):
        if collision or mode in ("mixed", "retry"):
            yield Order(id=1, v=1)
        rid = "seed_custom"
        if collision:
            ctx = get_task_execution_context()
            rid = compute_deterministic_seed_request_id(
                ctx.run_id, ctx.batch_id, ctx.task_stable_key, requeue_epoch=ctx.requeue_epoch,
            )
        yield Request("https://example.invalid/test", request_id=rid)

    def parse(self, request, response):
        attempts.append(request.request_id)
        if mode == "retry" and len(attempts) == 1:
            raise RuntimeError("首次处理失败")
        if mode not in ("zero", "same_id_empty"):
            yield Order(id=2, v=1)

    if mode == "retry":
        # 先写入本轮重排代次，仍由原生派发构造收据身份。
        read_epoch = site.dispatch.get_requeue_epoch

        def requeued(*args):
            return read_epoch(*args) or site.dispatch.bump_requeue_epoch(*args)

        monkeypatch.setattr(site.dispatch, "get_requeue_epoch", requeued)
    monkeypatch.setattr(Orders, "start_requests", start_requests)
    monkeypatch.setattr(Orders, "parse", parse, raising=False)
    site.db.execute("INSERT INTO jobs(id) VALUES (1)")
    snap = _snap(site, batch=batch)
    with _worker_factory(site, snap, downloader_factory=lambda use_session: LocalDownloader()) as worker:
        worker.run_blocking()
        result = worker.result
        assert result.is_complete and result.succeeded == 1, result
    if mode == "retry":
        assert attempts == ["seed_custom", "seed_custom"]
        assert site.db.find("SELECT requeue_epoch FROM strider_task_dispatches") == [(1,)]
    with console_engine.connect() as conn:
        for restarted in (False, True):
            if restarted:
                site.redis.restart(save=True)
            facts = settlement(site.route, snap)
            receipts = facts["check"]["inputs"][MAIN]["receipts"]
            assert len(receipts) == {"mixed": 2, "request": 1, "zero": 0, "retry": 2,
                                     "same_id": 2, "same_id_empty": 1}[mode]
            assert facts["inventory"]["queue"]["completed"] == 1
            view, gaps = _assess(conn, snap, facts, result)
            if collision:
                from strider_console.services.commits import archived_watermarks

                assert {rid for rid, _ in receipts} == set(attempts)
                assert "queue_evidence_lost" in gaps and view["acceptance_status"] != "PASSED"
                if not restarted:
                    _assert_collision_keeps_claims(conn, snap, facts, result)
                marks = archived_watermarks(conn, snap["crawl_run_id"])
                recheck = settlement(site.route, snap, watermarks=marks)
                assert recheck["check"]["inputs"][MAIN]["recheck_unchanged"]
                assert "queue_evidence_lost" in recheck["check"]["gaps"]
            elif mode == "zero":
                # 真实请求仍须核对 ACK。无提交不能据此越过原有目标覆盖门槛。
                assert gaps == [f"sink.{MAIN}.coverage"]
            else:
                assert not gaps and view["acceptance_status"] == "PASSED", (gaps, receipts, restarted)
        if mode in ("mixed", "retry"):
            from strider_console.services.commits import archived_watermarks

            delivery.delivery_summaries(conn, snap, facts["check"], persist=True)
            marks = archived_watermarks(conn, snap["crawl_run_id"])
            assert marks.sink_states[MAIN]["receipt_distinct_requests"] == 2
            recheck = settlement(site.route, snap, watermarks=marks)
            source = recheck["check"]["inputs"][MAIN]
            assert source["recheck_unchanged"] and source["queue_receipt_requests"] == 1
            assert _assess(conn, snap, recheck, result)[0]["acceptance_status"] == "PASSED"
            direct, = [rid for rid, token in receipts if token == 0]
            _change(site, "UPDATE strider_task_tree_nodes SET request_id=%s WHERE run_id='Run'", direct)
            ambiguous = settlement(site.route, snap, watermarks=marks)
            assert "queue_evidence_lost" in ambiguous["check"]["gaps"]
        with site.redis.client() as client:
            client.delete(RedisLeaseQueue("orders:Run", redis_client=client).key_completed)
        view, gaps = _assess(conn, snap, settlement(site.route, snap), result)
        assert "queue_evidence_lost" in gaps and view["acceptance_status"] != "PASSED"


@pytest.mark.parametrize("batch,change", [
    (batch, change) for batch in (False, True)
    for change in ("same", "source", "dispatch", "tree", "ttl", "capacity", "namespace", "outbox", "dataset")
] + [(True, field) for field in ("coordinator", "batch_name", "runs_table")])
def test_guard_compares_live_resources_before_claim(site, batch, change):
    from strider_console.adapters.strider.preflight import queue_governance
    from strider_console.adapters.strider.sink_guard import checked_factory
    from strider_console.services.run_directives import frozen_sink_directive

    snap = _snap(site, batch=batch)
    snap["parameters"] = {"values": {"limit": 1}}
    snap["resource_policy"] = {"sink_lock": "exclusive_table"}
    dep = snap["deployment"]
    dep["bindings"] = {"db": site.server}
    site.db.execute("CREATE TABLE other LIKE jobs")
    site.db.execute("INSERT INTO other (id) VALUES (1)")
    with _worker_factory(site, snap) as worker:
        queue = worker.context.queue
        dep["queue_governance"] = queue_governance(queue)
        directive = frozen_sink_directive(snap)
        assert directive["verify_resources"]
        if change == "source":
            source = MysqlTaskSource("other", ["id"], mysqldb=site.db)
            worker.runner.task_source = source
            worker.runner.dispatch_store = source.create_default_dispatch_store()
        elif change == "dispatch":
            worker.runner.dispatch_store = site.source.create_default_dispatch_store()
            worker.runner.dispatch_store._task_table = "other"
        elif change == "tree":
            worker.runner.dispatch_store = site.source.create_default_dispatch_store()
            worker.runner.dispatch_store._tree_table = "other"
        elif change == "coordinator":
            worker.runner.batch_coordinator = MysqlBatchCoordinator("other", "daily", mysqldb=site.db)
        elif change == "batch_name":
            worker.runner.batch_coordinator.batch_name = "other"
        elif change == "runs_table":
            worker.runner.batch_coordinator.batch_runs_table = "other"
        elif change == "outbox":
            worker.context.event_outbox = RedisEventOutboxStore("other:Run", redis_client=site.client)
        elif change in ("ttl", "capacity"):
            from dataclasses import replace

            field = "completed_tombstone_ttl_seconds" if change == "ttl" else "max_completed_tombstones"
            queue.governance = replace(queue.governance, **{field: 77})
        elif change == "namespace":
            queue.queue_id = "wrong:Run"
        elif change == "dataset":
            from strider_console.adapters.strider.redis_identity import rotate_redis_generation

            rotate_redis_generation(site.client, expected_dataset_id=site.identity.dataset_id)
        closed = []

        def factory(**kw):
            assert kw["parameters"].pop("values").pop("limit") == 1
            return worker

        def close():
            closed.append(True)
            worker.context.close()

        worker.close = close
        build = checked_factory(factory, directive["sink_digest"], None, verify_resources=True)
        args = dict(run_id="Run", parameters=deepcopy(snap["parameters"]))
        if change == "same":
            assert build(**args) is worker and not closed
        else:
            with pytest.raises((ValueError, TypeError)):
                build(**args)
            assert closed == [True]
        assert site.db.find("SELECT state FROM other") == [(0,)]
        assert not site.db.find("SELECT * FROM orders")
        assert not site.client.exists(queue.key_fence)


@pytest.mark.parametrize("stage", ["preflight", "guard"])
def test_default_task_close_before_run(site, stage, monkeypatch, capsys):
    import json
    import platform
    import sys
    import threading
    from functools import partial

    from strider.core.runtime_config import MysqlConfig
    from strider.db.mysqldb import MysqlDB
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider_console.adapters.strider.preflight import queue_governance
    from strider_console.adapters.strider.sink_guard import checked_factory
    from strider_console.services.run_directives import frozen_sink_directive

    snap = _snap(site)
    snap["resource_policy"] = {"sink_lock": "exclusive_table"}
    snap["deployment"]["bindings"] = {"biz": site.server}
    site.db.execute("CREATE TABLE other LIKE jobs")
    site.db.execute("INSERT INTO other(id) VALUES(1)")
    # 仅让管线自建的真实连接池走测试 socket，保留默认 Worker、队列和管线的关闭行为。
    monkeypatch.setattr("strider.pipelines.mysql_pipeline.MysqlDB", partial(MysqlDB, unix_socket=SOCKET))
    before = set(threading.enumerate())
    cfg = MysqlConfig(host="localhost", username="root", password="", database=site.name)
    pipeline = MysqlPipeline(mysql_config=cfg, target_table="orders", pipeline_id="main", insert_policy="strict")
    db = pipeline.to_db
    queue = RedisLeaseQueue("orders:Run", **site.redis.endpoint)
    client_id = queue.get_shared_redis_client().client_id()
    borrowed_id = site.client.client_id()
    source = MysqlTaskSource("other", ["id"], mysqldb=db)
    worker = Tasks(task_table="other", task_keys=["id"], task_source=source, run_id="Run",
                   thread_count=1, queue=queue, pipelines=[pipeline], receipt_store=MysqlReceiptStore(db),
                   event_outbox=RedisEventOutboxStore("orders:Run", redis_client=site.client))
    worker.runner = worker._ensure_task_runner()
    worker.context, worker.pipeline = worker.runner.context, pipeline
    try:
        if stage == "preflight":
            from strider_console.adapters.strider.preflight import _MARKER, inspect_worker

            monkeypatch.setattr("strider.control.worker_entry.load_target", lambda _: lambda **kw: worker)
            inspect_worker(run_id="Run", stop_event=threading.Event(), parameters=dict(
                name="orders", factory="fixture:tasks", kind="TaskSpider", bindings={
                    "biz": dict(kind="mysql", instance=site.server, db=site.name),
                    "events": dict(kind="redis", instance=site.identity.dataset_id, db=0),
                },
                python=sys.executable, python_version=platform.python_version(), parameters=snap["parameters"],
            ))
            report = json.loads(capsys.readouterr().out.split(_MARKER)[-1])
            assert not report["errors"] and report["actual"]["task_table"] == "other", report
        else:
            snap["deployment"]["queue_governance"] = queue_governance(queue)
            directive = frozen_sink_directive(snap)
            build = checked_factory(lambda **kw: worker, directive["sink_digest"], None, verify_resources=True)
            with pytest.raises(ValueError, match="worker_sink_binding_mismatch"):
                build(run_id="Run", parameters=snap["parameters"])
        assert db.connect_pool is None
        assert client_id not in {int(row["id"]) for row in site.client.client_list()}
        assert site.client.client_id() == borrowed_id
        assert not set(threading.enumerate()) - before
        assert site.db.find("SELECT state FROM other") == [(0,)]
        assert not site.db.find("SELECT * FROM orders")
        assert not site.client.exists(queue.key_fence)
    finally:
        worker.context.close()
        db.close()
        queue.close()


def test_unstarted_batch_owns_source_and_coordinator(site, monkeypatch):
    from strider.db.mysqldb import MysqlDB
    from strider.runtime_bindings import close_unstarted_worker

    def own_pool(**kwargs):
        return MysqlDB(ip="localhost", db=site.name, user_name="root", user_pass="", unix_socket=SOCKET)

    monkeypatch.setattr("strider.db.mysqldb.MysqlDB", own_pool)
    worker = Batches(task_table="jobs", task_keys=["id"], batch_record_table="calendar", batch_name="daily",
                     run_id="Run", max_batches=1, thread_count=1, queue=RedisLeaseQueue("orders:Run", redis_client=site.client),
                     event_outbox=RedisEventOutboxStore("orders:Run", redis_client=site.client),
                     pipelines=[_pipe(site, MAIN)], receipt_store=site.store)
    runner = worker._ensure_task_runner()
    pools = (runner.task_source.db, runner.batch_coordinator._db)
    try:
        assert all(db.connect_pool is not None for db in pools)
        close_unstarted_worker(worker)
        assert all(db.connect_pool is None for db in pools)
        assert site.db.find("SELECT 1") == [(1,)] and site.client.ping()
    finally:
        for db in pools:
            db.close()


def test_air_guard_rejects_task_worker_with_same_sinks(site):
    from strider_console.adapters.strider.sink_guard import checked_factory
    from strider_console.services.run_directives import frozen_sink_directive

    snap = _snap(site)
    snap.update(spider_kind="AirSpider", resource_policy={"sink_lock": "exclusive_table"})
    snap["deployment"]["bindings"] = {"biz": site.server}
    snap["resource_keys"] = [resources.mysql_key(site.server, site.name, "orders")]
    directive = frozen_sink_directive(snap)
    with _worker_factory(site, snap) as worker:
        closes = []
        worker.close = lambda: closes.append(True)
        build = checked_factory(lambda **kwargs: worker, directive["sink_digest"], None,
                                verify_resources=directive["verify_resources"])
        with pytest.raises(ValueError, match="worker_sink_binding_mismatch"):
            build(parameters=snap["parameters"], run_id="Run")
        assert closes == [True] and not site.client.exists(worker.context.queue.key_fence)
        assert not site.db.find("SELECT * FROM strider_task_dispatches")
