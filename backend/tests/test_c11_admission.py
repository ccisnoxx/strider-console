"""从 Console 准入入口复验 a4 F11。业务库和业务 Redis 均为测试独占实例。"""

import time

import pytest
from strider.exact_view import ExactView
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.evidence import settlement
from strider_console.adapters.strider.redis_identity import ensure_redis_identity, rotate_redis_generation
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.models import delivery_commit
from strider_console.services import resources
from tests.fixtures_settlement import freeze_transaction
from tests.test_c06_mysql import MAIN, AUX, SOCKET, _write, ledger
from tests.test_redis_identity_restart import _serialized_req

pytestmark = pytest.mark.skipif(not SOCKET, reason="需要 Console 私有 MySQL")


@pytest.fixture
def site(ledger, redis_factory):
    inst = ledger.inst = redis_factory()
    ledger.route["business"]["redis"] = inst.endpoint
    snap = ledger.snap
    snap.update(entry="c11", spider_kind="Spider", recovery_mode="checkpoint")
    snap["deployment"]["sink_targets"] = {MAIN: "orders"}
    snap["deployment"]["queue_governance"] = {
        "completed_tombstone_ttl_seconds": 86400, "max_completed_tombstones": 100000,
    }
    with inst.client() as client:
        ident = ensure_redis_identity(client)
        snap["resource_keys"].extend(resources.redis_key(
            ident.dataset_id, 0, k, "c11:Run", generation=ident.generation,
        ) for k in ("queue", "outbox"))
        ledger.client = client
        ledger.queue = RedisLeaseQueue("c11:Run", redis_client=client)
        freeze_transaction(snap)
        yield ledger


def _populate(site):
    for i in range(6):
        key = f"req{i}"
        site.queue.enqueue(key, _serialized_req("Run", key))
    claimed = site.queue.claim("worker", lease_seconds=30, count=3)
    for i, row in enumerate(claimed):
        assert _write(site, i, request=row.request_id).ok
        site.queue.ack(row.request_id, row.lease_token)
    return claimed


def _read(site, **kw):
    return settlement(site.route, site.snap, admission=True, batch_limit=2, **kw)


def _validate(engine, site, facts, **kwargs):
    with engine.connect() as conn:
        return _validate_business_facts(conn, site.snap, facts, **kwargs)


def test_budget_resume_and_frozen_seal(site, console_engine, monkeypatch):
    _validate(console_engine, site, _read(site), fresh=True)
    claimed = _populate(site)
    assert _write(site, 7, request=claimed[0].request_id).ok  # 同请求合法拆批
    monkeypatch.setattr("strider_console.adapters.strider.admission.default_receipt_row_limit", lambda: 3)
    facts = _read(site)
    proof = facts["exact"]
    assert proof.resumes >= 4 and proof.counts == {"ready": 3, "completed": 3, "commit": 4, "receipt": 4}
    assert not {"completed_keys", "pending_keys"} & facts["inventory"]["queue"].keys()
    assert facts["check"]["inputs"] == {}
    basis = _validate(console_engine, site, facts, cursor=6)
    assert basis["prior_key_count"] == 3 and len(basis["exact_seal"]) == 64
    assert not proof.close.alive
    assert _validate(console_engine, site, _read(site), cursor=6) == basis
    with pytest.raises(Blocked, match="queue_unverified"):
        _validate(console_engine, site, _read(site), cursor=7)
    with pytest.raises(Blocked, match="target_occupied"):
        _validate(console_engine, site, _read(site), fresh=True)
    key = site.client.zrange(site.queue.key_ready, 0, 0)[0]
    payload = site.client.hget(site.queue.key_payload, key)
    site.client.hset(site.queue.key_payload, key, payload.replace("example.com", "example.org"))
    assert _validate(console_engine, site, _read(site), cursor=6)["exact_seal"] != basis["exact_seal"]


@pytest.mark.parametrize("fault", [
    "replace", "delete", "duplicate", "payload", "evict", "restart", "generation", "missing_page",
    "cursor", "no_seal", "timeout", "sql_disconnect",
])
def test_never_publish_partial_view(site, console_engine, monkeypatch, fault):
    _populate(site)
    client, q = site.client, site.queue
    original = ExactView.read
    calls = []
    first = client.zrange(q.key_ready, 0, 0)[0]

    def interrupt(view, cursor, *, budget):
        from dataclasses import replace

        page = original(view, cursor, budget=budget)
        calls.append(cursor)
        if page.complete and fault == "no_seal":
            return replace(page, seal=None)
        if len(calls) != 1:
            return page
        assert len(page.rows) == 2
        if fault == "replace":
            old = client.zrange(q.key_completed, 0, 0)[0]
            with client.pipeline() as pipe:
                pipe.zrem(q.key_completed, old).zadd(q.key_completed, {"other": time.time()}).execute()
            assert client.zcard(q.key_completed) == 3
        elif fault == "delete":
            client.hdel(q.key_meta, client.zrange(q.key_ready, -1, -1)[0])
        elif fault == "duplicate":
            client.zadd(q.key_delayed, {first: time.time()})
        elif fault == "payload":
            client.hset(q.key_payload, first, _serialized_req("other", first))
        elif fault == "evict":
            client.incr(q.key_tombstone_evictions)
        elif fault == "restart":
            site.inst.restart(save=True)
        elif fault == "generation":
            rotate_redis_generation(client, expected_dataset_id=ensure_redis_identity(client).dataset_id)
        elif fault == "missing_page":
            return replace(page, rows=())
        elif fault == "cursor":
            return replace(page, cursor=replace(page.cursor, offset=1))
        elif fault == "timeout":
            time.sleep(.12)
        elif fault == "sql_disconnect":
            dbs[0].connection.close()
        return page

    dbs = []
    if fault == "sql_disconnect":
        from strider_console.adapters.strider import admission

        read = admission._reader

        def capture(config):
            dbs.append(read(config))
            return dbs[-1]

        monkeypatch.setattr(admission, "_reader", capture)
    monkeypatch.setattr(ExactView, "read", interrupt)
    facts = _read(site, time_budget_sec=.1 if fault == "timeout" else 10)
    assert calls and facts["inventory"] is None and "exact" not in facts
    with pytest.raises(Blocked):
        _validate(console_engine, site, facts)


@pytest.mark.parametrize("fault", ["cross_page", "evicted", "expired", "baseline", "sink", "receipt",
                                   "target", "archive", "binding", "foreign_body"])
def test_static_invalid_source_rejected(site, console_engine, fault):
    _populate(site)
    q, client = site.queue, site.client
    if fault == "cross_page":
        # 保持索引总量，跨 ready/delayed 重复一个请求。
        first, last = client.zrange(q.key_ready, 0, -1)[::2]
        client.zrem(q.key_ready, last)
        client.zadd(q.key_delayed, {first: time.time()})
    elif fault == "evicted":
        client.incr(q.key_tombstone_evictions)
    elif fault == "expired":
        client.zadd(q.key_completed, {client.zrange(q.key_completed, 0, 0)[0]: 1})
    elif fault == "baseline":
        client.delete(q.key_eviction_baseline)
    elif fault == "sink":
        assert _write(site, 42, sink=AUX).ok
    elif fault == "receipt":
        site.db.execute("DELETE FROM strider_sink_receipts WHERE id=2")
    elif fault == "target":
        site.db.execute("UPDATE strider_sink_commits SET target_table='audit_log'")
    elif fault == "archive":
        with console_engine.begin() as conn:
            conn.execute(delivery_commit.insert().values(crawl_run_id="c06", sink_id=MAIN,
                                                        commit_id="f"*32, evidence={}))
    elif fault == "binding":
        site.snap["resource_keys"] = site.snap["resource_keys"][-2:]
    elif fault == "foreign_body":
        key = client.zrange(q.key_ready, 0, 0)[0]
        client.hset(q.key_payload, key, _serialized_req("wrong", key))
    with pytest.raises(Blocked):
        _validate(console_engine, site, _read(site))


def test_sql_equal_size_replacement_uses_one_snapshot(site, console_engine, monkeypatch):
    _populate(site)
    first = _validate(console_engine, site, _read(site))
    original = ExactView.read
    changed = []

    def replace_in_db(view, cursor, *, budget):
        page = original(view, cursor, budget=budget)
        if page.rows and page.rows[0]["kind"] == "commit" and not changed:
            site.db.execute("UPDATE strider_sink_commits SET commit_id=REPEAT('f',32) ORDER BY commit_id DESC LIMIT 1")
            changed.append(True)
        return page

    monkeypatch.setattr(ExactView, "read", replace_in_db)
    assert _validate(console_engine, site, _read(site)) == first and changed
    assert _validate(console_engine, site, _read(site))["exact_seal"] != first["exact_seal"]


@pytest.mark.parametrize("fault", ["different_sink", "empty_id", "conflict", "deadline", "matching"])
def test_complete_archive_is_rechecked_by_page(site, console_engine, fault, monkeypatch):
    from strider_console.services.commits import commit_evidence

    _populate(site)
    rows = site.native.read_commits("Run", MAIN)
    assert len(rows) == 3
    archive = [dict(crawl_run_id="c06", sink_id=MAIN, commit_id=r["commit_id"],
                    evidence=commit_evidence(r, "2")) for r in rows]
    if fault == "different_sink":
        archive[-1]["sink_id"] = AUX
    if fault == "empty_id":
        archive[0]["commit_id"] = ""
    if fault == "conflict":
        archive[-1]["evidence"]["affected_rows"] = 9
    with console_engine.begin() as conn:
        conn.execute(delivery_commit.insert(), archive)
    facts = _read(site)
    proof = facts["exact"]
    with console_engine.connect() as conn:
        calls = []
        execute = conn.execute

        def count(stmt, *a, **kw):
            result = execute(stmt, *a, **kw)
            calls.append(stmt)
            if fault == "deadline":
                proof.deadline = time.monotonic() - 1
            return result

        monkeypatch.setattr(conn, "execute", count)
        if fault == "matching":
            assert _validate_business_facts(conn, site.snap, facts)["prior_key_count"] == 3
            assert len(calls) == 2
        else:
            with pytest.raises(Blocked, match="target_unverified"):
                _validate_business_facts(conn, site.snap, facts)
            if fault == "deadline":
                assert len(calls) == 1
    assert not proof.close.alive


def test_external_clock_is_not_reset(site, monkeypatch):
    from strider_console.io_deadline import operation_deadline

    _populate(site)
    clock = [1.0]
    original = ExactView.read
    calls = []

    def exhaust(view, cursor, *, budget):
        page = original(view, cursor, budget=budget)
        calls.append(cursor)
        clock[0] += 5
        return page

    monkeypatch.setattr(ExactView, "read", exhaust)
    with operation_deadline(2, clock=lambda: clock[0]):
        facts = _read(site, time_budget_sec=30)
    assert calls == [None] and facts.get("reason") == "deadline" and "exact" not in facts


@pytest.mark.parametrize("mode", ["confirmed", "intent", "unwritten", "wrong_intent", "changed", "missing"])
def test_recovery_seed_binding(site, console_engine, mode):
    from hashlib import sha256
    from strider.control import RunRecord
    from strider_console.dispatcher.recovery import _with_prefix, _fetch_business_facts

    q = site.queue
    dataset, _ = q.bind_recovery_seeds("generation", None)
    count = 1 if mode == "unwritten" else 2
    for pos in range(count):
        rid = f"seed_{pos}"
        payload = _serialized_req("Run", rid)
        digest = sha256(payload.encode()).hexdigest()
        assert q.enqueue_recovery_seed(
            pos, rid, payload, identity=digest, priority=1, max_retries=2, deadline=q.recovery_time()+20,
            owner_epoch=2, owner_key=None, dataset=dataset,
        )
    pending = mode in ("unwritten", "intent", "wrong_intent")
    record = RunRecord(
        run_id="ctrl", spider_name="c11", seed_cursor=1 if pending else 2, seed_verified=1 if pending else 2,
        seed_generation="generation", seed_dataset=None if mode == "missing" else dataset,
        seed_intent=("f"*64 if mode == "wrong_intent" else digest) if pending else None,
    )
    if mode == "changed":
        site.client.hset(q.key_payload, rid, payload.replace("example.com", "example.org"))
    if mode in ("wrong_intent", "changed", "missing"):
        with pytest.raises(Blocked):
            _with_prefix(_fetch_business_facts, record)(site.route, site.snap)
        return
    facts = _with_prefix(_fetch_business_facts, record)(site.route, site.snap)
    assert facts["exact"].counts["seed"] == count
    result = _validate(console_engine, site, facts, cursor=record.seed_cursor)
    assert result["prior_key_count"] == 0 and result["exact_seal"]


def test_byte_budget_and_reopened_view(site, console_engine, monkeypatch):
    from strider.diagnostics import InventoryUnavailable
    from strider.exact_view import ReadBudget, exact_view
    from strider_console.adapters.strider import admission

    _populate(site)
    expected = _validate(console_engine, site, _read(site))
    # 让可用字节只容得下一条提交。消费游标不能越过未返回的下一条。
    monkeypatch.setattr(admission, "ReadBudget", lambda **kw: ReadBudget(max_bytes=900, **kw))
    resumed = _read(site)
    assert resumed["exact"].resumes > 0
    assert _validate(console_engine, site, resumed) == expected
    with exact_view("Run", queue=site.queue, page_size=2) as first:
        old = first.read(None, budget=ReadBudget()).cursor
    with exact_view("Run", queue=site.queue, page_size=2) as second:
        with pytest.raises(InventoryUnavailable, match="invalid_cursor"):
            second.read(old, budget=ReadBudget())


def test_redis_after_restart_requires_new_seal(site, console_engine):
    _populate(site)
    prior = _validate(console_engine, site, _read(site))
    site.inst.restart(save=True)
    current = _validate(console_engine, site, _read(site))
    assert prior["prior_key_count"] == current["prior_key_count"] == 3
    assert prior["exact_seal"] != current["exact_seal"]


def test_multi_sink_preflight_and_missing_member(site, console_engine):
    site.snap["deployment"]["sink_targets"][AUX] = "audit_log"
    freeze_transaction(site.snap)
    _validate(console_engine, site, _read(site), fresh=True)
    members = _populate(site)
    for i, member in enumerate(members):
        assert _write(site, i, request=member.request_id, sink=AUX).ok
    record = _validate(console_engine, site, _read(site))
    assert record["prior_key_count"] == 3
    assert _write(site, 9, request=site.client.zrange(site.queue.key_ready, 0, 0)[0]).ok
    facts = _read(site)
    assert "exact" not in facts
    with pytest.raises(Blocked):
        _validate(console_engine, site, facts)


@pytest.mark.parametrize("fault", [
    "prepared", "absent", "missing_header", "generation", "sealed", "source", "stale_group",
    "seeded", "expiring", "orphan_ack", "changed_during_read",
])
def test_rerun_seeder_requires_pristine_preparation(site, console_engine, monkeypatch, fault):
    from strider.control import CooperationPlan, RedisCooperation
    from strider.diagnostics import queue_inventory

    plan = CooperationPlan("Run", "sender", ("peer",), "binding", "snapshot", 2)
    site.snap.update(cooperation=plan.to_dict(), parameters={}, control_run_id="sender",
                     recovery_mode="none", parent_run_id="prior")
    client, q = site.client, site.queue
    header = q.key_cooperative_ack_header
    if fault != "absent":
        RedisCooperation(client, "c11", plan, {}).prepare()
        assert queue_inventory(q).missing["cooperative_acks"] == "ack_evidence_incomplete"
    if fault == "missing_header":
        client.delete(header)
    elif fault == "generation":
        client.hset(q.key_seed_proofs, "generation", "prior")
    elif fault == "sealed":
        client.hset(header, "seal", "prior")
    elif fault == "source":
        client.hset(header, "source", "old_process")
    elif fault == "stale_group":
        site.snap["parameters"] = {"new": True}
    elif fault == "seeded":
        client.hset(q.key_seed_proofs, "count", 1)
    elif fault == "expiring":
        client.expire(header, 100)
    elif fault == "orphan_ack":
        client.sadd(q.key_cooperative_acks, "previous")
    elif fault == "changed_during_read":
        read = ExactView.read

        def change_group(view, cursor, *, budget):
            client.hset(header, "source", "replacement")
            return read(view, cursor, budget=budget)

        monkeypatch.setattr(ExactView, "read", change_group)

    facts = _read(site, prepared_plan=plan)
    if fault == "prepared":
        assert "cooperative_acks" not in facts["inventory"]["queue"]
        _validate(console_engine, site, facts, fresh=True)
        # 不接受同一份头作为工单首次核空或已经完成结算的证据。
        assert "exact" not in _read(site)
        assert "cooperative_acks_unavailable" in settlement(site.route, site.snap)["gaps"]
    else:
        assert "exact" not in facts
        with pytest.raises(Blocked):
            _validate(console_engine, site, facts, fresh=True)


@pytest.mark.parametrize("ttl,capacity,reason", [
    (48 * 3600, 4, None), (24 * 3600, 4, "expired_tombstone"), (2, 4, "expired_tombstone"),
    (48 * 3600, 2, "evicted_or_missing_baseline"),
])
def test_frozen_queue_matches_original(site, console_engine, ttl, capacity, reason):
    from strider.diagnostics import InventoryUnavailable
    from strider.exact_view import ReadBudget, exact_view
    from strider.queue import QueueGovernanceConfig
    from strider_console.adapters.strider.preflight import queue_governance

    config = QueueGovernanceConfig(completed_tombstone_ttl_seconds=ttl, max_completed_tombstones=capacity)
    site.queue = RedisLeaseQueue("c11:Run", redis_client=site.client, governance=config)
    site.snap["deployment"]["queue_governance"] = queue_governance(site.queue)
    _populate(site)
    oldest = site.client.zrange(site.queue.key_completed, 0, 0)[0]
    site.client.zadd(site.queue.key_completed, {oldest: time.time() - 30 * 3600})

    def original():
        with exact_view("Run", queue=site.queue) as view:
            cursor = None
            while True:
                page = view.read(cursor, budget=ReadBudget())
                if page.complete:
                    return page.seal
                cursor = page.cursor

    if reason:
        with pytest.raises(InventoryUnavailable, match=reason):
            original()
        assert _read(site)["reason"] == reason
    else:
        assert original()
        _validate(console_engine, site, _read(site), cursor=6)
    assert int(site.client.get(site.queue.key_tombstone_evictions) or 0) == int(capacity == 2)


@pytest.mark.parametrize("ttl", [0, None])
def test_disabled_tombstones_rejected_at_source_and_preflight(site, ttl):
    from strider.diagnostics import InventoryUnavailable
    from strider.exact_view import exact_view
    from strider.queue import QueueGovernanceConfig
    from strider_console.adapters.strider.preflight import queue_governance

    config = QueueGovernanceConfig(completed_tombstone_ttl_seconds=ttl)
    queue = RedisLeaseQueue("c11:Run", redis_client=site.client, governance=config)
    assert queue.enqueue("child", _serialized_req("Run", "child"))
    lease, = queue.claim("worker")
    assert queue.ack("child", lease.lease_token)
    assert not site.client.zcard(queue.key_completed)
    assert not int(site.client.get(queue.key_tombstone_evictions) or 0)
    with pytest.raises(InventoryUnavailable, match="evicted_or_missing_baseline"):
        with exact_view("Run", queue=queue) as view:
            view.read()
    with pytest.raises(TypeError, match="墓碑期限"):
        queue_governance(queue)


def test_exact_recovery_uses_observed_lifetime(site, console_engine):
    _populate(site)
    frozen = site.snap["deployment"]["queue_governance"]
    key = site.queue.key_completed
    first = site.client.zrange(key, 0, 0)[0]
    site.client.zadd(key, {first: time.time() - 30 * 3600})
    assert _read(site)["reason"] == "expired_tombstone"
    frozen["completed_tombstone_ttl_seconds"] = 48 * 3600
    _validate(console_engine, site, _read(site), cursor=6)
    frozen["completed_tombstone_ttl_seconds"] = 0
    assert _read(site)["reason"] == "invalid_queue_governance"
    del site.snap["deployment"]["queue_governance"]
    assert _read(site)["reason"] == "missing_queue_governance"
    assert settlement(site.route, site.snap)["inventory"]["queue"]["tombstone_evictions"] == 0


@pytest.mark.parametrize("reason", ["completed_without_commit", "different_sink_requests", "missing_receipts"])
def test_exact_rejection_preserves_evidence_reason(site, reason):
    from strider_console.dispatcher.recovery import _fetch_business_facts

    if reason == "different_sink_requests":
        site.snap["deployment"]["sink_targets"][AUX] = "audit_log"
        freeze_transaction(site.snap)
    site.queue.enqueue("req", _serialized_req("Run", "req"))
    lease, = site.queue.claim("worker", lease_seconds=30, count=1)
    if reason != "completed_without_commit":
        assert _write(site, 1, request="req").ok
    site.queue.ack(lease.request_id, lease.lease_token)
    if reason == "missing_receipts":
        site.db.execute("DELETE FROM strider_sink_receipts")
    with pytest.raises(Blocked, match="^target_unverified$") as error:
        _fetch_business_facts(site.route, site.snap)
    assert error.value.evidence_reason == reason


@pytest.mark.parametrize("fault", ["none", "omitted", "wrong_scope", "lost_ack", "false_empty", "ttl_cleanup"])
def test_sparse_output_admission(site, console_engine, fault):
    from strider.runtime_bindings import bind_output_routes

    site.snap["deployment"]["sink_targets"][AUX] = "audit_log"
    freeze_transaction(site.snap)
    q = site.queue
    identity = ensure_redis_identity(site.client)
    bind_output_routes(q, [resources.redis_key(identity.dataset_id, 0, space, q.queue_id,
                                               generation=identity.generation + int(fault == "wrong_scope"))
                           for space in ("queue", "outbox")])
    for i, (rid, kind, sink) in enumerate([
        ("r1", "routed", MAIN), ("r2", "routed", AUX),
        ("r3", "empty", None), ("r4", "validation_skipped", None),
    ]):
        assert q.enqueue(rid, _serialized_req("Run", rid))
        lease, = q.claim("worker")
        assert q.freeze_output(lease, "Run", kind, "result", {sink: 1} if sink else {})
        if (sink and not (fault == "omitted" and rid == "r2")) or (fault == "false_empty" and rid == "r3"):
            assert _write(site, i, request=rid, sink=sink or MAIN, token=lease.fencing_token).ok
        if fault == "lost_ack" and rid == "r2":
            assert q.nack(rid, lease.lease_token)
            break
        assert q.ack(rid, lease.lease_token)
        if fault == "ttl_cleanup" and rid == "r3":
            site.client.zadd(q.key_completed, {rid: 1})
    if fault == "ttl_cleanup":
        assert site.client.zcard(q.key_completed) == 3
        assert site.client.hget(q.key_run_results, "output:r3")
        assert not int(site.client.get(q.key_tombstone_evictions) or 0)
    facts = _read(site)
    if fault != "none":
        assert facts["reason"] == ("output_pending" if fault == "lost_ack" else "output_mismatch")
        with pytest.raises(Blocked):
            _validate(console_engine, site, facts)
        return
    first = _validate(console_engine, site, facts, cursor=4)
    assert first["prior_key_count"] == 2
    site.db.execute("UPDATE strider_sink_receipts SET item_key='changed' WHERE request_id='r1'")
    assert _validate(console_engine, site, _read(site), cursor=4)["exact_seal"] != first["exact_seal"]
