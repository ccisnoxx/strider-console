"""真实 Redis 物理库存、读失败与准入边界。"""

from collections import Counter

import pytest
from strider import RedisEventOutboxStore
from strider.core.events import RuntimeEvent
from strider.queue import RedisLeaseQueue

from strider_console.adapters.strider.evidence import _inventory
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.dispatcher.manual_review import _inventory_work_state
from strider_console.dispatcher.recovery import Blocked, _validate_business_facts
from strider_console.services.resources import redis_key
from tests.fixtures_settlement import freeze_transaction, redis_only_inventory


def _snapshot(client):
    ident = ensure_redis_identity(client, "ds_inventory")
    return freeze_transaction({
        "acceptance_rules": {}, "entry": "sample", "runtime_run_id": "run_id", "spider_kind": "Spider",
        "resource_keys": [
            redis_key(ident.dataset_id, 0, kind, "sample:run_id", generation=ident.generation)
            for kind in ("queue", "outbox")
        ],
        "deployment": {
            "sink_targets": {"main_sink": "items"},
            "redis_identity": {"process_run_id": ident.process_run_id},
        },
    })


def _read(inst, snapshot, *, admission=False):
    inventory, gaps = redis_only_inventory(inst.endpoint, snapshot, admission=admission)
    return {
        "inventory": inventory, "gaps": gaps,
        "check": {"gaps": [], "inputs": {"main_sink": {"receipts": Counter(), "commits": []}}},
    }


def test_redis_lease_and_succeeded_events_block_fresh_admission(console_engine, redis_factory):
    inst = redis_factory()
    with inst.client() as client, console_engine.connect() as conn:
        snap = _snapshot(client)
        empty = _read(inst, snap, admission=True)
        assert _inventory_work_state(snap, empty) == "IDLE"
        _validate_business_facts(conn, snap, empty, fresh=True)
        box = RedisEventOutboxStore("sample:run_id", redis_client=client)
        box.stage_events([RuntimeEvent("notification", "handler", request_id="req")])
        leased, = box.claim_events(worker_id="worker", limit=1)
        busy = _read(inst, snap, admission=True)
        assert _inventory_work_state(snap, busy) == "BUSY"
        assert "outbox.leased" in busy["gaps"]
        with pytest.raises(Blocked, match="settlement_unverified"):
            _validate_business_facts(conn, snap, busy, fresh=True)
        assert box.ack_event(leased.event.event_id, leased.lease_token)
        done = _read(inst, snap, admission=True)
        assert done["inventory"]["outbox"]["succeeded"] == 1
        with pytest.raises(Blocked, match="queue_unverified"):
            _validate_business_facts(conn, snap, done, fresh=True)


def test_redis_physical_counts_survive_restart_and_do_not_modify_inventory(redis_factory):
    inst = redis_factory()
    with inst.client() as client:
        snap = _snapshot(client)
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        # 保留历史 v1 直接读物理索引的原断言。此样本故意没有配套元数据，a3 应拒绝。
        for key in (queue.key_staged, queue.key_acknowledged_epochs, queue.key_delivery_receipts):
            client.hset(key, "req", "1")
        for key in (queue.key_ready, queue.key_delayed, queue.key_processing, queue.key_uncertain,
                    queue.key_completed, queue.key_dead):
            client.zadd(key, {f"req_{i}": 1 for i in range(105)})
        assert _inventory(inst.endpoint, snap) == (None, ["queue_unavailable"])
        freeze_transaction(snap, version="1")
        before = {k: client.type(k) for k in client.keys("*")}
        facts = _read(inst, snap)
        stats = facts["inventory"]["queue"]
        assert stats == {
            "ready": 105, "delayed": 105, "processing": 105, "completed": 105, "uncertain": 105,
            "dead": 105, "staged": 1, "pending_acks": 1, "failure_receipts": 1,
            "tombstone_evictions": 0,
        }
        assert set(facts["gaps"]) == {
            f"queue.{k}" for k in stats if k not in ("completed", "tombstone_evictions")
        }
        assert _inventory_work_state(snap, facts) == "BUSY"
        assert before == {k: client.type(k) for k in client.keys("*")}
        assert _read(inst, {**snap, "cooperation": {}})["inventory"] is None
    inst.restart(save=True)
    again = _read(inst, snap)
    assert again["inventory"]["identity"]["restarted"]
    assert again["inventory"]["queue"] == stats


def test_redis_wrong_type_and_disconnect_do_not_become_zero(console_engine, redis_factory):
    inst = redis_factory()
    with inst.client() as client:
        snap = _snapshot(client)
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        client.set(queue.key_staged, "not_a_hash")
    with console_engine.connect() as conn:
        for disconnected in (False, True):
            if disconnected:
                inst.stop(save=False)
            facts = _read(inst, snap, admission=True)
            assert facts["inventory"] is None and facts["gaps"] == ["queue_unavailable"]
            assert _inventory_work_state(snap, facts) == "UNKNOWN"
            with pytest.raises(Blocked, match="settlement_unverified"):
                _validate_business_facts(conn, snap, facts, fresh=True)


def test_g1_native_inventory_distinguishes_first_claim_and_lost_baseline(console_engine, redis_factory):
    inst = redis_factory()
    with inst.client(decode_responses=False) as client, console_engine.connect() as conn:
        snap = _snapshot(client)
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        snap["crawl_run_id"] = "cr_inventory"
        fresh = _read(inst, snap, admission=True)
        assert "tombstone_evictions" not in fresh["inventory"]["queue"]
        _validate_business_facts(conn, snap, fresh, fresh=True)
        with pytest.raises(Blocked, match="queue_unverified"):
            _validate_business_facts(conn, snap, fresh, fresh=False)
        assert not client.exists(queue.key_eviction_baseline, queue.key_tombstone_evictions)
        for i in range(105):
            queue.enqueue(f"req_{i}", "{}")
        for _ in range(105):
            lease, = queue.claim("g1", lease_seconds=30, count=1)
            queue.ack(lease.request_id, lease.lease_token)
        before = {k: client.dump(k) for k in client.keys("*")}
        facts = _read(inst, snap)
        assert not facts["gaps"]
        counts = facts["inventory"]["queue"]
        assert counts["completed"] == 105 and counts["tombstone_evictions"] == 0
        assert counts["pending_root_acks"] == counts["prior_failures"] == 0
        assert before == {k: client.dump(k) for k in client.keys("*")}
        # TTL 到期不会增加容量淘汰计数，仍不能将已使用过的空间当成新运行。
        client.pexpire(queue.key_completed, 0)
        assert not client.exists(queue.key_completed) and client.get(queue.key_tombstone_evictions) == b"0"
        with pytest.raises(Blocked, match="queue_unverified"):
            _validate_business_facts(conn, snap, _read(inst, snap, admission=True), fresh=True)
        client.delete(queue.key_eviction_baseline)
        lost = _read(inst, snap)
        assert "queue_evidence_lost" in lost["gaps"]
        assert "tombstone_evictions" not in lost["inventory"]["queue"]
        client.delete(queue.key_completed, queue.key_tombstone_evictions)
        # 即使清空计数及所有墓碑，首次领取留下的 fence 仍否定全新命名空间。
        with pytest.raises(Blocked):
            _validate_business_facts(conn, snap, _read(inst, snap, admission=True), fresh=True)


@pytest.mark.parametrize("index", ["queue", "outbox"])
def test_g1_inconsistent_storage_cannot_look_empty(redis_factory, index):
    inst = redis_factory()
    with inst.client() as client:
        snap = _snapshot(client)
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        box = RedisEventOutboxStore("sample:run_id", redis_client=client)
        client.hset(queue.key_payload if index == "queue" else box.key_data, "orphan", "{}")
        assert _inventory(inst.endpoint, snap, admission=True) == (None, ["queue_unavailable"])


@pytest.mark.parametrize("field", ["prior_failures", "pending_root_acks"])
def test_g1_unsettled_obligation_blocks_fresh_send(console_engine, redis_factory, field):
    inst = redis_factory()
    with inst.client() as client, console_engine.connect() as conn:
        snap = _snapshot(client)
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        client.hset(getattr(queue, "key_" + field), "unfinished", "1")
        facts = _read(inst, snap, admission=True)
        assert facts["inventory"]["queue"][field] == 1
        assert "queue." + field in facts["gaps"]
        with pytest.raises(Blocked, match="settlement_unverified"):
            _validate_business_facts(conn, snap, facts, fresh=True)


def test_aborted_group_rejects_new_claim_during_outbox_read(redis_factory, monkeypatch):
    from strider import diagnostics

    inst = redis_factory()
    with inst.client(decode_responses=False) as client:
        snapshot = {**_snapshot(client), "cooperation": {}}
        queue = RedisLeaseQueue("sample:run_id", redis_client=client)
        leases = []
        events = diagnostics.event_inventory

        def claim_then_read(box):
            queue.enqueue("late", "{}")
            leases.extend(queue.claim("worker", lease_seconds=30, count=1))
            return events(box)

        with monkeypatch.context() as change:
            change.setattr(diagnostics, "event_inventory", claim_then_read)
            assert _inventory(inst.endpoint, snapshot, aborted_group=True) == (None, ["queue_unavailable"])
        busy, gaps = _inventory(inst.endpoint, snapshot, aborted_group=True)
        assert "queue.processing" in gaps and busy["queue"]["processing"] == 1
        lease, = leases
        queue.ack(lease.request_id, lease.lease_token)
        idle, gaps = _inventory(inst.endpoint, snapshot, aborted_group=True)
        assert not gaps and idle["queue"]["processing"] == 0 and "cooperative_acks" not in idle["queue"]


@pytest.mark.parametrize("change", [{"namespace": "other"}, {"db": 1}])
def test_group_rejects_matching_inventories_from_wrong_source(redis_factory, monkeypatch, change):
    from dataclasses import replace
    from strider import diagnostics

    inst = redis_factory()
    with inst.client() as client:
        snapshot = {**_snapshot(client), "cooperation": {}}

    def wrong_source(original):
        def read(*args, **kwargs):
            stats = original(*args, **kwargs)
            stats.scope = replace(stats.scope, sources=(replace(stats.scope.sources[0], **change),))
            return stats
        return read

    for name in ("queue_inventory", "event_inventory"):
        monkeypatch.setattr(diagnostics, name, wrong_source(getattr(diagnostics, name)))
    assert _inventory(inst.endpoint, snapshot, aborted_group=True) == (None, ["cooperative_acks_unavailable"])
