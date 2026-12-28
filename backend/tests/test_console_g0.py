"""Console 侧防错合同。框架真实运行和跨仓正例在 G1、G2 验收。"""

from collections import Counter
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
import sqlalchemy as sa
from redis import RedisError
from strider import control
from strider.core.events import InMemoryEventOutboxStore, RuntimeEvent

from strider_console import dispatcher
from strider_console.adapters.strider.dispatch import Control
from strider_console.diagnostics_compat import event_inventory
from strider_console.dispatcher import cooperation
from strider_console.dispatcher.manual_review import _inventory_work_state
from strider_console.models import crawl_run, dispatch_outbox, execution, resource_claim
from strider_console.release_manifest import PROTOCOL_VERSIONS
from strider_console.services import resources
from strider_console.services.details import _cooperation_summary
from strider_console.services.evidence import Archive
from strider_console.services.run_directives import new_control_run_id
from strider_console.services.snapshots import member_snapshot, persist_start, request_digest
from strider_console.services.triggers import attach_claims
from tests.fixtures_release import CURRENT_STRIDER_VERSION
from tests.test_evidence_incremental_pagination import _commit_row, _seed_run
from tests.fixtures_settlement import freeze_transaction


def _prepare(conn, *, group=False, minimum=1, recovery=False, redis_dataset=None, verified_node=False):
    snap, eid, cid = _seed_run(conn, run_id="cr_g0", created_at=datetime.now(UTC).replace(tzinfo=None))
    dep = snap["deployment"]
    if not group:
        cid = new_control_run_id(spider=True)
        snap.update(control_run_id=cid, runtime_run_id=cid, resource_policy={"sink_lock": "exclusive_table"})
        dep["bindings"] = {"biz": "server"}
        conn.execute(execution.update().where(execution.c.id == eid).values(control_run_id=cid))
    keys = [resources.job_slot(snap["job_id"]), resources.mysql_key("server", "db", "items")]
    if recovery:
        snap.update(recovery_mode="checkpoint", recovery_plan={
            "mode": "checkpoint", "binding_id": "bind", "snapshot_id": "snap", "seed_count": 1,
        })
    if group:
        members = [
            {"execution_id": eid, "control_run_id": cid, "role": "seeder", "slot": 0,
             "node": {"id": "n1", "slot": 0, "capacity": 2}},
            {"execution_id": "peer", "control_run_id": "run_peer", "role": "consumer", "slot": 0,
             "node": {"id": "n2", "slot": 0, "capacity": 2}},
        ]
        dep.update(backend="docker", base_namespace=dep["namespace"], node=members[0]["node"])
        if verified_node:
            snap["release"]["framework_version"] = CURRENT_STRIDER_VERSION
            dep.update(docker_seed_protocol=dict(PROTOCOL_VERSIONS), node_checks="verified")
        snap.update(members=members, runtime_run_id="run_group", cooperation={
            "runtime_run_id": "run_group", "seeder_id": cid, "consumer_ids": ["run_peer"],
            "binding_id": "bind", "snapshot_id": "snap", "seed_count": 1,
        }, acceptance_rules={"min_inserted": {"main_sink": minimum}})
        keys.extend(resources.node_slot("evp", "prod", "default", node, 0) for node in ("n1", "n2"))
        snap = member_snapshot(snap, members[0])
    if redis_dataset:
        keys.extend(resources.redis_key(redis_dataset, 0, kind, f"{snap['entry']}:{snap['runtime_run_id']}",
                                        generation=1) for kind in ("queue", "outbox"))
    snap["resource_keys"] = sorted(keys)
    freeze_transaction(snap)
    conn.execute(crawl_run.update().values(snapshot=snap, runtime_run_id=snap["runtime_run_id"],
                                           acceptance_status="PENDING"))
    conn.execute(execution.update().values(
        role="seeder" if group else "worker", namespace=snap["deployment"]["namespace"],
        control_status=None, exit_status="PENDING", evidence_status="PENDING", owner_epoch=0,
    ))
    conn.execute(dispatch_outbox.update().values(phase="PENDING", request_digest=request_digest(snap)))
    if group:
        persist_start(conn, member_snapshot(snap, members[1]), "peer_start")
    generations = resources.reserve(conn, snap["job_id"], snap["resource_keys"])
    attach_claims(conn, snap["crawl_run_id"], eid, generations, 1)
    return snap


def _held(conn):
    return conn.scalar(sa.select(sa.func.count()).select_from(resource_claim)
                       .where(resource_claim.c.crawl_run_id == "cr_g0"))


def _group(conn, minimum, *, peer_result=None):
    snap = _prepare(conn, group=True, minimum=minimum)
    conn.execute(dispatch_outbox.update().values(phase="CONFIRMED"))
    conn.execute(execution.update().values(control_status="succeeded", exit_status="VERIFIED",
                                          exit_code=0, owner_epoch=1, evidence_status="CONFIRMED"))
    observations = {}
    for worker in conn.execute(sa.select(execution)).all():
        proof = {"source": "docker_inspect", "exit_code": 0}
        receipt = {
            "run_id": worker.control_run_id, "owner_epoch": 1, "status": "succeeded",
            "exit_code": 0, "run_result": {
                "execution_status": "succeeded", "delivery_status": "complete",
                "succeeded": int(worker.role == "consumer"), "dead": 0, "uncertain": 0,
                "pending_events": 0, "failed_events": 0, "shutdown_incomplete": False,
            },
        }
        if worker.role == "consumer" and peer_result:
            receipt["run_result"].update(peer_result)
        archive = Archive(conn, worker, 1)
        archive.add("exit", proof)
        archive.add("receipt", receipt)
        observations[worker.id] = {"exit_proof": proof, "receipt": receipt}
    assert _held(conn) == 4
    return snap, observations


def _facts(snap, page=None):
    commits = [_commit_row(snap["runtime_run_id"], i) for i in (1, 2)]
    target = {"receipts": Counter({("req_1", 1): 1}), "commits": commits[:1]}
    if page:
        target["receipts"][("req_2", 1)] = 1
        from hashlib import sha256
        from strider_console.services.commits import commit_evidence, update_evidence_digest

        digest = sha256()
        for row in commits:
            update_evidence_digest(digest, row["commit_id"], commit_evidence(row, "2"))
        target.update(commits=[commits[page - 1]], incremental=True, evidence_digest=digest.hexdigest(), seal={
            "source_count": 2, "min_commit_id": commits[0]["commit_id"],
            "max_commit_id": commits[1]["commit_id"], "has_more": page == 1,
        })
    return {"inventory": {"queue": {"cooperative_acks": 2 if page else 1}}, "gaps": [], "check": {
        "inputs": {"main_sink": target}, "gaps": [], "failures": [], "tasks": None,
    }}


@pytest.mark.parametrize("decision,observed", [(1, 0), (0, 1), (1, None), (1, True), (0, 0)])
def test_group_ack_must_match_observed_inventory_and_cover_receipts(console_engine, decision, observed):
    with console_engine.begin() as conn:
        snap, obs = _group(conn, 1)
    facts = _facts(snap)
    facts["inventory"]["identity"] = {"restarted": False}
    facts["inventory"]["queue"] = {} if observed is None else {"cooperative_acks": observed}
    with patch.object(cooperation, "_read_group", return_value=(decision, obs, facts)):
        cooperation._finalize(console_engine, None, snap)
    with console_engine.connect() as conn:
        leader = conn.execute(sa.select(execution).where(execution.c.role == "seeder")).one()
        events = Archive(conn, leader, 1).events
        assert not events["cooperation"] and not events["assessment"][-1]["settled"]
        assert "queue_evidence_lost" in events["assessment"][-1]["risks"]
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "UNKNOWN"
        assert _held(conn) == 4


@pytest.mark.parametrize("minimum,partial,expected", [
    (1, False, "PASSED"), (2, False, "FAILED"), (1, True, "UNKNOWN"),
])
def test_group_assessment_is_authoritative(console_engine, minimum, partial, expected):
    with console_engine.begin() as conn:
        snap, obs = _group(conn, minimum)
    for page in ([1, 2] if partial else [None]):
        succeeded = 2 if partial else 1
        with patch.object(cooperation, "_read_group", return_value=(succeeded, obs, _facts(snap, page))):
            cooperation._finalize(console_engine, None, snap)
            cooperation._finalize(console_engine, None, snap)
        with console_engine.connect() as conn:
            verdict = "PASSED" if page == 2 else expected
            leader = conn.execute(sa.select(execution).where(execution.c.role == "seeder")).one()
            events = Archive(conn, leader, 1).events
            event = events["assessment"][-1]
            assert event["acceptance_status"] == verdict
            assert event["settled"] is (page != 1)
            assert events["cooperation"] == (
                [] if page == 1 else [{"outcome": "settled", "succeeded": succeeded}]
            )
            assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == verdict
            assert _held(conn) == (4 if page == 1 else 0)
            workers = conn.execute(sa.select(execution)).all()
            summary = _cooperation_summary(snap, workers, assessment=event)
            assert summary["outcome"] == {
                "UNKNOWN": "awaiting_settlement",
                "FAILED": "settled_failed",
                "PASSED": "settled_succeeded",
            }[verdict]


def test_group_rollback_preserves_claims_and_retry_settles_once(console_engine):
    from strider_console.services import evidence

    with console_engine.begin() as conn:
        snap, obs = _group(conn, 2)
    release = evidence._claims

    def fail_before_commit(*args, **kwargs):
        release(*args, **kwargs)
        raise RuntimeError("transaction interrupted")

    with patch.object(cooperation, "_read_group", return_value=(1, obs, _facts(snap))):
        with patch.object(evidence, "_claims", side_effect=fail_before_commit):
            with pytest.raises(RuntimeError, match="transaction interrupted"):
                cooperation._finalize(console_engine, None, snap)
        with console_engine.connect() as conn:
            leader = conn.execute(sa.select(execution).where(execution.c.role == "seeder")).one()
            events = Archive(conn, leader, 1).events
            assert not events["cooperation"] and not events["assessment"] and not events["release"]
            assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "PENDING"
            assert _held(conn) == 4
        for _ in range(2):
            cooperation._finalize(console_engine, None, snap)
        with console_engine.connect() as conn:
            events = Archive(conn, leader, 1).events
            assert len(events["cooperation"]) == len(events["assessment"]) == 1
            assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "FAILED"
            assert _held(conn) == 0


def test_local_plan_incompatibility_is_rejected_before_send(console_engine):
    with console_engine.begin() as conn:
        _prepare(conn, recovery=True)
    service = Mock()
    ctrl = SimpleNamespace(bind=lambda *a, **kw: service, observe=Control.observe, inspect_settlement=lambda *_: None)
    with patch.object(control, "RecoveryPlan", side_effect=TypeError("unsupported seed_count")) as build_plan:
        dispatcher.send(console_engine, ctrl, dispatcher.claim(console_engine))
    build_plan.assert_called_once()
    service.create_run_once.assert_not_called()
    service.store.redis_client.set.assert_not_called()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase)) == "REJECTED"
        assert conn.scalar(sa.select(execution.c.exit_status)) == "NOT_STARTED"
        assert _held(conn) == 0


@pytest.fixture
def empty_business(monkeypatch):
    fresh = {
        "inventory": {
            "queue": {"pending_keys": [], "completed_keys": [], "ready": 0, "delayed": 0,
                      "completed": 0},
            "before_first_claim": True,
            "outbox": {"succeeded": 0}, "task_dispatch": "NOT_APPLICABLE",
        },
        "gaps": [], "check": {"gaps": [], "inputs": {"main_sink": {"receipts": Counter(), "commits": []}}},
    }
    monkeypatch.setattr("strider_console.dispatcher.recovery.settlement", lambda *a, **kw: fresh)
    return fresh


def test_first_dispatch_checks_storage_before_sending(console_engine, empty_business):
    with console_engine.begin() as conn:
        _prepare(conn)
    service = Mock()
    ctrl = SimpleNamespace(bind=lambda *a, **kw: service, routes={"dep_ev": {}})
    empty_business["check"]["inputs"]["main_sink"]["receipts"][("other", 1)] = 1
    dispatcher.send(console_engine, ctrl, dispatcher.claim(console_engine))
    service.create_run_once.assert_not_called()
    service.store.redis_client.set.assert_not_called()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase)) == "REJECTED"
        assert conn.scalar(sa.select(execution.c.exit_status)) == "NOT_STARTED"
        assert _held(conn) == 0


@pytest.mark.parametrize("part", ["stock", "settlement", "dispatch"])
def test_temporary_source_gap_defers_first_dispatch(console_engine, empty_business, part):
    with console_engine.begin() as conn:
        _prepare(conn)
    service = Mock()
    ctrl = SimpleNamespace(bind=lambda *a, **kw: service, routes={"dep_ev": {}})
    empty_business["check"]["tasks"] = {part: {"counts": None, "missing": "unavailable"}}
    dispatcher.send(console_engine, ctrl, dispatcher.claim(console_engine))
    service.create_run_once.assert_not_called()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase)) == "PENDING"
        assert conn.scalar(sa.select(execution.c.exit_status)) == "PENDING"
        assert _held(conn) == 2


@pytest.mark.parametrize("problem", [RedisError(), ValueError(), TypeError()])
def test_creation_error_after_send_preserves_ownership(console_engine, problem, empty_business):
    with console_engine.begin() as conn:
        _prepare(conn)
    service = Mock()
    service.create_run_once.side_effect = problem
    ctrl = SimpleNamespace(bind=lambda *a, **kw: service, observe=Control.observe, inspect_settlement=lambda *_: None)
    ctrl.routes = {"dep_ev": {}}
    dispatcher.send(console_engine, ctrl, dispatcher.claim(console_engine))
    service.create_run_once.assert_called_once()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase)) == "UNKNOWN"
        assert conn.scalar(sa.select(execution.c.exit_status)) != "NOT_STARTED"
        assert _held(conn) == 2
    assert dispatcher.claim(console_engine) is None


def test_created_record_with_wrong_digest_stays_in_manual_review(console_engine, empty_business):
    with console_engine.begin() as conn:
        snap = _prepare(conn)
    service = Mock()
    record = SimpleNamespace(run_id=snap["control_run_id"], request_digest="different")
    service.create_run_once.return_value = SimpleNamespace(record=record, created=True)
    ctrl = SimpleNamespace(bind=lambda *a, **kw: service, observe=Control.observe, inspect_settlement=lambda *_: None)
    ctrl.routes = {"dep_ev": {}}
    dispatcher.send(console_engine, ctrl, dispatcher.claim(console_engine))
    service.create_run_once.assert_called_once()
    assert service.create_run_once.call_args.args[0] == record.run_id
    with console_engine.connect() as conn:
        out = conn.execute(sa.select(dispatch_outbox)).one()
        assert (out.phase, out.confirmation["reason"]) == ("UNKNOWN", "identity_conflict")
        assert conn.scalar(sa.select(execution.c.exit_status)) != "NOT_STARTED"
        assert _held(conn) == 2
    assert dispatcher.claim(console_engine) is None


def test_event_inventory_counts_the_actual_lease():
    box = InMemoryEventOutboxStore()
    box.stage_events([RuntimeEvent("notification", "handler", request_id=f"req_{i}") for i in range(3)])
    leased, = box.claim_events(worker_id="worker", limit=1)
    counts = event_inventory(box)
    assert counts == {"pending": 2, "leased": 1, "succeeded": 0, "dead": 0}
    snap = freeze_transaction({"deployment": {"sink_targets": {"main_sink": "items"}}})
    facts = {"inventory": {"queue": {"processing": 0, "pending_acks": 0}, "outbox": counts}}
    assert _inventory_work_state(snap, facts) == "BUSY"
    assert box.ack_event(leased.event.event_id, leased.lease_token)
    assert event_inventory(box)["succeeded"] == 1


@pytest.mark.parametrize("leased", [None, -1, False, "0"])
def test_bad_inventory_is_unknown_not_idle(leased):
    snap = freeze_transaction({"deployment": {"sink_targets": {"main_sink": "items"}}})
    counts = {"pending": 0, "leased": leased, "succeeded": 0, "dead": 0}
    with pytest.raises(ValueError):
        event_inventory(SimpleNamespace(stats=lambda: counts))
    facts = {"inventory": {"queue": {"processing": 0, "pending_acks": 0}, "outbox": counts}}
    assert _inventory_work_state(snap, facts) == "UNKNOWN"


def test_stale_claim_cannot_be_rejected_by_old_sender(console_engine):
    with console_engine.begin() as conn:
        _prepare(conn, recovery=True)
    ticket = dispatcher.claim(console_engine)

    def reclaim(*args, **kwargs):
        with console_engine.begin() as conn:
            conn.execute(dispatch_outbox.update().values(claim_epoch=ticket.epoch + 1))
        return Mock()

    with patch.object(control, "RecoveryPlan", side_effect=TypeError("unsupported seed_count")) as build_plan:
        dispatcher.send(console_engine, SimpleNamespace(bind=reclaim), ticket)
    build_plan.assert_called_once()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase)) == "CLAIMED"
        assert _held(conn) == 2


@pytest.mark.parametrize("verified_node", [False, True])
def test_lossy_cooperation_is_rejected_before_group_preparation(console_engine, verified_node):
    with console_engine.begin() as conn:
        snap = _prepare(conn, group=True, verified_node=verified_node)
    ctrl = Mock()
    ctrl.observe = Control.observe
    ticket = dispatcher.claim(console_engine)
    with (
        patch("strider_console.services.nodes.may_send", return_value=True),
        patch.object(control.CooperationPlan, "from_dict", return_value=SimpleNamespace(group_id="run_group")) as build_plan,
    ):
        dispatcher.send(console_engine, ctrl, ticket)
    if verified_node:
        build_plan.assert_called_once_with(snap["cooperation"])
    else:
        build_plan.assert_not_called()
    ctrl.prepare_group.assert_not_called()
    ctrl.bind.return_value.create_run_once.assert_not_called()
    ctrl.bind.return_value.store.redis_client.set.assert_not_called()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(dispatch_outbox.c.phase).where(
            dispatch_outbox.c.id == ticket.intent_id
        )) == "REJECTED"
        # 仅一个成员未启动，不能先释放整个组的资源。
        assert _held(conn) == 4


def test_group_rereads_ownership_before_release(console_engine):
    with console_engine.begin() as conn:
        snap, obs = _group(conn, 1)

    def transfer(*args, **kwargs):
        with console_engine.begin() as conn:
            conn.execute(resource_claim.update().values(generation=resource_claim.c.generation + 1))
        return 1, obs, _facts(snap)

    with patch.object(cooperation, "_read_group", side_effect=transfer):
        cooperation._finalize(console_engine, None, snap)
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "PENDING"
        assert _held(conn) == 4


def test_legacy_member_totals_cannot_establish_unique_acks(redis_factory):
    plan = control.CooperationPlan.from_dict({
        "runtime_run_id": "group", "seeder_id": "a", "consumer_ids": ["b"],
        "binding_id": "bind", "snapshot_id": "snap", "seed_count": 1,
    })
    records = [
        control.RunRecord(run_id=member, spider_name="s", status=control.RunStatus.SUCCEEDED,
                          cooperation=plan, terminal_receipt={"run_result": {"succeeded": 1}})
        for member in plan.members
    ]
    server = redis_factory("no_group_acks")
    ctrl = SimpleNamespace(
        business_client=lambda _: server.client(),
        group=lambda _, client: control.RedisCooperation(client, "s", plan, {}),
    )
    assert cooperation.group_successes(ctrl, {"members": plan.members}, records, "seal") is None


@pytest.mark.parametrize("peer_result,expected,delivery", [
    ({"missing_evidence": ["queue_stats"]}, "UNKNOWN", "unknown"),
    ({"shutdown_incomplete": True}, "FAILED", "incomplete"),
    ({"delivery_status": "incomplete"}, "FAILED", "incomplete"),
    ({"delivery_status": "uncertain"}, "UNKNOWN", "uncertain"),
    ({"failed_events": 1}, "FAILED", "failed"),
    ({"dead": 1}, "FAILED", "failed"),
    ({"uncertain": 1}, "UNKNOWN", "uncertain"),
    ({"failed_events": None}, "UNKNOWN", "unknown"),
])
def test_consumer_gaps_prevent_group_release(console_engine, peer_result, expected, delivery):
    with console_engine.begin() as conn:
        snap, obs = _group(conn, 1, peer_result=peer_result)
    with patch.object(cooperation, "_read_group", return_value=(1, obs, _facts(snap))):
        cooperation._finalize(console_engine, None, snap)
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == expected
        assert _held(conn) == 4
        leader = conn.execute(sa.select(execution).where(execution.c.role == "seeder")).one()
        events = Archive(conn, leader, 1).events
        assert events["assessment"][-1]["delivery_status"] == delivery
        assert events["assessment"][-1]["settled"] is False
        assert not events["cooperation"]
        assert events["receipt"][0]["run_result"]["delivery_status"] == "complete"


@pytest.mark.parametrize("field", ["exit_proof", "receipt"])
def test_missing_reread_does_not_abort_the_whole_sweep(console_engine, field):
    with console_engine.begin() as conn:
        snap, obs = _group(conn, 1)
    if field == "exit_proof":
        obs["peer"][field] = None
    else:
        del obs["peer"][field]
    with patch.object(cooperation, "_read_group", return_value=(1, obs, _facts(snap))) as read:
        cooperation.finalize_groups(console_engine, None)
    read.assert_called_once()
    with console_engine.connect() as conn:
        assert conn.scalar(sa.select(crawl_run.c.acceptance_status)) == "PENDING"
        assert _held(conn) == 4
