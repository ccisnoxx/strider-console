"""SC-115：HTTP、派发进程、Supervisor、Worker、控制/业务 Redis 和两个 MySQL。"""

import json
import os
import secrets
import subprocess
import sys
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa
from catalog.site import serve
from check_env import worker_env
from control import wait_until
from fixture import check_sample, logs, observe, save
from redis import Redis
from sc113 import ENGINE, REPORT, ROUTES, api, cycle, initialize, process, schema
from sc114 import begin, http, resume, stop
from sc115_worker import REGISTRY
from strider import RedisEventOutboxStore
from strider.control import RunStatus, WorkerSupervisor, get_process_birth_time
from strider.core.events import RuntimeEvent
from strider.queue import RedisLeaseQueue, UncertaintyRecord
from strider_console.manifest import EXIT_VERSION
from strider_console.models import dispatch_outbox, resource_claim, run_event
from strider_console.services.resources import release_claims
from supervise import service


def detail(proc, row, point):
    reply = http(proc, "detail", path="runs/" + row["crawl_run_id"])
    assert reply["status"] == 200, reply
    data = reply["json"]
    assert (
        data["execution_id"] == row["execution_id"]
        and data["control_run_id"] == row["control_run_id"]
    )
    assert data["release"]["framework_version"] == REPORT["environment"]["strider"]
    assert not any(
        k in json.dumps(data)
        for k in (
            '"pid"',
            "activation_token",
            "request_digest",
            "execution_ref",
            "host_id",
            "supervisor_id",
            "process_birth_time",
            "bindings",
            "control_ref",
            "password",
        )
    )
    with ENGINE.connect() as conn:
        held = {
            k: g
            for k, g in conn.execute(
                sa.select(resource_claim.c.resource_key, resource_claim.c.generation).where(
                    resource_claim.c.crawl_run_id == row["crawl_run_id"]
                )
            )
        }
    assert len(held) == len(data["held"]) and all(row["claims"][k] == g for k, g in held.items())
    REPORT["observations"][point] = {
        **{
            k: data[k]
            for k in (
                "crawl_run_id",
                "control_status",
                "exit_status",
                "exit_code",
                "owner_epoch",
                "evidence_status",
                "acceptance_status",
                "held",
                "risks",
                "delivery_status",
                "conflicts",
                "observed_at",
                "inventory",
                "settled",
                "manual_review",
            )
        },
        "receipt_count": sum(e["source"] == "receipt" for e in data["events"]),
    }
    return data


def blocked(proc, row, key, reason):
    reply = http(proc, "submit", name="active", key=key)
    assert reply["status"] == 200 and reply["json"]["reason"] == reason, reply
    assert reply["json"]["blocked_by"] == row["crawl_run_id"]
    assert not reply["json"]["crawl_run_id"]
    REPORT["denials"][key] = reply["json"]


@contextmanager
def worker(row, case, name="active", *, slow=False):
    os.environ["CATALOG_MYSQL_DATABASE"] = schema(name)
    rid = row["control_run_id"]
    os.environ["BARRIER_RUN"] = rid
    with TemporaryDirectory() as tmp, serve(slow=slow) as site, Redis(host="control") as client:
        directory = Path(tmp)
        trace = directory / "trace.jsonl"
        (directory / "hold").touch()
        svc = service(client, row["namespace"])
        with subprocess.Popen(
            [sys.executable, "-m", "sc115_worker", row["namespace"]],
            env=worker_env(site, trace),
            stdin=subprocess.PIPE,
            text=True,
        ) as sup:
            try:
                wait_until((directory / "started").exists, sup, 20)
                if slow:
                    wait_until(site.arrived.is_set, sup, 12)
                else:
                    wait_until((directory / "receipt").exists, sup, 20)
                record = svc.get_run(rid)
                assert record.owner_epoch == 1 and not record.exit_proof
                assert get_process_birth_time(record.pid) == record.process_birth_time
                yield svc, record, site, directory, sup
            finally:
                site.release.set()
                (directory / "exit").touch()
                sup.stdin.close()
                sup.wait(timeout=25)
            assert sup.returncode == 0
        actual = observe(site, trace, rid)
        check_sample(actual, "normal")
        (event,) = logs(directory / "exit.jsonl")
        assert event["verified"] and event["exit_code"] == event["returncode"] == 0
        assert (
            event["supervisor_pid"] == sup.pid
            and event["pid"] == record.pid
            and event["birth"] == record.process_birth_time
        )
        final = svc.get_run(rid)
        if final.owner_epoch == 1:
            assert final.exit_proof.pid == record.pid and final.exit_proof.exit_code == 0
            assert final.exit_proof.observed_at >= event["at"]
        else:
            assert final.exit_proof is None and final.owner_epoch == 2
        REPORT["workers"][case] = {
            "run_id": rid,
            "backend": event,
            "status": final.status.value,
            "epoch": final.owner_epoch,
            "verified": final.exit_proof is not None,
            "db": actual["db"],
            "queue": actual["stats"],
            "factory": sum(e["event"] == "factory" for e in actual["log"]),
            "seed_batches": sum(e["event"] == "seed_batch" for e in actual["log"]),
        }


def evidence(row):
    with ENGINE.connect() as conn:
        events = conn.execute(
            sa.select(run_event)
            .where(run_event.c.execution_id == row["execution_id"])
            .order_by(run_event.c.observed_at, run_event.c.event_key)
        )
        return [
            {
                "source": e.source,
                "key": e.event_key,
                "owner_epoch": e.owner_epoch,
                "occurred_at": e.occurred_at.isoformat(),
                "observed_at": e.observed_at.isoformat(),
                "payload": e.payload,
            }
            for e in events
        ]


def expire_on_other_host(svc, rid):
    def expire(current):
        current.owner_lease_expires_at = svc.store.server_time() - 120
        current.worker_heartbeat_at = svc.store.server_time() - 120

    assert svc.store.transition(rid, expected_statuses=[RunStatus.RUNNING], updater=expire)[1]
    other = WorkerSupervisor(
        svc.store,
        svc.command_queue,
        REGISTRY,
        host_id="other-host",
        remote_dead_grace_seconds=0,
    )
    assert other.reconcile_runs() == 1


def ac10(proc, pending):
    row = begin(proc, "active", "ac10")
    rid = row["control_run_id"]
    cycle("send")
    with worker(row, "ac10") as (svc, record, *_others):
        assert record.terminal_receipt["status"] == "succeeded"
        cycle("after_receipt")
        view = detail(proc, row, "alive_after_receipt")
        assert view["exit_status"] == "UNVERIFIED" and len(view["held"]) == 4
        assert view["delivery_status"] == "complete" and view["acceptance_status"] != "PASSED"
        assert "receipt_conflict" not in view["risks"] and not view["conflicts"]
        blocked(proc, row, "busy_after_receipt", "job_overlap")
        assert get_process_birth_time(record.pid) == record.process_birth_time

        expire_on_other_host(svc, rid)
        assert svc.get_run(rid).status == RunStatus.SUCCEEDED and not svc.get_run(rid).exit_proof
        delayed = pending.enter_context(process("before_reap", "old_read"))
        assert get_process_birth_time(record.pid) == record.process_birth_time

    # 一次核对已读取空库存，在其提交前由第二个派发进程先落下更新的未结算观察。
    with Redis(host="queue", decode_responses=True) as queue:
        store = RedisEventOutboxStore("catalog_list:" + rid, redis_client=queue)
        with process("slow_inventory", "settlement_read") as old:
            event = RuntimeEvent(
                "notification",
                "catalog_notify",
                run_id=rid,
                request_id="P05",
                event_id="notify-p05",
            )
            assert store.stage_events([event])[0] == 1
            cycle("outbox_pending")
            view = detail(proc, row, "verified_pending")
            assert view["exit_status"] == "VERIFIED" and view["inventory"]["outbox"]["pending"] == 1
            assert {v["kind"] for v in view["held"]} == {"queue", "outbox", "sink"}
            assert "outbox.pending" in view["risks"] and view["acceptance_status"] != "PASSED"
            resume(old)
        view = detail(proc, row, "after_delayed_empty")
        assert len(view["held"]) == 3 and view["acceptance_status"] != "PASSED"
        blocked(proc, row, "busy_after_exit", "resource_busy")
        (leased,) = store.claim_events(worker_id="test-delivery", limit=1)
        assert store.ack_event(leased.event.event_id, leased.lease_token)
        # 再把一笔测试写入送入框架的真实待核对集合；Worker 回执仍为零不确定项。
        jobs = RedisLeaseQueue("catalog_list:" + rid, redis_client=queue)
        key = "check-P05"
        assert jobs.enqueue(key, "{}")
        (claim,) = jobs.claim("test-sink")
        assert jobs.record_uncertainty(
            key,
            claim.lease_token,
            UncertaintyRecord(
                run_id=rid,
                request_id=key,
                pipeline_id="catalog.products",
                progress_key="P05",
                table="products",
                chunk_digest="test-write",
                reason="unconfirmed_write",
            ),
        )
        cycle("write_pending")
        unresolved = detail(proc, row, "uncertain_write")
        assert unresolved["inventory"]["queue"]["uncertain"] == 1
        assert "queue.uncertain" in unresolved["risks"] and not unresolved["settled"]
        assert len(unresolved["held"]) == 3 and unresolved["acceptance_status"] != "PASSED"
        blocked(proc, row, "write_not_settled", "resource_busy")
        assert jobs.resolve_uncertainty(key, action="mark_completed")
        routes = deepcopy(ROUTES)
        routes["active_42"]["catalog"]["redis"] = {"host": "control43"}
        cycle("wrong_business_route", routes=routes)
        view = detail(proc, row, "unknown_inventory")
        assert len(view["held"]) == 3 and "queue_binding_mismatch" in view["risks"]
        assert view["inventory"] is None
    with process("parallel_settle", "settlement_read") as old:
        cycle("settled")
        view = detail(proc, row, "settled")
        assert view["acceptance_status"] == "PASSED" and view["settled"] and not view["held"], view
        resume(old)
    assert detail(proc, row, "after_parallel_settle") == view
    resume(delayed)
    pending.close()
    assert detail(proc, row, "after_delayed_unverified") == view
    assert len([e for e in view["events"] if e["source"] == "receipt"]) == 1
    assert view["business"]["committed_count"] == 10 and not view["risks"]
    assert not view["actions"]["stop"]["enabled"]
    for actor in (None, "project", "stage", "other"):
        reply = http(proc, "detail", path="runs/" + row["crawl_run_id"], actor=actor)
        assert reply["status"] == (401 if actor is None else 404)
        REPORT["access"][str(actor)] = reply["status"]
    REPORT["ac10"]["detail"] = view
    REPORT["ac10"]["events"] = evidence(row)
    print("AC10：回执先到时拒绝替代；真实回收仅释放作业槽，业务结算后全部释放", flush=True)
    return row


def stale_release(first, second):
    shared = first["claims"].keys() & second["claims"].keys()
    assert len(shared) == 2
    assert all(second["claims"][k] == first["claims"][k] + 1 for k in shared)
    with ENGINE.begin() as conn:

        def current():
            return {
                k: [r, g]
                for k, r, g in conn.execute(
                    sa.select(
                        resource_claim.c.resource_key,
                        resource_claim.c.crawl_run_id,
                        resource_claim.c.generation,
                    ).where(resource_claim.c.resource_key.in_(shared))
                )
            }

        before = current()
        results = {
            "old_release": release_claims(conn, first["crawl_run_id"], first["claims"]),
            "wrong_generation": release_claims(conn, second["crawl_run_id"], first["claims"]),
            "wrong_holder": release_claims(conn, first["crawl_run_id"], second["claims"]),
        }
        assert not any(results.values()) and current() == before
        REPORT["stale_release"] = {"before": before, "after": current(), "results": results}


def ac11(proc, previous):
    row = begin(proc, "active", "ac11")
    stale_release(previous, row)
    rid = row["control_run_id"]
    cycle("send_lost")
    with worker(row, "ac11", slow=True) as (svc, rec, site, directory, sup):
        assert not rec.terminal_receipt

        expire_on_other_host(svc, rid)
        assert svc.get_run(rid).termination_unverified
        cycle("lost")
        lost = detail(proc, row, "lost")
        assert lost["control_status"] == "failed" and lost["exit_status"] == "UNVERIFIED"
        assert lost["evidence_status"] == "INCOMPLETE" and len(lost["held"]) == 4
        blocked(proc, row, "lost_active", "job_overlap")
        with process("continuous", "live") as loop:
            try:
                wait_until(
                    lambda: detail(proc, row, "resumed")["observed_at"] != lost["observed_at"],
                    loop,
                    6,
                )
                site.release.set()
                wait_until((directory / "receipt").exists, sup, 15)
                late = svc.get_run(rid).terminal_receipt
                assert late["status"] == "succeeded"
                # 先确保启动扫描已经结束，再提前正常轮询的到期时间。
                with ENGINE.begin() as conn:
                    conn.execute(
                        dispatch_outbox.update()
                        .where(dispatch_outbox.c.id == row["intent"])
                        .values(retry_at=sa.text("UTC_TIMESTAMP(6)"))
                    )
                wait_until(
                    lambda: detail(proc, row, "late")["evidence_status"] == "CONFLICT", loop, 8
                )
            finally:
                loop.terminate()
        assert (
            len(
                [
                    c
                    for c in REPORT["steps"]["continuous"]["calls"]
                    if c["event"] == "get_run" and c["run_id"] == rid
                ]
            )
            >= 2
        )
        before = evidence(row)
        _, ok = svc.store.record_worker_terminal(
            rid,
            activation_token=rec.activation_token,
            owner_epoch=1,
            status=RunStatus.SUCCEEDED,
            exit_code=0,
            run_result=late["run_result"],
        )
        assert ok
        cycle("redeliver")
        view = detail(proc, row, "duplicate")
        assert evidence(row) == before
        assert view["control_status"] == "failed" and view["conflicts"] == ["receipt_conflict"]
        assert view["exit_status"] == "UNVERIFIED" and view["delivery_status"] == "complete"
        assert get_process_birth_time(rec.pid) == rec.process_birth_time
    cycle("lost_reaped")
    view = detail(proc, row, "verified_conflict")
    assert view["control_status"] == "failed" and view["exit_status"] == "VERIFIED"
    assert view["acceptance_status"] == "FAILED" and view["evidence_status"] == "CONFLICT"
    assert len(view["held"]) == 3 and not view["settled"]
    blocked(proc, row, "conflict_held", "resource_busy")
    REPORT["ac11"]["detail"] = view
    REPORT["ac11"]["events"] = evidence(row)
    assert sum(e["source"] == "receipt" for e in REPORT["ac11"]["events"]) == 1
    # 同代第二份内容不同的回执也必须保留。注入只走本轮隔离控制库的框架入口。
    with Redis(host="control") as client:
        svc = service(client, row["namespace"])
        changed = late["run_result"] | {"uncertain": 1, "delivery_status": "uncertain"}
        assert svc.store.record_worker_terminal(
            rid,
            activation_token=rec.activation_token,
            owner_epoch=1,
            status=RunStatus.SUCCEEDED,
            exit_code=0,
            run_result=changed,
        )[1]
    cycle("contradiction")
    conflict = detail(proc, row, "different_receipt")
    assert "different_receipts" in conflict["conflicts"] and conflict["control_status"] == "failed"
    assert conflict["acceptance_status"] == "FAILED" and not conflict["settled"]
    assert [
        e["run_result"]["uncertain"] for e in conflict["events"] if e["source"] == "receipt"
    ] == [0, 1]
    REPORT["ac11"]["conflicting_receipts"] = [
        e for e in evidence(row) if e["source"] in ("receipt", "conflict")
    ]
    print("AC11：失联后同代回执补证、重送去重、失败决定与冲突保留", flush=True)


def ac12(proc):
    row = begin(proc, "unknown", "ac12")
    rid = row["control_run_id"]
    cycle("send_takeover")
    with worker(row, "ac12", name="unknown") as (svc, rec, *_others):
        assert rec.terminal_receipt["status"] == "succeeded"
        with process("delayed_epoch1", "old_read") as old:
            current, ok = svc.store.claim_owner(
                rid,
                "sup-next",
                "other-host",
                90,
                activation_token=secrets.token_urlsafe(),
                expected_statuses=[RunStatus.RUNNING],
            )
            assert ok and current.owner_epoch == 2
            cycle("takeover")
            view = detail(proc, row, "epoch2")
            assert view["owner_epoch"] == 2 and view["delivery_status"] == "unknown"
            assert not svc.store.record_worker_terminal(
                rid,
                activation_token=rec.activation_token,
                owner_epoch=1,
                status=RunStatus.SUCCEEDED,
                exit_code=0,
                run_result=rec.terminal_receipt["run_result"],
            )[1]
            resume(old)
        after = detail(proc, row, "epoch1_late")
        assert {k: v for k, v in view.items() if k != "events"} == {
            k: v for k, v in after.items() if k != "events"
        }
        stale = [e for e in evidence(row) if e["source"] == "stale"]
        assert (
            len(stale) == 1
            and stale[0]["owner_epoch"] == 1
            and stale[0]["payload"]["receipt"]["status"] == "succeeded"
        )
    cycle("old_reaped")
    latest = detail(proc, row, "after_old_exit")
    assert (
        latest["owner_epoch"] == 2
        and latest["exit_status"] == "PENDING"
        and len(latest["held"]) == 4
    )
    assert latest["control_status"] == "running" and latest["delivery_status"] == "unknown"
    REPORT["ac12"]["events"] = evidence(row)
    REPORT["ac12"]["old_receipt_accepted"] = False
    print("AC12：新 Owner 隔离旧代实际回执及退出；资源重新分配后旧释放均为零行", flush=True)


def stop_queued(proc):
    row = begin(proc, "pending", "unclaimed")
    rid = row["control_run_id"]
    cycle("send_unclaimed")
    assert detail(proc, row, "unclaimed")["control_status"] == "queued"
    assert stop(proc, row)["status"] == 202
    cycle("request_queued_stop")
    waiting = detail(proc, row, "stopping_unclaimed")
    assert waiting["control_status"] == "stopping" and len(waiting["held"]) == 4
    os.environ["CATALOG_MYSQL_DATABASE"] = schema("pending")
    with TemporaryDirectory() as tmp, serve() as site, Redis(host="control") as client:
        trace = Path(tmp) / "trace.jsonl"
        env = worker_env(site, trace) | {"SC114_SCENARIO": "queued"}
        with subprocess.Popen(
            [sys.executable, "-m", "sc115_worker", row["namespace"], "queued"], env=env
        ) as supervisor:
            assert supervisor.wait(timeout=15) == 0
        svc = service(client, row["namespace"])
        rec = svc.get_run(rid)
        assert rec.status == RunStatus.STOPPED and rec.owner_epoch == 0 and not rec.pid
        assert not rec.exit_proof and rec.activation_stage == "unclaimed"
        assert not logs(trace) and not site.requests and not logs(trace.with_name("backend.jsonl"))
        assert not svc.command_queue.stats().pending
        REPORT["workers"]["unclaimed"] = {
            "supervisor": supervisor.pid,
            "factory": 0,
            "spawn": 0,
            "epoch": 0,
        }
    cycle("after_unclaimed")
    view = detail(proc, row, "stopped_unclaimed")
    assert view["exit_status"] == "NOT_STARTED" and not view["held"]
    assert view["acceptance_status"] == "NOT_APPLICABLE" and not view["actions"]["stop"]["enabled"]
    assert not view["risks"] and view["evidence_status"] == "CONFIRMED"
    assert [e["acceptance_status"] for e in view["events"] if e["source"] == "assessment"][-1] == (
        "NOT_APPLICABLE"
    )
    REPORT["unclaimed"]["events"] = evidence(row)
    replacement = begin(proc, "pending", "replacement")
    assert stop(proc, replacement)["status"] == 202
    cancelled = detail(proc, replacement, "cancelled_before_send")
    assert cancelled["evidence_status"] == "CONFIRMED" and not cancelled["held"]


def changed_identity(proc):
    row = begin(proc, "claim", "identity")
    cycle("send_identity")
    with worker(row, "identity", name="claim") as (svc, rec, *_others):

        def set_birth(value):
            assert svc.store.transition(
                rec.run_id,
                expected_statuses=[RunStatus.RUNNING],
                updater=lambda r: setattr(r, "process_birth_time", value),
            )[1]

        set_birth(rec.process_birth_time + 1)
        cycle("read_other_birth")
        set_birth(rec.process_birth_time)
    cycle("identity_reaped")
    view = detail(proc, row, "process_changed")
    assert view["exit_status"] == "UNVERIFIED" and view["evidence_status"] == "CONFLICT"
    assert "process_identity_changed" in view["conflicts"] and len(view["held"]) == 4
    REPORT["identity"]["events"] = evidence(row)


def main(framework=EXIT_VERSION):
    initialize("SC-115", framework=framework, registry=REGISTRY)
    if framework == EXIT_VERSION:
        assert REPORT["environment"]["strider_commit"] == "e6ca0d8a6103494343df6909f3361c4e25f5555d"
    REPORT.update(observations={}, denials={}, access={})
    ROUTES["claim_42"]["terminal_retention_seconds"] = 1
    ROUTES["active_42"]["catalog"] = {
        "redis": {"host": "queue", "db": 0},
        "mysql": {
            "host": "mysql",
            "database": "catalog",
            "username": "crawler",
            "password": os.environ["CATALOG_MYSQL_PASSWORD"],
        },
    }
    with api() as proc, ExitStack() as pending:
        first = ac10(proc, pending)
    with api() as proc:
        assert detail(proc, first, "api_restart") == REPORT["ac10"]["detail"]
        ac11(proc, first)
        ac12(proc)
        changed_identity(proc)
        stop_queued(proc)
        row = REPORT["identity"]["initial"]
        cycle("past_retention")
        manual = detail(proc, row, "manual")
        assert manual["manual_review"] and len(manual["held"]) == 4
        calls = cycle("manual_restart")
        assert not any(c.get("run_id") == row["control_run_id"] for c in calls)
        assert detail(proc, row, "still_held") == manual
        REPORT["identity"]["events"] = evidence(row)
    REPORT["status"] = "PASS"
    save("result", REPORT)


if __name__ == "__main__":
    from candidate import expected

    main(expected(EXIT_VERSION))
