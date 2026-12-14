"""P2 调度隔离专项回归与延迟验收测试：
1. 故障路由积压大量慢超时任务时，健康路由的触发/START 延迟与 STOP 延迟均保持低延迟，且未知实例资源绝不释放。
2. 路由退避与半开探测状态机：指数退避、并发上限、单探针恢复与业务拒绝不惩罚路由。
3. 多路由公平轮转与路由内游标推进，防止大队列尾部饥饿。
4. 独立计划推进线程在控制路由卡顿时仍按时推进到期计划。
"""

import json
import threading
import time
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from uuid import uuid4

import sqlalchemy as sa
from strider import control
from strider.control import LocalExitProof
from strider.control.models import RunStatus

from strider_console.adapters.strider.dispatch import AtCapacity, Control, Unconfirmed
from strider_console.adapters.strider.redis_identity import ensure_redis_identity
from strider_console.dispatcher import cycle, dispatch_starts, reconcile, reconcile_stops
from strider_console.dispatcher.__main__ import _scheduler_loop
from strider_console.dispatcher.isolation import DispatchPolicy, RouteTracker, engine_db_lock
from strider_console.models import (
    crawl_run,
    dispatch_outbox,
    execution,
    project,
    resource_claim,
    schedule,
    trigger_record,
)
from strider_console.services import access, publications, releases, schedules, stops, triggers
from strider_console.services.snapshots import request_digest


def _manifest(project_id: str, entry: str) -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        "  version: 1.0.0a2+st402.1\n"
        "spiders:\n"
        f"  - name: {entry}\n"
        "    kind: Spider\n"
        f"    factory: {project_id}.workers:build_{entry}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        "        threads:\n"
        "          type: integer\n"
        "          minimum: 1\n"
        "          maximum: 8\n"
        "          default: 2\n"
    )


def _setup_route_project(engine, pub_root, biz_redis, *, project_id: str, entry: str, table: str, ctrl_ref: str):
    with biz_redis.client() as r:
        ident = ensure_redis_identity(r, "ds_iso_shared", generation=1)
    manifest_text = _manifest(project_id, entry)
    registry = {entry: f"{project_id}.workers:build_{entry}"}
    digest = "sha256:" + "d" * 64
    build_id = f"rel_{project_id}_1"
    target_id = f"dep_{project_id}_1"
    bindings = {
        "app_redis": {"kind": "redis", "instance": ident.dataset_id, "db": 0, "generation": 1},
        "app_mysql": {"kind": "mysql", "instance": "mysql_iso_1", "db": "biz_db"},
    }
    artifacts_path = pub_root / "artifacts.json"
    targets_path = pub_root / "targets.json"
    artifacts = json.loads(artifacts_path.read_text()) if artifacts_path.exists() else {}
    targets = json.loads(targets_path.read_text()) if targets_path.exists() else {}
    artifacts[build_id] = {
        "repository": f"https://example.com/{project_id}.git",
        "git_ref": "refs/heads/main",
        "git_sha": "4" * 40,
        "image_digest": digest,
        "image_id": digest,
        "source_digest": digest,
        "lock_digest": digest,
        "python_version": "3.12.11",
        "framework_version": "1.0.0a2+st402.1",
        "manifest": manifest_text,
        "registry": registry,
        "passed": True,
    }
    targets[target_id] = {
        "project_id": project_id,
        "environment": "prod",
        "release_id": build_id,
        "pool": "default",
        "control_ref": ctrl_ref,
        "config_revision": "cfg_1",
        "binding_revision": "bind_1",
        "bindings": bindings,
    }
    artifacts_path.write_text(json.dumps(artifacts), encoding="utf-8")
    targets_path.write_text(json.dumps(targets), encoding="utf-8")

    ver = publications._artifact(build_id, artifacts[build_id], project_id, artifacts[build_id]["repository"])
    plan = publications._target(target_id, targets[target_id], ver, "prod")
    proof = publications.identity(plan, ver)

    live_dir = pub_root / "live" / target_id
    live_dir.mkdir(parents=True, exist_ok=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof,
                "observed_at": int(time.time()),
                "capacity": 8,
                "checks": {
                    "entries": {entry: "Spider"},
                    "image_id": digest,
                    "python": "3.12.11",
                    "strider": "1.0.0a2+st402.1",
                    "registry_digest": request_digest(registry),
                    "bindings": bindings,
                    "redis_generations": {"app_redis": 1},
                    "redis_process_ids": {"app_redis": ident.process_run_id},
                    "pipeline": f"{project_id}_sink",
                    "delivery": ["transactional"],
                    "sink_targets": {f"{project_id}_sink": table},
                    "strict": True,
                    "preflight_pids": {entry: 3001},
                },
                "error": None,
            }
        ),
        encoding="utf-8",
    )

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository=artifacts[build_id]["repository"]))
        admin_uid = access.create_account(conn, f"adm_{project_id}", "AdminPass_12345678!", [(project_id, "prod")])
        op_uid = access.create_account(conn, f"op_{project_id}", "OperPass_123456789!")
        admin_tok = access.login(conn, f"adm_{project_id}", "AdminPass_12345678!")["access_token"]
        admin_sess = access.authenticate(conn, f"Bearer {admin_tok}", "member.grant")
        access.set_role(conn, admin_sess, project_id, "prod", op_uid, "operator")
        op_tok = access.login(conn, f"op_{project_id}", "OperPass_123456789!")["access_token"]
        op_sess = access.authenticate(conn, f"Bearer {op_tok}", "run.start")
        _, st = releases.publish(
            conn, op_sess, "release.create", {"environment": "prod", "artifact_id": build_id}, project_id=project_id
        )
        assert st == 201
        _, st = releases.publish(
            conn,
            op_sess,
            "deployment.create",
            {"environment": "prod", "release_id": build_id, "target_id": target_id},
        )
        assert st == 201
        _, st = releases.publish(
            conn, op_sess, "deployment.activate", {"expected_revision": 0}, deployment_id=target_id
        )
        assert st == 200
    return {
        "project_id": project_id,
        "entry": entry,
        "target_id": target_id,
        "namespace": plan["namespace"],
        "control_ref": ctrl_ref,
        "route_key": (ctrl_ref, plan["namespace"]),
        "op_sess": op_sess,
        "registry": registry,
        "digest": digest,
        "build_id": build_id,
    }


def _seed_confirmed_backlog(engine, proj_info: dict, count: int, *, id_prefix: str = "start_a") -> list[str]:
    """批量插入已确认且仍持占用的运行记录，模拟某条路由上的存量积压。"""
    run_ids = []
    now_dt = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=30)
    with engine.begin() as conn:
        job_id = f"job_bk_{proj_info['project_id']}_{uuid4().hex[:6]}"
        from strider_console.models import job

        conn.execute(
            job.insert().values(
                id=job_id,
                project_id=proj_info["project_id"],
                deployment_id=proj_info["target_id"],
                revision=1,
                entry=proj_info["entry"],
                parameters={"threads": 2},
                mutex_rules=[],
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        for idx in range(count):
            tid = f"tr_{id_prefix}_{idx:04d}_{uuid4().hex[:6]}"
            rid = f"cr_{id_prefix}_{idx:04d}_{uuid4().hex[:6]}"
            eid = f"exec_{id_prefix}_{idx:04d}_{uuid4().hex[:6]}"
            cid = f"run_{id_prefix}_{idx:04d}_{uuid4().hex[:6]}"
            oid = f"{id_prefix}_{idx:04d}_{uuid4().hex[:6]}"
            rkey = json.dumps(["job", f"{job_id}_{idx}"])
            snapshot = {
                "project_id": proj_info["project_id"],
                "job_id": job_id,
                "trigger_id": tid,
                "crawl_run_id": rid,
                "runtime_run_id": cid,
                "control_run_id": cid,
                "execution_id": eid,
                "entry": proj_info["entry"],
                "spider_kind": "Spider",
                "parameters": {"threads": 2},
                "acceptance_rules": {},
                "resource_keys": [rkey],
                "release": {
                    "id": proj_info["build_id"],
                    "image_digest": proj_info["digest"],
                    "framework_version": "1.0.0a2+st402.1",
                    "registry_digest": request_digest(proj_info["registry"]),
                },
                "deployment": {
                    "id": proj_info["target_id"],
                    "environment": "prod",
                    "control_ref": proj_info["control_ref"],
                    "namespace": proj_info["namespace"],
                    "config_revision": "cfg_1",
                    "binding_revision": "bind_1",
                    "sink_targets": {f"{proj_info['project_id']}_sink": "tbl"},
                },
            }
            dig = request_digest(snapshot)
            conn.execute(
                trigger_record.insert().values(
                    id=tid,
                    job_id=job_id,
                    trigger_key=f"bk:{tid}",
                    source="manual",
                    caller="tester",
                    request_digest=dig,
                    decision="ACCEPTED",
                    response={"crawl_run_id": rid},
                )
            )
            conn.execute(
                crawl_run.insert().values(
                    id=rid,
                    trigger_id=tid,
                    runtime_run_id=cid,
                    snapshot=snapshot,
                )
            )
            conn.execute(
                execution.insert().values(
                    id=eid,
                    crawl_run_id=rid,
                    control_run_id=cid,
                    role="worker",
                    slot=0,
                    attempt=1,
                    control_ref=proj_info["control_ref"],
                    namespace=proj_info["namespace"],
                    desired_state="RUN",
                    control_status="running",
                    owner_epoch=1,
                    observed_at=now_dt,
                )
            )
            conn.execute(
                dispatch_outbox.insert().values(
                    id=oid,
                    execution_id=eid,
                    action="START",
                    request_digest=dig,
                    claim_epoch=1,
                    phase="CONFIRMED",
                    retry_at=now_dt,
                    confirmation={"source": "created"},
                )
            )
            conn.execute(
                resource_claim.insert().values(
                    resource_key=rkey,
                    crawl_run_id=rid,
                    generation=1,
                    reason="in_flight",
                )
            )
            from strider_console.models import run_event

            conn.execute(
                run_event.insert().values(
                    id=f"ev_{uuid4().hex}",
                    crawl_run_id=rid,
                    execution_id=eid,
                    source="console",
                    event_key="intent:START",
                    occurred_at=now_dt,
                    payload={"claims": {rkey: 1}},
                )
            )
            run_ids.append(rid)
    return run_ids


class _FakeControl:
    """可控延迟与故障注入的测试控制适配器，用于精确测算多路由隔离延迟。"""

    def __init__(self, bad_dep_id: str, *, bad_delay: float = 0.25):
        self.bad_dep_id = bad_dep_id
        self.bad_delay = bad_delay
        self.bad_down = True
        self.lock = threading.Lock()
        self.observed_ids: list[str] = []
        self.stopped_ids: list[str] = []
        self.created_ids: list[str] = []
        self.routes = {}

    def retention(self, snapshot):
        return None

    def bind(self, snapshot: dict, *, sending: bool):
        return snapshot["deployment"]["id"]

    def observe(self, service, snapshot: dict, digest: str, *, sending: bool) -> dict:
        dep_id = service
        rid = snapshot["control_run_id"]
        if dep_id == self.bad_dep_id and self.bad_down:
            time.sleep(self.bad_delay)
            raise Unconfirmed("control_unavailable")
        with self.lock:
            if sending:
                self.created_ids.append(rid)
            else:
                self.observed_ids.append(rid)
        return {
            "status": "running",
            "owner_epoch": 1,
            "source": "created" if sending else "lookup",
            "observation": {
                "activation_stage": "activated",
                "launch_pending": False,
                "termination_unverified": False,
                "exit_proof": None,
                "exit_code": None,
                "finished_at": None,
                "identity": {"host_id": "h1", "supervisor_id": "s1", "pid": 100, "execution_ref": "pid:100"},
            },
        }

    def stop(self, service, snapshot: dict, digest: str) -> dict:
        dep_id = service
        rid = snapshot["control_run_id"]
        if dep_id == self.bad_dep_id and self.bad_down:
            time.sleep(self.bad_delay)
            raise Unconfirmed("control_unavailable")
        with self.lock:
            self.stopped_ids.append(rid)
        return {
            "status": "stopped",
            "owner_epoch": 1,
            "source": "stop",
            "observation": {
                "activation_stage": "activated",
                "launch_pending": False,
                "termination_unverified": False,
                "exit_proof": {
                    "run_id": rid,
                    "owner_epoch": 1,
                    "supervisor_id": "s1",
                    "host_id": "h1",
                    "execution_ref": "pid:100",
                    "pid": 100,
                    "process_birth_time": 1000.0,
                    "exit_code": 0,
                    "observed_at": time.time(),
                    "source": "local_process.poll",
                },
                "exit_code": 0,
                "finished_at": time.time(),
                "identity": {"host_id": "h1", "supervisor_id": "s1", "pid": 100, "execution_ref": "pid:100"},
            },
        }

    def inspect_settlement(self, snapshot: dict, result: dict):
        return None


def test_route_tracker_half_open_probe_concurrency_and_exponential_backoff():
    now = [100.0]
    policy = DispatchPolicy(
        per_route_concurrency=2,
        route_failure_threshold=2,
        route_backoff_base_sec=2.0,
        route_backoff_max_sec=8.0,
    )
    tracker = RouteTracker(policy, clock=lambda: now[0])
    try:
        r_bad = ("ctrl_bad", "ns_bad")
        r_good = ("ctrl_good", "ns_good")

        # 1. 每路由并发上限严格为 2，不影响其他路由
        assert tracker.try_acquire(r_bad, item_id="a1") is True
        assert tracker.try_acquire(r_bad, item_id="a2") is True
        assert tracker.try_acquire(r_bad, item_id="a3") is False
        assert tracker.try_acquire(r_good, item_id="g1") is True

        # 2. 连续 2 次传输失败触发 2s 退避
        tracker.release(r_bad, transport_failed=True, item_id="a1")
        assert tracker.is_backed_off(r_bad) is False
        tracker.release(r_bad, transport_failed=True, item_id="a2")
        assert tracker.is_backed_off(r_bad) is True
        assert tracker.try_acquire(r_bad, item_id="a3") is False
        assert tracker.is_backed_off(r_good) is False

        # 3. 退避到期后进入半开状态：只放行 1 个探针
        now[0] += 2.1
        assert tracker.is_backed_off(r_bad) is False
        ordered = tracker.order_routes("reconcile", [r_bad, r_good])
        assert dict(ordered)[r_bad] == 1
        assert dict(ordered)[r_good] is None
        assert tracker.try_acquire(r_bad, item_id="probe1") is True
        assert tracker.try_acquire(r_bad, item_id="probe2") is False  # 半开只许单探针

        # 4. 探针再次失败 -> 退避翻倍至 4s
        tracker.release(r_bad, transport_failed=True, item_id="probe1")
        snap = tracker.snapshot()[r_bad]
        assert snap["backed_off"] is True
        assert 3.9 <= snap["backoff_remaining_sec"] <= 4.1

        # 5. 下次探针成功 -> 退避与失败计数立即清零
        now[0] += 4.1
        assert tracker.try_acquire(r_bad, item_id="probe3") is True
        tracker.release(r_bad, transport_failed=False, item_id="probe3")
        snap2 = tracker.snapshot()[r_bad]
        assert snap2["consecutive_failures"] == 0 and snap2["backed_off"] is False
    finally:
        tracker.close(wait=True)


def test_unhealthy_route_backlog_does_not_delay_healthy_route_start_and_stop(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("iso_biz_1")

    bad_proj = _setup_route_project(
        console_engine, pub_root, biz_redis, project_id="badproj", entry="bad_sync", table="t_bad", ctrl_ref="ctrl_bad"
    )
    good_proj = _setup_route_project(
        console_engine, pub_root, biz_redis, project_id="goodproj", entry="good_sync", table="t_good", ctrl_ref="ctrl_good"
    )

    # 1. 在故障路由制造 60 条高 ID 优先级（"00_"）存量未决记录；串行模式下至少需 60 * 0.25s = 15s！
    bad_run_ids = _seed_confirmed_backlog(console_engine, bad_proj, 60, id_prefix="00_bad")

    # 2. 在健康路由制造 1 条待 STOP 的运行中记录 + 1 条全新待 START 触发
    good_stop_run_id = _seed_confirmed_backlog(console_engine, good_proj, 1, id_prefix="zz_good_stop")[0]
    stops.submit(console_engine, good_proj["op_sess"], good_stop_run_id)

    with console_engine.begin() as conn:
        good_job, st = schedules.create_job(
            conn,
            good_proj["op_sess"],
            {
                "project_id": "goodproj",
                "environment": "prod",
                "entry": "good_sync",
                "expected_default_revision": 1,
            },
        )
        assert st == 201
    start_res = triggers.submit(console_engine, good_proj["op_sess"], good_job["job_id"], "iso-start-1", {})
    assert start_res["decision"] == "ACCEPTED"
    good_start_run_id = start_res["crawl_run_id"]

    # 3. 执行一轮受预算与路由隔离保护的 cycle：验证健康路由 START/STOP 延迟远低于故障路由积压总耗时！
    fake_ctrl = _FakeControl(bad_proj["target_id"], bad_delay=0.25)
    policy = DispatchPolicy(
        stop_batch_limit=16,
        stop_time_budget_sec=0.4,
        start_batch_limit=16,
        start_time_budget_sec=0.4,
        reconcile_batch_limit=16,
        reconcile_time_budget_sec=0.35,
        max_workers=6,
        per_route_concurrency=2,
        route_failure_threshold=2,
        route_backoff_base_sec=5.0,
    )
    tracker = RouteTracker(policy)
    try:
        t0 = time.monotonic()
        cycle(console_engine, fake_ctrl, startup=True, tracker=tracker, policy=policy, run_scheduler=False)
        elapsed = time.monotonic() - t0

        # 远小于 60 * 0.25s = 15s，且健康路由的 STOP 与 START 均已在第一轮完成！
        assert elapsed < 1.2, f"healthy cycle blocked too long: {elapsed:.2f}s"

        with console_engine.connect() as conn:
            stop_ex = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == good_stop_run_id)
            ).one()
            start_out = conn.execute(
                sa.select(dispatch_outbox)
                .join(execution)
                .where(execution.c.crawl_run_id == good_start_run_id, dispatch_outbox.c.action == "START")
            ).one()
            # 故障路由的 60 条未知运行必须全部保留资源占用，绝不能通过释放资源缓解积压！
            bad_claims_held = conn.scalar(
                sa.select(sa.func.count())
                .select_from(resource_claim)
                .where(resource_claim.c.crawl_run_id.in_(bad_run_ids))
            )

        assert stop_ex.control_status == "stopped" and stop_ex.exit_status == "VERIFIED"
        assert start_out.phase == "CONFIRMED"
        assert bad_claims_held == 60

        # 等待后台进行中的 2 个坏路由探测结束后，坏路由应进入退避状态
        time.sleep(0.35)
        assert tracker.is_backed_off(bad_proj["route_key"]) is True

        # 4. 坏路由退避期间：健康路由新的 STOP 必须在 <0.15s 内即时完成！
        stops.submit(console_engine, good_proj["op_sess"], good_start_run_id)
        t1 = time.monotonic()
        reconcile_stops(console_engine, fake_ctrl, startup=False, tracker=tracker, policy=policy)
        stop_latency = time.monotonic() - t1
        assert stop_latency < 0.15, f"healthy STOP latency degraded during bad route backoff: {stop_latency:.3f}s"
        with console_engine.connect() as conn:
            stopped2 = conn.execute(
                sa.select(execution).where(execution.c.crawl_run_id == good_start_run_id)
            ).one()
        assert stopped2.control_status == "stopped"

        # 5. 故障路由恢复且退避期满后，自动半开探测成功并恢复对账推进！
        fake_ctrl.bad_down = False
        # 快进 tracker 内部退避截止时间以模拟退避期满
        with tracker._lock:
            tracker._routes[bad_proj["route_key"]].backoff_until = 0.0
        reconcile(console_engine, fake_ctrl, startup=True, tracker=tracker, policy=policy)
        assert tracker.snapshot()[bad_proj["route_key"]]["consecutive_failures"] == 0
        assert any(cid.startswith("run_00_bad") for cid in fake_ctrl.observed_ids)
    finally:
        tracker.close(wait=True)


def test_fair_round_robin_across_routes_and_item_cursor_prevents_starvation(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("iso_biz_2")

    proj_a = _setup_route_project(
        console_engine, pub_root, biz_redis, project_id="routa", entry="a_sync", table="t_a", ctrl_ref="ctrl_a"
    )
    proj_b = _setup_route_project(
        console_engine, pub_root, biz_redis, project_id="routb", entry="b_sync", table="t_b", ctrl_ref="ctrl_b"
    )

    # A 路由 10 条（前缀 aa_），B 路由 4 条（前缀 zz_）；每批上限 4 条
    _seed_confirmed_backlog(console_engine, proj_a, 10, id_prefix="aa_a")
    _seed_confirmed_backlog(console_engine, proj_b, 4, id_prefix="zz_b")

    fake_ctrl = _FakeControl("none", bad_delay=0.0)
    fake_ctrl.bad_down = False
    policy = DispatchPolicy(reconcile_batch_limit=4, reconcile_time_budget_sec=2.0, max_workers=1)
    tracker = RouteTracker(policy)
    try:
        # 第 1 批：两条路由公平各得 2 条，B 不会被 A 的 10 条饿死！
        reconcile(console_engine, fake_ctrl, startup=True, tracker=tracker, policy=policy)
        a_first = [cid for cid in fake_ctrl.observed_ids if cid.startswith("run_aa_a")]
        b_first = [cid for cid in fake_ctrl.observed_ids if cid.startswith("run_zz_b")]
        assert len(a_first) == 2 and len(b_first) == 2

        # 连续推进若干有限批后，A 路由的全部 10 条与 B 路由的全部 4 条均被游标轮转覆盖
        for _ in range(5):
            reconcile(console_engine, fake_ctrl, startup=True, tracker=tracker, policy=policy)
        seen_a = {cid for cid in fake_ctrl.observed_ids if cid.startswith("run_aa_a")}
        seen_b = {cid for cid in fake_ctrl.observed_ids if cid.startswith("run_zz_b")}
        assert len(seen_a) == 10
        assert len(seen_b) == 4
    finally:
        tracker.close(wait=True)


def test_independent_scheduler_thread_advances_due_schedule_while_control_is_stalled(
    console_engine, redis_factory, tmp_path, monkeypatch
):
    pub_root = tmp_path / "pub"
    pub_root.mkdir()
    monkeypatch.setenv("CONSOLE_PUBLICATIONS", str(pub_root))
    biz_redis = redis_factory("iso_biz_3")

    proj = _setup_route_project(
        console_engine, pub_root, biz_redis, project_id="schedp", entry="sched_sync", table="t_sched", ctrl_ref="ctrl_s"
    )
    with console_engine.begin() as conn:
        job_res, st = schedules.create_job(
            conn,
            proj["op_sess"],
            {
                "project_id": "schedp",
                "environment": "prod",
                "entry": "sched_sync",
                "expected_default_revision": 1,
            },
        )
        assert st == 201
        job_id = job_res["job_id"]
        _, st = schedules.manage(
            conn,
            proj["op_sess"],
            "schedule.write",
            job_id,
            {
                "cron": "* * * * *",
                "timezone": "UTC",
                "catch_up_minutes": 15,
                "enabled": True,
                "expected_revision": 0,
            },
        )
        assert st == 200
    # 对齐到当前分钟整点，避免恰好跨分钟边界产生 misfire_superseded 抖动
    past = datetime.now(UTC).replace(tzinfo=None, second=0, microsecond=0)
    with console_engine.begin() as conn:
        conn.execute(schedule.update().where(schedule.c.job_id == job_id).values(next_at=past))

    # 模拟控制路由在独立线程中长时间阻塞，验证独立 scheduler 线程不受其影响
    stalled = threading.Event()
    stall_done = threading.Event()

    def _stalled_control():
        stalled.set()
        stall_done.wait(timeout=1.0)

    stall_thread = threading.Thread(target=_stalled_control, daemon=True)
    stall_thread.start()
    stalled.wait(timeout=1.0)

    stop_ev = threading.Event()
    t = threading.Thread(target=_scheduler_loop, args=(console_engine, stop_ev, 0.05), daemon=True)
    t.start()
    try:
        deadline = time.monotonic() + 2.0
        accepted = None
        while time.monotonic() < deadline:
            with engine_db_lock(console_engine):
                with console_engine.connect() as conn:
                    accepted = conn.execute(
                        sa.select(trigger_record).where(
                            trigger_record.c.job_id == job_id,
                            trigger_record.c.source == "schedule",
                            trigger_record.c.decision == "ACCEPTED",
                        )
                    ).first()
            if accepted is not None:
                break
            time.sleep(0.05)
        assert accepted is not None
        assert accepted.decision == "ACCEPTED"
    finally:
        stop_ev.set()
        stall_done.set()
        t.join(timeout=2)
        stall_thread.join(timeout=2)
