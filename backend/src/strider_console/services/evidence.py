"""执行行锁内追加证据、推进同代投影并条件释放。此处不访问控制端或业务库。"""

from collections import defaultdict
from datetime import UTC, datetime
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import crawl_run, execution, resource_claim, run_event
from strider_console.profiles import placement_slots
from strider_console.services.delivery import assess_observation, delivery_summaries
from strider_console.services.settlement import verify_snapshot_settlement
from strider_console.services.resources import (
    job_slot,
    node_slot,
    original_claims,
    release_claims,
    unstarted_claims,
)
from strider_console.services.stops import TERMINAL

NOW = sa.text("UTC_TIMESTAMP(6)")
STAGES = ("unclaimed", "claimed", "spawned", "activated")


class _LazySourceEvents(dict):
    """按事件 source 懒加载同代历史，避免每次对账全量扫描全部历史 payload。"""

    def __init__(self, conn, execution_id, epoch):
        super().__init__()
        self._conn = conn
        self._execution_id = execution_id
        self._epoch = epoch

    def __getitem__(self, source):
        if not super().__contains__(source):
            rows = self._conn.scalars(
                sa.select(run_event.c.payload)
                .where(
                    run_event.c.execution_id == self._execution_id,
                    run_event.c.owner_epoch == self._epoch,
                    run_event.c.source == source,
                )
                .order_by(run_event.c.event_key)
            ).all()
            super().__setitem__(source, list(rows))
        return super().__getitem__(source)


class Archive:
    """每次应用按 source 按需读锁内历史；assessment 仅查末条与计数，不扫描整段历史。"""

    def __init__(self, conn, worker, epoch):
        self.conn, self.worker, self.epoch = conn, worker, epoch
        self.events = _LazySourceEvents(conn, worker.id, epoch)
        self._assessment_count = None
        self._assessment_last = None

    def _next_event_key(self, source: str, seq: int) -> str:
        return (
            (f"{self.worker.id}:" if self.worker.role == "consumer" else "")
            + (f"{self.worker.attempt}:" if self.worker.attempt > 1 else "")
            + f"{self.epoch}:{source}:{seq:08d}"
        )

    def add(self, source, payload, at=None):
        if source == "assessment" and not dict.__contains__(self.events, "assessment"):
            if self._assessment_count is None:
                ev = run_event.c
                same = sa.and_(
                    ev.execution_id == self.worker.id,
                    ev.owner_epoch == self.epoch,
                    ev.source == "assessment",
                )
                self._assessment_count = int(
                    self.conn.scalar(sa.select(sa.func.count()).select_from(run_event).where(same))
                    or 0
                )
                self._assessment_last = self.conn.scalar(
                    sa.select(ev.payload).where(same).order_by(ev.event_key.desc()).limit(1)
                )
            if self._assessment_count > 0 and self._assessment_last == payload:
                return
            seq = self._assessment_count
            occurred = NOW
            if type(at) in (int, float) and 0 < at < 253402300799:
                occurred = datetime.fromtimestamp(at, UTC).replace(tzinfo=None)
            self.conn.execute(
                run_event.insert().values(
                    id=f"ev_{uuid4().hex}",
                    crawl_run_id=self.worker.crawl_run_id,
                    execution_id=self.worker.id,
                    source=source,
                    owner_epoch=self.epoch,
                    event_key=self._next_event_key(source, seq),
                    occurred_at=occurred,
                    payload=payload,
                )
            )
            self._assessment_count += 1
            self._assessment_last = payload
            return

        events = self.events[source]
        # 结算读数可以从未知恢复到之前的值，须保留这一变化。
        if payload in (events[-1:] if source == "assessment" else events):
            return
        occurred = NOW
        if type(at) in (int, float) and 0 < at < 253402300799:
            occurred = datetime.fromtimestamp(at, UTC).replace(tzinfo=None)
        self.conn.execute(
            run_event.insert().values(
                id=f"ev_{uuid4().hex}",
                crawl_run_id=self.worker.crawl_run_id,
                execution_id=self.worker.id,
                source=source,
                owner_epoch=self.epoch,
                event_key=self._next_event_key(source, len(events)),
                occurred_at=occurred,
                payload=payload,
            )
        )
        events.append(payload)
        if source == "assessment":
            self._assessment_count = len(events)
            self._assessment_last = payload

    def conflict(self, reason):
        self.add("conflict", {"reason": reason})


def open_manual_review_clause(execution_id_col, owner_epoch_col):
    """存在同代 manual 事件且尚未追加同代 manual_close 结案事件。"""
    ev = run_event.c
    opened = sa.exists(
        sa.select(1).where(
            ev.execution_id == execution_id_col,
            ev.owner_epoch == owner_epoch_col,
            ev.source == "manual",
        )
    )
    closed = sa.exists(
        sa.select(1).where(
            ev.execution_id == execution_id_col,
            ev.owner_epoch == owner_epoch_col,
            ev.source == "manual_close",
        )
    )
    return sa.and_(opened, ~closed)


def is_manual_closed(conn, execution_id, owner_epoch) -> bool:
    event = run_event.c
    return bool(
        conn.scalar(
            sa.select(event.id).where(
                event.execution_id == execution_id,
                event.owner_epoch == owner_epoch,
                event.source == "manual_close",
            ).limit(1)
        )
    )


def has_open_manual_review(conn, execution_id, owner_epoch) -> bool:
    event = run_event.c
    same = sa.and_(event.execution_id == execution_id, event.owner_epoch == owner_epoch)
    opened = bool(conn.scalar(sa.select(event.id).where(same, event.source == "manual").limit(1)))
    if not opened:
        return False
    return not is_manual_closed(conn, execution_id, owner_epoch)


def needs_review(conn, worker, retention):
    """只对未解决的终态执行检查保留窗口，过期后保持原占用，转人工核对。"""
    epoch = worker.owner_epoch
    event = run_event.c
    same = sa.and_(event.execution_id == worker.id, event.owner_epoch == epoch)
    if is_manual_closed(conn, worker.id, epoch):
        return False
    if conn.scalar(sa.select(event.id).where(same, event.source == "manual")):
        return True
    if retention is None:
        return False
    age = conn.scalar(
        sa.select(
            sa.func.timestampdiff(sa.text("SECOND"), sa.func.min(event.occurred_at), NOW)
        ).where(same, event.source == "control", event.payload["status"].as_string().in_(TERMINAL))
    )
    if age is None or age < retention:
        return False
    Archive(conn, worker, epoch).add(
        "manual",
        {
            "reason": "retention_elapsed",
            "terminal_retention_seconds": retention,
        },
    )
    return True


def _receipt(log, observation):
    receipt = observation.get("receipt")
    if observation.get("invalid_receipt"):
        log.conflict("receipt_identity_mismatch")
    if receipt:
        if receipt["owner_epoch"] < log.epoch:
            old = Archive(log.conn, log.worker, receipt["owner_epoch"])
            old.add("stale", {"receipt": receipt}, observation.get("receipt_at"))
        else:
            log.add("receipt", receipt, observation["receipt_at"])
    receipts = log.events["receipt"]
    # 无 RunResult 的退出摘要不能遮住迟到的真实交付回执。
    full = [r for r in receipts if r["run_result"] is not None]
    if len(full) > 1 or len({(r["status"], r["exit_code"]) for r in receipts}) > 1:
        log.conflict("different_receipts")
    return (full or receipts or [None])[0]


def _exit(log, observation):
    proof = observation["exit_proof"]
    if proof:
        # Redis Lua 重写回执时会重编码浮点时间。观测时间只记录在事件上，
        # 不能因同一证明的时间精度变化制造第二份退出结果。
        log.add(
            "exit", {k: v for k, v in proof.items() if k != "observed_at"}, proof["observed_at"]
        )
    identities = {}
    for event in log.events["control"]:
        for field, value in event["identity"].items():
            if identities.setdefault(field, value) != value:
                log.conflict("process_identity_changed")
    proofs = log.events["exit"]
    if len(proofs) > 1:
        log.conflict("different_exit_proofs")
    if any(
        c["reason"] in ("process_identity_changed", "different_exit_proofs")
        for c in log.events["conflict"]
    ):
        return None
    return proofs[0] if proofs else None


def _receipt_conflict(receipt, status, terminal, code):
    if terminal and receipt["status"] != status:
        return True
    if code is not None and receipt["exit_code"] != code:
        return True
    result = receipt["run_result"] or {}
    execution_status = result.get("execution_status")
    if execution_status is None or execution_status == receipt["status"]:
        return False
    # worker_entry 在执行完成后还检查交付；未交付时会主动以 failed / 1 退出。
    delivery = result.get("delivery_status")
    return not (
        execution_status == "succeeded"
        and receipt["status"] == "failed"
        and receipt["exit_code"] == 1
        and (delivery not in (None, "complete") or result.get("pending_events"))
    )


def _claims(log, snapshot, verified, settled, reason):
    original = original_claims(log.conn, log.worker.id)
    slots = {job_slot(snapshot["job_id"])}
    dep = snapshot["deployment"]
    if "node" in dep:
        placements = [m["node"] for m in snapshot["members"]] if "members" in snapshot else [dep["node"]]
        for node in placements:
            for s_idx in placement_slots(node):
                slots.add(
                    node_slot(snapshot["project_id"], dep["environment"], dep["pool"], node["id"], s_idx)
                )
    run_id = log.worker.crawl_run_id
    for kind, allowed in (("compute", verified), ("business", settled)):
        claims = {k: g for k, g in original.items() if (k in slots) == (kind == "compute")}
        if allowed:
            released = release_claims(log.conn, run_id, claims)
            if released:
                log.add(
                    "release",
                    {
                        "kind": kind,
                        "reason": "verified_exit" if kind == "compute" else "settled",
                        "released": released,
                    },
                )
        else:
            # 按原代次写保留原因，迟到观察不能污染后继运行。
            for key, generation in sorted(claims.items()):
                log.conn.execute(
                    resource_claim.update()
                    .where(
                        resource_claim.c.resource_key == key,
                        resource_claim.c.crawl_run_id == run_id,
                        resource_claim.c.generation == generation,
                        resource_claim.c.reason != reason,
                    )
                    .values(reason=reason)
                )


def _never_claimed(log, status, stage, obs):
    # 原子 unowned stop 已封住后续 START。只凭缺少 PID 或缺少回执不够。
    return (
        status == "stopped"
        and log.epoch == 0
        and stage == "unclaimed"
        and not obs["identity"]
        and not obs["launch_pending"]
        and not obs["termination_unverified"]
        and not log.events["exit"]
        and not log.events["receipt"]
        and not log.events["conflict"]
        and not any(e["identity"] for e in log.events["control"])
    )


def _record_not_started(log, stage, reason):
    conn, worker = log.conn, log.worker
    conn.execute(
        execution.update()
        .where(execution.c.id == worker.id)
        .values(
            control_status="stopped",
            owner_epoch=log.epoch,
            activation_stage=stage,
            observed_at=NOW,
            observation_failed_at=None,
            alert_due_at=NOW,
            evidence_status="CONFIRMED",
            exit_status="NOT_STARTED",
        )
    )
    if worker.role in ("consumer", "seeder"):
        return
    conn.execute(
        crawl_run.update()
        .where(crawl_run.c.id == worker.crawl_run_id)
        .values(acceptance_status="UNKNOWN" if worker.recovery else "NOT_APPLICABLE")
    )
    # 结束排队阶段的评估，详情不再沿用等待退出与交付时的缺证据提示。
    log.add("assessment", {"acceptance_status": "UNKNOWN" if worker.recovery else "NOT_APPLICABLE", "risks": []})
    released = release_claims(conn, worker.crawl_run_id, unstarted_claims(conn, worker))
    if released:
        log.add("release", {"kind": "all", "reason": reason, "released": released})


def apply_observation(conn, worker, snapshot, result, settlement, times):
    """调用方依次锁定 execution 和 START。旧代只写历史，终态决定不能被迟到观察覆盖。"""
    epoch, status = result["owner_epoch"], result["status"]
    obs = result["observation"]
    log = Archive(conn, worker, epoch)
    prior = worker.control_status if epoch == worker.owner_epoch else None
    if epoch < (worker.owner_epoch or 0) or (prior in TERMINAL and status not in TERMINAL):
        log.add(
            "stale",
            {"status": status, "receipt": obs.get("receipt"), "exit_proof": obs["exit_proof"]},
        )
        return False

    if (
        prior in TERMINAL
        and status == prior
        and worker.exit_status == "VERIFIED"
        and settlement is None
    ):
        # 同一查询在回收前就可能读到恢复的终态。弱读数不重新裁决已归档的
        # 结算，但不同回执、身份或实际退出码仍要留下冲突。
        receipt = obs.get("receipt")
        proof = obs["exit_proof"]
        if (
            not obs.get("invalid_receipt")
            and (not receipt or receipt in log.events["receipt"])
            and (not proof or proof["exit_code"] == worker.exit_code)
            and any(e["identity"] == obs["identity"] for e in log.events["control"])
        ):
            return False

    stage = obs["activation_stage"]
    if (
        prior
        and worker.activation_stage
        and STAGES.index(stage) < STAGES.index(worker.activation_stage)
    ):
        stage = worker.activation_stage
    log.add(
        "control",
        {
            "status": status,
            "activation_stage": stage,
            "identity": obs["identity"],
            **({"planned_ref": obs["planned_ref"]} if "planned_ref" in obs else {}),
            **({"creation_cancelled": True} if obs.get("creation_cancelled") else {}),
            **({"seeds": obs["seeds"]} if "seeds" in obs else {}),
            "exit_code": obs["exit_code"],
            "launch_pending": obs["launch_pending"],
            "termination_unverified": obs["termination_unverified"],
        },
        obs["finished_at"],
    )
    if prior in TERMINAL and status != prior:
        log.conflict("different_control_decisions")
        status = prior
    terminal = status in TERMINAL
    receipt = _receipt(log, obs)
    proof = _exit(log, obs)
    if _never_claimed(log, status, stage, obs):
        _record_not_started(log, stage, "stopped_before_claim")
        return True
    if (
        snapshot["deployment"].get("node")
        and obs.get("creation_cancelled")
        and stage == "spawned"
        and not (log.events["conflict"] or log.events["exit"] or log.events["receipt"])
        and all(e["identity"].keys() <= {"host_id", "supervisor_id"} for e in log.events["control"])
    ):
        _record_not_started(log, stage, "stopped_before_docker_create")
        return True
    if proof and (obs["launch_pending"] or obs["termination_unverified"]):
        log.conflict("contradictory_exit")
    verified = proof is not None and not obs["launch_pending"] and not obs["termination_unverified"]
    code = proof["exit_code"] if verified else None
    if verified and obs["exit_code"] is not None and obs["exit_code"] != code:
        log.conflict("control_exit_mismatch")
    if receipt and _receipt_conflict(receipt, status, terminal, code):
        log.conflict("receipt_conflict")

    if snapshot.get("spider_kind") == "BatchSpider" and settlement:
        facts = (settlement.get("check") or {}).get("tasks") or {}
        if facts.get("origin"):
            # 同一实例只允许一次开批决定。后续观测不能将已归档的身份换成另一批。
            for event in log.events["assessment"]:
                previous = event.get("batch_monitor") or {}
                if previous.get("origin") and any(
                    previous.get(key) != facts.get(key)
                    for key in ("origin", "batch_id", "batch_epoch")
                ):
                    log.conflict("different_batch")
                    break
    adapter = verify_snapshot_settlement(snapshot)
    needs_run_result = True if adapter is None else adapter.requires_run_result
    conflicts = [event["reason"] for event in log.events["conflict"]]
    if conflicts:
        evidence = "CONFLICT"
    elif not terminal:
        evidence = "PENDING"
    elif not verified or not receipt or (needs_run_result and not receipt["run_result"]):
        evidence = "INCOMPLETE"
    else:
        evidence = "CONFIRMED"
    values = {
        "control_status": status,
        "activation_stage": stage,
        "owner_epoch": epoch,
        "exit_status": "VERIFIED"
        if verified
        else "UNVERIFIED"
        if terminal or receipt
        else "PENDING",
        "exit_code": code,
        "evidence_status": evidence,
    }
    if verified and worker.exit_verified_at is None:
        # 仅在首次核实物理退出时固化时间戳；后续终态对账只刷新 observed_at 新鲜度，不重置未结算等待时长。
        values["exit_verified_at"] = NOW
    conn.execute(
        execution.update()
        .where(execution.c.id == worker.id)
        .values(**values, **times, alert_due_at=NOW)
    )
    if "cooperation" in snapshot:
        return True
    projection = conn.execute(sa.select(execution).where(execution.c.id == worker.id)).one()
    _assess_and_release(
        log, projection, snapshot, receipt, settlement, conflicts, obs["launch_pending"]
    )
    return True


def _assess_and_release(log, projection, snapshot, receipt, settlement, conflicts, launching,
                        *, group_succeeded=None):
    facts = settlement or {"inventory": None, "check": None, "gaps": ["settlement_unobserved"]}
    inventory = facts["inventory"]
    if isinstance(inventory, dict) and isinstance(inventory.get("identity"), dict):
        ident = inventory["identity"]
        current_proc = ident.get("process_run_id")
        if current_proc and not ident.get("restarted"):
            prior_procs = {
                ((ev.get("inventory") or {}).get("identity") or {}).get("process_run_id")
                for ev in log.events["assessment"]
            } - {None}
            if any(proc != current_proc for proc in prior_procs):
                inventory = {**inventory, "identity": {**ident, "restarted": True}}
    compute = projection.control_status in TERMINAL and projection.exit_status == "VERIFIED"
    if (
        compute
        and isinstance(facts.get("checkpoint"), dict)
        and projection.owner_epoch is not None
        and projection.owner_epoch >= 1
    ):
        cp_report = facts["checkpoint"]
        if cp_report.get("state") in ("COMMITTED", "INVALID", "MISSING"):
            from strider_console.services import checkpoints

            cp_meta = checkpoints.record_execution_checkpoint(
                log.conn,
                crawl_run_id=projection.crawl_run_id,
                execution_id=projection.id,
                attempt=projection.attempt,
                owner_epoch=int(projection.owner_epoch),
                mode="file_cursor",
                report=cp_report,
            )
            log.add("checkpoint", cp_meta)
    summaries = (
        delivery_summaries(log.conn, snapshot, facts["check"], persist=True) if compute else []
    )
    assessment, unsettled = assess_observation(
        projection,
        snapshot,
        receipt,
        facts["check"],
        conflicts + facts["gaps"],
        summaries=summaries,
        group_succeeded=group_succeeded,
        inventory=inventory,
    )
    settled = compute and projection.evidence_status == "CONFIRMED" and not unsettled
    if conflicts:
        reason = "evidence_conflict"
    elif launching:
        reason = "launch_pending"
    elif not compute:
        reason = (
            "exit_unverified" if projection.control_status in TERMINAL or receipt else "in_flight"
        )
    else:
        reason = unsettled[0] if unsettled else "settled"

    log.add(
        "assessment",
        {
            "delivery_status": assessment["delivery_status"],
            "run_result": assessment["run_result"],
            "acceptance_status": assessment["acceptance_status"],
            "risks": assessment["risks"],
            "conflicts": conflicts,
            "inventory": inventory,
            **({"task_monitor": assessment["task_monitor"]} if "task_monitor" in assessment else {}),
            **({"batch_monitor": assessment["batch_monitor"]} if "batch_monitor" in assessment else {}),
            **(
                {"artifact_verdicts": assessment["artifact_verdicts"]}
                if "artifact_verdicts" in assessment
                else {}
            ),
            **(
                {"delivery_revisions": {s["sink_id"]: s["revision"] for s in summaries}}
                if summaries
                else {}
            ),
            "settled": settled,
        },
    )
    log.conn.execute(
        crawl_run.update()
        .where(crawl_run.c.id == projection.crawl_run_id)
        .values(acceptance_status=assessment["acceptance_status"])
    )
    if group_succeeded is not None:
        log.conn.execute(
            execution.update().where(execution.c.id == projection.id).values(alert_due_at=NOW)
        )
    # 协作组必须保留整份占用代次，直到全局证据和业务库存能同时裁决。
    _claims(log, snapshot, compute and (group_succeeded is None or settled), settled, reason)
