"""执行行锁内追加证据、推进同代投影并条件释放。此处不访问控制端或业务库。"""

from collections import defaultdict
from datetime import UTC, datetime
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import crawl_run, execution, resource_claim, run_event
from strider_console.profiles import placement_slots
from strider_console.services import diagnostic_summary
from strider_console.services.commits import seal_expired
from strider_console.services.delivery import (
    assess_observation,
    delivery_summaries,
    empty_spider_evidence,
    spider_activity,
)
from strider_console.services.settlement import (
    allows_empty_spider,
    uses_native_task_inventory,
    verify_snapshot_settlement,
)
from strider_console.services.resources import (
    cooperation_slot,
    job_slot,
    locked_claims,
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
            payload = (
                diagnostic_summary.event_payload
                if source in ("assessment", "manual_close") else run_event.c.payload
            )
            rows = self._conn.scalars(
                sa.select(payload)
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

    def _same_assessment(self):
        ev = run_event.c
        return sa.and_(
            ev.execution_id == self.worker.id,
            ev.owner_epoch == self.epoch,
            ev.source == "assessment",
        )

    def saw_other_process(self, current):
        # A → B → A 仍须触发连续性校验，不能只比较最后一条。
        process = run_event.c.payload["inventory", "identity", "process_run_id"].as_string()
        return self.conn.scalar(sa.select(sa.exists().where(
            self._same_assessment(), process != current,
        )))

    def saw_task_queue(self):
        # 同一执行曾有队列痕迹时，不能因换代后键丢失而改判为从未领取。
        ev = run_event.c
        return self.conn.scalar(sa.select(sa.exists().where(
            ev.execution_id == self.worker.id, ev.source == "assessment",
            ev.payload["inventory", "queue", "completed"].as_integer().is_not(None),
            ev.payload["inventory", "before_first_claim"].as_boolean().is_not(True),
        )))

    def allows_empty_spider(self):
        # 同一执行跨代保留反证。老评估没有记录活动范围，不能凭新一轮空读升级。
        ev = run_event.c
        activity = ev.payload["spider_activity"].as_string()
        return not self.conn.scalar(sa.select(sa.exists().where(
            ev.execution_id == self.worker.id, ev.source == "assessment",
            sa.or_(activity.is_(None), activity != "not_observed"),
        )))

    def previous_batches(self):
        return self.conn.scalars(
            sa.select(run_event.c.payload["batch_monitor"]).where(self._same_assessment())
        )

    def add(self, source, payload, at=None):
        if source in ("assessment", "manual_close"):
            payload = diagnostic_summary.summarize(payload)
        if source == "assessment" and not dict.__contains__(self.events, "assessment"):
            if self._assessment_count is None:
                ev = run_event.c
                same = self._same_assessment()
                self._assessment_count = int(
                    self.conn.scalar(sa.select(sa.func.count()).select_from(run_event).where(same))
                    or 0
                )
                self._assessment_last = self.conn.scalar(
                    sa.select(diagnostic_summary.event_payload)
                    .where(same).order_by(ev.event_key.desc()).limit(1)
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
    """本代成员的标记仅由本人或当前投种者的后续结案覆盖。"""
    opened = run_event.alias("review_open")
    closed = run_event.alias("review_close")
    owner = execution.alias("review_owner")
    resolved = sa.exists(
        sa.select(1).select_from(closed.join(owner, owner.c.id == closed.c.execution_id)).where(
            closed.c.crawl_run_id == opened.c.crawl_run_id,
            closed.c.source == "manual_close",
            closed.c.observed_at >= opened.c.observed_at,
            ~owner.c.superseded,
            closed.c.owner_epoch.is_not_distinct_from(owner.c.owner_epoch),
            sa.or_(owner.c.id == opened.c.execution_id, owner.c.role == "seeder"),
        ).correlate(opened)
    )
    return sa.exists(sa.select(1).where(
        opened.c.execution_id == execution_id_col,
        opened.c.owner_epoch.is_not_distinct_from(owner_epoch_col),
        opened.c.source == "manual", ~resolved,
    ))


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
    return bool(conn.scalar(sa.select(open_manual_review_clause(execution_id, owner_epoch))))


def review_state(conn, run_id, leader_id):
    """详情、工单和操作准入均检查全体当前成员，结案事件归属投种者。"""
    ex, ev = execution.c, run_event.c
    opened = sa.exists(sa.select(1).where(
        ex.crawl_run_id == run_id, ~ex.superseded, open_manual_review_clause(ex.id, ex.owner_epoch),
    ))
    closed = sa.exists(sa.select(1).select_from(execution.join(run_event, ev.execution_id == ex.id)).where(
        ex.crawl_run_id == run_id, ~ex.superseded, ex.id == leader_id,
        ev.source == "manual_close", ev.owner_epoch.is_not_distinct_from(ex.owner_epoch),
    ))
    active, resolved = conn.execute(sa.select(opened, closed)).one()
    return active, resolved and not active


def needs_review(conn, worker, retention):
    """只对未解决的终态执行检查保留窗口，过期后保持原占用，转人工核对。"""
    epoch = worker.owner_epoch
    event = run_event.c
    same = sa.and_(event.execution_id == worker.id, event.owner_epoch == epoch)
    if conn.scalar(sa.select(event.id).where(same, event.source == "manual")):
        return has_open_manual_review(conn, worker.id, epoch)
    if is_manual_closed(conn, worker.id, epoch):
        return False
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


def _has_verified_exit(log):
    # 旧版可能在持有租约时已写核验标志。只复用已完成所有权释放的终态观察。
    return any(e.get("exit_identity_verified") and e.get("status") in TERMINAL for e in log.events["control"])


def _exit(log, observation):
    if issue := observation.get("exit_issue"):
        log.conflict(issue)
    if epoch := observation.get("stale_exit_epoch"):
        Archive(log.conn, log.worker, epoch).add("stale", {"exit_seen_from_epoch": log.epoch})
    proof = observation["exit_proof"]
    if proof:
        # Redis Lua 重写回执时会重编码浮点时间。观测时间只记录在事件上，
        # 不能因同一证明的时间精度变化制造第二份退出结果。
        log.add(
            "exit", {k: v for k, v in proof.items() if k != "observed_at"}, proof["observed_at"]
        )
    proofs = log.events["exit"]
    if len(proofs) > 1:
        log.conflict("different_exit_proofs")
    identities = {}
    for event in log.events["control"]:
        for field, value in event["identity"].items():
            if identities.setdefault(field, value) != value:
                log.conflict("process_identity_changed")
        # 终态可能先到，证明稍后才补齐。检查本代每一次明确的退出码，避免按到达顺序裁决。
        code = event.get("exit_code")
        if len(proofs) == 1 and event.get("status") in TERMINAL and code is not None and (
            type(code) is not int or code != proofs[0].get("exit_code")
        ):
            log.conflict("control_exit_mismatch")
    # 旧版可归档未经对象核验的退出码。缺少本次证明时只复用本代已核验的唯一证明。
    if not proof and not _has_verified_exit(log):
        return None
    if any(
        c["reason"] in (
            "process_identity_changed", "different_exit_proofs", "exit_identity_mismatch",
            "invalid_exit_proof", "control_exit_mismatch", "contradictory_exit",
        )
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


def _claim_groups(log, snapshot):
    original = original_claims(log.conn, log.worker.id)
    slots = {job_slot(snapshot["job_id"])}
    dep = snapshot["deployment"]
    if "members" in snapshot and "node" not in dep:
        slots.add(cooperation_slot(dep["id"]))
    if "node" in dep:
        placements = [m["node"] for m in snapshot["members"]] if "members" in snapshot else [dep["node"]]
        for node in placements:
            for s_idx in placement_slots(node):
                slots.add(
                    node_slot(snapshot["project_id"], dep["environment"], dep["pool"], node["id"], s_idx)
                )
    return {
        "compute": {k: g for k, g in original.items() if k in slots},
        "business": {k: g for k, g in original.items() if k not in slots},
    }


def _business_owned(log, snapshot, groups):
    # 计算槽可以先于业务证据释放。首次结算前在同一事务内按统一锁序核对全部业务代次。
    business = groups["business"]
    keys = groups["compute"] | business
    if not business or set(keys) != set(snapshot["resource_keys"]):
        return False
    if any(e["kind"] == "business" and e["released"] == business for e in log.events["release"]):
        return True
    current = locked_claims(log.conn, keys)
    return all(current.get(k) == (log.worker.crawl_run_id, gen) for k, gen in business.items())


def _claims(log, snapshot, verified, settled, reason, *, groups=None):
    if groups is None:
        groups = _claim_groups(log, snapshot)
    run_id = log.worker.crawl_run_id
    for kind, allowed in (("compute", verified), ("business", settled)):
        claims = groups[kind]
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
        and obs["exit_code"] is None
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


def _recovery_enabled(snapshot):
    return not snapshot.get("dry_run") and (snapshot.get("auto_recovery_policy") or {}).get("enabled")


def _recovery_clock(log, snapshot, values):
    """在成员锁内记录本代连续异常。只有状态变化才能产生新的恢复候选。"""
    worker = log.worker
    same_epoch = worker.owner_epoch == log.epoch
    was_unverified = same_epoch and worker.exit_status == "UNVERIFIED"
    unverified = values["exit_status"] == "UNVERIFIED"
    entered = unverified and (not was_unverified or worker.unverified_since is None)
    if entered:
        values["unverified_since"] = NOW
        if was_unverified:
            log.add("recovery_clock", {"source": "first_observation"})
    elif not unverified:
        values["unverified_since"] = None
    if not _recovery_enabled(snapshot):
        return
    failed = values["control_status"] == "failed" and (
        not same_epoch or worker.control_status != "failed"
    )
    conflict = values["evidence_status"] == "CONFLICT" and (
        not same_epoch or worker.evidence_status != "CONFLICT"
    )
    run = crawl_run.c
    if entered or failed or conflict:
        log.conn.execute(
            crawl_run.update().where(run.id == worker.crawl_run_id)
            .values(recovery_failure_at=NOW, recovery_due_at=NOW, recovery_evaluation=None)
        )
    elif not same_epoch and worker.owner_epoch is not None:
        # 退避或外部核验期间换代，即使新代成功也要撤销旧决定，不移动失败窗口。
        log.conn.execute(
            crawl_run.update().where(run.id == worker.crawl_run_id, run.recovery_failure_at.is_not(None))
            .values(recovery_due_at=NOW, recovery_evaluation=None)
        )
    elif was_unverified and not unverified:
        # 迟到证明立即唤醒尚未裁决的候选，不能移动首次失败时间或重开 BLOCKED。
        log.conn.execute(
            crawl_run.update().where(run.id == worker.crawl_run_id, run.recovery_due_at.is_not(None))
            .values(recovery_due_at=NOW)
        )


def record_acceptance(conn, run_id, snapshot, verdict):
    """业务验收可能晚于进程退出，也可能由协作组最后一页证据决定。"""
    statement = crawl_run.update().where(crawl_run.c.id == run_id)
    if verdict == "FAILED" and _recovery_enabled(snapshot):
        statement = statement.where(crawl_run.c.acceptance_status != "FAILED").values(
            recovery_failure_at=NOW, recovery_due_at=NOW, recovery_evaluation=None
        )
    conn.execute(statement.values(acceptance_status=verdict))


def apply_observation(conn, worker, snapshot, result, settlement, times):
    """调用方依次锁定 execution 和 START。旧代只写历史，终态决定不能被迟到观察覆盖。"""
    epoch, status = result["owner_epoch"], result["status"]
    obs = result["observation"]
    log = Archive(conn, worker, epoch)
    prior = worker.control_status if epoch == worker.owner_epoch else None
    if (
        epoch < (worker.owner_epoch or 0)
        or (prior in TERMINAL and status not in TERMINAL)
        or (prior == "stopping" and status in ("queued", "running"))
    ):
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
        and _has_verified_exit(log)
    ):
        # 同一查询在回收前就可能读到恢复的终态。弱读数不重新裁决已归档的
        # 结算，但不同回执、身份或实际退出码仍要留下冲突。
        receipt = obs.get("receipt")
        proof = obs["exit_proof"]
        if (
            not obs.get("invalid_receipt")
            and not obs.get("exit_issue") and not obs.get("stale_exit_epoch")
            and not obs["launch_pending"] and not obs["termination_unverified"]
            and (obs["exit_code"] is None or (type(obs["exit_code"]) is int and obs["exit_code"] == worker.exit_code))
            and (not receipt or receipt in log.events["receipt"])
            and (not proof or {k: v for k, v in proof.items() if k != "observed_at"} in log.events["exit"])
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
            **({"exit_identity_verified": True} if obs.get("exit_identity_verified") else {}),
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
        and all(
            not e.get("termination_unverified") and e["identity"].keys() <= {"host_id", "supervisor_id"}
            for e in log.events["control"]
        )
    ):
        _record_not_started(log, stage, "stopped_before_docker_create")
        return True
    if proof and (obs["launch_pending"] or obs["termination_unverified"]):
        log.conflict("contradictory_exit")
    verified = terminal and proof is not None and not obs["launch_pending"] and not obs["termination_unverified"]
    code = proof["exit_code"] if verified else None
    if receipt and _receipt_conflict(receipt, status, terminal, code):
        log.conflict("receipt_conflict")

    if snapshot.get("spider_kind") == "BatchSpider" and settlement:
        facts = (settlement.get("check") or {}).get("tasks") or {}
        if facts.get("origin"):
            # 同一实例只允许一次开批决定。后续观测不能将已归档的身份换成另一批。
            for previous in log.previous_batches():
                if previous and previous.get("origin") and any(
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
    # 同代旧计划可能晚于创建超时写回，不能据此清除未核实状态并重置等待时钟。
    unverified = (
        terminal or receipt is not None or obs["termination_unverified"]
        or (epoch == worker.owner_epoch and worker.exit_status == "UNVERIFIED")
    )
    values = {
        "control_status": status,
        "activation_stage": stage,
        "owner_epoch": epoch,
        "exit_status": "VERIFIED" if verified else "UNVERIFIED" if unverified else "PENDING",
        "exit_code": code,
        "evidence_status": evidence,
    }
    _recovery_clock(log, snapshot, values)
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


def assess_group(log, workers, snapshot, observations, facts, succeeded):
    """自动对账和人工重核共用同一组成员回执与释放条件。"""
    leader = log.worker
    receipts = {w.id: observations[w.id].get("receipt") for w in workers}
    if set(receipts) != {m["execution_id"] for m in snapshot["members"]}:
        return
    _assess_and_release(
        log, leader, snapshot, receipts[leader.id], facts, [], False,
        group_succeeded=succeeded,
        peer_receipts=[(w, receipts[w.id]) for w in workers if w.id != leader.id],
    )


def _assess_and_release(log, projection, snapshot, receipt, settlement, conflicts, launching,
                        *, group_succeeded=None, peer_receipts=()):
    facts = settlement or {"inventory": None, "check": None, "gaps": ["settlement_unobserved"]}
    inventory = facts["inventory"]
    if isinstance(inventory, dict) and isinstance(inventory.get("identity"), dict):
        ident = inventory["identity"]
        current_proc = ident.get("process_run_id")
        if current_proc and not ident.get("restarted") and log.saw_other_process(current_proc):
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
    groups = _claim_groups(log, snapshot)
    gaps = conflicts + facts["gaps"]
    if (
        compute and uses_native_task_inventory(snapshot) and inventory
        and inventory.get("before_first_claim") and log.saw_task_queue()
    ):
        gaps.append("queue_evidence_lost")
    activity = spider_activity(inventory, facts["check"]) if allows_empty_spider(snapshot) else None
    empty_spider = (
        compute and group_succeeded is None and gaps == ["queue_evidence_lost"]
        and empty_spider_evidence(projection, snapshot, receipt, inventory, facts["check"])
        and activity == "not_observed" and log.allows_empty_spider()
    )
    if (
        compute and group_succeeded is None
        and (empty_spider or len(snapshot["deployment"].get("sink_targets", {})) > 1)
        and not _business_owned(log, snapshot, groups)
    ):
        gaps.append("resource_changed")
        empty_spider = False
    summaries = (
        delivery_summaries(log.conn, snapshot, facts["check"], persist=True, empty_spider=empty_spider)
        if compute else []
    )
    # 无法读取业务库时仍可能有历史摘要，此轮没有待检查的封口读。
    inputs = (facts["check"] or {}).get("inputs", {})
    if summaries and any(seal_expired(source) for source in inputs.values()):
        gaps.append("evidence_scan_incomplete")
    if empty_spider and summaries and all(s["coverage"].get("empty_execution") for s in summaries):
        gaps.remove("queue_evidence_lost")
    assessment, unsettled = assess_observation(
        projection,
        snapshot,
        receipt,
        facts["check"],
        gaps,
        summaries=summaries,
        group_succeeded=group_succeeded,
        peer_receipts=peer_receipts,
        inventory=inventory,
    )
    settled = compute and projection.evidence_status == "CONFIRMED" and not unsettled
    if group_succeeded is not None and settled:
        log.add("cooperation", {"outcome": "settled", "succeeded": group_succeeded})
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
            **({"spider_activity": activity} if activity else {}),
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
    record_acceptance(log.conn, projection.crawl_run_id, snapshot, assessment["acceptance_status"])
    if group_succeeded is not None:
        log.conn.execute(
            execution.update().where(execution.c.id == projection.id).values(alert_due_at=NOW)
        )
    # 协作组必须保留整份占用代次，直到全局证据和业务库存能同时裁决。
    _claims(log, snapshot, compute and (group_succeeded is None or settled), settled, reason, groups=groups)
