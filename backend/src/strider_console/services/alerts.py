"""只消费平台已存事实。状态跃迁和待送通知一起提交，HTTP 不占用事务。"""

import http.client
import json
import logging
import threading
from datetime import timedelta
from urllib.parse import urlsplit
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.models import alert_notification, alert_state, crawl_run, execution, run_event
from strider_console.services.resources import job_slot, original_claims
from strider_console.services.stops import TERMINAL

log = logging.getLogger(__name__)
NOW = sa.func.utc_timestamp(6)
START_TIMEOUT = timedelta(seconds=60)


def _verdicts(conn, worker, acceptance):
    # 无新结论时不恢复旧告警。例如排队中的重试不能证明上次故障已修复。
    verdicts = {}
    due = None
    if (
        worker.desired_state == "RUN"
        and worker.exit_status != "NOT_STARTED"
        and worker.control_status not in TERMINAL
        and worker.activation_stage != "activated"
    ):
        deadline = worker.created_at + START_TIMEOUT
        if worker.checked_at < deadline:
            due = deadline
        else:
            verdicts["start_overdue"] = True
    else:
        verdicts["start_overdue"] = False

    if worker.control_status == "failed":
        verdicts["run_failed"] = True
    if worker.exit_status in ("UNVERIFIED", "VERIFIED"):
        verdicts["exit_unverified"] = worker.exit_status == "UNVERIFIED"
    if worker.control_status == "succeeded" and worker.exit_status == "VERIFIED":
        verdicts["run_failed"] = False
        if acceptance in ("FAILED", "UNKNOWN", "PASSED"):
            verdicts["delivery_abnormal"] = acceptance != "PASSED"
    elif worker.exit_status == "VERIFIED" and worker.control_status in ("failed", "stopped"):
        # 控制失败不等于写入失败；只在同代回执另有明确异常时同时报告交付。
        delivery = conn.scalar(
            sa.select(run_event.c.payload["delivery_status"].as_string())
            .where(
                run_event.c.execution_id == worker.id,
                run_event.c.owner_epoch == worker.owner_epoch,
                run_event.c.source == "assessment",
            )
            .order_by(run_event.c.event_key.desc())
            .limit(1)
        )
        if delivery in ("failed", "partial_failure", "uncertain", "incomplete"):
            verdicts["delivery_abnormal"] = True
    return verdicts, due


def _record(conn, worker, run, verdicts):
    key = {"job_id": run.snapshot["job_id"], "environment": run.environment}
    owner = run.snapshot["execution_id"] if "members" in run.snapshot else worker.id
    generation = original_claims(conn, owner)[job_slot(key["job_id"])]
    stmt = insert(alert_state).values(**key, conditions={})
    conn.execute(stmt.on_duplicate_key_update(job_id=key["job_id"]))
    conditions = conn.scalar(sa.select(alert_state.c.conditions).filter_by(**key).with_for_update())
    changed = False
    for reason, active in verdicts.items():
        previous = conditions.get(reason, {"generation": 0, "active": False})
        # 释放计算槽后旧运行仍可补交付证据，不能覆盖更新一代的结论。
        if generation < previous["generation"]:
            continue
        if generation == previous["generation"] and active == previous["active"]:
            continue
        conditions[reason] = {"generation": generation, "active": active}
        changed = True
        if previous["active"] == active:
            continue
        payload = {
            **key,
            "project_id": run.project_id,
            "reason": reason,
            "transition": "firing" if active else "resolved",
            "event_id": uuid4().hex,
            "crawl_run_id": run.id,
            "execution_id": worker.id,
            "owner_epoch": worker.owner_epoch,
            "job_generation": generation,
            "control_status": worker.control_status,
            "exit_status": worker.exit_status,
            "acceptance_status": run.acceptance_status,
            "checked_at": worker.checked_at.isoformat() + "Z",
        }
        conn.execute(alert_notification.insert().values(**key, reason=reason, payload=payload))
    if changed:
        conn.execute(alert_state.update().filter_by(**key).values(conditions=conditions))


def scan(engine, limit=32):
    ex = execution.c
    for _ in range(limit):
        with engine.begin() as conn:
            worker = conn.execute(
                sa.select(execution, NOW.label("checked_at"))
                .where(ex.alert_due_at <= NOW)
                .order_by(ex.alert_due_at, ex.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            ).one_or_none()
            if worker is None:
                break
            others = []
            if worker.role in ("seeder", "consumer"):
                # 同组告警必须基于同一份锁内读数。其他扫描器或派发器持锁时保留到期标记。
                others = conn.execute(
                    sa.select(execution, sa.literal(worker.checked_at).label("checked_at"))
                    .where(ex.crawl_run_id == worker.crawl_run_id, ex.id != worker.id)
                    .order_by(ex.id).with_for_update(skip_locked=True)
                ).all()
            run = conn.execute(
                sa.select(crawl_run).where(crawl_run.c.id == worker.crawl_run_id)
            ).one()
            verdicts, due = _verdicts(conn, worker, run.acceptance_status)
            if "members" in run.snapshot:
                if len(others) + 1 != len(run.snapshot["members"]):
                    break
                # 一个正常成员不能解除同组尚未核实的故障。
                peers = [_verdicts(conn, w, run.acceptance_status)[0] for w in others]
                verdicts = {
                    reason: active for reason, active in verdicts.items()
                    if active or all(peer.get(reason) is False for peer in peers)
                }
            if verdicts:
                _record(conn, worker, run, verdicts)
            conn.execute(execution.update().where(ex.id == worker.id).values(alert_due_at=due))


def _claim(engine):
    notice = alert_notification.c
    older = alert_notification.alias().c
    # 同一原因的恢复必须等先前故障收到 2xx。其他作业和原因仍可前进。
    pending = (
        sa.select(older.id)
        .where(
            older.job_id == notice.job_id,
            older.environment == notice.environment,
            older.reason == notice.reason,
            older.sent_at.is_(None),
            older.id < notice.id,
        )
        .exists()
    )
    with engine.begin() as conn:
        row = conn.execute(
            sa.select(alert_notification)
            .where(notice.sent_at.is_(None), notice.retry_at <= NOW, ~pending)
            .order_by(notice.retry_at, notice.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if row:
            conn.execute(
                alert_notification.update()
                .where(notice.id == row.id)
                .values(attempts=row.attempts + 1, retry_at=NOW + sa.text("INTERVAL 30 SECOND"))
            )
        return row


class Webhook:
    def __init__(self, url):
        target = urlsplit(url)
        if target.scheme == "https" and target.hostname:
            self.connection = http.client.HTTPSConnection
        elif target.scheme == "http" and target.hostname in ("127.0.0.1", "::1"):
            self.connection = http.client.HTTPConnection
        else:
            raise ValueError("告警 Webhook 需要 HTTPS（本机回环可用 HTTP）")
        if target.username is not None or target.fragment:
            raise ValueError("告警 Webhook 不接受用户信息或片段")
        self.host, self.port = target.hostname, target.port
        self.path = target.path or "/"
        if target.query:
            self.path += "?" + target.query

    def send(self, payload):
        client = self.connection(self.host, self.port, timeout=2)
        try:
            client.request(
                "POST",
                self.path,
                json.dumps(payload).encode(),
                {"Content-Type": "application/json", "Idempotency-Key": payload["event_id"]},
            )
            with client.getresponse() as response:
                return 200 <= response.status < 300
        except (OSError, http.client.HTTPException):
            return False
        finally:
            client.close()

    def deliver(self, engine, limit=8):
        for _ in range(limit):
            row = _claim(engine)
            if row is None:
                break
            if not self.send(row.payload):
                log.warning("告警通知等待重试：%s", row.payload["event_id"])
                continue
            with engine.begin() as conn:
                conn.execute(
                    alert_notification.update()
                    .filter_by(id=row.id, attempts=row.attempts + 1)
                    .values(sent_at=NOW)
                )


def monitor(engine, hook: Webhook, stop: threading.Event):
    while not stop.is_set():
        try:
            scan(engine)
            hook.deliver(engine)
        except sa.exc.SQLAlchemyError as exc:
            log.error("告警存储暂不可用：%s", type(exc).__name__)
        stop.wait(1)
