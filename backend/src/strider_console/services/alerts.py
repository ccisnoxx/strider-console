"""只消费平台已存事实。状态跃迁和待送通知一起提交，HTTP 不占用事务。"""

import http.client
import json
import logging
import threading
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert

from strider_console.dispatcher.isolation import engine_db_lock
from strider_console.models import alert_notification, alert_state, crawl_run, execution, run_event
from strider_console.services.resources import job_slot, original_claims
from strider_console.services.stops import TERMINAL

log = logging.getLogger(__name__)
NOW = sa.func.utc_timestamp(6)
START_TIMEOUT = timedelta(seconds=60)
DEFAULT_AM_RESYNC_INTERVAL_SEC = 60.0
DEFAULT_AM_ALERT_TTL_SEC = 240.0
DEFAULT_AM_RESOLVED_WINDOW_SEC = 180.0


def _iso_utc(dt: datetime) -> str:
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt.isoformat() + "Z"


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        return parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed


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
        checked_at = worker.checked_at.isoformat() + "Z"
        was_active = bool(previous.get("active", False))
        if active:
            starts_at = (
                previous.get("starts_at")
                if was_active and isinstance(previous.get("starts_at"), str)
                else checked_at
            )
            resolved_at = None
        else:
            starts_at = (
                previous.get("starts_at")
                if isinstance(previous.get("starts_at"), str)
                else checked_at
            )
            resolved_at = (
                checked_at
                if was_active
                else (previous.get("resolved_at") if isinstance(previous.get("resolved_at"), str) else None)
            )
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
            "checked_at": checked_at,
            "starts_at": starts_at,
            **({"resolved_at": resolved_at} if resolved_at is not None else {}),
        }
        entry = {
            "generation": generation,
            "active": active,
            "starts_at": starts_at,
            "resolved_at": resolved_at,
            "payload": payload,
        }
        conditions[reason] = entry
        changed = True
        if was_active == active:
            continue
        conn.execute(alert_notification.insert().values(**key, reason=reason, payload=payload))
    if changed:
        conn.execute(alert_state.update().filter_by(**key).values(conditions=conditions))


def scan(engine, limit=32):
    ex = execution.c
    for _ in range(limit):
        with engine_db_lock(engine), engine.begin() as conn:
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
    with engine_db_lock(engine), engine.begin() as conn:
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


_ALERT_NEXT_STEPS = {
    "start_overdue": "核对目标部署控制路由、节点心跳与执行槽位，确认未卡在启动前。",
    "run_failed": "打开运行详情核对退出证明、实例日志与目标端交付覆盖。",
    "exit_unverified": "严禁直接释放资源；先到宿主机或控制端核实原进程是否物理退出。",
    "delivery_abnormal": "核对目标端提交证据、收据覆盖缺口与业务队列库存，必要时走人工核对工单。",
}
_ALERT_SEVERITY = {
    "start_overdue": "warning",
    "run_failed": "critical",
    "exit_unverified": "critical",
    "delivery_abnormal": "warning",
}


def format_alertmanager_payload(
    payload: dict,
    *,
    console_base_url: str | None = None,
    ends_at: str | None = None,
) -> list[dict]:
    """将平台业务事实告警转换为 Alertmanager /api/v2/alerts 协议数组。

    labels 保持低基数且以 (job_id, environment, reason) 为唯一指纹，
    高基数定位信息（crawl_run_id、execution_id、owner_epoch、下一步入口）写入 annotations。
    """
    reason = str(payload.get("reason", "unknown"))
    transition = payload.get("transition", "firing")
    checked_at = str(payload.get("checked_at", ""))
    starts_at = str(payload.get("starts_at") or checked_at)
    resolved_at = str(payload.get("resolved_at") or checked_at)
    labels = {
        "alertname": f"Strider_{reason}",
        "service": "strider-console",
        "source": "business_fact",
        "severity": _ALERT_SEVERITY.get(reason, "warning"),
        "project_id": str(payload.get("project_id", "")),
        "environment": str(payload.get("environment", "")),
        "job_id": str(payload.get("job_id", "")),
        "reason": reason,
    }
    annotations = {
        "summary": f"[{labels['project_id']}/{labels['environment']}] 作业 {labels['job_id']} 触发 {reason}（{transition}）",
        "crawl_run_id": str(payload.get("crawl_run_id", "")),
        "execution_id": str(payload.get("execution_id", "")),
        "owner_epoch": str(payload.get("owner_epoch", "")),
        "control_status": str(payload.get("control_status", "")),
        "exit_status": str(payload.get("exit_status", "")),
        "acceptance_status": str(payload.get("acceptance_status", "")),
        "next_step": _ALERT_NEXT_STEPS.get(reason, "在 Strider Console 运行详情中核对退出与交付证据。"),
        "event_id": str(payload.get("event_id", "")),
    }
    alert: dict = {"labels": labels, "annotations": annotations}
    if starts_at:
        alert["startsAt"] = starts_at
    if ends_at is not None:
        alert["endsAt"] = ends_at
    elif transition == "resolved" and resolved_at:
        alert["endsAt"] = resolved_at
    if console_base_url and payload.get("crawl_run_id"):
        alert["generatorURL"] = f"{console_base_url.rstrip('/')}/runs/{payload['crawl_run_id']}"
    return [alert]


class Webhook:
    def __init__(
        self,
        url,
        *,
        format: str = "custom",
        console_base_url: str | None = None,
        resync_interval_sec: float = DEFAULT_AM_RESYNC_INTERVAL_SEC,
        alert_ttl_sec: float = DEFAULT_AM_ALERT_TTL_SEC,
        resolved_resend_window_sec: float = DEFAULT_AM_RESOLVED_WINDOW_SEC,
    ):
        target = urlsplit(url)
        if target.scheme == "https" and target.hostname:
            self.connection = http.client.HTTPSConnection
        elif target.scheme == "http" and target.hostname in ("127.0.0.1", "::1"):
            self.connection = http.client.HTTPConnection
        else:
            raise ValueError("告警 Webhook 需要 HTTPS（本机回环可用 HTTP）")
        if target.username is not None or target.fragment:
            raise ValueError("告警 Webhook 不接受用户信息或片段")
        if format not in ("custom", "alertmanager"):
            raise ValueError("告警 Webhook 格式仅支持 custom 或 alertmanager")
        if resync_interval_sec <= 0 or alert_ttl_sec <= 0 or resolved_resend_window_sec < 0:
            raise ValueError("Alertmanager 续报周期与有效期必须为正数")
        self.host, self.port = target.hostname, target.port
        self.path = target.path or "/"
        if target.query:
            self.path += "?" + target.query
        self.format = format
        self.console_base_url = console_base_url
        self.resync_interval_sec = float(resync_interval_sec)
        self.alert_ttl_sec = float(alert_ttl_sec)
        self.resolved_resend_window_sec = float(resolved_resend_window_sec)
        self._last_synced: dict[tuple[str, str, str], tuple[bool, str | None, float]] = {}

    def encode_payload(self, payload, *, ends_at: str | None = None):
        if self.format == "alertmanager":
            return format_alertmanager_payload(
                payload,
                console_base_url=self.console_base_url,
                ends_at=ends_at,
            )
        return payload

    def _post_json(self, body_obj, *, idempotency_key: str) -> bool:
        client = self.connection(self.host, self.port, timeout=2)
        try:
            body = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
            client.request(
                "POST",
                self.path,
                body,
                {"Content-Type": "application/json", "Idempotency-Key": idempotency_key},
            )
            with client.getresponse() as response:
                return 200 <= response.status < 300
        except (OSError, http.client.HTTPException):
            return False
        finally:
            client.close()

    def send(self, payload, *, ends_at: str | None = None):
        return self._post_json(
            self.encode_payload(payload, ends_at=ends_at),
            idempotency_key=payload["event_id"],
        )

    def deliver(self, engine, limit=8):
        for _ in range(limit):
            row = _claim(engine)
            if row is None:
                break
            if not self.send(row.payload):
                log.warning("告警通知等待重试：%s", row.payload["event_id"])
                continue
            with engine_db_lock(engine), engine.begin() as conn:
                conn.execute(
                    alert_notification.update()
                    .filter_by(id=row.id, attempts=row.attempts + 1)
                    .values(sent_at=NOW)
                )

    def sync_alertmanager(
        self,
        engine,
        *,
        now_utc: datetime | None = None,
        monotonic_now: float | None = None,
        batch_size: int = 64,
    ) -> int:
        """基于持久化 alert_state 周期向 Alertmanager 续报活跃告警，并在恢复后短窗口重报 resolved。

        返回本轮成功同步的告警条目数。仅在 format=='alertmanager' 时生效；
        重启后内存同步表清空，首轮即全量重建当前 active 状态并覆盖 Alertmanager 重启场景。
        """
        if self.format != "alertmanager":
            return 0
        utc_now = (
            datetime.now(UTC).replace(tzinfo=None)
            if now_utc is None
            else (now_utc.astimezone(UTC).replace(tzinfo=None) if now_utc.tzinfo else now_utc)
        )
        mono_now = time.monotonic() if monotonic_now is None else float(monotonic_now)

        with engine_db_lock(engine), engine.connect() as conn:
            rows = conn.execute(
                sa.select(
                    alert_state.c.job_id,
                    alert_state.c.environment,
                    alert_state.c.conditions,
                )
            ).all()

        due_items: list[tuple[tuple[str, str, str], bool, str | None, dict]] = []
        active_keys: set[tuple[str, str, str]] = set()
        for job_id, environment, conditions in rows:
            if not isinstance(conditions, dict):
                continue
            for reason, entry in conditions.items():
                if not isinstance(entry, dict):
                    continue
                key = (str(job_id), str(environment), str(reason))
                is_active = bool(entry.get("active", False))
                raw_payload = entry.get("payload")
                payload = dict(raw_payload) if isinstance(raw_payload, dict) else {}
                payload.setdefault("job_id", job_id)
                payload.setdefault("environment", environment)
                payload.setdefault("reason", reason)
                payload.setdefault("event_id", f"resync-{job_id}-{environment}-{reason}")

                if is_active:
                    active_keys.add(key)
                    starts_at = entry.get("starts_at") or payload.get("starts_at") or payload.get("checked_at") or _iso_utc(utc_now)
                    payload["transition"] = "firing"
                    payload["starts_at"] = starts_at
                    prev_sync = self._last_synced.get(key)
                    if (
                        prev_sync is not None
                        and prev_sync[0] is True
                        and prev_sync[1] == starts_at
                        and (mono_now - prev_sync[2]) < self.resync_interval_sec
                    ):
                        continue
                    ends_at = _iso_utc(utc_now + timedelta(seconds=self.alert_ttl_sec))
                    alert_obj = format_alertmanager_payload(
                        payload,
                        console_base_url=self.console_base_url,
                        ends_at=ends_at,
                    )[0]
                    due_items.append((key, True, starts_at, alert_obj))
                else:
                    resolved_at = entry.get("resolved_at") or payload.get("resolved_at")
                    resolved_dt = _parse_iso_utc(resolved_at)
                    if resolved_dt is None:
                        continue
                    age_sec = (utc_now - resolved_dt).total_seconds()
                    if age_sec < 0 or age_sec > self.resolved_resend_window_sec:
                        continue
                    active_keys.add(key)
                    starts_at = entry.get("starts_at") or payload.get("starts_at") or resolved_at
                    payload["transition"] = "resolved"
                    payload["starts_at"] = starts_at
                    payload["resolved_at"] = resolved_at
                    prev_sync = self._last_synced.get(key)
                    if (
                        prev_sync is not None
                        and prev_sync[0] is False
                        and prev_sync[1] == resolved_at
                        and (mono_now - prev_sync[2]) < self.resync_interval_sec
                    ):
                        continue
                    alert_obj = format_alertmanager_payload(
                        payload,
                        console_base_url=self.console_base_url,
                        ends_at=resolved_at,
                    )[0]
                    due_items.append((key, False, resolved_at, alert_obj))

        # 清理已脱离活跃与恢复重报窗口的旧键，防止内存无限增长
        for stale_key in list(self._last_synced):
            if stale_key not in active_keys:
                self._last_synced.pop(stale_key, None)

        synced = 0
        chunk_size = max(1, int(batch_size))
        for idx in range(0, len(due_items), chunk_size):
            chunk = due_items[idx : idx + chunk_size]
            batch_alerts = [item[3] for item in chunk]
            if not self._post_json(batch_alerts, idempotency_key=f"resync-{uuid4().hex}"):
                log.warning("Alertmanager 周期状态同步失败，将在下一轮重试（%d 条）", len(chunk))
                break
            for key, is_active, marker, _ in chunk:
                self._last_synced[key] = (is_active, marker, mono_now)
            synced += len(chunk)
        return synced


def monitor(engine, hook: Webhook, stop: threading.Event):
    while not stop.is_set():
        try:
            scan(engine)
            hook.deliver(engine)
            hook.sync_alertmanager(engine)
        except sa.exc.SQLAlchemyError as exc:
            log.error("告警存储暂不可用：%s", type(exc).__name__)
        stop.wait(1)
