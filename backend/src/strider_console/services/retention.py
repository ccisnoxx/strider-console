"""平台库受控数据留存与安全批清理服务（独立短事务、零破坏性、支持干跑与低基数观测）。

清理范围与安全边界（全部 fail-closed，绝不触碰活跃、未核验或待人工核对数据）：
1. `delivery_commit`：复用 `commits.prune_settled_evidence()`，仅删超期且已完结运行的原始提交明细，完整保留 `delivery_summary`。
2. `run_checkpoint`：仅删超期且满足 7 项安全前提（无锁/全终态/无未结案人工核对/无待处理运维单/无活跃自动恢复/无活跃子运行）的历史检查点。
3. `run_quality_samples`：仅删超期且所属 `run_business_metrics.finalized == True` 的脱敏校验样本。
4. `alert_notification`：仅删 `sent_at IS NOT NULL` 且超期的历史已送达通知，绝不删除待投递或 dead-letter Outbox 行。
5. `login_session`：仅删过期超过宽限期且未被任何 `PENDING` 运维/诊断操作引用的失效会话行。

用法：
- 作为独立定时任务 / 运维预演：`python -m strider_console.services.retention [--dry-run] [--json]`
- 在 Dispatcher 中启用自动维护：设置 `CONSOLE_RETENTION_ENABLED=1`（默认关闭，保守 opt-in）。
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Callable

import sqlalchemy as sa

from strider_console.dispatcher.isolation import engine_db_lock
from strider_console.models import (
    alert_notification,
    crawl_run,
    diagnostic_operation,
    login_session,
    run_business_metrics,
    run_checkpoint,
    run_operation,
    run_quality_samples,
)
from strider_console.services.commits import prune_settled_evidence, settled_run_prunable_predicates

LOG = logging.getLogger(__name__)

RETENTION_TARGETS = (
    "delivery_commit",
    "run_checkpoint",
    "run_quality_samples",
    "alert_notification",
    "login_session",
)


def _to_naive_utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC).replace(tzinfo=None)
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"无效整数配置 {name}={raw!r}") from exc
    if not minimum <= val <= maximum:
        raise ValueError(f"配置 {name}={val} 超出允许范围 [{minimum}, {maximum}]")
    return val


def _env_float(name: str, default: float, *, minimum: float, maximum: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        val = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"无效浮点配置 {name}={raw!r}") from exc
    if not minimum <= val <= maximum:
        raise ValueError(f"配置 {name}={val} 超出允许范围 [{minimum}, {maximum}]")
    return val


@dataclass(frozen=True)
class RetentionPolicy:
    """平台数据留存清理策略（全部窗口下限 ≥ 1，默认保守不开启自动删除）。"""

    enabled: bool = False
    interval_seconds: float = 3600.0
    batch_limit: int = 200
    delivery_commits_days: int = 30
    checkpoints_days: int = 30
    quality_samples_days: int = 14
    sent_alerts_days: int = 30
    expired_sessions_grace_hours: int = 24

    def __post_init__(self) -> None:
        if not 60.0 <= float(self.interval_seconds) <= 86400.0:
            raise ValueError("interval_seconds 须在 [60, 86400] 秒范围内")
        if not 1 <= int(self.batch_limit) <= 2000:
            raise ValueError("batch_limit 须在 [1, 2000] 范围内")
        for attr in (
            "delivery_commits_days",
            "checkpoints_days",
            "quality_samples_days",
            "sent_alerts_days",
            "expired_sessions_grace_hours",
        ):
            val = getattr(self, attr)
            if type(val) is not int or val < 1:
                raise ValueError(f"{attr} 必须为正整数")

    @classmethod
    def from_env(cls) -> "RetentionPolicy":
        return cls(
            enabled=_env_bool("CONSOLE_RETENTION_ENABLED", False),
            interval_seconds=_env_float(
                "CONSOLE_RETENTION_INTERVAL_SEC", 3600.0, minimum=60.0, maximum=86400.0
            ),
            batch_limit=_env_int("CONSOLE_RETENTION_BATCH_LIMIT", 200, minimum=1, maximum=2000),
            delivery_commits_days=_env_int(
                "CONSOLE_RETENTION_COMMITS_DAYS", 30, minimum=1, maximum=3650
            ),
            checkpoints_days=_env_int(
                "CONSOLE_RETENTION_CHECKPOINTS_DAYS", 30, minimum=1, maximum=3650
            ),
            quality_samples_days=_env_int(
                "CONSOLE_RETENTION_SAMPLES_DAYS", 14, minimum=1, maximum=3650
            ),
            sent_alerts_days=_env_int(
                "CONSOLE_RETENTION_ALERTS_DAYS", 30, minimum=1, maximum=3650
            ),
            expired_sessions_grace_hours=_env_int(
                "CONSOLE_RETENTION_SESSIONS_GRACE_HOURS", 24, minimum=1, maximum=8760
            ),
        )


@contextmanager
def _retention_tx(engine: sa.Engine):
    """在 MySQL 上使用 READ COMMITTED 短事务配合行锁消除 REPEATABLE READ 快照 TOCTOU，SQLite 沿用序列化锁。"""
    if engine.dialect.name == "mysql":
        with engine.connect().execution_options(isolation_level="READ COMMITTED") as conn:
            with conn.begin():
                yield conn
    else:
        with engine_db_lock(engine), engine.begin() as conn:
            yield conn


def _checkpoint_run_predicates(r, *, cutoff: datetime) -> tuple:
    cp = run_checkpoint.c
    return (
        *settled_run_prunable_predicates(r, cutoff=cutoff),
        sa.exists(sa.select(1).where(cp.crawl_run_id == r.id)),
        # 必须该运行全部检查点均早于 cutoff（MAX(verified_at) < cutoff），防止拆删多轮尝试
        ~sa.exists(sa.select(1).where(cp.crawl_run_id == r.id, cp.verified_at >= cutoff)),
        # 绝不抹除 INVALID 检查点（如含密/损坏 fail-closed 墓碑），防止受污染运行绕过阻断
        ~sa.exists(sa.select(1).where(cp.crawl_run_id == r.id, cp.state == "INVALID")),
    )


def prune_run_checkpoints(
    conn,
    *,
    older_than_days: int = 30,
    batch_limit: int = 200,
    now: datetime | None = None,
    dry_run: bool = False,
) -> int:
    """按 crawl_run_id 整运行原子清理已安全完结、无 INVALID 墓碑且全部检查点均超期的 run_checkpoint 行。"""
    if older_than_days < 1 or batch_limit < 1:
        raise ValueError("清理窗口与批次上限必须为正整数")
    cutoff = _to_naive_utc(now) - timedelta(days=older_than_days)
    cp = run_checkpoint.c
    r = crawl_run.c
    predicates = _checkpoint_run_predicates(r, cutoff=cutoff)

    cand_runs = conn.scalars(
        sa.select(r.id)
        .where(*predicates)
        .order_by(r.created_at, r.id)
        .limit(batch_limit)
    ).all()
    if not cand_runs:
        return 0

    if dry_run:
        verified_runs = list(cand_runs)
    else:
        locked_runs = conn.scalars(
            sa.select(r.id)
            .where(r.id.in_(cand_runs))
            .order_by(r.id)
            .with_for_update(skip_locked=True)
        ).all()
        if not locked_runs:
            return 0
        verified_runs = conn.scalars(
            sa.select(r.id).where(r.id.in_(locked_runs), *predicates).order_by(r.id)
        ).all()
        if not verified_runs:
            return 0

    # 按整运行打包计行，严禁将单个多尝试运行拆散跨批次删除
    counts = conn.execute(
        sa.select(cp.crawl_run_id, sa.func.count())
        .where(cp.crawl_run_id.in_(verified_runs))
        .group_by(cp.crawl_run_id)
        .order_by(cp.crawl_run_id)
    ).all()
    selected_runs: list[str] = []
    planned_rows = 0
    for rid, cnt in counts:
        c = int(cnt or 0)
        if selected_runs and planned_rows + c > batch_limit:
            break
        selected_runs.append(rid)
        planned_rows += c
    if not selected_runs:
        return 0
    if dry_run:
        return planned_rows
    res = conn.execute(run_checkpoint.delete().where(cp.crawl_run_id.in_(selected_runs)))
    return int(res.rowcount or 0)


def prune_quality_samples(
    conn,
    *,
    older_than_days: int = 14,
    batch_limit: int = 200,
    now: datetime | None = None,
    dry_run: bool = False,
) -> int:
    """只清理已封口（finalized=True）且超期的脱敏字段校验样本，删除前锁所属 crawl_run 复核。"""
    if older_than_days < 1 or batch_limit < 1:
        raise ValueError("清理窗口与批次上限必须为正整数")
    cutoff = _to_naive_utc(now) - timedelta(days=older_than_days)
    rqs = run_quality_samples.c
    rbm = run_business_metrics.c
    is_finalized = sa.exists(
        sa.select(1).where(rbm.crawl_run_id == rqs.crawl_run_id, rbm.finalized.is_(True))
    )
    cand_rows = conn.execute(
        sa.select(rqs.id, rqs.crawl_run_id)
        .where(rqs.occurred_at < cutoff, is_finalized)
        .order_by(rqs.occurred_at, rqs.id)
        .limit(batch_limit)
    ).all()
    if not cand_rows:
        return 0
    if dry_run:
        return len(cand_rows)
    cand_run_ids = sorted({row.crawl_run_id for row in cand_rows})
    locked_runs = conn.scalars(
        sa.select(crawl_run.c.id)
        .where(crawl_run.c.id.in_(cand_run_ids))
        .order_by(crawl_run.c.id)
        .with_for_update(skip_locked=True)
    ).all()
    if not locked_runs:
        return 0
    finalized_runs = set(
        conn.scalars(
            sa.select(rbm.crawl_run_id).where(
                rbm.crawl_run_id.in_(locked_runs), rbm.finalized.is_(True)
            )
        ).all()
    )
    ids = [row.id for row in cand_rows if row.crawl_run_id in finalized_runs]
    if not ids:
        return 0
    res = conn.execute(run_quality_samples.delete().where(rqs.id.in_(ids)))
    return int(res.rowcount or 0)


def prune_sent_alerts(
    conn,
    *,
    older_than_days: int = 30,
    batch_limit: int = 200,
    now: datetime | None = None,
    dry_run: bool = False,
) -> int:
    """只清理已确认送达（sent_at IS NOT NULL）且超期的历史告警 Outbox 记录。"""
    if older_than_days < 1 or batch_limit < 1:
        raise ValueError("清理窗口与批次上限必须为正整数")
    cutoff = _to_naive_utc(now) - timedelta(days=older_than_days)
    an = alert_notification.c
    ids = conn.scalars(
        sa.select(an.id)
        .where(an.sent_at.is_not(None), an.sent_at < cutoff)
        .order_by(an.sent_at, an.id)
        .limit(batch_limit)
    ).all()
    if not ids:
        return 0
    if dry_run:
        return len(ids)
    res = conn.execute(alert_notification.delete().where(an.id.in_(ids)))
    return int(res.rowcount or 0)


def prune_expired_sessions(
    conn,
    *,
    grace_hours: int = 24,
    batch_limit: int = 200,
    now: datetime | None = None,
    dry_run: bool = False,
) -> int:
    """只清理过期超过宽限期且未被任何 PENDING 运维/诊断工单引用的登录会话。"""
    if grace_hours < 1 or batch_limit < 1:
        raise ValueError("宽限窗口与批次上限必须为正整数")
    cutoff = _to_naive_utc(now) - timedelta(hours=grace_hours)
    ls = login_session.c
    in_pending_run_op = sa.exists(
        sa.select(1).where(
            run_operation.c.session_ref == ls.token_hash,
            run_operation.c.state == "PENDING",
        )
    )
    in_pending_diag_op = sa.exists(
        sa.select(1).where(
            diagnostic_operation.c.session_ref == ls.token_hash,
            diagnostic_operation.c.state == "PENDING",
        )
    )
    hashes = conn.scalars(
        sa.select(ls.token_hash)
        .where(ls.expires_at < cutoff, ~in_pending_run_op, ~in_pending_diag_op)
        .order_by(ls.expires_at, ls.token_hash)
        .limit(batch_limit)
    ).all()
    if not hashes:
        return 0
    if dry_run:
        return len(hashes)
    res = conn.execute(login_session.delete().where(ls.token_hash.in_(hashes)))
    return int(res.rowcount or 0)


def run_retention_pass(
    engine: sa.Engine,
    *,
    policy: RetentionPolicy | None = None,
    now: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """按表分拆短事务执行一轮有界留存清理，单表瞬时异常不影响其余表推进。"""
    pol = policy or RetentionPolicy.from_env()
    now_dt = _to_naive_utc(now)
    targets_out: dict[str, int] = {t: 0 for t in RETENTION_TARGETS}
    errors: list[str] = []

    steps: tuple[tuple[str, Callable[[Any], int]], ...] = (
        (
            "delivery_commit",
            lambda conn: int(
                prune_settled_evidence(
                    conn,
                    older_than_days=pol.delivery_commits_days,
                    batch_limit=pol.batch_limit,
                    now=now_dt,
                    dry_run=dry_run,
                )["pruned_commits"]
            ),
        ),
        (
            "run_checkpoint",
            lambda conn: prune_run_checkpoints(
                conn,
                older_than_days=pol.checkpoints_days,
                batch_limit=pol.batch_limit,
                now=now_dt,
                dry_run=dry_run,
            ),
        ),
        (
            "run_quality_samples",
            lambda conn: prune_quality_samples(
                conn,
                older_than_days=pol.quality_samples_days,
                batch_limit=pol.batch_limit,
                now=now_dt,
                dry_run=dry_run,
            ),
        ),
        (
            "alert_notification",
            lambda conn: prune_sent_alerts(
                conn,
                older_than_days=pol.sent_alerts_days,
                batch_limit=pol.batch_limit,
                now=now_dt,
                dry_run=dry_run,
            ),
        ),
        (
            "login_session",
            lambda conn: prune_expired_sessions(
                conn,
                grace_hours=pol.expired_sessions_grace_hours,
                batch_limit=pol.batch_limit,
                now=now_dt,
                dry_run=dry_run,
            ),
        ),
    )

    for target_name, fn in steps:
        try:
            with _retention_tx(engine) as conn:
                targets_out[target_name] = int(fn(conn))
        except sa.exc.SQLAlchemyError as exc:
            err_code = f"{target_name}:{type(exc).__name__}"
            errors.append(err_code)
            LOG.warning("平台数据留存清理目标 %s 失败（已跳过继续）: %s", target_name, type(exc).__name__)

    return {
        "dry_run": bool(dry_run),
        "checked_at": now_dt.isoformat() + "Z",
        "targets": targets_out,
        "total_rows": sum(targets_out.values()),
        "errors": errors,
    }


class RetentionRunner:
    """带单飞互斥与节流窗口的后台留存清理驱动器，供 Dispatcher 维护池低开销调用。"""

    def __init__(
        self,
        policy: RetentionPolicy,
        *,
        runtime_metrics: Any | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self.policy = policy
        self._runtime_metrics = runtime_metrics
        self._monotonic = monotonic
        self._wall_clock = wall_clock
        self._lock = threading.Lock()
        self._running = False
        self._last_attempt_mono: float | None = None

    def is_due(self) -> bool:
        if not self.policy.enabled:
            return False
        now_m = self._monotonic()
        with self._lock:
            if self._running:
                return False
            if self._last_attempt_mono is None:
                return True
            return (now_m - self._last_attempt_mono) >= self.policy.interval_seconds

    def run_if_due(self, engine: sa.Engine, *, force: bool = False) -> dict[str, Any] | None:
        if not force and not self.policy.enabled:
            return None
        now_m = self._monotonic()
        with self._lock:
            if self._running:
                return None
            if (
                not force
                and self._last_attempt_mono is not None
                and (now_m - self._last_attempt_mono) < self.policy.interval_seconds
            ):
                return None
            self._running = True
            self._last_attempt_mono = now_m

        try:
            report = run_retention_pass(engine, policy=self.policy, dry_run=False)
            if self._runtime_metrics is not None:
                self._runtime_metrics.record_retention_pass(
                    report["targets"],
                    errors=len(report["errors"]),
                    timestamp=self._wall_clock(),
                )
            return report
        except Exception:
            if self._runtime_metrics is not None:
                self._runtime_metrics.record_retention_pass({}, errors=1, timestamp=self._wall_clock())
            LOG.exception("后台平台数据留存清理发生未预期异常")
            return None
        finally:
            with self._lock:
                self._running = False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Strider Console 平台库受控留存数据批清理工具")
    parser.add_argument("--dry-run", action="store_true", help="仅统计符合安全条件的待清理行数，不执行删除")
    parser.add_argument("--json", action="store_true", help="输出紧凑 JSON 报告")
    parser.add_argument("--batch-limit", type=int, default=None, help="单目标单轮删除上限（1..2000）")
    parser.add_argument("--commits-days", type=int, default=None, help="delivery_commit 保留天数")
    parser.add_argument("--checkpoints-days", type=int, default=None, help="run_checkpoint 保留天数")
    parser.add_argument("--samples-days", type=int, default=None, help="run_quality_samples 保留天数")
    parser.add_argument("--alerts-days", type=int, default=None, help="已送达 alert_notification 保留天数")
    parser.add_argument("--sessions-grace-hours", type=int, default=None, help="已过期 login_session 宽限小时数")
    args = parser.parse_args(argv)

    base = RetentionPolicy.from_env()
    policy = RetentionPolicy(
        enabled=True,
        interval_seconds=base.interval_seconds,
        batch_limit=args.batch_limit if args.batch_limit is not None else base.batch_limit,
        delivery_commits_days=(
            args.commits_days if args.commits_days is not None else base.delivery_commits_days
        ),
        checkpoints_days=(
            args.checkpoints_days if args.checkpoints_days is not None else base.checkpoints_days
        ),
        quality_samples_days=(
            args.samples_days if args.samples_days is not None else base.quality_samples_days
        ),
        sent_alerts_days=args.alerts_days if args.alerts_days is not None else base.sent_alerts_days,
        expired_sessions_grace_hours=(
            args.sessions_grace_hours
            if args.sessions_grace_hours is not None
            else base.expired_sessions_grace_hours
        ),
    )

    from strider_console.db import platform_engine

    engine = platform_engine()
    try:
        report = run_retention_pass(engine, policy=policy, dry_run=args.dry_run)
    finally:
        engine.dispose()

    if args.json:
        print(json.dumps(report, ensure_ascii=False, separators=(",", ":")))
    else:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    return 1 if report["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
