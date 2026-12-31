"""按控制路由隔离的并发配额、指数退避/半开探测与公平轮转调度器。

职责边界：
- 仅管理内存中的路由健康度、在途并发与轮转游标，不改变任何持久化状态或资源释放语义。
- 仅传输/控制可达性故障触发路由退避；业务冲突、配额满等逻辑结果不惩罚路由健康度。
- 退避只延后失联路由的重试，绝不释放未知实例的资源占用。
"""

from __future__ import annotations

import logging
import math
import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass, field

import sqlalchemy as sa

from strider_console.io_deadline import (
    IoDeadlineExceeded,
    operation_deadline,
    remaining_io_timeout as remaining_io_timeout,
)

log = logging.getLogger(__name__)
RouteKey = tuple[str, str]

OUTCOME_REMOTE_SUCCESS = "remote_success"
OUTCOME_TRANSPORT_FAILURE = "transport_failure"
OUTCOME_NOOP = "noop"
_VALID_OUTCOMES = (OUTCOME_REMOTE_SUCCESS, OUTCOME_TRANSPORT_FAILURE, OUTCOME_NOOP)


def normalize_route_outcome(raw) -> str:
    """将路由任务返回值归一化为显式三态 outcome；None 视为 NOOP，仅保留底层测试替身的 bool 兼容，非法类型显式报错。"""
    if isinstance(raw, str) and raw in _VALID_OUTCOMES:
        return raw
    if raw is None:
        return OUTCOME_NOOP
    if isinstance(raw, bool):
        return OUTCOME_TRANSPORT_FAILURE if raw else OUTCOME_REMOTE_SUCCESS
    raise ValueError(f"非法路由任务 outcome: {raw!r}")

_STATIC_POOL_LOCKS: dict[int, threading.RLock] = {}
_STATIC_POOL_GUARD = threading.Lock()


def engine_db_lock(engine: sa.Engine):
    """仅对测试用的内存 StaticPool SQLite 串行化事务；MySQL QueuePool 保持原生并发连接池。"""
    if not isinstance(engine.pool, sa.pool.StaticPool):
        return nullcontext()
    key = id(engine)
    with _STATIC_POOL_GUARD:
        lock = _STATIC_POOL_LOCKS.setdefault(key, threading.RLock())
    return lock


def _env_int(name: str, default: int, *, minimum: int = 1, maximum: int = 1000) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    val = int(raw.strip())
    if not minimum <= val <= maximum:
        raise ValueError(f"{name} 必须在 [{minimum}, {maximum}] 范围内")
    return val


def _env_float(name: str, default: float, *, minimum: float = 0.05, maximum: float = 600.0) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    val = float(raw.strip())
    if not minimum <= val <= maximum:
        raise ValueError(f"{name} 必须在 [{minimum}, {maximum}] 范围内")
    return val


@dataclass(frozen=True)
class DispatchPolicy:
    """派发器各工作通道的显式批次预算、耗时预算、路由并发与退避参数。"""

    stop_batch_limit: int = 32
    stop_time_budget_sec: float = 2.0
    start_batch_limit: int = 32
    start_time_budget_sec: float = 3.0
    reconcile_batch_limit: int = 64
    reconcile_time_budget_sec: float = 4.0
    group_batch_limit: int = 16
    group_time_budget_sec: float = 2.0
    max_workers: int = 6
    stop_workers: int = 2
    maintenance_workers: int = 2
    max_queued_tasks: int = 32
    maintenance_max_queued: int = 16
    io_deadline_sec: float = 6.0
    maintenance_io_deadline_sec: float = 6.0
    per_route_concurrency: int = 2
    route_failure_threshold: int = 2
    route_backoff_base_sec: float = 2.0
    route_backoff_max_sec: float = 30.0
    scheduler_interval_sec: float = 1.0

    @classmethod
    def from_env(cls) -> "DispatchPolicy":
        return cls(
            stop_batch_limit=_env_int("CONSOLE_DISPATCH_STOP_BATCH", cls.stop_batch_limit),
            stop_time_budget_sec=_env_float(
                "CONSOLE_DISPATCH_STOP_BUDGET_SEC", cls.stop_time_budget_sec
            ),
            start_batch_limit=_env_int("CONSOLE_DISPATCH_START_BATCH", cls.start_batch_limit),
            start_time_budget_sec=_env_float(
                "CONSOLE_DISPATCH_START_BUDGET_SEC", cls.start_time_budget_sec
            ),
            reconcile_batch_limit=_env_int(
                "CONSOLE_DISPATCH_RECONCILE_BATCH", cls.reconcile_batch_limit
            ),
            reconcile_time_budget_sec=_env_float(
                "CONSOLE_DISPATCH_RECONCILE_BUDGET_SEC", cls.reconcile_time_budget_sec
            ),
            group_batch_limit=_env_int("CONSOLE_DISPATCH_GROUP_BATCH", cls.group_batch_limit),
            group_time_budget_sec=_env_float(
                "CONSOLE_DISPATCH_GROUP_BUDGET_SEC", cls.group_time_budget_sec
            ),
            max_workers=_env_int("CONSOLE_DISPATCH_MAX_WORKERS", cls.max_workers, maximum=64),
            stop_workers=_env_int("CONSOLE_DISPATCH_STOP_WORKERS", cls.stop_workers, maximum=32),
            maintenance_workers=_env_int(
                "CONSOLE_DISPATCH_MAINTENANCE_WORKERS", cls.maintenance_workers, maximum=16
            ),
            max_queued_tasks=_env_int(
                "CONSOLE_DISPATCH_MAX_QUEUED_TASKS", cls.max_queued_tasks, maximum=1000
            ),
            maintenance_max_queued=_env_int(
                "CONSOLE_DISPATCH_MAINTENANCE_MAX_QUEUED", cls.maintenance_max_queued, maximum=256
            ),
            io_deadline_sec=_env_float(
                "CONSOLE_DISPATCH_IO_DEADLINE_SEC", cls.io_deadline_sec, minimum=0.1
            ),
            maintenance_io_deadline_sec=_env_float(
                "CONSOLE_DISPATCH_MAINTENANCE_IO_DEADLINE_SEC",
                cls.maintenance_io_deadline_sec,
                minimum=0.1,
            ),
            per_route_concurrency=_env_int(
                "CONSOLE_DISPATCH_PER_ROUTE_CONCURRENCY", cls.per_route_concurrency, maximum=32
            ),
            route_failure_threshold=_env_int(
                "CONSOLE_DISPATCH_ROUTE_FAILURE_THRESHOLD", cls.route_failure_threshold, maximum=50
            ),
            route_backoff_base_sec=_env_float(
                "CONSOLE_DISPATCH_ROUTE_BACKOFF_BASE_SEC", cls.route_backoff_base_sec
            ),
            route_backoff_max_sec=_env_float(
                "CONSOLE_DISPATCH_ROUTE_BACKOFF_MAX_SEC", cls.route_backoff_max_sec
            ),
            scheduler_interval_sec=_env_float(
                "CONSOLE_SCHEDULER_INTERVAL_SEC", cls.scheduler_interval_sec
            ),
        )


def _capped_backoff_delay(base: float, maximum: float, exponent: int) -> float:
    """先封顶指数再计算退避时长，避免长期连续失败后大整数幂与浮点溢出。"""
    if maximum <= 0.0 or base <= 0.0:
        return 0.0
    if base >= maximum or exponent <= 0:
        return min(maximum, base)
    ratio = maximum / base
    if math.isfinite(ratio) and exponent >= math.ceil(math.log2(ratio)):
        return maximum
    if exponent >= 2098:
        return maximum
    try:
        return min(maximum, math.ldexp(base, exponent))
    except OverflowError:
        return maximum


@dataclass
class _RouteState:
    consecutive_failures: int = 0
    backoff_until: float = 0.0
    in_flight: int = 0
    probing: bool = False


@dataclass
class _PoolState:
    max_workers: int
    max_queued: int
    running: int = 0
    rejected_queue_full: int = 0
    queued_since: dict[str, float] = field(default_factory=dict)

    @property
    def queued(self) -> int:
        return len(self.queued_since)


class RouteTracker:
    """跨周期持久化的路由并发限制、退避状态机、轮转游标、独立 STOP 池与全局有界提交队列。"""

    def __init__(self, policy: DispatchPolicy | None = None, *, clock=time.monotonic):
        self.policy = policy or DispatchPolicy()
        self._clock = clock
        self._lock = threading.Lock()
        self._routes: dict[RouteKey, _RouteState] = {}
        self._lane_cursor: dict[str, RouteKey | None] = {}
        self._item_cursor: dict[tuple[str, RouteKey], str] = {}
        self._active_items: set[str] = set()
        self._pools: dict[str, _PoolState] = {
            "normal": _PoolState(
                max_workers=self.policy.max_workers,
                max_queued=self.policy.max_queued_tasks,
            ),
            "stop": _PoolState(
                max_workers=self.policy.stop_workers,
                max_queued=self.policy.max_queued_tasks,
            ),
            "maintenance": _PoolState(
                max_workers=self.policy.maintenance_workers,
                max_queued=self.policy.maintenance_max_queued,
            ),
        }
        self._executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(
                max_workers=self.policy.max_workers,
                thread_name_prefix="dispatch-io",
            )
            if self.policy.max_workers > 1
            else None
        )
        self._stop_executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(
                max_workers=self.policy.stop_workers,
                thread_name_prefix="dispatch-stop-io",
            )
            if self.policy.max_workers > 1
            else None
        )
        self._maintenance_executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(
                max_workers=self.policy.maintenance_workers,
                thread_name_prefix="dispatch-maint-io",
            )
            if self.policy.max_workers > 1
            else None
        )

    @property
    def executor(self) -> ThreadPoolExecutor | None:
        return self._executor

    @property
    def stop_executor(self) -> ThreadPoolExecutor | None:
        return self._stop_executor

    @property
    def maintenance_executor(self) -> ThreadPoolExecutor | None:
        return self._maintenance_executor

    def executor_for(self, pool: str = "normal") -> ThreadPoolExecutor | None:
        if pool == "stop":
            return self._stop_executor
        if pool == "maintenance":
            return self._maintenance_executor
        return self._executor

    def now(self) -> float:
        return self._clock()

    def close(self, *, wait: bool = True) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=wait)
            self._executor = None
        if self._stop_executor is not None:
            self._stop_executor.shutdown(wait=wait)
            self._stop_executor = None
        if self._maintenance_executor is not None:
            self._maintenance_executor.shutdown(wait=wait)
            self._maintenance_executor = None

    def _state(self, route: RouteKey) -> _RouteState:
        state = self._routes.get(route)
        if state is None:
            state = _RouteState()
            self._routes[route] = state
        return state

    def is_backed_off(self, route: RouteKey, now: float | None = None) -> bool:
        t = self._clock() if now is None else now
        with self._lock:
            state = self._routes.get(route)
            if state is None:
                return False
            return t < state.backoff_until or state.probing

    def backed_off_routes(self, now: float | None = None) -> set[RouteKey]:
        t = self._clock() if now is None else now
        with self._lock:
            return {
                route
                for route, state in self._routes.items()
                if t < state.backoff_until or state.probing
            }

    def order_routes(
        self, lane: str, routes: list[RouteKey], now: float | None = None
    ) -> list[tuple[RouteKey, int | None]]:
        """公平轮转并过滤退避中的路由；半开探测路由仅分配 1 个探测名额。"""
        unique = sorted(set(routes))
        if not unique:
            return []
        t = self._clock() if now is None else now
        with self._lock:
            last = self._lane_cursor.get(lane)
            if last is not None:
                start_idx = 0
                for idx, route in enumerate(unique):
                    if route > last:
                        start_idx = idx
                        break
                rotated = unique[start_idx:] + unique[:start_idx]
            else:
                rotated = unique

            eligible: list[tuple[RouteKey, int | None]] = []
            for route in rotated:
                state = self._routes.get(route)
                if state is None:
                    eligible.append((route, None))
                    continue
                if t < state.backoff_until or state.probing:
                    continue
                if state.consecutive_failures >= self.policy.route_failure_threshold:
                    if state.in_flight > 0:
                        continue
                    # 退避到期：仅放行 1 个半开探针，避免恢复瞬间打爆或再次拖慢健康路由。
                    eligible.append((route, 1))
                else:
                    eligible.append((route, None))
            if eligible:
                self._lane_cursor[lane] = eligible[0][0]
            return eligible

    def next_item_cursor(self, lane: str, route: RouteKey) -> str | None:
        with self._lock:
            return self._item_cursor.get((lane, route))

    def update_item_cursor(
        self, lane: str, route: RouteKey, last_id: str | None, *, wrapped: bool
    ) -> None:
        with self._lock:
            if wrapped or last_id is None:
                self._item_cursor.pop((lane, route), None)
            else:
                self._item_cursor[(lane, route)] = last_id

    def is_item_active(self, item_id: str) -> bool:
        with self._lock:
            return item_id in self._active_items

    def try_acquire(
        self, route: RouteKey, *, item_id: str | None = None, now: float | None = None
    ) -> bool:
        """在每路由并发上限、半开探测与去重约束下尝试占领 1 个执行名额。"""
        t = self._clock() if now is None else now
        with self._lock:
            if item_id is not None and item_id in self._active_items:
                return False
            state = self._state(route)
            if t < state.backoff_until:
                return False
            if state.consecutive_failures >= self.policy.route_failure_threshold:
                if state.in_flight > 0 or state.probing:
                    return False
                state.probing = True
                state.in_flight += 1
                if item_id is not None:
                    self._active_items.add(item_id)
                return True
            if state.in_flight >= self.policy.per_route_concurrency:
                return False
            state.in_flight += 1
            if item_id is not None:
                self._active_items.add(item_id)
            return True

    def _release_locked(
        self,
        route: RouteKey,
        *,
        transport_failed: bool = False,
        outcome: str | None = None,
        item_id: str | None = None,
        now: float | None = None,
    ) -> None:
        t = self._clock() if now is None else now
        if item_id is not None:
            self._active_items.discard(item_id)
        state = self._state(route)
        state.in_flight = max(0, state.in_flight - 1)
        state.probing = False
        effective = (
            outcome
            if outcome is not None
            else (OUTCOME_TRANSPORT_FAILURE if transport_failed else OUTCOME_REMOTE_SUCCESS)
        )
        if effective == OUTCOME_TRANSPORT_FAILURE:
            state.consecutive_failures += 1
            if state.consecutive_failures >= self.policy.route_failure_threshold:
                exponent = state.consecutive_failures - self.policy.route_failure_threshold
                delay = _capped_backoff_delay(
                    self.policy.route_backoff_base_sec,
                    self.policy.route_backoff_max_sec,
                    exponent,
                )
                state.backoff_until = t + delay
        elif effective == OUTCOME_REMOTE_SUCCESS:
            state.consecutive_failures = 0
            state.backoff_until = 0.0
        elif effective == OUTCOME_NOOP:
            # 未触达外部路由的本地空操作仅释放并发与半开占位，绝不清除故障历史或退避。
            pass
        else:
            raise ValueError(f"未知的路由执行结果: {effective!r}")

    def release(
        self,
        route: RouteKey,
        *,
        transport_failed: bool = False,
        outcome: str | None = None,
        item_id: str | None = None,
        now: float | None = None,
    ) -> None:
        with self._lock:
            self._release_locked(
                route,
                transport_failed=transport_failed,
                outcome=outcome,
                item_id=item_id,
                now=now,
            )

    def submit(
        self,
        pool: str,
        route: RouteKey,
        *,
        item_id: str,
        fn,
        now: float | None = None,
    ) -> tuple[Future | None, str | None]:
        """在指定隔离池（normal/stop）的有界队列与路由并发上限下原子提交任务。"""
        executor = self.executor_for(pool)
        if executor is None:
            return None, "sync_mode"
        t = self._clock() if now is None else now
        probed = False
        with self._lock:
            acct = self._pools[pool]
            if item_id in self._active_items:
                return None, "item_active"
            state = self._state(route)
            if t < state.backoff_until:
                return None, "backed_off"
            if state.consecutive_failures >= self.policy.route_failure_threshold:
                if state.in_flight > 0 or state.probing:
                    return None, "route_busy"
                probed = True
            elif state.in_flight >= self.policy.per_route_concurrency:
                return None, "route_busy"
            if acct.running + acct.queued >= acct.max_workers + acct.max_queued:
                acct.rejected_queue_full += 1
                return None, "queue_full"
            if probed:
                state.probing = True
            state.in_flight += 1
            self._active_items.add(item_id)
            acct.queued_since[item_id] = t

        def _run_wrapped() -> None:
            with self._lock:
                del acct.queued_since[item_id]
                acct.running += 1
            outcome = OUTCOME_NOOP
            try:
                with operation_deadline(self.policy.io_deadline_sec, clock=self._clock):
                    raw = fn()
                outcome = normalize_route_outcome(raw)
            except IoDeadlineExceeded:
                outcome = OUTCOME_TRANSPORT_FAILURE
                log.warning("路由 %s 后台任务达到总 I/O 截止时间 (pool=%s)", route, pool)
            except Exception:
                outcome = OUTCOME_NOOP
                log.exception("路由 %s 后台任务未捕获异常 (pool=%s)", route, pool)
            finally:
                with self._lock:
                    acct.running = max(0, acct.running - 1)
                    self._release_locked(route, outcome=outcome, item_id=item_id)

        return self._submit_queued(executor, acct, item_id, _run_wrapped, route), None

    def _submit_queued(self, executor, acct: _PoolState, item_id: str, run, route: RouteKey | None = None) -> Future:
        # Future 在执行前被取消时不会进入 run 的 finally，预留的队列和路由名额仍需归还。
        def rollback():
            with self._lock:
                del acct.queued_since[item_id]
                if route is None:
                    self._active_items.remove(item_id)
                else:
                    self._release_locked(route, item_id=item_id, outcome=OUTCOME_NOOP)

        def on_done(future):
            if future.cancelled():
                rollback()

        # ThreadPoolExecutor 先入队再启动线程。若启动失败，队列内的旧任务可能被
        # 其他线程领取。只等待本次提交的结果，不在持有 tracker 锁时进入执行器。
        submitted = threading.Lock()
        accepted = False

        def run_if_accepted():
            with submitted:
                if not accepted:
                    return
            run()

        with submitted:
            try:
                future = executor.submit(run_if_accepted)
            except BaseException:
                rollback()
                raise
            accepted = True
        future.add_done_callback(on_done)
        return future

    def submit_maintenance(
        self,
        item_id: str,
        fn,
        *,
        on_timeout=None,
    ) -> tuple[Future | None, str | None]:
        """在独立有界 maintenance 池中提交维护任务（诊断/恢复/人工核对），不阻塞主循环与 STOP 池。"""
        executor = self._maintenance_executor
        if executor is None:
            return None, "sync_mode"
        with self._lock:
            acct = self._pools["maintenance"]
            if item_id in self._active_items:
                return None, "item_active"
            if acct.running + acct.queued >= acct.max_workers + acct.max_queued:
                acct.rejected_queue_full += 1
                return None, "queue_full"
            self._active_items.add(item_id)
            acct.queued_since[item_id] = self._clock()

        def _run_maint() -> None:
            with self._lock:
                del acct.queued_since[item_id]
                acct.running += 1
            try:
                with operation_deadline(
                    self.policy.maintenance_io_deadline_sec, clock=self._clock
                ):
                    fn()
            except IoDeadlineExceeded:
                if on_timeout is not None:
                    on_timeout()
                log.warning("维护任务 %s 达到总 I/O 截止时间", item_id)
            except Exception:
                log.exception("维护任务 %s 未捕获异常", item_id)
            finally:
                with self._lock:
                    acct.running = max(0, acct.running - 1)
                    self._active_items.discard(item_id)

        return self._submit_queued(executor, acct, item_id, _run_maint), None

    def pool_snapshot(self) -> dict[str, dict]:
        """返回各隔离执行池的跨周期实时运行与排队总量，供监控与压测验收使用。"""
        with self._lock:
            now = self._clock()
            return {
                name: {
                    "max_workers": acct.max_workers,
                    "max_queued": acct.max_queued,
                    "running": acct.running,
                    "queued": acct.queued,
                    "queued_oldest_age_seconds": (
                        max(0.0, now - min(acct.queued_since.values()))
                        if acct.queued_since
                        else 0.0
                    ),
                    "total_active": acct.running + acct.queued,
                    "rejected_queue_full": acct.rejected_queue_full,
                }
                for name, acct in self._pools.items()
            }

    def total_in_flight(self, pool: str | None = None) -> int:
        with self._lock:
            if pool is not None:
                acct = self._pools[pool]
                return acct.running + acct.queued
            return sum(acct.running + acct.queued for acct in self._pools.values())

    def snapshot(self, now: float | None = None) -> dict[RouteKey, dict]:
        t = self._clock() if now is None else now
        with self._lock:
            return {
                route: {
                    "consecutive_failures": state.consecutive_failures,
                    "backed_off": t < state.backoff_until,
                    "backoff_remaining_sec": max(0.0, state.backoff_until - t),
                    "in_flight": state.in_flight,
                    "probing": state.probing,
                }
                for route, state in self._routes.items()
            }


def allocate_quotas(
    ordered_routes: list[tuple[RouteKey, int | None]], total_budget: int
) -> list[tuple[RouteKey, int]]:
    """把总批次预算按轮转顺序均匀分配给各健康路由，半开路由严格限制为 1。"""
    if total_budget <= 0 or not ordered_routes:
        return []
    allocations = {route: 0 for route, _ in ordered_routes}
    caps = {route: cap for route, cap in ordered_routes}
    remaining = total_budget
    while remaining > 0:
        progressed = False
        for route, _ in ordered_routes:
            if remaining <= 0:
                break
            cap = caps[route]
            if cap is not None and allocations[route] >= cap:
                continue
            allocations[route] += 1
            remaining -= 1
            progressed = True
        if not progressed:
            break
    return [(route, allocations[route]) for route, _ in ordered_routes if allocations[route] > 0]


def interleave_by_route(buckets: list[tuple[RouteKey, list]]) -> list[tuple[RouteKey, object]]:
    """把各路由的待处理列表交错排列，保证单批内多路由并行推进而非前序路由独占。"""
    queues = [(route, list(items)) for route, items in buckets if items]
    merged: list[tuple[RouteKey, object]] = []
    while queues:
        next_round = []
        for route, items in queues:
            merged.append((route, items.pop(0)))
            if items:
                next_round.append((route, items))
        queues = next_round
    return merged
