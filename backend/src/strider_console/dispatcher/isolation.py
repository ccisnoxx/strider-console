"""按控制路由隔离的并发配额、指数退避/半开探测与公平轮转调度器。

职责边界：
- 仅管理内存中的路由健康度、在途并发与轮转游标，不改变任何持久化状态或资源释放语义。
- 仅传输/控制可达性故障触发路由退避；业务冲突、配额满等逻辑结果不惩罚路由健康度。
- 退避只延后失联路由的重试，绝不释放未知实例的资源占用。
"""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass

import sqlalchemy as sa

RouteKey = tuple[str, str]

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


@dataclass
class _RouteState:
    consecutive_failures: int = 0
    backoff_until: float = 0.0
    in_flight: int = 0
    probing: bool = False


class RouteTracker:
    """跨周期持久化的路由并发限制、退避状态机、轮转游标与工作线程池。"""

    def __init__(self, policy: DispatchPolicy | None = None, *, clock=time.monotonic):
        self.policy = policy or DispatchPolicy()
        self._clock = clock
        self._lock = threading.Lock()
        self._routes: dict[RouteKey, _RouteState] = {}
        self._lane_cursor: dict[str, RouteKey | None] = {}
        self._item_cursor: dict[tuple[str, RouteKey], str] = {}
        self._active_items: set[str] = set()
        self._executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(
                max_workers=self.policy.max_workers,
                thread_name_prefix="dispatch-io",
            )
            if self.policy.max_workers > 1
            else None
        )

    @property
    def executor(self) -> ThreadPoolExecutor | None:
        return self._executor

    def now(self) -> float:
        return self._clock()

    def close(self, *, wait: bool = True) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=wait)
            self._executor = None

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

    def release(
        self,
        route: RouteKey,
        *,
        transport_failed: bool,
        item_id: str | None = None,
        now: float | None = None,
    ) -> None:
        t = self._clock() if now is None else now
        with self._lock:
            if item_id is not None:
                self._active_items.discard(item_id)
            state = self._state(route)
            state.in_flight = max(0, state.in_flight - 1)
            state.probing = False
            if transport_failed:
                state.consecutive_failures += 1
                if state.consecutive_failures >= self.policy.route_failure_threshold:
                    exponent = state.consecutive_failures - self.policy.route_failure_threshold
                    delay = min(
                        self.policy.route_backoff_max_sec,
                        self.policy.route_backoff_base_sec * (2**exponent),
                    )
                    state.backoff_until = t + delay
            else:
                state.consecutive_failures = 0
                state.backoff_until = 0.0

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
