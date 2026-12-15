"""本地实例日志。单个 (控制 ID, Owner 代次) 只有一个写者，读者只跟随已完成的行。"""

import fcntl
import json
import os
import re
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import sqlalchemy as sa

from strider_console.models import crawl_run, execution
from strider_console.services.access import Denied, NotFound
from strider_console.services.triggers import authorize_run

NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


class InvalidCursor(ValueError):
    pass


def parse_node_proxies(raw: str | dict | None) -> dict[str, dict]:
    """解析受信任的节点日志代理配置（只允许平台配置提供，不接受外部请求输入）。"""
    if not raw:
        return {}
    data = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(data, dict):
        return {}
    parsed = {}
    for node_id, cfg in data.items():
        if not isinstance(node_id, str) or not NODE_ID_RE.fullmatch(node_id):
            continue
        if not isinstance(cfg, dict):
            continue
        url = cfg.get("base_url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            continue
        entry = {"base_url": url.rstrip("/")}
        if isinstance(cfg.get("token"), str) and cfg["token"]:
            entry["token"] = cfg["token"]
        parsed[node_id] = entry
    return parsed


def parse_loki_config(
    raw_url: str | None,
    *,
    token: str | None = None,
    tenant_id: str | None = None,
) -> dict | None:
    """解析受信任的 Loki 历史日志读端配置（仅平台配置提供，不接受外部请求输入）。"""
    if not isinstance(raw_url, str) or not raw_url.strip():
        return None
    url = raw_url.strip()
    if not url.startswith(("http://", "https://")):
        return None
    cfg: dict[str, str] = {"base_url": url.rstrip("/")}
    if isinstance(token, str) and token.strip():
        cfg["token"] = token.strip()
    if isinstance(tenant_id, str) and tenant_id.strip():
        cfg["tenant_id"] = tenant_id.strip()
    return cfg


def capabilities_for(
    snapshot: dict,
    *,
    log_root: str | None = None,
    node_proxies: dict[str, dict] | None = None,
    loki_url: str | None = None,
) -> dict:
    """明确返回运行实例的后端与遥测采集能力，避免前端把未配置误判为目录权限故障。"""
    dep = snapshot.get("deployment") or {}
    backend = dep.get("backend", "docker" if dep.get("node") else "local")
    node_id = (dep.get("node") or {}).get("id")
    root = os.environ.get("CONSOLE_LOG_ROOT") if log_root is None else log_root
    proxies = (
        parse_node_proxies(os.environ.get("CONSOLE_NODE_LOG_PROXIES"))
        if node_proxies is None
        else node_proxies
    )
    loki_cfg = parse_loki_config(os.environ.get("CONSOLE_LOKI_URL") if loki_url is None else loki_url)

    if backend == "local":
        if root:
            log_cap = {"available": True, "mode": "local_journal", "reason": None}
        elif loki_cfg:
            log_cap = {"available": True, "mode": "loki", "reason": None}
        else:
            log_cap = {"available": False, "mode": "unconfigured", "reason": "logs_unconfigured"}
    else:
        if node_id and node_id in proxies:
            log_cap = {"available": True, "mode": "node_proxy", "reason": None}
        elif root:
            log_cap = {"available": True, "mode": "central_journal", "reason": None}
        elif loki_cfg:
            log_cap = {"available": True, "mode": "loki", "reason": None}
        else:
            log_cap = {
                "available": False,
                "mode": "unconfigured",
                "reason": "remote_logs_unconfigured",
            }
    return {
        "execution_backend": backend,
        "logs": log_cap,
        "metrics": {
            "available": log_cap["available"],
            "mode": log_cap["mode"],
            "structured": True,
            "reason": log_cap["reason"],
        },
        "cooperation": "cooperation" in snapshot,
        "recovery": snapshot.get("recovery_mode", "none") != "none",
    }


def instance(conn, operator, run_id, execution_id, *, subscribe=False, metrics=False):
    row = conn.execute(
        sa.select(
            crawl_run.c.id,
            crawl_run.c.trigger_id,
            crawl_run.c.snapshot,
            crawl_run.c.created_at.label("run_created_at"),
            execution.c.id.label("execution_id"),
            execution.c.control_run_id,
            execution.c.owner_epoch,
        )
        .select_from(
            crawl_run.outerjoin(
                execution,
                sa.and_(
                    execution.c.crawl_run_id == crawl_run.c.id,
                    execution.c.id == execution_id,
                ),
            )
        )
        .where(crawl_run.c.id == run_id)
    ).one_or_none()
    if not row:
        raise NotFound
    action = "logs.subscribe" if subscribe else "logs.read"
    grant = authorize_run(conn, operator, row, "metrics.read" if metrics else action)
    if row.execution_id is None:
        # 只记确属本范围的运行 ID，不把外来实例号或任意参数写进审计。
        raise Denied(
            404,
            reason="execution_mismatch",
            action=grant.action,
            role=grant.role,
            account_id=operator.caller,
            project_id=grant.project_id,
            environment=grant.environment,
            object_id=row.id,
        )
    grant.record(conn, "access_granted")
    return row


def directory(root, control_id, epoch, *, node_id: str | None = None):
    # 目录仅接受平台分配的控制 ID 与可信节点 ID；执行 ID、游标和业务参数都不能选路径。
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or epoch < 1:
        raise ValueError("无效的日志实例")
    base = Path(root)
    if node_id is not None:
        if not NODE_ID_RE.fullmatch(node_id):
            raise ValueError("无效的节点标识")
        return base / "nodes" / node_id / control_id / str(epoch)
    return base / control_id / str(epoch)


def resolve_directory(root, control_id, epoch, *, node_id: str | None = None):
    """优先查找节点专属挂载目录，兼容中央共享存储目录。"""
    if node_id:
        node_dir = directory(root, control_id, epoch, node_id=node_id)
        if node_dir.is_dir():
            return node_dir
    return directory(root, control_id, epoch)


class ProxyReader:
    """受控节点代理日志读者：保持与本地 Reader 一致的游标、分页、撤权和缺口语义。"""

    def __init__(self, proxy_cfg: dict, control_id: str, execution_id: str, epoch: int):
        self.base_url = proxy_cfg["base_url"]
        self.token = proxy_cfg.get("token")
        self.control_id = control_id
        self.execution_id = execution_id
        self.epoch = epoch
        self.prefix = f"{execution_id}:{epoch}:"

    def page(self, cursor, limit):
        if cursor is not None:
            if not cursor.startswith(self.prefix) or not re.fullmatch(
                r"([1-9][0-9]{0,17}):(0|[1-9][0-9]{0,17})", cursor[len(self.prefix) :]
            ):
                raise InvalidCursor
        params = {
            "control_run_id": self.control_id,
            "execution_id": self.execution_id,
            "owner_epoch": str(self.epoch),
            "limit": str(limit),
        }
        if cursor is not None:
            params["cursor"] = cursor
        url = f"{self.base_url}/internal/logs?{urllib.parse.urlencode(params)}"
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 400:
                raise InvalidCursor from exc
            return {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "gap": "remote_proxy_unavailable",
            }
        except (OSError, ValueError):
            return {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "gap": "remote_proxy_unavailable",
            }
        if not isinstance(data, dict) or not isinstance(data.get("events"), list):
            return {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "gap": "remote_proxy_unavailable",
            }
        return {
            "execution_id": self.execution_id,
            "owner_epoch": self.epoch,
            "events": data["events"],
            "next_cursor": data.get("next_cursor", cursor),
            "closed": bool(data.get("closed", False)),
            **({"gap": data["gap"]} if data.get("gap") else {}),
        }

    def stream(self, page, limit, *, authorized=None):
        heartbeat = time.monotonic()
        yield ": connected\n\n"
        while True:
            if authorized and not authorized():
                return
            for event in page["events"]:
                data = json.dumps(event, ensure_ascii=False)
                yield f"id: {event['cursor']}\nevent: {event['type']}\ndata: {data}\n\n"
            if page.get("gap"):
                data = json.dumps({"type": "gap", "reason": page["gap"]})
                yield f"event: gap\ndata: {data}\n\n"
                return
            if page["closed"]:
                return
            if not page["events"]:
                if time.monotonic() - heartbeat >= 10:
                    yield ": heartbeat\n\n"
                    heartbeat = time.monotonic()
                time.sleep(0.2)
            page = self.page(page["next_cursor"], limit)


def serve_node_logs(root, *, control_run_id: str, execution_id: str, owner_epoch: int, cursor, limit: int, node_id: str | None = None):
    """节点侧受控日志代理读接口实现，复用同一 Reader 游标与分段协议。"""
    path = resolve_directory(root, control_run_id, owner_epoch, node_id=node_id)
    return Reader(path, execution_id, owner_epoch).page(cursor, limit)


class LokiReader:
    """受 Console 授权收敛的只读 Loki 历史日志读者。

    只接受后端从已授权运行记录解析出的 control_run_id、owner_epoch 与时间窗，
    绝不接受前端传入任意 LogQL 或高基数标签查询。
    """

    def __init__(
        self,
        loki_cfg: dict,
        control_id: str,
        execution_id: str,
        epoch: int,
        *,
        node_id: str | None = None,
        run_created_at: datetime | None = None,
    ):
        if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or epoch < 1:
            raise ValueError("无效的日志实例")
        if node_id is not None and not NODE_ID_RE.fullmatch(node_id):
            raise ValueError("无效的节点标识")
        self.base_url = loki_cfg["base_url"]
        self.token = loki_cfg.get("token")
        self.tenant_id = loki_cfg.get("tenant_id")
        self.control_id = control_id
        self.execution_id = execution_id
        self.epoch = epoch
        self.node_id = node_id
        self.run_created_at = run_created_at
        self.prefix = f"{execution_id}:{epoch}:loki:"

    def _build_query(self) -> str:
        selectors = ['service="strider-console"']
        if self.node_id:
            selectors.append(f'node="{self.node_id}"')
        return (
            "{"
            + ", ".join(selectors)
            + f'}} | json | control_run_id="{self.control_id}" | owner_epoch="{self.epoch}"'
        )

    def _parse_cursor(self, cursor: str | None) -> tuple[int, int, int | None] | None:
        if cursor is None:
            return None
        if not cursor.startswith(self.prefix):
            raise InvalidCursor
        match = re.fullmatch(
            r"([0-9]{1,22}):([0-9]{1,9})(?::s([0-9]{1,12}))?",
            cursor[len(self.prefix) :],
        )
        if not match:
            raise InvalidCursor
        last_seq = int(match[3]) if match[3] is not None else None
        return int(match[1]), int(match[2]), last_seq

    def _default_start_ns(self, now_ts: float) -> int:
        if self.run_created_at is not None:
            dt = self.run_created_at
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return max(0, int((dt.timestamp() - 60.0) * 1_000_000_000))
        return max(0, int((now_ts - 7 * 86400) * 1_000_000_000))

    def page(self, cursor, limit):
        parsed_cursor = self._parse_cursor(cursor)
        now_ts = time.time()
        start_ns = parsed_cursor[0] if parsed_cursor is not None else self._default_start_ns(now_ts)
        end_ns = int((now_ts + 60.0) * 1_000_000_000)
        fetch_limit = min(500, limit + (parsed_cursor[1] + 2 if parsed_cursor is not None else 0))
        params = {
            "query": self._build_query(),
            "start": str(start_ns),
            "end": str(end_ns),
            "limit": str(fetch_limit),
            "direction": "FORWARD",
        }
        url = f"{self.base_url}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}"
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.tenant_id:
            headers["X-Scope-OrgID"] = self.tenant_id
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except (urllib.error.HTTPError, OSError, ValueError):
            return {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "gap": "loki_unavailable",
            }
        streams = ((data.get("data") or {}).get("result") or []) if isinstance(data, dict) else []
        parsed_rows: list[tuple[int, int, int, dict]] = []
        order_idx = 0
        for stream in streams:
            for item in stream.get("values") or ():
                if not (isinstance(item, list) and len(item) == 2 and str(item[0]).isdecimal()):
                    continue
                ts_ns = int(item[0])
                raw_line = str(item[1])
                try:
                    parsed = json.loads(raw_line)
                except ValueError:
                    parsed = {"type": "log", "message": raw_line}
                if not isinstance(parsed, dict):
                    parsed = {"type": "log", "message": str(parsed)}
                parsed.setdefault("type", "log")
                parsed.setdefault("at", ts_ns / 1_000_000_000)
                seq_val = parsed.get("seq")
                seq_key = seq_val if type(seq_val) is int and seq_val > 0 else (1 << 62)
                parsed_rows.append((ts_ns, seq_key, order_idx, parsed))
                order_idx += 1

        # 优先按事件源序号 seq + 时间戳稳定排序，抵抗 Alloy 多分段异步乱序摄取。
        all_have_seq = bool(parsed_rows) and all(row[1] < (1 << 62) for row in parsed_rows)
        if all_have_seq:
            parsed_rows.sort(key=lambda r: (r[1], r[0], r[2]))
        else:
            parsed_rows.sort(key=lambda r: (r[0], r[1], r[2]))

        has_end_event = any(row[3].get("type") == "end" for row in parsed_rows)
        prev_seq: int | None = 0 if parsed_cursor is None else parsed_cursor[2]
        expected_seq: int | None = (prev_seq + 1) if prev_seq is not None else None

        events = []
        next_cursor = cursor
        closed = False
        source_ended = False
        ingestion_complete = True
        gap: str | None = None
        same_ts_index: dict[int, int] = {}
        emitted_seqs: set[int] = set()

        for ts_ns, _seq_key, _ord, parsed in parsed_rows:
            idx = same_ts_index.get(ts_ns, 0)
            same_ts_index[ts_ns] = idx + 1
            ev_seq = parsed.get("seq") if type(parsed.get("seq")) is int and parsed.get("seq") > 0 else None
            if parsed_cursor is not None:
                if prev_seq is not None and ev_seq is not None:
                    if ev_seq <= prev_seq:
                        continue
                elif (ts_ns, idx) <= (parsed_cursor[0], parsed_cursor[1]):
                    continue
            if ev_seq is not None:
                if ev_seq in emitted_seqs:
                    continue
                if expected_seq is not None and ev_seq > expected_seq and has_end_event:
                    # 尾段 end 已先到但更早分段序号缺失：明确区分“源已结束”与“历史库已完整摄取”，
                    # 绝不跳过缺失段也绝不过早置 closed=True。
                    source_ended = True
                    ingestion_complete = False
                    gap = "loki_ingestion_incomplete"
                    break

            if parsed["type"] == "end":
                source_ended = True
                if ev_seq is not None and expected_seq is not None and ev_seq > expected_seq:
                    ingestion_complete = False
                    gap = "loki_ingestion_incomplete"
                    break
                cur = (
                    f"{self.prefix}{ts_ns}:{idx}:s{ev_seq}"
                    if ev_seq is not None
                    else f"{self.prefix}{ts_ns}:{idx}"
                )
                events.append({**parsed, "cursor": cur})
                next_cursor = cur
                closed = True
                break

            cur = (
                f"{self.prefix}{ts_ns}:{idx}:s{ev_seq}"
                if ev_seq is not None
                else f"{self.prefix}{ts_ns}:{idx}"
            )
            events.append({**parsed, "cursor": cur})
            next_cursor = cur
            if ev_seq is not None:
                emitted_seqs.add(ev_seq)
                if expected_seq is not None:
                    expected_seq = ev_seq + 1
            if len(events) >= limit:
                break

        result = {
            "execution_id": self.execution_id,
            "owner_epoch": self.epoch,
            "events": events,
            "next_cursor": next_cursor,
            "closed": closed,
            "source_ended": source_ended,
            "ingestion_complete": ingestion_complete,
        }
        if gap is not None:
            result["gap"] = gap
        return result

    def stream(self, page, limit, *, authorized=None):
        return ProxyReader.stream(self, page, limit, authorized=authorized)


def _iter_journal_dirs(root: str | Path):
    base = Path(root)
    if not base.is_dir():
        return
    # 支持 <root>/<run_id>/<epoch> 与 <root>/nodes/<node_id>/<run_id>/<epoch> 两种布局
    run_re = re.compile(r"run_[0-9a-f]{32}")
    for candidate in base.iterdir():
        if not candidate.is_dir():
            continue
        if candidate.name == "nodes":
            for node_dir in candidate.iterdir():
                if not node_dir.is_dir() or not NODE_ID_RE.fullmatch(node_dir.name):
                    continue
                for run_dir in node_dir.iterdir():
                    if not run_dir.is_dir() or not run_re.fullmatch(run_dir.name):
                        continue
                    for epoch_dir in run_dir.iterdir():
                        if epoch_dir.is_dir() and epoch_dir.name.isdecimal():
                            yield epoch_dir
        elif run_re.fullmatch(candidate.name):
            for epoch_dir in candidate.iterdir():
                if epoch_dir.is_dir() and epoch_dir.name.isdecimal():
                    yield epoch_dir


def journal_disk_usage(root: str | Path) -> tuple[int, int]:
    """统计日志根目录下所有实例 Journal 目录数量与总占用字节数。"""
    dir_count = 0
    total_bytes = 0
    for epoch_dir in _iter_journal_dirs(root):
        dir_count += 1
        try:
            for item in epoch_dir.iterdir():
                if item.is_file():
                    total_bytes += item.stat().st_size
        except OSError:
            continue
    return dir_count, total_bytes


def prune_node_journals(
    root: str | Path,
    *,
    max_total_bytes: int | None = None,
    max_age_seconds: float | None = None,
    now: float | None = None,
) -> dict[str, int]:
    """按时间与节点总容量上限安全清理非活跃历史 Journal 目录，绝不删除正在写入中的实例目录。"""
    now_ts = time.time() if now is None else float(now)
    removed_dirs = 0
    freed_bytes = 0
    skipped_active = 0
    inactive_entries: list[tuple[float, Path, int]] = []
    active_bytes = 0
    active_dirs = 0

    for epoch_dir in _iter_journal_dirs(root):
        try:
            with _lease(epoch_dir, write=False) as inactive:
                size = 0
                latest_mtime = epoch_dir.stat().st_mtime
                for item in epoch_dir.iterdir():
                    if item.is_file():
                        st = item.stat()
                        size += st.st_size
                        if st.st_mtime > latest_mtime:
                            latest_mtime = st.st_mtime
                if not inactive:
                    skipped_active += 1
                    active_dirs += 1
                    active_bytes += size
                    continue
                inactive_entries.append((latest_mtime, epoch_dir, size))
        except OSError:
            continue

    def _delete_dir(target: Path) -> bool:
        try:
            shutil.rmtree(target)
            try:
                target.parent.rmdir()
            except OSError:
                pass
            return True
        except OSError:
            return False

    survivors: list[tuple[float, Path, int]] = []
    # 阶段 1：先按最大保留时长清理过期历史目录
    for mtime, target, size in sorted(inactive_entries, key=lambda item: (item[0], str(item[1]))):
        if max_age_seconds is not None and (now_ts - mtime) > max_age_seconds:
            if _delete_dir(target):
                removed_dirs += 1
                freed_bytes += size
                continue
        survivors.append((mtime, target, size))

    remaining_bytes = active_bytes + sum(size for _, _, size in survivors)
    # 阶段 2：若总字节数仍超出节点预算，按最老 mtime 逐目录淘汰非活跃历史目录
    if max_total_bytes is not None and remaining_bytes > max_total_bytes:
        kept: list[tuple[float, Path, int]] = []
        for mtime, target, size in survivors:
            if remaining_bytes > max_total_bytes and _delete_dir(target):
                removed_dirs += 1
                freed_bytes += size
                remaining_bytes -= size
            else:
                kept.append((mtime, target, size))
        survivors = kept

    return {
        "removed_dirs": removed_dirs,
        "freed_bytes": freed_bytes,
        "remaining_dirs": active_dirs + len(survivors),
        "remaining_bytes": remaining_bytes,
        "skipped_active": skipped_active,
    }


@contextmanager
def _lease(path, *, write=False):
    # 读者不等写者。Supervisor 意外退出释放锁，读者可据此识别未封口的末段。
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX if write else fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True
    finally:
        os.close(fd)


def inspect_journal_state(path: Path) -> dict:
    """只读检查实例日志目录的现有分段、封口状态与源日志水位，用于节点重启后安全续采。

    关键约束：
    - 仅业务日志/指标事件（非采集器健康 gap、非 docker_cli 诊断）推进源日志水位；
    - 扫描所有保留分段，防止末段仅含 collector_interrupted 时丢失上游源水位；
    - 同时收集恢复窗口边界的 source_fp 多重集，用于续采重叠段去重。
    """
    state = {
        "exists": False,
        "sealed": False,
        "last_generation": 0,
        "last_seq": 0,
        "last_metric_sample": 0,
        "last_metric_counts": None,
        "last_at": None,
        "durable_source_ts": None,
        "durable_source_ts_ns": None,
        "resume_since": None,
        "boundary_fingerprints": {},
    }
    if not path.is_dir():
        return state
    files = sorted(int(p.stem) for p in path.glob("*.jsonl") if p.stem.isdecimal())
    if not files:
        return state
    last_gen = files[-1]
    state["exists"] = True
    state["last_generation"] = last_gen
    state["sealed"] = _tail_event_is_end(path / f"{last_gen}.jsonl")

    last_seq = 0
    last_metric_sample = 0
    last_metric_counts: tuple[int, int] | None = None
    last_business_at: float | None = None
    stream_watermarks: dict[str, tuple[int, str, float]] = {}
    recent_business_events: list[tuple[str, int | None, float | None, str | None]] = []

    for gen in files:
        try:
            with (path / f"{gen}.jsonl").open("rb") as stream:
                while line := stream.readline():
                    if not line.endswith(b"\n"):
                        break
                    event = json.loads(line)
                    if not isinstance(event, dict):
                        continue
                    ev_type = event.get("type")
                    seq = event.get("seq")
                    if type(seq) is int and seq > last_seq:
                        last_seq = seq
                    if ev_type == "metric":
                        sample = event.get("sample")
                        if type(sample) is int and sample > last_metric_sample:
                            last_metric_sample = sample
                            succ = event.get("succeeded")
                            fail = event.get("failed")
                            if type(succ) is int and type(fail) is int:
                                last_metric_counts = (succ, fail)

                    # 采集器健康事件（gap/end/docker_cli）绝不推进业务源日志水位。
                    is_business = ev_type in ("log", "metric") and event.get("source") != "docker_cli"
                    if not is_business:
                        continue

                    stream_name = event.get("stream") if isinstance(event.get("stream"), str) else "stdout"
                    at = event.get("at")
                    obs = event.get("observed_at")
                    obs_val = (
                        float(obs)
                        if type(obs) in (int, float)
                        else (float(at) if type(at) in (int, float) else 0.0)
                    )
                    at_val = float(at) if type(at) in (int, float) else None
                    if at_val is not None and (last_business_at is None or at_val > last_business_at):
                        last_business_at = at_val

                    src_ts = event.get("source_ts")
                    src_ns = event.get("source_ts_ns")
                    if isinstance(src_ts, str) and type(src_ns) is int and src_ns >= 0:
                        prev = stream_watermarks.get(stream_name)
                        if prev is None or src_ns >= prev[0]:
                            stream_watermarks[stream_name] = (src_ns, src_ts, obs_val)

                    src_fp = event.get("source_fp")
                    recent_business_events.append(
                        (
                            stream_name,
                            src_ns if type(src_ns) is int else None,
                            at_val,
                            src_fp if isinstance(src_fp, str) else None,
                        )
                    )
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            continue

    durable_ns: int | None = None
    durable_ts: str | None = None
    if stream_watermarks:
        if len(stream_watermarks) == 1:
            durable_ns, durable_ts, _ = next(iter(stream_watermarks.values()))
        else:
            latest_obs = max(v[2] for v in stream_watermarks.values())
            active_streams = [v for v in stream_watermarks.values() if latest_obs - v[2] <= 60.0]
            chosen = min(active_streams or list(stream_watermarks.values()), key=lambda item: item[0])
            durable_ns, durable_ts, _ = chosen

    boundary_fps: dict[str, int] = {}
    if durable_ns is not None:
        for _sname, src_ns, _at_val, src_fp in recent_business_events:
            if src_fp and src_ns is not None and src_ns >= durable_ns:
                boundary_fps[src_fp] = boundary_fps.get(src_fp, 0) + 1
        resume_since: str | int | None = durable_ts
    elif last_business_at is not None:
        floor_sec = int(last_business_at)
        for _sname, _src_ns, at_val, src_fp in recent_business_events:
            if src_fp and at_val is not None and int(at_val) >= floor_sec:
                boundary_fps[src_fp] = boundary_fps.get(src_fp, 0) + 1
        resume_since = floor_sec
    else:
        resume_since = None

    state["last_seq"] = last_seq
    state["last_metric_sample"] = last_metric_sample
    state["last_metric_counts"] = last_metric_counts
    state["last_at"] = last_business_at
    state["durable_source_ts"] = durable_ts
    state["durable_source_ts_ns"] = durable_ns
    state["resume_since"] = resume_since
    state["boundary_fingerprints"] = boundary_fps
    return state


def _tail_event_is_end(file_path: Path) -> bool:
    """兼容裸 {"type":"end"} 与带控制身份字段的 {"type":"end","control_run_id":...} 封口标记。"""
    with file_path.open("rb") as last:
        end_pos = last.seek(0, os.SEEK_END)
        if end_pos == 0:
            return False
        chunk_size = min(end_pos, 4096)
        last.seek(end_pos - chunk_size)
        raw = last.read(chunk_size)
    if not raw.endswith(b"\n"):
        return False
    lines = raw.splitlines()
    if not lines:
        return False
    try:
        event = json.loads(lines[-1])
    except (ValueError, UnicodeDecodeError):
        return False
    return isinstance(event, dict) and event.get("type") == "end"


class Journal:
    """只接收已脱敏的单行事件。失败后换代，不能在半行后面续写。"""

    def __init__(self, path, segment_bytes, keep, *, resume: bool = False):
        self.path = path
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.resume = bool(resume)
        self.generation = 0
        self.file = None
        self.failed = 0

    def close(self):
        if self.file is not None:
            stream, self.file = self.file, None
            stream.close()

    def _append(self, event):
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
        rotate = self.file is None or self.file.tell() + len(line) > self.segment_bytes
        if rotate:
            self.close()
            # 首行写成才淘汰旧段。磁盘满或无法删除旧段时只重试同一个暂存文件。
            pending = self.path / ".next"
            self.file = pending.open("wb", buffering=0)
        if self.file.write(line) != len(line):
            raise OSError("日志短写")
        if rotate:
            number = self.generation + 1
            if number > self.keep:
                (self.path / f"{number - self.keep}.jsonl").unlink(missing_ok=True)
            pending.rename(self.path / f"{number}.jsonl")
            self.generation = number

    def emit(self, event):
        try:
            if self.failed:
                self._append({"type": "gap", "reason": "write_failed", "count": self.failed})
                self.failed = 0
            self._append(event)
        except OSError:
            self.failed += 1
            self.close()

    @contextmanager
    def writing(self):
        self.path.mkdir(mode=0o700, parents=True, exist_ok=self.resume)
        with _lease(self.path, write=True):
            if self.resume:
                existing = [int(p.stem) for p in self.path.glob("*.jsonl") if p.stem.isdecimal()]
                if existing:
                    self.generation = max(self.generation, max(existing))
            try:
                yield
            finally:
                self.close()


class Reader:
    def __init__(self, path, execution_id, epoch):
        self.path = path
        self.execution_id = execution_id
        self.epoch = epoch
        self.prefix = f"{execution_id}:{epoch}:"

    def _parse(self, cursor):
        if cursor is None:
            return 1, 0
        if not cursor.startswith(self.prefix):
            raise InvalidCursor
        match = re.fullmatch(r"([1-9][0-9]{0,17}):(0|[1-9][0-9]{0,17})", cursor[len(self.prefix) :])
        if not match:
            raise InvalidCursor
        return int(match[1]), int(match[2])

    def page(self, cursor, limit):
        generation, offset = self._parse(cursor)
        result = {
            "execution_id": self.execution_id,
            "owner_epoch": self.epoch,
            "events": [],
            "next_cursor": cursor,
            "closed": False,
        }

        def add(event, number, position):
            value = f"{self.prefix}{number}:{position}"
            result["events"].append({**event, "cursor": value})
            result["next_cursor"] = value

        try:
            with _lease(self.path) as inactive:
                files = sorted(int(p.stem) for p in self.path.glob("*.jsonl") if p.stem.isdecimal())
                if not files:
                    return {**result, "gap": "collector_interrupted"} if inactive else result
                if generation > files[-1]:
                    raise InvalidCursor
                for number in files:
                    if number < generation:
                        continue
                    if number > generation:
                        add({"type": "gap", "reason": "expired"}, number, 0)
                        offset = 0
                        if len(result["events"]) >= limit:
                            return result
                    with (self.path / f"{number}.jsonl").open("rb") as stream:
                        if offset:
                            stream.seek(offset - 1)
                            if stream.read(1) != b"\n":
                                raise InvalidCursor
                        while line := stream.readline():
                            if not line.endswith(b"\n"):
                                break
                            event = json.loads(line)
                            add(event, number, stream.tell())
                            if event["type"] == "end":
                                result["closed"] = True
                                return result
                            if len(result["events"]) >= limit:
                                return result
                    generation, offset = number + 1, 0
                if inactive:
                    # 已读完最后一条后的重连，或未能写出结束标记的异常退出。
                    if _tail_event_is_end(self.path / f"{files[-1]}.jsonl"):
                        result["closed"] = True
                    else:
                        result["gap"] = "collector_interrupted"
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            result["gap"] = "unavailable"
        return result

    def stream(self, page, limit, *, authorized=None):
        # 不跨 yield 持有 SQL 连接、文件或锁。重连时以每条事件的结束偏移继续。
        heartbeat = time.monotonic()
        yield ": connected\n\n"
        while True:
            if authorized and not authorized():
                return
            for event in page["events"]:
                data = json.dumps(event, ensure_ascii=False)
                yield f"id: {event['cursor']}\nevent: {event['type']}\ndata: {data}\n\n"
            if page.get("gap"):
                data = json.dumps({"type": "gap", "reason": page["gap"]})
                yield f"event: gap\ndata: {data}\n\n"
                return
            if page["closed"]:
                return
            if not page["events"]:
                if time.monotonic() - heartbeat >= 10:
                    yield ": heartbeat\n\n"
                    heartbeat = time.monotonic()
                time.sleep(0.2)
            page = self.page(page["next_cursor"], limit)
