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
from uuid import uuid4

import sqlalchemy as sa

from strider_console.models import crawl_run, execution
from strider_console.services.access import Denied, NotFound
from strider_console.services.triggers import authorize_run

NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
PERMANENT_LOG_GAP_REASONS = frozenset(
    {
        "write_failed",
        "backpressure",
        "line_too_long",
        "expired",
        "collector_interrupted",
        "metrics_missing",
        "metrics_interrupted",
    }
)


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
    node_id: str | None = None,
) -> dict:
    """明确返回运行实例的后端与遥测采集能力，避免前端把未配置误判为目录权限故障。"""
    dep = snapshot.get("deployment") or {}
    backend = dep.get("backend", "docker" if dep.get("node") else "local")
    resolved_node_id = node_id if node_id is not None else (dep.get("node") or {}).get("id")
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
        if resolved_node_id and resolved_node_id in proxies:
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
            execution.c.recovery,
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

    def _build_query(self, *, min_seq: int | None = None) -> str:
        selectors = ['service="strider-console"']
        if self.node_id:
            selectors.append(f'node="{self.node_id}"')
        base = (
            "{"
            + ", ".join(selectors)
            + f'}} | json | control_run_id="{self.control_id}" | owner_epoch="{self.epoch}"'
        )
        if min_seq is not None and min_seq > 0:
            return f"{base} | seq >= {int(min_seq)}"
        return base

    def _parse_cursor(self, cursor: str | None) -> tuple[int, int, int | None, bool] | None:
        if cursor is None:
            return None
        if not cursor.startswith(self.prefix):
            raise InvalidCursor
        match = re.fullmatch(
            r"([0-9]{1,22}):([0-9]{1,9})(?::s([0-9]{1,12}))?(?::g([01]))?",
            cursor[len(self.prefix) :],
        )
        if not match:
            raise InvalidCursor
        last_seq = int(match[3]) if match[3] is not None else None
        had_perm_gap = match[4] == "1"
        return int(match[1]), int(match[2]), last_seq, had_perm_gap

    def _default_start_ns(self, now_ts: float) -> int:
        if self.run_created_at is not None:
            dt = self.run_created_at
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return max(0, int((dt.timestamp() - 60.0) * 1_000_000_000))
        return max(0, int((now_ts - 7 * 86400) * 1_000_000_000))

    def _fetch_range(
        self,
        *,
        start_ns: int,
        end_ns: int,
        fetch_limit: int,
        direction: str = "FORWARD",
        min_seq: int | None = None,
    ) -> tuple[list[tuple[int, int | None, str, dict]], bool]:
        params = {
            "query": self._build_query(min_seq=min_seq),
            "start": str(start_ns),
            "end": str(end_ns),
            "limit": str(fetch_limit),
            "direction": direction,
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
            return [], True
        streams = ((data.get("data") or {}).get("result") or []) if isinstance(data, dict) else []
        batch: list[tuple[int, int | None, str, dict]] = []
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
                ev_seq = seq_val if type(seq_val) is int and seq_val > 0 else None
                batch.append((ts_ns, ev_seq, raw_line, parsed))
        batch.sort(key=lambda r: r[0])
        return batch, False

    @staticmethod
    def _is_permanent_gap(ev: dict) -> bool:
        if ev.get("type") != "gap":
            return False
        if ev.get("permanent") is True:
            return True
        if ev.get("permanent") is False:
            return False
        return str(ev.get("reason", "")) in PERMANENT_LOG_GAP_REASONS

    @classmethod
    def _contiguous_ready(cls, by_seq: dict[int, tuple[int, dict]], expected_seq: int, target_count: int) -> bool:
        cur = expected_seq
        count = 0
        while count < target_count:
            item = by_seq.get(cur)
            if item is None:
                return False
            _, ev = item
            count += 1
            if ev.get("type") == "end":
                return True
            if cls._is_permanent_gap(ev):
                lost_from = ev.get("lost_seq_from")
                lost_to = ev.get("lost_seq_to")
                if type(lost_from) is int and type(lost_to) is int and lost_from == cur and lost_to >= lost_from:
                    cur = lost_to + 1
                    continue
            cur += 1
        return True

    def _collect_window(
        self,
        *,
        start_ns: int,
        end_ns: int,
        initial_limit: int,
        expected_seq: int | None,
        target_count: int,
        by_seq: dict[int, tuple[int, dict]],
        raw_rows: list[tuple[int, int | None, int, dict]],
        seen_raw_keys: set[tuple[int, str, int]],
        max_pages: int = 10,
        direction: str = "FORWARD",
        min_seq: int | None = None,
    ) -> bool:
        """在 Loki query_range 时间分页契约下有界前向或反向拉取并去重合并，支持 seq 下推过滤。"""
        cur_start = start_ns
        cur_end = end_ns
        chunk_limit = min(500, max(1, initial_limit))
        for _ in range(max_pages):
            batch, failed = self._fetch_range(
                start_ns=cur_start,
                end_ns=cur_end,
                fetch_limit=chunk_limit,
                direction=direction,
                min_seq=min_seq,
            )
            if failed:
                return False
            per_ts_occ: dict[tuple[int, str], int] = {}
            added_any = False
            for ts_ns, ev_seq, raw_line, parsed in batch:
                occ_key = (ts_ns, raw_line)
                occ = per_ts_occ.get(occ_key, 0)
                per_ts_occ[occ_key] = occ + 1
                if ev_seq is not None:
                    if ev_seq not in by_seq:
                        by_seq[ev_seq] = (ts_ns, parsed)
                        added_any = True
                raw_key = (ts_ns, raw_line, occ)
                if raw_key not in seen_raw_keys:
                    seen_raw_keys.add(raw_key)
                    raw_rows.append((ts_ns, ev_seq, len(raw_rows), parsed))
                    added_any = True

            if len(batch) < chunk_limit:
                break
            if expected_seq is not None and by_seq and self._contiguous_ready(by_seq, expected_seq, target_count):
                break
            if direction == "BACKWARD":
                first_ts = batch[0][0]
                if first_ts < cur_end:
                    cur_end = first_ts
                else:
                    if chunk_limit >= 5000:
                        break
                    chunk_limit = min(5000, max(chunk_limit * 2, len(batch) * 2))
            else:
                last_ts = batch[-1][0]
                if last_ts > cur_start:
                    cur_start = last_ts
                else:
                    if chunk_limit >= 5000:
                        break
                    chunk_limit = min(5000, max(chunk_limit * 2, len(batch) * 2))
        return True

    def page(self, cursor, limit):
        parsed_cursor = self._parse_cursor(cursor)
        now_ts = time.time()
        default_start_ns = self._default_start_ns(now_ts)
        start_ns = parsed_cursor[0] if parsed_cursor is not None else default_start_ns
        end_ns = int((now_ts + 60.0) * 1_000_000_000)
        initial_limit = min(500, max(1, limit) + (parsed_cursor[1] + 2 if parsed_cursor is not None else 0))

        prev_seq: int | None = 0 if parsed_cursor is None else parsed_cursor[2]
        prior_had_perm_gap = bool(parsed_cursor[3]) if parsed_cursor is not None else False
        expected_seq: int | None = (prev_seq + 1) if prev_seq is not None else None

        by_seq: dict[int, tuple[int, dict]] = {}
        raw_rows: list[tuple[int, int | None, int, dict]] = []
        seen_raw_keys: set[tuple[int, str, int]] = set()

        def _unavailable_page():
            return {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": [],
                "next_cursor": cursor,
                "closed": False,
                "source_ended": False,
                "ingestion_complete": False,
                "history_complete": False,
                "permanent_gaps": [],
                "gap": "loki_unavailable",
            }

        ok = self._collect_window(
            start_ns=start_ns,
            end_ns=end_ns,
            initial_limit=initial_limit,
            expected_seq=expected_seq,
            target_count=limit,
            by_seq=by_seq,
            raw_rows=raw_rows,
            seen_raw_keys=seen_raw_keys,
        )
        if not ok:
            return _unavailable_page()

        sequenced = (parsed_cursor is not None and prev_seq is not None) or bool(by_seq)

        # 若增量时间窗未找到下一个连续序号：
        # 1) 优先通过 LogQL `| seq >= expected_seq` 下推全窗定点回查，跳过全部已确认历史（抵御万行级大运行活锁及 >60s 积压回放）；
        # 2) 若后端替身未解析 `seq >=` 过滤仍未命中，再从 start_ns 向 default_start_ns 反向翻页覆盖紧邻乱序时间戳。
        if sequenced and expected_seq is not None and start_ns > default_start_ns and expected_seq not in by_seq:
            has_higher_seq = any(s >= expected_seq for s in by_seq)
            ok_seq = self._collect_window(
                start_ns=default_start_ns,
                end_ns=end_ns,
                initial_limit=max(initial_limit, 200) if has_higher_seq else max(initial_limit, limit),
                expected_seq=expected_seq,
                target_count=limit,
                by_seq=by_seq,
                raw_rows=raw_rows,
                seen_raw_keys=seen_raw_keys,
                max_pages=10 if has_higher_seq else 2,
                direction="FORWARD",
                min_seq=expected_seq,
            )
            if not ok_seq:
                return _unavailable_page()
            if expected_seq not in by_seq:
                ok_back = self._collect_window(
                    start_ns=default_start_ns,
                    end_ns=start_ns,
                    initial_limit=max(initial_limit, 500) if has_higher_seq else max(initial_limit, 200),
                    expected_seq=expected_seq,
                    target_count=limit,
                    by_seq=by_seq,
                    raw_rows=raw_rows,
                    seen_raw_keys=seen_raw_keys,
                    max_pages=10 if has_higher_seq else 2,
                    direction="BACKWARD",
                )
                if not ok_back:
                    return _unavailable_page()

        events = []
        next_cursor = cursor
        closed = False
        source_ended = False
        ingestion_complete = True
        gap: str | None = None
        permanent_gaps: list[dict] = []
        seen_perm_gap = prior_had_perm_gap

        if sequenced and prev_seq is not None and expected_seq is not None:
            confirmed_seq = prev_seq
            highest_seen_seq = max(by_seq.keys(), default=confirmed_seq)
            end_seqs = [s for s, (_, ev) in by_seq.items() if ev.get("type") == "end"]
            end_seq = min(end_seqs) if end_seqs else None
            source_ended = end_seq is not None

            while len(events) < limit:
                item = by_seq.get(expected_seq)
                if item is None:
                    if highest_seen_seq >= expected_seq:
                        # 无论当前页是否已出现 end，严禁越过缺失序号推进连续确认水位。
                        ingestion_complete = False
                        gap = "loki_ingestion_incomplete"
                    break

                ts_ns, parsed = item
                next_confirmed = expected_seq
                if self._is_permanent_gap(parsed):
                    seen_perm_gap = True
                    lost_from = parsed.get("lost_seq_from")
                    lost_to = parsed.get("lost_seq_to")
                    if (
                        type(lost_from) is int
                        and type(lost_to) is int
                        and lost_from == expected_seq
                        and lost_to >= lost_from
                    ):
                        next_confirmed = lost_to
                        permanent_gaps.append(
                            {
                                "reason": str(parsed.get("reason", "unknown")),
                                "from_seq": lost_from,
                                "to_seq": lost_to,
                                "count": int(parsed.get("count", lost_to - lost_from + 1)),
                            }
                        )
                    else:
                        permanent_gaps.append(
                            {
                                "reason": str(parsed.get("reason", "unknown")),
                                "from_seq": expected_seq,
                                "to_seq": expected_seq,
                                "count": int(parsed.get("count", 1)),
                            }
                        )

                confirmed_seq = next_confirmed
                if parsed["type"] == "end":
                    scan_ts_ns = ts_ns
                else:
                    unemitted_ts = [t for s, (t, _) in by_seq.items() if s > confirmed_seq]
                    scan_ts_ns = min([ts_ns, *unemitted_ts]) if unemitted_ts else ts_ns
                gap_flag = ":g1" if seen_perm_gap else ""
                cur = f"{self.prefix}{scan_ts_ns}:0:s{confirmed_seq}{gap_flag}"
                events.append({**parsed, "cursor": cur})
                next_cursor = cur
                if parsed["type"] == "end":
                    source_ended = True
                    closed = True
                    break
                expected_seq = confirmed_seq + 1

            history_complete = bool(closed and ingestion_complete and not seen_perm_gap)
            result = {
                "execution_id": self.execution_id,
                "owner_epoch": self.epoch,
                "events": events,
                "next_cursor": next_cursor,
                "closed": closed,
                "source_ended": source_ended,
                "ingestion_complete": ingestion_complete,
                "history_complete": history_complete,
                "permanent_gaps": permanent_gaps,
                "confirmed_seq": confirmed_seq,
                "highest_seen_seq": highest_seen_seq,
            }
            if end_seq is not None:
                result["end_seq"] = end_seq
            if gap is not None:
                result["gap"] = gap
            return result

        # 兼容无 seq 的历史日志记录（按时间戳与同毫秒偏移稳定分页）。
        raw_rows.sort(key=lambda r: (r[0], r[2]))
        same_ts_index: dict[int, int] = {}
        for ts_ns, _ev_seq, _ord, parsed in raw_rows:
            idx = same_ts_index.get(ts_ns, 0)
            same_ts_index[ts_ns] = idx + 1
            if parsed_cursor is not None and (ts_ns, idx) <= (parsed_cursor[0], parsed_cursor[1]):
                continue
            if self._is_permanent_gap(parsed):
                seen_perm_gap = True
                permanent_gaps.append(
                    {
                        "reason": str(parsed.get("reason", "unknown")),
                        "count": int(parsed.get("count", 1)),
                    }
                )
            gap_flag = ":g1" if seen_perm_gap else ""
            cur = f"{self.prefix}{ts_ns}:{idx}{gap_flag}"
            events.append({**parsed, "cursor": cur})
            next_cursor = cur
            if parsed["type"] == "end":
                source_ended = True
                closed = True
                break
            if len(events) >= limit:
                break

        history_complete = bool(closed and ingestion_complete and not seen_perm_gap)
        result = {
            "execution_id": self.execution_id,
            "owner_epoch": self.epoch,
            "events": events,
            "next_cursor": next_cursor,
            "closed": closed,
            "source_ended": source_ended,
            "ingestion_complete": ingestion_complete,
            "history_complete": history_complete,
            "permanent_gaps": permanent_gaps,
        }
        if gap is not None:
            result["gap"] = gap
        return result

    def stream(self, page, limit, *, authorized=None):
        """SSE 流式读取：对暂时性 loki_ingestion_incomplete 退避等待并保活重试，仅在致命缺口或封口时终止。"""
        heartbeat = time.monotonic()
        retry_attempt = 0
        yield ": connected\n\n"
        while True:
            if authorized and not authorized():
                return
            for event in page["events"]:
                data = json.dumps(event, ensure_ascii=False)
                yield f"id: {event['cursor']}\nevent: {event['type']}\ndata: {data}\n\n"
            gap_reason = page.get("gap")
            if gap_reason == "loki_ingestion_incomplete":
                delay = min(4.0, 0.5 * (2**retry_attempt))
                retry_attempt = min(retry_attempt + 1, 4)
                if time.monotonic() - heartbeat >= 10:
                    yield ": heartbeat\n\n"
                    heartbeat = time.monotonic()
                time.sleep(delay)
                page = self.page(page["next_cursor"], limit)
                continue
            retry_attempt = 0
            if gap_reason:
                data = json.dumps({"type": "gap", "reason": gap_reason})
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


def _iter_journal_dirs(root: str | Path):
    base = Path(root)
    if not base.is_dir():
        return
    # 支持 <root>/<run_id>/<epoch> 与 <root>/nodes/<node_id>/<run_id>/<epoch> 两种布局；容忍并发 GC 删除空父目录。
    run_re = re.compile(r"run_[0-9a-f]{32}")
    try:
        top_entries = list(base.iterdir())
    except OSError:
        return
    for candidate in top_entries:
        if not candidate.is_dir():
            continue
        if candidate.name == "nodes":
            try:
                node_dirs = list(candidate.iterdir())
            except OSError:
                continue
            for node_dir in node_dirs:
                if not node_dir.is_dir() or not NODE_ID_RE.fullmatch(node_dir.name):
                    continue
                try:
                    run_dirs = list(node_dir.iterdir())
                except OSError:
                    continue
                for run_dir in run_dirs:
                    if not run_dir.is_dir() or not run_re.fullmatch(run_dir.name):
                        continue
                    try:
                        epoch_dirs = list(run_dir.iterdir())
                    except OSError:
                        continue
                    for epoch_dir in epoch_dirs:
                        if epoch_dir.is_dir() and epoch_dir.name.isdecimal():
                            yield epoch_dir
        elif run_re.fullmatch(candidate.name):
            try:
                epoch_dirs = list(candidate.iterdir())
            except OSError:
                continue
            for epoch_dir in epoch_dirs:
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


def _cleanup_stale_gc_tombstones(root: str | Path) -> None:
    """清理先前进程异常退出遗留的 .gc-deleting-* 墓碑目录（仅在取得非阻塞排他锁时删除）。"""
    base = Path(root)
    if not base.is_dir():
        return
    run_re = re.compile(r"run_[0-9a-f]{32}")
    run_dirs: list[Path] = []
    try:
        for candidate in base.iterdir():
            if not candidate.is_dir():
                continue
            if candidate.name == "nodes":
                for node_dir in candidate.iterdir():
                    if not node_dir.is_dir() or not NODE_ID_RE.fullmatch(node_dir.name):
                        continue
                    for run_dir in node_dir.iterdir():
                        if run_dir.is_dir() and run_re.fullmatch(run_dir.name):
                            run_dirs.append(run_dir)
            elif run_re.fullmatch(candidate.name):
                run_dirs.append(candidate)
    except OSError:
        return
    for run_dir in run_dirs:
        try:
            for item in run_dir.iterdir():
                if not (item.is_dir() and item.name.startswith(".gc-deleting-")):
                    continue
                try:
                    fd = os.open(item, os.O_DIRECTORY | os.O_RDONLY)
                except OSError:
                    continue
                try:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        continue
                    shutil.rmtree(item, ignore_errors=True)
                finally:
                    os.close(fd)
        except OSError:
            continue


def _dir_size_and_mtime(target: Path) -> tuple[int, float]:
    size = 0
    latest_mtime = target.stat().st_mtime
    for item in target.iterdir():
        if item.is_file():
            st = item.stat()
            size += st.st_size
            if st.st_mtime > latest_mtime:
                latest_mtime = st.st_mtime
    return size, latest_mtime


def _acquire_live_write_lease(
    path: Path, *, exist_ok: bool, nonblocking: bool = False
) -> int | None:
    """获取目录排他写锁，并在持锁后复核目录仍在原路径且 inode 未被 GC 改名替换。"""
    allow_existing = bool(exist_ok)
    lock_flags = fcntl.LOCK_EX | fcntl.LOCK_NB if nonblocking else fcntl.LOCK_EX
    for _ in range(8):
        try:
            path.mkdir(mode=0o700, parents=True, exist_ok=allow_existing)
            fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
        except FileNotFoundError:
            # 父目录可能正被并发 GC 的 rmdir() 清理，或刚创建即被改名：重试创建与加锁。
            allow_existing = True
            continue
        try:
            try:
                fcntl.flock(fd, lock_flags)
            except BlockingIOError:
                os.close(fd)
                return None
            fd_stat = os.fstat(fd)
            try:
                live_stat = os.stat(path)
            except FileNotFoundError:
                os.close(fd)
                allow_existing = True
                continue
            if fd_stat.st_dev == live_stat.st_dev and fd_stat.st_ino == live_stat.st_ino:
                return fd
        except BaseException:
            os.close(fd)
            raise
        os.close(fd)
        allow_existing = True
    raise OSError(f"无法获取稳定的 Journal 目录写锁: {path}")


def prune_node_journals(
    root: str | Path,
    *,
    max_total_bytes: int | None = None,
    max_age_seconds: float | None = None,
    now: float | None = None,
) -> dict[str, int]:
    """按时间与节点总容量上限安全清理非活跃历史 Journal 目录，绝不删除正在写入或刚恢复的实例目录。"""
    now_ts = time.time() if now is None else float(now)
    _cleanup_stale_gc_tombstones(root)
    removed_dirs = 0
    freed_bytes = 0
    skipped_active = 0
    inactive_entries: list[tuple[float, Path, int]] = []
    active_bytes = 0
    active_dirs = 0

    for epoch_dir in _iter_journal_dirs(root):
        try:
            with _lease(epoch_dir, write=False) as inactive:
                size, latest_mtime = _dir_size_and_mtime(epoch_dir)
                if not inactive:
                    skipped_active += 1
                    active_dirs += 1
                    active_bytes += size
                    continue
                inactive_entries.append((latest_mtime, epoch_dir, size))
        except OSError:
            continue

    def _delete_dir(
        target: Path, *, expected_mtime: float, require_age_check: bool
    ) -> tuple[str, int]:
        """持排他非阻塞锁复核目录活性、inode 与 mtime 未刷新后，先原子改名为墓碑目录再删除。"""
        try:
            fd = os.open(target, os.O_DIRECTORY | os.O_RDONLY)
        except FileNotFoundError:
            return "already_gone", 0
        except OSError:
            return "error", 0
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                # 扫描与删除之间已有写者（如 reattach/spawn）或读者取得锁：立即放弃删除。
                return "active_conflict", 0
            fd_stat = os.fstat(fd)
            try:
                live_stat = os.stat(target)
            except FileNotFoundError:
                return "already_gone", 0
            if fd_stat.st_dev != live_stat.st_dev or fd_stat.st_ino != live_stat.st_ino:
                return "active_conflict", 0
            fresh_size, fresh_mtime = _dir_size_and_mtime(target)
            if fresh_mtime > expected_mtime + 1e-6:
                # 扫描后曾有新写入并已关闭，无论 Phase 1 还是 Phase 2 均放弃删除。
                return "active_conflict", fresh_size
            if (
                require_age_check
                and max_age_seconds is not None
                and (now_ts - fresh_mtime) <= max_age_seconds
            ):
                return "active_conflict", fresh_size
            tombstone = target.parent / f".gc-deleting-{target.name}-{uuid4().hex[:8]}"
            os.rename(target, tombstone)
            shutil.rmtree(tombstone)
            try:
                target.parent.rmdir()
            except OSError:
                pass
            return "deleted", fresh_size
        except FileNotFoundError:
            return "already_gone", 0
        except OSError:
            return "error", 0
        finally:
            os.close(fd)

    survivors: list[tuple[float, Path, int]] = []
    # 阶段 1：先按最大保留时长清理过期历史目录
    for mtime, target, size in sorted(inactive_entries, key=lambda item: (item[0], str(item[1]))):
        if max_age_seconds is not None and (now_ts - mtime) > max_age_seconds:
            status, actual_size = _delete_dir(target, expected_mtime=mtime, require_age_check=True)
            if status == "deleted":
                removed_dirs += 1
                freed_bytes += actual_size or size
                continue
            if status == "already_gone":
                continue
            if status == "active_conflict":
                skipped_active += 1
                active_dirs += 1
                active_bytes += actual_size or size
                continue
        survivors.append((mtime, target, size))

    remaining_bytes = active_bytes + sum(size for _, _, size in survivors)
    # 阶段 2：若总字节数仍超出节点预算，按最老 mtime 逐目录淘汰非活跃历史目录
    if max_total_bytes is not None and remaining_bytes > max_total_bytes:
        kept: list[tuple[float, Path, int]] = []
        for mtime, target, size in survivors:
            if remaining_bytes > max_total_bytes:
                status, actual_size = _delete_dir(target, expected_mtime=mtime, require_age_check=False)
                if status == "deleted":
                    removed_dirs += 1
                    freed_bytes += actual_size or size
                    remaining_bytes -= size
                    continue
                if status == "already_gone":
                    remaining_bytes -= size
                    continue
                if status == "active_conflict":
                    skipped_active += 1
                    new_size = actual_size or size
                    remaining_bytes += new_size - size
                    kept.append((mtime, target, new_size))
                    continue
            kept.append((mtime, target, size))
        survivors = kept

    return {
        "removed_dirs": removed_dirs,
        "freed_bytes": freed_bytes,
        "remaining_dirs": active_dirs + len(survivors),
        "remaining_bytes": max(0, remaining_bytes),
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
                    lost_to = event.get("lost_seq_to")
                    if type(lost_to) is int and lost_to > last_seq:
                        last_seq = lost_to
                    if ev_type in ("metric", "script_metric"):
                        sample = event.get("sample")
                        if type(sample) is int and sample > last_metric_sample:
                            last_metric_sample = sample
                            if ev_type == "metric":
                                succ = event.get("succeeded")
                                fail = event.get("failed")
                                if type(succ) is int and type(fail) is int:
                                    last_metric_counts = (succ, fail)

                    # 采集器健康事件（gap/end/docker_cli）绝不推进业务源日志水位。
                    is_business = ev_type in ("log", "metric", "script_metric") and event.get("source") != "docker_cli"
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

    def __init__(self, path, segment_bytes, keep, *, resume: bool = False, identity: dict | None = None):
        self.path = path
        self.segment_bytes = segment_bytes
        self.keep = keep
        self.resume = bool(resume)
        self.generation = 0
        self.file = None
        self.failed = 0
        self.failed_total = 0
        self.failed_seq_start: int | None = None
        self.failed_seq_end: int | None = None
        self.identity: dict = {}
        self._reserved_fd: int | None = None
        self._initialized: bool = False
        if identity:
            self.set_identity(identity)

    def reserve(self, *, nonblocking: bool = False) -> bool:
        """在启动后台采集线程前同步取得目标目录的活体排他写锁；nonblocking=True 时遇其他活跃写者立即返回 False。"""
        if self._reserved_fd is not None:
            return True
        fd = _acquire_live_write_lease(
            self.path, exist_ok=(self.resume or self._initialized), nonblocking=nonblocking
        )
        if fd is None:
            return False
        self._reserved_fd = fd
        self._initialized = True
        return True

    def cleanup_empty_reserved_dir(self) -> None:
        """仅在仍持有目录排他写锁且路径指向同一 inode 时尝试删除空目录，避免 TOCTOU 误删其他活跃写者目录。"""
        fd = self._reserved_fd
        if fd is None:
            return
        try:
            fd_st = os.fstat(fd)
            path_st = os.stat(self.path)
            if fd_st.st_dev != path_st.st_dev or fd_st.st_ino != path_st.st_ino:
                return
            self.path.rmdir()
            try:
                self.path.parent.rmdir()
            except OSError:
                pass
        except OSError:
            pass

    def release_reservation(self) -> None:
        """释放尚未转交 writing() 的预留写锁（幂等）。"""
        fd, self._reserved_fd = self._reserved_fd, None
        if fd is not None:
            os.close(fd)

    def set_identity(self, identity: dict) -> None:
        for field in ("control_run_id", "execution_id", "owner_epoch"):
            val = identity.get(field)
            if val is not None:
                self.identity[field] = val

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

    def _flush_pending_gap(self) -> None:
        if not self.failed:
            return
        now_ts = time.time()
        gap_event = {
            **self.identity,
            "type": "gap",
            "reason": "write_failed",
            "count": self.failed,
            "permanent": True,
            "at": now_ts,
            "observed_at": now_ts,
            "ts_ns": int(now_ts * 1_000_000_000),
        }
        if self.failed_seq_start is not None and self.failed_seq_end is not None:
            gap_event["seq"] = self.failed_seq_start
            gap_event["lost_seq_from"] = self.failed_seq_start
            gap_event["lost_seq_to"] = self.failed_seq_end
        self._append(gap_event)
        self.failed = 0
        self.failed_seq_start = None
        self.failed_seq_end = None

    def emit(self, event):
        if isinstance(event, dict):
            for field in ("control_run_id", "execution_id", "owner_epoch"):
                if field not in self.identity and event.get(field) is not None:
                    self.identity[field] = event[field]
        ev_seq = (
            event.get("seq")
            if isinstance(event, dict) and type(event.get("seq")) is int and event.get("seq") > 0
            else None
        )
        try:
            self._flush_pending_gap()
            self._append(event)
        except OSError:
            self.failed += 1
            self.failed_total += 1
            if ev_seq is not None:
                if self.failed_seq_start is None:
                    self.failed_seq_start = ev_seq
                self.failed_seq_end = ev_seq
            self.close()

    def write_summary(self, summary: dict) -> None:
        """原子写入有界遥测汇总快照（<= 64KB），供本地或节点代理只读消费，不干扰 JSONL 游标。"""
        try:
            body = json.dumps(summary, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            if len(body) > 65536:
                return
            self.path.mkdir(mode=0o700, parents=True, exist_ok=True)
            tmp = self.path / ".summary.tmp"
            tmp.write_bytes(body)
            os.replace(tmp, self.path / "summary.json")
        except OSError:
            pass

    @contextmanager
    def writing(self):
        fd, self._reserved_fd = self._reserved_fd, None
        if fd is None:
            fd = _acquire_live_write_lease(self.path, exist_ok=(self.resume or self._initialized))
        self._initialized = True
        try:
            if self.resume or self.generation > 0:
                existing = [int(p.stem) for p in self.path.glob("*.jsonl") if p.stem.isdecimal()]
                if existing:
                    self.generation = max(self.generation, max(existing))
            try:
                yield
            finally:
                if self.failed:
                    try:
                        self._flush_pending_gap()
                    except OSError:
                        pass
                self.close()
        finally:
            os.close(fd)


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


def read_journal_summary(
    root: str | Path,
    control_id: str,
    epoch: int,
    *,
    node_id: str | None = None,
) -> dict | None:
    """只读读取本地或中央日志卷内的有界 summary.json。"""
    try:
        target_dir = resolve_directory(root, control_id, epoch, node_id=node_id)
        summary_file = target_dir / "summary.json"
        if not summary_file.is_file() or summary_file.stat().st_size > 65536:
            return None
        data = json.loads(summary_file.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """禁止内部节点代理请求跟随 HTTP 重定向，防止 Bearer 凭据外泄或 SSRF 跳转。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def fetch_proxy_summary(
    proxy_cfg: dict,
    control_id: str,
    epoch: int,
    *,
    timeout: float = 2.0,
) -> dict | None:
    """通过受控节点日志代理只读拉取有界遥测汇总（严格短超时、禁重定向，失败安全返回 None）。"""
    if not isinstance(proxy_cfg, dict) or not isinstance(proxy_cfg.get("base_url"), str):
        return None
    base_url = proxy_cfg["base_url"].strip()
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or type(epoch) is not int or epoch < 1:
        return None
    query = urllib.parse.urlencode({"control_run_id": control_id, "owner_epoch": str(epoch)})
    url = f"{base_url.rstrip('/')}/internal/summary?{query}"
    headers = {"Accept": "application/json"}
    if proxy_cfg.get("token"):
        headers["Authorization"] = f"Bearer {proxy_cfg['token']}"
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=max(0.2, min(5.0, float(timeout)))) as resp:
            if resp.status != 200:
                return None
            raw = resp.read(65537)
            if len(raw) > 65536:
                return None
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else None
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def verify_proxy_artifacts(
    proxy_cfg: dict,
    control_id: str,
    epoch: int,
    artifact_contract: dict,
    *,
    timeout: float = 8.0,
) -> dict | None:
    """通过受控节点代理只读执行独立产物核验（严格 Bearer 鉴权、短超时、禁重定向）。"""
    if not isinstance(proxy_cfg, dict) or not isinstance(proxy_cfg.get("base_url"), str):
        return None
    base_url = proxy_cfg["base_url"].strip()
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or type(epoch) is not int or epoch < 1:
        return None
    eff_timeout = max(0.2, min(15.0, float(timeout)))
    payload = json.dumps(
        {
            "control_run_id": control_id,
            "owner_epoch": epoch,
            "artifact_contract": artifact_contract,
            "time_budget_sec": max(0.2, eff_timeout - 0.5),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    if len(payload) > 65536:
        return None
    url = f"{base_url.rstrip('/')}/internal/artifacts/verify"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json; charset=utf-8",
    }
    if proxy_cfg.get("token"):
        headers["Authorization"] = f"Bearer {proxy_cfg['token']}"
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=eff_timeout) as resp:
            if resp.status != 200:
                return None
            raw = resp.read(65537)
            if len(raw) > 65536:
                return None
            data = json.loads(raw.decode("utf-8"))
            if (
                not isinstance(data, dict)
                or data.get("status") not in ("passed", "failed", "gap")
                or not isinstance(data.get("artifacts"), list)
                or not isinstance(data.get("failures"), list)
                or not isinstance(data.get("gaps"), list)
            ):
                return None
            return data
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def read_proxy_checkpoint(
    proxy_cfg: dict,
    control_id: str,
    epoch: int,
    *,
    max_bytes: int = 65536,
    timeout: float = 4.0,
) -> dict | None:
    """通过受控节点代理只读读取并校验单次执行的脚本检查点（Bearer 鉴权、短超时、禁重定向）。"""
    if not isinstance(proxy_cfg, dict) or not isinstance(proxy_cfg.get("base_url"), str):
        return None
    base_url = proxy_cfg["base_url"].strip()
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or type(epoch) is not int or epoch < 1:
        return None
    eff_timeout = max(0.2, min(10.0, float(timeout)))
    eff_max = max(1024, min(262144, int(max_bytes)))
    payload = json.dumps(
        {
            "control_run_id": control_id,
            "owner_epoch": epoch,
            "max_bytes": eff_max,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    url = f"{base_url.rstrip('/')}/internal/checkpoints/read"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json; charset=utf-8",
    }
    if proxy_cfg.get("token"):
        headers["Authorization"] = f"Bearer {proxy_cfg['token']}"
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    # 响应体包含最大 256 KiB 的 JSON 检查点 + 元信息包装，限制读取上限为 384 KiB。
    resp_cap = 384 * 1024
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=eff_timeout) as resp:
            if resp.status != 200:
                return None
            raw = resp.read(resp_cap + 1)
            if len(raw) > resp_cap:
                return None
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict) or data.get("state") not in (
                "COMMITTED",
                "INVALID",
                "MISSING",
            ):
                return None
            return data
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, RecursionError):
        return None


def fetch_proxy_artifact_preview(
    proxy_cfg: dict,
    control_id: str,
    epoch: int,
    artifact_spec: dict,
    *,
    max_rows: int = 20,
    timeout: float = 5.0,
) -> tuple[dict | None, int]:
    """通过受控节点代理读取单个冻结产物的脱敏预览（返回 (body_or_error_dict, http_status)）。"""
    if not isinstance(proxy_cfg, dict) or not isinstance(proxy_cfg.get("base_url"), str):
        return None, 503
    base_url = proxy_cfg["base_url"].strip()
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None, 503
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or type(epoch) is not int or epoch < 1:
        return None, 400
    payload = json.dumps(
        {
            "control_run_id": control_id,
            "owner_epoch": epoch,
            "artifact_spec": artifact_spec,
            "max_rows": max(1, min(50, int(max_rows))),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    url = f"{base_url.rstrip('/')}/internal/artifacts/preview"
    headers = {"Accept": "application/json", "Content-Type": "application/json; charset=utf-8"}
    if proxy_cfg.get("token"):
        headers["Authorization"] = f"Bearer {proxy_cfg['token']}"
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    resp_cap = 512 * 1024
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=max(0.5, min(15.0, float(timeout)))) as resp:
            raw = resp.read(resp_cap + 1)
            if len(raw) > resp_cap:
                return {"error": "preview_too_large"}, 502
            data = json.loads(raw.decode("utf-8"))
            return (data if isinstance(data, dict) else None), resp.status
    except urllib.error.HTTPError as exc:
        try:
            err_body = json.loads(exc.read(4096).decode("utf-8"))
            if isinstance(err_body, dict) and isinstance(err_body.get("error"), str):
                return err_body, int(exc.code)
        except Exception:
            pass
        return {"error": "artifact_proxy_error"}, int(exc.code)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, RecursionError):
        return None, 503


def fetch_proxy_artifact_download(
    proxy_cfg: dict,
    control_id: str,
    epoch: int,
    artifact_spec: dict,
    *,
    max_bytes: int = 16 * 1024 * 1024,
    timeout: float = 15.0,
) -> dict:
    """通过受控节点代理读取有界产物原始字节流及 SHA-256 摘要。"""
    if not isinstance(proxy_cfg, dict) or not isinstance(proxy_cfg.get("base_url"), str):
        return {"ok": False, "status_code": 503, "error": "artifact_proxy_unavailable"}
    base_url = proxy_cfg["base_url"].strip()
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return {"ok": False, "status_code": 503, "error": "artifact_proxy_unavailable"}
    if not re.fullmatch(r"run_[0-9a-f]{32}", control_id) or type(epoch) is not int or epoch < 1:
        return {"ok": False, "status_code": 400, "error": "invalid_request"}
    payload = json.dumps(
        {
            "control_run_id": control_id,
            "owner_epoch": epoch,
            "artifact_spec": artifact_spec,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    url = f"{base_url.rstrip('/')}/internal/artifacts/download"
    headers = {"Accept": "application/octet-stream", "Content-Type": "application/json; charset=utf-8"}
    if proxy_cfg.get("token"):
        headers["Authorization"] = f"Bearer {proxy_cfg['token']}"
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    cap = max(1, int(max_bytes))
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=max(1.0, min(30.0, float(timeout)))) as resp:
            if resp.status != 200:
                return {"ok": False, "status_code": resp.status, "error": "artifact_proxy_error"}
            raw = resp.read(cap + 1)
            if len(raw) > cap:
                return {
                    "ok": False,
                    "status_code": 413,
                    "error": "artifact_too_large_for_download",
                }
            return {
                "ok": True,
                "content": raw,
                "sha256": str(resp.headers.get("X-Artifact-SHA256") or ""),
                "size_bytes": len(raw),
                "filename": str(resp.headers.get("X-Artifact-Filename") or ""),
            }
    except urllib.error.HTTPError as exc:
        try:
            err_body = json.loads(exc.read(4096).decode("utf-8"))
            if isinstance(err_body, dict) and isinstance(err_body.get("error"), str):
                return {"ok": False, "status_code": int(exc.code), "error": err_body["error"]}
        except Exception:
            pass
        return {"ok": False, "status_code": int(exc.code), "error": "artifact_proxy_error"}
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return {"ok": False, "status_code": 503, "error": "artifact_proxy_unavailable"}
