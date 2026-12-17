"""Playwright 浏览器会话与 API 请求上下文受控桥接助手（零强制第三方依赖、零凭据泄露）。

职责边界：
1. 严格按清单声明的 `capabilities.session.restore_strategy` 恢复会话，不假设复制 Cookie 即恢复完整前端态：
   - `none`: 不恢复任何历史状态；
   - `cookies_only`: 仅恢复 Cookie（剥离 localStorage 与 sessionStorage）；
   - `storage_state`: 恢复 Playwright 标准 storage_state（Cookie + localStorage）；
   - `cookie_and_storage`: 恢复 storage_state 并通过严格同源校验的 init script 注入按 origin 隔离的 sessionStorage；
   - `custom`: 恢复基础 storage_state（若有）并调用业务侧自定义恢复钩子。
2. 衔接浏览器与 HTTP API：`browser_context.request` 自动共享该上下文的 Cookie Jar，
   业务脚本可在同一执行内平滑完成“浏览器建立/恢复会话 → API 请求 → 解析写盘”。
3. 所有状态摘要（RedactedBrowserSessionSummary）仅包含计数与策略名，绝不暴露 Cookie/Token/Storage 键值。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit

from strider_console.manifest import CAP_SESSION_RESTORE_STRATEGIES
from strider_console.runners.session_client import SessionRecord

_ORIGIN_RE = re.compile(r"https?://[A-Za-z0-9.-]+(?::[0-9]{1,5})?", re.IGNORECASE)


@dataclass(frozen=True)
class RedactedBrowserSessionSummary:
    """用于遥测与事件记录的脱敏会话摘要（仅计数，不含任何键值正文）。"""

    restore_strategy: str
    cookies_count: int
    origins_count: int
    session_storage_origins_count: int
    version: int | None = None

    def as_custom_metrics(self) -> dict[str, int]:
        return {
            "session_cookies_count": self.cookies_count,
            "session_origins_count": self.origins_count,
            "session_storage_origins_count": self.session_storage_origins_count,
        }


def _normalize_origin(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    val = raw.strip().rstrip("/")
    if not _ORIGIN_RE.fullmatch(val):
        return None
    try:
        parsed = urlsplit(val)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        return None
    if port is not None and not (1 <= port <= 65535):
        return None
    host = parsed.hostname.lower()
    if (parsed.scheme == "http" and port == 80) or (parsed.scheme == "https" and port == 443):
        port = None
    return f"{parsed.scheme}://{host}:{port}" if port is not None else f"{parsed.scheme}://{host}"


def extract_playwright_storage_state(
    state: dict[str, Any] | None, *, include_origins: bool = True
) -> dict[str, Any]:
    """从 SessionRecord.state 提取符合 Playwright storage_state 规范的结构。"""
    if not isinstance(state, dict):
        return {"cookies": [], "origins": []}
    base = state.get("storage_state") if isinstance(state.get("storage_state"), dict) else state
    raw_cookies = base.get("cookies")
    cookies = [dict(c) for c in raw_cookies if isinstance(c, dict)] if isinstance(raw_cookies, list) else []
    origins: list[dict[str, Any]] = []
    if include_origins:
        raw_origins = base.get("origins")
        if isinstance(raw_origins, list):
            for item in raw_origins:
                if isinstance(item, dict) and _normalize_origin(item.get("origin")):
                    origins.append(dict(item))
    return {"cookies": cookies, "origins": origins}


def extract_session_storage(state: dict[str, Any] | None) -> dict[str, dict[str, str]]:
    """提取按 origin 严格隔离的 sessionStorage 映射：{origin: {key: value}}。"""
    if not isinstance(state, dict):
        return {}
    raw = state.get("session_storage")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, dict[str, str]] = {}
    for raw_origin, entries in raw.items():
        origin = _normalize_origin(raw_origin)
        if origin is None or not isinstance(entries, dict):
            continue
        kv: dict[str, str] = {}
        for k, v in entries.items():
            if isinstance(k, str) and isinstance(v, str):
                kv[k] = v
        if kv:
            out[origin] = kv
    return out


def build_session_storage_init_script(session_storage_map: dict[str, dict[str, str]]) -> str:
    """生成严格按 window.location.origin 匹配注入的初始化脚本，防止跨源泄漏并避免覆写运行期新值。"""
    normalized: dict[str, dict[str, str]] = {}
    if isinstance(session_storage_map, dict):
        for raw_origin, entries in session_storage_map.items():
            origin = _normalize_origin(raw_origin)
            if origin is None or not isinstance(entries, dict):
                continue
            kv = {k: v for k, v in entries.items() if isinstance(k, str) and isinstance(v, str)}
            if kv:
                normalized[origin] = kv
    serialized = json.dumps(normalized, ensure_ascii=True, separators=(",", ":"))
    return (
        "(function(){"
        f"const _m={serialized};"
        "try{"
        "const _o=window.location&&window.location.origin;"
        "if(!_o||!Object.prototype.hasOwnProperty.call(_m,_o))return;"
        "const _kv=_m[_o];"
        "for(const _k of Object.keys(_kv)){"
        "if(window.sessionStorage.getItem(_k)===null){window.sessionStorage.setItem(_k,_kv[_k]);}"
        "}"
        "}catch(_e){}"
        "})();"
    )


def summarize_browser_session(
    record: SessionRecord | None,
    *,
    restore_strategy: str = "cookies_only",
) -> RedactedBrowserSessionSummary:
    if restore_strategy not in CAP_SESSION_RESTORE_STRATEGIES:
        raise ValueError(f"不支持的 restore_strategy: {restore_strategy!r}")
    state = record.state if record is not None else None
    if restore_strategy == "none":
        return RedactedBrowserSessionSummary(
            restore_strategy=restore_strategy,
            cookies_count=0,
            origins_count=0,
            session_storage_origins_count=0,
            version=record.version if record is not None else None,
        )
    include_origins = restore_strategy != "cookies_only"
    st = extract_playwright_storage_state(state, include_origins=include_origins)
    ss = extract_session_storage(state) if restore_strategy == "cookie_and_storage" else {}
    return RedactedBrowserSessionSummary(
        restore_strategy=restore_strategy,
        cookies_count=len(st["cookies"]),
        origins_count=len(st["origins"]),
        session_storage_origins_count=len(ss),
        version=record.version if record is not None else None,
    )


def open_restored_browser_context(
    browser: Any,
    record: SessionRecord | None,
    *,
    restore_strategy: str = "cookies_only",
    context_kwargs: dict[str, Any] | None = None,
    custom_restorer: Callable[[Any, SessionRecord | None], None] | None = None,
) -> tuple[Any, RedactedBrowserSessionSummary]:
    """按声明的 restore_strategy 构造 Playwright BrowserContext 并返回 (context, redacted_summary)。

    返回的 context 同时支持页面导航与 `context.request` API 请求（自动共用上下文 Cookie）。
    """
    if restore_strategy not in CAP_SESSION_RESTORE_STRATEGIES:
        raise ValueError(f"不支持的 restore_strategy: {restore_strategy!r}")
    kwargs = dict(context_kwargs or {})
    kwargs.pop("storage_state", None)

    summary = summarize_browser_session(record, restore_strategy=restore_strategy)
    state = record.state if record is not None else None

    if restore_strategy == "cookies_only" and state is not None:
        kwargs["storage_state"] = extract_playwright_storage_state(state, include_origins=False)
    elif restore_strategy in ("storage_state", "cookie_and_storage", "custom") and state is not None:
        st = extract_playwright_storage_state(state, include_origins=True)
        if st["cookies"] or st["origins"]:
            kwargs["storage_state"] = st

    context = browser.new_context(**kwargs)
    try:
        if restore_strategy == "cookie_and_storage" and state is not None:
            ss = extract_session_storage(state)
            if ss:
                context.add_init_script(build_session_storage_init_script(ss))
        elif restore_strategy == "custom" and callable(custom_restorer):
            custom_restorer(context, record)
    except BaseException:
        try:
            context.close()
        except Exception:
            pass
        raise

    return context, summary


def capture_browser_session_state(
    context: Any,
    *,
    pages: tuple[Any, ...] | list[Any] | None = None,
    restore_strategy: str = "cookie_and_storage",
) -> dict[str, Any]:
    """从活跃 Playwright BrowserContext 捕获可提交至 SessionCoordinator 的会话状态。"""
    if restore_strategy not in CAP_SESSION_RESTORE_STRATEGIES:
        raise ValueError(f"不支持的 restore_strategy: {restore_strategy!r}")
    if restore_strategy == "none":
        return {}
    raw_st = context.storage_state()
    include_origins = restore_strategy != "cookies_only"
    st = extract_playwright_storage_state(raw_st, include_origins=include_origins)
    result: dict[str, Any] = {"storage_state": st}
    if restore_strategy == "cookie_and_storage":
        target_pages = list(pages) if pages is not None else list(getattr(context, "pages", ()) or ())
        ss_map: dict[str, dict[str, str]] = {}
        for page in target_pages:
            try:
                origin = _normalize_origin(page.evaluate("() => window.location.origin"))
                if origin is None:
                    continue
                kv = page.evaluate(
                    "() => { const o = {}; for (let i = 0; i < window.sessionStorage.length; i++) { "
                    "const k = window.sessionStorage.key(i); if (k !== null) o[k] = window.sessionStorage.getItem(k) || ''; } return o; }"
                )
                if isinstance(kv, dict) and kv:
                    ss_map[origin] = {str(k): str(v) for k, v in kv.items() if isinstance(k, str)}
            except Exception:
                continue
        if ss_map:
            result["session_storage"] = ss_map
    return result
