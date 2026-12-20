"""WP29 单元测试：RedisCasSessionStore（Lua 原子 CAS/租约/信封加密）与 Playwright 会话桥接助手。"""

from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest

from strider_console.runners.browser_session import (
    build_session_storage_init_script,
    capture_browser_session_state,
    open_restored_browser_context,
    summarize_browser_session,
)
from strider_console.runners.session_client import (
    _LUA_CLEAR_MANUAL,
    _LUA_COMMIT_REFRESH,
    _LUA_FLAG_MANUAL,
    _LUA_RELEASE_LEASE,
    _LUA_TRY_ACQUIRE_LEASE,
    RedisCasSessionStore,
    FileCasSessionStore,
    SessionCoordinator,
    SessionError,
    SessionManualInterventionRequired,
    SessionRecord,
)


class _AtomicLuaFakeRedis:
    """线程安全、与 Hash 版 _LUA_* 脚本语义严格一致的内存 Redis 替身。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.strings: dict[str, bytes] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.ttls: dict[str, int] = {}

    def _key_type(self, key: str) -> str:
        if key in self.hashes:
            return "hash"
        if key in self.strings:
            return "string"
        return "none"

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        with self._lock:
            if key in self.strings:
                raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
            return dict(self.hashes.get(key, {}))

    def eval(self, script: str, numkeys: int, *keys_and_args):
        assert numkeys == 2
        rec_key, lease_key = keys_and_args[0], keys_and_args[1]
        argv = keys_and_args[2:]
        with self._lock:
            if script == _LUA_TRY_ACQUIRE_LEASE:
                owner, exp_ver, now_ts, lease_sec = argv[0], int(argv[1]), float(argv[2]), float(argv[3])
                ktype = self._key_type(rec_key)
                cur_ver = 0
                is_manual = False
                if ktype != "none":
                    if ktype != "hash":
                        return -1
                    h = self.hashes[rec_key]
                    ver_b = h.get(b"version")
                    if ver_b is None:
                        return -1
                    try:
                        cur_ver = int(ver_b.decode("utf-8"))
                        assert cur_ver >= 0
                    except Exception:
                        return -1
                    is_manual = h.get(b"requires_manual_intervention") == b"1"
                if is_manual or cur_ver != exp_ver:
                    return 0
                lease_raw = self.strings.get(lease_key)
                if lease_raw is not None:
                    lease = json.loads(lease_raw.decode("utf-8"))
                    if str(lease.get("owner") or "") != owner and float(lease.get("expires_at") or 0) > now_ts:
                        return 0
                self.strings[lease_key] = json.dumps(
                    {"owner": owner, "expires_at": now_ts + lease_sec}
                ).encode("utf-8")
                return 1

            if script == _LUA_COMMIT_REFRESH:
                owner, exp_ver, now_ts, ref, exp_at_s, state_json, ttl_sec = (
                    argv[0],
                    int(argv[1]),
                    float(argv[2]),
                    argv[3],
                    argv[4],
                    argv[5],
                    int(argv[6]),
                )
                ktype = self._key_type(rec_key)
                cur_ver = 0
                is_manual = False
                if ktype != "none":
                    if ktype != "hash":
                        return -1
                    h = self.hashes[rec_key]
                    ver_b = h.get(b"version")
                    if ver_b is None:
                        return -1
                    try:
                        cur_ver = int(ver_b.decode("utf-8"))
                        assert cur_ver >= 0
                    except Exception:
                        return -1
                    is_manual = h.get(b"requires_manual_intervention") == b"1"
                if is_manual or cur_ver != exp_ver:
                    return 0
                lease_raw = self.strings.get(lease_key)
                if not lease_raw:
                    return 0
                lease = json.loads(lease_raw.decode("utf-8"))
                if str(lease.get("owner") or "") != owner or float(lease.get("expires_at") or 0) <= now_ts:
                    return 0
                new_ver = cur_ver + 1
                self.hashes[rec_key] = {
                    b"ref": ref.encode("utf-8"),
                    b"version": str(new_ver).encode("utf-8"),
                    b"expires_at": exp_at_s.encode("utf-8"),
                    b"state_json": state_json.encode("utf-8"),
                    b"requires_manual_intervention": b"0",
                    b"manual_reason": b"",
                }
                if ttl_sec > 0:
                    self.ttls[rec_key] = ttl_sec
                self.strings.pop(lease_key, None)
                return new_ver

            if script == _LUA_RELEASE_LEASE:
                owner = argv[0]
                lease_raw = self.strings.get(lease_key)
                if not lease_raw:
                    return 0
                lease = json.loads(lease_raw.decode("utf-8"))
                if str(lease.get("owner") or "") == owner:
                    self.strings.pop(lease_key, None)
                    return 1
                return 0

            if script == _LUA_FLAG_MANUAL:
                ref, reason, exp_ver_raw, owner, now_ts, ttl_sec, empty_state_json = (
                    argv[0],
                    argv[1],
                    argv[2],
                    argv[3],
                    float(argv[4]),
                    int(argv[5]),
                    argv[6],
                )
                ktype = self._key_type(rec_key)
                cur_ver = 0
                if ktype != "none":
                    if ktype != "hash":
                        return -1
                    ver_b = self.hashes[rec_key].get(b"version")
                    if ver_b is None:
                        return -1
                    try:
                        cur_ver = int(ver_b.decode("utf-8"))
                        assert cur_ver >= 0
                    except Exception:
                        return -1
                if exp_ver_raw != "" and cur_ver != int(exp_ver_raw):
                    return 0
                if owner != "":
                    lease_raw = self.strings.get(lease_key)
                    if not lease_raw:
                        return 0
                    lease = json.loads(lease_raw.decode("utf-8"))
                    if str(lease.get("owner") or "") != owner or float(lease.get("expires_at") or 0) <= now_ts:
                        return 0
                if ktype == "none":
                    self.hashes[rec_key] = {
                        b"ref": ref.encode("utf-8"),
                        b"version": b"0",
                        b"expires_at": b"0",
                        b"state_json": empty_state_json.encode("utf-8"),
                        b"requires_manual_intervention": b"1",
                        b"manual_reason": reason.encode("utf-8"),
                    }
                else:
                    self.hashes[rec_key][b"requires_manual_intervention"] = b"1"
                    self.hashes[rec_key][b"manual_reason"] = reason.encode("utf-8")
                if ttl_sec > 0:
                    self.ttls[rec_key] = ttl_sec
                self.strings.pop(lease_key, None)
                return 1

            if script == _LUA_CLEAR_MANUAL:
                ref, exp_at_s, state_json, ttl_sec = argv[0], argv[1], argv[2], int(argv[3])
                ktype = self._key_type(rec_key)
                cur_ver = 0
                if ktype != "none":
                    if ktype != "hash":
                        return -1
                    ver_b = self.hashes[rec_key].get(b"version")
                    if ver_b is None:
                        return -1
                    cur_ver = int(ver_b.decode("utf-8"))
                new_ver = cur_ver + 1
                self.hashes[rec_key] = {
                    b"ref": ref.encode("utf-8"),
                    b"version": str(new_ver).encode("utf-8"),
                    b"expires_at": exp_at_s.encode("utf-8"),
                    b"state_json": state_json.encode("utf-8"),
                    b"requires_manual_intervention": b"0",
                    b"manual_reason": b"",
                }
                if ttl_sec > 0:
                    self.ttls[rec_key] = ttl_sec
                self.strings.pop(lease_key, None)
                return new_ver

            raise AssertionError("unexpected lua script")


@pytest.mark.parametrize("store_kind", ["file", "redis"])
def test_file_and_redis_session_stores_share_lease_contract(tmp_path, store_kind):
    now = [1000.0]
    if store_kind == "file":
        store = FileCasSessionStore(tmp_path / "session", clock=lambda: now[0])
    else:
        store = RedisCasSessionStore(_AtomicLuaFakeRedis(), clock=lambda: now[0])

    assert store.try_acquire_refresh_lease("shared", "owner_a", 0, 2.0) is True
    assert store.try_acquire_refresh_lease("shared", "owner_b", 0, 2.0) is False

    now[0] += 3.0
    assert store.try_acquire_refresh_lease("shared", "owner_b", 0, 2.0) is True
    assert store.commit_refresh("shared", "owner_a", 0, {"value": "late"}, now[0] + 60) is None
    committed = store.commit_refresh("shared", "owner_b", 0, {"value": "fresh"}, now[0] + 60)
    assert committed is not None and committed.version == 1

    assert store.try_acquire_refresh_lease("shared", "owner_b", 1, 2.0) is True
    now[0] += 3.0
    assert store.flag_manual_intervention(
        "shared", "expired", expected_version=1, owner_id="owner_b"
    ) is False
    assert store.try_acquire_refresh_lease("shared", "owner_c", 1, 2.0) is True


def test_redis_cas_session_store_concurrent_single_refresher_and_envelope_encryption():
    """多节点并发刷新仅触发一次 refresher，Redis 仅保存信封密文，绝无明文 Cookie。"""
    fake_redis = _AtomicLuaFakeRedis()
    xor_key = 0x5A
    enc = lambda b: bytes(x ^ xor_key for x in b)
    dec = lambda b: bytes(x ^ xor_key for x in b)
    now_box = [1000.0]

    store = RedisCasSessionStore(
        fake_redis,
        key_prefix="biz_sess",
        clock=lambda: now_box[0],
        encrypt_state=enc,
        decrypt_state=dec,
    )

    refresh_calls = 0
    refresh_lock = threading.Lock()
    barrier = threading.Barrier(4)

    def _refresher(_prior):
        nonlocal refresh_calls
        with refresh_lock:
            refresh_calls += 1
        time.sleep(0.05)
        return {"cookies": [{"name": "sid", "value": "SUPER_SECRET_COOKIE_XYZ"}]}, now_box[0] + 600.0

    results: list[SessionRecord] = []
    errors: list[BaseException] = []

    def _worker(idx: int) -> None:
        coord = SessionCoordinator(
            store,
            owner_id=f"node_{idx}",
            clock=lambda: now_box[0],
        )
        barrier.wait()
        try:
            rec = coord.get_valid_session("shared_login", refresher=_refresher, min_ttl_seconds=60.0)
            results.append(rec)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    assert len(results) == 4
    assert refresh_calls == 1
    assert all(r.version == 1 for r in results)
    assert all(r.state["cookies"][0]["value"] == "SUPER_SECRET_COOKIE_XYZ" for r in results)
    # 验证 Redis Hash Tag 键格式及信封加密不落明文
    raw_stored = fake_redis.hashes["biz_sess:{shared_login}:record"][b"state_json"]
    assert b"SUPER_SECRET_COOKIE_XYZ" not in raw_stored
    assert b'"__enc__"' in raw_stored
    assert "SUPER_SECRET_COOKIE_XYZ" not in repr(results[0])


def test_redis_session_provider_preflight_reads_metadata_without_decrypting_state():
    fake_redis = _AtomicLuaFakeRedis()
    decrypt_calls: list[bytes] = []

    def encrypt(raw: bytes) -> bytes:
        return bytes(value ^ 0x5A for value in raw)

    def decrypt(raw: bytes) -> bytes:
        decrypt_calls.append(raw)
        return bytes(value ^ 0x5A for value in raw)

    store = RedisCasSessionStore(
        fake_redis,
        clock=lambda: 1000.0,
        encrypt_state=encrypt,
        decrypt_state=decrypt,
    )
    assert store.try_acquire_refresh_lease("probe_sess", "owner", 0, 30.0) is True
    assert store.commit_refresh("probe_sess", "owner", 0, {"cookie": "secret"}, 2000.0) is not None

    probe = SessionCoordinator(store, owner_id="probe").preflight("probe_sess")
    assert probe["provider"] == "redis_cas"
    assert probe["version"] == 1
    assert probe["session_ref_exists"] is True
    assert decrypt_calls == []


def test_redis_cas_session_store_manual_intervention_cas_and_error_redaction():
    """验证人工风控标记 CAS 围栏、clear_manual_intervention 递增版本，以及底层异常不泄露凭据。"""
    fake_redis = _AtomicLuaFakeRedis()
    now_box = [2000.0]
    store = RedisCasSessionStore(fake_redis, clock=lambda: now_box[0])
    coord = SessionCoordinator(store, owner_id="node_a", clock=lambda: now_box[0])

    # 1. 触发人工风控标记
    with pytest.raises(SessionManualInterventionRequired) as exc_info:
        coord.get_valid_session(
            "pool_a",
            refresher=lambda _p: (_ for _ in ()).throw(
                SessionManualInterventionRequired("pool_a", "sms_2fa_required")
            ),
        )
    assert exc_info.value.reason_code == "sms_2fa_required"
    rec = store.fetch("pool_a")
    assert rec is not None and rec.requires_manual_intervention is True
    assert rec.manual_reason == "sms_2fa_required"

    # 2. 人工处理完成后解除标记并递增版本，随后可直接复用
    cleared = store.clear_manual_intervention(
        "pool_a", {"token": "fresh_tok"}, now_box[0] + 1800.0
    )
    assert cleared.version == 1
    assert cleared.requires_manual_intervention is False
    reused = coord.get_valid_session("pool_a", refresher=lambda _p: ({}, 0.0), min_ttl_seconds=60.0)
    assert reused.version == 1

    # 3. 迟到刷新器带旧版本 expected_version=0 不能误锁已恢复的 v1
    assert store.flag_manual_intervention("pool_a", "stale_flag", expected_version=0) is False
    assert store.fetch("pool_a").requires_manual_intervention is False

    # 4. Redis 连接异常截断异常链，绝不暴露密码或 DSN
    class _FailingRedis:
        def hgetall(self, key):
            raise RuntimeError("Connection refused redis://:TOP_SECRET_PASS@10.0.0.5:6379/0")

    bad_store = RedisCasSessionStore(_FailingRedis())
    with pytest.raises(SessionError) as err:
        bad_store.fetch("pool_a")
    assert err.value.error_code == "session_store_unavailable"
    assert "TOP_SECRET_PASS" not in str(err.value)
    assert err.value.__cause__ is None


def test_playwright_browser_session_bridge_restore_strategies_and_capture():
    """验证 5 种 restore_strategy、同源 sessionStorage 注入脚本、capture 与脱敏摘要。"""

    class _FakePage:
        def __init__(self, origin: str, ss: dict[str, str]) -> None:
            self._origin = origin
            self._ss = ss

        def evaluate(self, script: str):
            if "location.origin" in script:
                return self._origin
            return dict(self._ss)

    class _FakeContext:
        def __init__(self, kwargs: dict) -> None:
            self.kwargs = kwargs
            self.init_scripts: list[str] = []
            self.request = SimpleNamespace(shared_cookie_jar=True)
            self.pages = [_FakePage("https://shop.example.com", {"tab_token": "tok_ss_1"})]

        def add_init_script(self, script: str) -> None:
            self.init_scripts.append(script)

        def storage_state(self) -> dict:
            return {
                "cookies": [{"name": "sid", "value": "secret_c", "domain": "shop.example.com", "path": "/"}],
                "origins": [{"origin": "https://shop.example.com", "localStorage": [{"name": "k", "value": "v"}]}],
            }

    class _FakeBrowser:
        def new_context(self, **kwargs):
            return _FakeContext(kwargs)

    rec = SessionRecord(
        ref="shop_sess",
        version=3,
        expires_at=time.time() + 3600,
        state={
            "storage_state": {
                "cookies": [{"name": "sid", "value": "secret_cookie_val"}],
                "origins": [
                    {"origin": "https://shop.example.com", "localStorage": [{"name": "a", "value": "1"}]}
                ],
            },
            "session_storage": {
                "https://shop.example.com": {"csrf": "secret_ss_val"},
                "javascript:alert(1)": {"bad": "ignored"},
            },
        },
    )
    browser = _FakeBrowser()

    # 1. cookies_only：仅传 cookies，不带 origins，不注 sessionStorage
    ctx1, sum1 = open_restored_browser_context(browser, rec, restore_strategy="cookies_only")
    assert len(ctx1.kwargs["storage_state"]["cookies"]) == 1
    assert ctx1.kwargs["storage_state"]["origins"] == []
    assert ctx1.init_scripts == []
    assert sum1.cookies_count == 1 and sum1.origins_count == 0 and sum1.session_storage_origins_count == 0
    assert "secret_cookie_val" not in repr(sum1)

    # 2. cookie_and_storage：同时恢复 storage_state 与严格同源 sessionStorage
    ctx2, sum2 = open_restored_browser_context(browser, rec, restore_strategy="cookie_and_storage")
    assert len(ctx2.kwargs["storage_state"]["origins"]) == 1
    assert len(ctx2.init_scripts) == 1
    assert "https://shop.example.com" in ctx2.init_scripts[0]
    assert "javascript:alert(1)" not in ctx2.init_scripts[0]
    assert "window.location.origin" in ctx2.init_scripts[0]
    assert sum2.session_storage_origins_count == 1
    assert sum2.as_custom_metrics() == {
        "session_cookies_count": 1,
        "session_origins_count": 1,
        "session_storage_origins_count": 1,
    }

    # 3. none：不恢复任何状态
    ctx3, sum3 = open_restored_browser_context(browser, rec, restore_strategy="none")
    assert "storage_state" not in ctx3.kwargs
    assert sum3.cookies_count == 0

    # 4. custom：调用自定义钩子
    called = []
    open_restored_browser_context(
        browser, rec, restore_strategy="custom", custom_restorer=lambda c, r: called.append(r.version)
    )
    assert called == [3]

    # 5. capture_browser_session_state 捕获 storage_state + session_storage
    captured = capture_browser_session_state(ctx2, restore_strategy="cookie_and_storage")
    assert len(captured["storage_state"]["cookies"]) == 1
    assert captured["session_storage"] == {"https://shop.example.com": {"tab_token": "tok_ss_1"}}
    assert summarize_browser_session(
        SessionRecord(ref="x", version=1, expires_at=9999999999.0, state=captured),
        restore_strategy="cookie_and_storage",
    ).session_storage_origins_count == 1
