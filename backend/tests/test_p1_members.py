"""P1 / WP2 回归测试：成员列表、账号前缀检索、权限变更审计与最后管理员防锁死。"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from strider_console.api import create_app
from strider_console.models import project
from strider_console.services import access
from tests._sqlite_compat import make_sqlite_engine


def _setup_members_app(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "members.db")
    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_m", repository="repo_m"))
        adm1_id = access.create_account(
            conn, "adm_alpha", "AdminPass_12345678!", [("proj_m", "prod")]
        )
        adm2_id = access.create_account(conn, "adm_beta", "AdminPass_22345678!")
        op_id = access.create_account(conn, "op_user", "OperPass_123456789!")
        dev_id = access.create_account(conn, "dev_user", "DevPass_1234567890!")
        vw_id = access.create_account(conn, "vw_user", "ViewPass_123456789!")
        out_id = access.create_account(conn, "out_user", "OutsPass_123456789!")
        # 含下划线用于验证 LIKE 通配符转义（dev_special 不应被 dev% 或 dev_ 误匹配到 devX）
        access.create_account(conn, "devXother", "OtherPass_12345678!")

        adm1_tok = access.login(conn, "adm_alpha", "AdminPass_12345678!")["access_token"]
        adm1_sess = access.authenticate(conn, f"Bearer {adm1_tok}", "member.grant")
        access.set_role(conn, adm1_sess, "proj_m", "prod", op_id, "operator")
        access.set_role(conn, adm1_sess, "proj_m", "prod", dev_id, "developer")
        access.set_role(conn, adm1_sess, "proj_m", "prod", vw_id, "viewer")

        tokens = {
            "adm1": adm1_tok,
            "adm2": access.login(conn, "adm_beta", "AdminPass_22345678!")["access_token"],
            "op": access.login(conn, "op_user", "OperPass_123456789!")["access_token"],
            "dev": access.login(conn, "dev_user", "DevPass_1234567890!")["access_token"],
            "vw": access.login(conn, "vw_user", "ViewPass_123456789!")["access_token"],
            "out": access.login(conn, "out_user", "OutsPass_123456789!")["access_token"],
        }
    return engine, {
        "adm1_id": adm1_id,
        "adm2_id": adm2_id,
        "op_id": op_id,
        "dev_id": dev_id,
        "vw_id": vw_id,
        "out_id": out_id,
        "tokens": tokens,
    }


def _hdr(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_member_list_rbac_account_search_and_last_admin_protection(tmp_path: Path):
    engine, ctx = _setup_members_app(tmp_path)
    toks = ctx["tokens"]
    base = "/api/v1/projects/proj_m/environments/prod"

    with patch("strider_console.api.platform_engine", return_value=engine):
        client = create_app().test_client()

        # 1. 所有项目成员均可只读成员列表，但仅 admin 的 can_manage=True；外部账号返回 404
        for key, expected_manage in [("adm1", True), ("op", False), ("dev", False), ("vw", False)]:
            r = client.get(f"{base}/members", headers=_hdr(toks[key]))
            assert r.status_code == 200
            body = r.get_json()
            assert body["can_manage"] is expected_manage
            assert [m["username"] for m in body["members"]] == [
                "adm_alpha",
                "op_user",
                "dev_user",
                "vw_user",
            ]
            assert sum(1 for m in body["members"] if m["is_self"]) == 1

        assert client.get(f"{base}/members", headers=_hdr(toks["out"])).status_code == 404

        # 2. 账号检索与权限审计严格仅限 admin
        for key in ("op", "dev", "vw"):
            assert client.get(f"{base}/accounts?q=dev_", headers=_hdr(toks[key])).status_code == 403
            assert client.get(f"{base}/member-audits", headers=_hdr(toks[key])).status_code == 403
        assert client.get(f"{base}/accounts?q=dev_", headers=_hdr(toks["out"])).status_code == 404
        assert client.get(f"{base}/member-audits", headers=_hdr(toks["out"])).status_code == 404

        # 3. 账号前缀检索转义下划线通配符，不会误把 devXother 匹配成 dev_ 前缀
        r_search = client.get(f"{base}/accounts?q=dev_", headers=_hdr(toks["adm1"]))
        assert r_search.status_code == 200
        assert r_search.get_json()["items"] == [
            {"account_id": ctx["dev_id"], "username": "dev_user", "current_role": "developer"}
        ]
        # 过短前缀返回 400
        assert client.get(f"{base}/accounts?q=d", headers=_hdr(toks["adm1"])).status_code == 400

        # 4. 最后一位管理员防锁死：不能撤销自己也不能降级自己
        r_del_last = client.delete(
            f"{base}/members/{ctx['adm1_id']}", headers=_hdr(toks["adm1"])
        )
        assert r_del_last.status_code == 409
        assert r_del_last.get_json()["error"] == "last_admin_protected"

        r_down_last = client.put(
            f"{base}/members/{ctx['adm1_id']}",
            json={"role": "operator"},
            headers=_hdr(toks["adm1"]),
        )
        assert r_down_last.status_code == 409
        assert r_down_last.get_json()["error"] == "last_admin_protected"

        # 5. 授予第二位管理员后，第一位管理员可以安全降级；随后第二位成为最后管理员同样受保护
        assert (
            client.put(
                f"{base}/members/{ctx['adm2_id']}",
                json={"role": "admin"},
                headers=_hdr(toks["adm1"]),
            ).status_code
            == 204
        )
        assert (
            client.put(
                f"{base}/members/{ctx['adm1_id']}",
                json={"role": "operator"},
                headers=_hdr(toks["adm1"]),
            ).status_code
            == 204
        )
        # adm1 已失去 admin 权限
        assert client.get(f"{base}/member-audits", headers=_hdr(toks["adm1"])).status_code == 403
        # adm2 成为唯一管理员，不能撤自己
        r_adm2_del = client.delete(
            f"{base}/members/{ctx['adm2_id']}", headers=_hdr(toks["adm2"])
        )
        assert r_adm2_del.status_code == 409
        assert r_adm2_del.get_json()["error"] == "last_admin_protected"

        # 6. 权限审计游标分页：应含 bootstrap、grant、last_admin_protected 拒绝等完整记录，且绝不被账号检索污染
        p1 = client.get(f"{base}/member-audits?limit=3", headers=_hdr(toks["adm2"]))
        assert p1.status_code == 200
        b1 = p1.get_json()
        assert len(b1["items"]) == 3
        assert b1["has_more"] is True
        assert b1["next_cursor"] is not None
        assert b1["items"][0]["reason"] == "last_admin_protected"
        assert b1["items"][0]["decision"] == "DENY"
        assert b1["items"][0]["actor_username"] == "adm_beta"

        p2 = client.get(
            f"{base}/member-audits?limit=20&cursor={b1['next_cursor']}",
            headers=_hdr(toks["adm2"]),
        )
        assert p2.status_code == 200
        b2 = p2.get_json()
        assert len(b2["items"]) >= 4
        assert b2["items"][0]["id"] < b1["items"][-1]["id"]
        all_audits = b1["items"] + b2["items"]
        assert any(item["action"] == "member.bootstrap" for item in all_audits)
        # 账号检索（member.account.search）绝不混入权限变更审计
        assert all(item["result"] != "read" for item in all_audits)
        assert all(item["target_id"] != "proj_m" for item in all_audits)

        # 7. 超出有符号 BIGINT 上限（2**63 - 1）的 19 位游标必须返回 400 而非 500
        overflow_cursor = client.get(
            f"{base}/member-audits?cursor=9999999999999999999",
            headers=_hdr(toks["adm2"]),
        )
        assert overflow_cursor.status_code == 400
