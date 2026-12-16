"""P1 / WP4 回归测试：制品与部署目标校验诊断、候选目标心跳探活、跨项目隔离与零凭据边界。"""

from __future__ import annotations

import json
import time
from pathlib import Path
from unittest.mock import patch

from strider_console.api import create_app
from strider_console.models import project
from strider_console.services import access, publications
from tests._sqlite_compat import make_sqlite_engine

SECRET_REPO = "https://ci_bot:SUPER_SECRET_TOKEN_999@git.internal/proj_diag.git"


def _manifest_for(project_id: str, entry: str = "books") -> str:
    return (
        "apiVersion: strider.console/v1\n"
        f"project: {project_id}\n"
        "framework:\n"
        "  name: strider\n"
        "  version: 1.0.0a2+st402.1\n"
        "spiders:\n"
        f"  - name: {entry}\n"
        "    kind: Spider\n"
        f"    factory: {project_id}.workers:build_{entry}\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties: {}\n"
    )


def _valid_artifact_entry(project_id: str, repository: str) -> dict:
    return {
        "repository": repository,
        "git_ref": "refs/heads/main",
        "git_sha": "a" * 40,
        "image_digest": "sha256:" + "1" * 64,
        "image_id": "sha256:" + "2" * 64,
        "source_digest": "sha256:" + "3" * 64,
        "lock_digest": "sha256:" + "4" * 64,
        "python_version": "3.12.11",
        "framework_version": "1.0.0a2+st402.1",
        "manifest": _manifest_for(project_id),
        "registry": {"books": f"{project_id}.workers:build_books"},
        "passed": True,
    }


def _valid_target_entry(project_id: str, env: str, release_id: str) -> dict:
    return {
        "project_id": project_id,
        "environment": env,
        "release_id": release_id,
        "pool": "local",
        "control_ref": "ctrl-1",
        "config_revision": "cfg-1",
        "binding_revision": "bind-1",
        "bindings": {
            "app_redis": {"kind": "redis", "instance": "r1", "db": 0, "generation": 1},
            "app_mysql": {"kind": "mysql", "instance": "m1", "db": "db1"},
        },
    }


def test_publication_diagnostics_live_probe_isolation_and_zero_secret_leak(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "diag.db")
    pub_root = tmp_path / "publications"
    pub_root.mkdir()

    with engine.begin() as conn:
        conn.execute(project.insert().values(id="proj_diag", repository=SECRET_REPO))
        adm_id = access.create_account(
            conn, "diag_admin", "AdminPass_12345678!", [("proj_diag", "prod")]
        )
        op_id = access.create_account(conn, "diag_op", "OperPass_123456789!")
        vw_id = access.create_account(conn, "diag_vw", "ViewPass_123456789!")
        adm_tok = access.login(conn, "diag_admin", "AdminPass_12345678!")["access_token"]
        adm_sess = access.authenticate(conn, f"Bearer {adm_tok}", "member.grant")
        access.set_role(conn, adm_sess, "proj_diag", "prod", op_id, "operator")
        access.set_role(conn, adm_sess, "proj_diag", "prod", vw_id, "viewer")
        op_tok = access.login(conn, "diag_op", "OperPass_123456789!")["access_token"]
        vw_tok = access.login(conn, "diag_vw", "ViewPass_123456789!")["access_token"]

    ok_build = _valid_artifact_entry("proj_diag", SECRET_REPO)
    unverified_build = {**_valid_artifact_entry("proj_diag", SECRET_REPO), "passed": False}
    reg_bad_build = {
        **_valid_artifact_entry("proj_diag", SECRET_REPO),
        "registry": {"books": "wrong.module:fn"},
    }
    other_proj_bad = {
        **_valid_artifact_entry("other_secret_proj", "https://other/repo.git"),
        "passed": False,
    }
    # 同仓库 monorepo 下的兄弟项目合法制品：绝不能被泄露到 proj_diag 的诊断列表
    sibling_monorepo_build = _valid_artifact_entry("sibling_proj_in_same_repo", SECRET_REPO)

    artifacts_doc = {
        "rel_ok": ok_build,
        "rel_unverified": unverified_build,
        "rel_reg_bad": reg_bad_build,
        "rel_other_proj": other_proj_bad,
        "rel_sibling_mono": sibling_monorepo_build,
    }
    targets_doc = {
        "dep_online": _valid_target_entry("proj_diag", "prod", "rel_ok"),
        "dep_offline": _valid_target_entry("proj_diag", "prod", "rel_ok"),
        "dep_for_unverified": _valid_target_entry("proj_diag", "prod", "rel_unverified"),
        "dep_missing_build": _valid_target_entry("proj_diag", "prod", "rel_does_not_exist"),
        # 本项目目标错引了外部项目制品：不能把外部制品的校验状态暴露成 artifact_invalid 或 stage=artifact
        "dep_cross_ref_other": _valid_target_entry("proj_diag", "prod", "rel_other_proj"),
        "dep_bad_binding": {
            **_valid_target_entry("proj_diag", "prod", "rel_ok"),
            "bindings": {"app_redis": {"kind": "redis", "instance": "r1", "db": 0}},
        },
        # 不同环境、不同项目的错误目标绝不能出现在 proj_diag/prod 诊断中
        "dep_staging_bad": {
            **_valid_target_entry("proj_diag", "staging", "rel_does_not_exist"),
        },
        "dep_other_proj_bad": {
            **_valid_target_entry("other_secret_proj", "prod", "rel_other_proj"),
        },
    }
    (pub_root / "artifacts.json").write_text(json.dumps(artifacts_doc), encoding="utf-8")
    (pub_root / "targets.json").write_text(json.dumps(targets_doc), encoding="utf-8")

    # 为 dep_online 写入有效在线心跳；dep_offline 不写心跳
    with patch.dict("os.environ", {"CONSOLE_PUBLICATIONS": str(pub_root)}, clear=False):
        ver = publications.artifact("rel_ok", "proj_diag", SECRET_REPO)
        plan_online = publications.target("dep_online", ver, "prod")
        proof_online = publications.identity(plan_online, ver)

    live_dir = pub_root / "live" / "dep_online"
    live_dir.mkdir(parents=True)
    (live_dir / "status.json").write_text(
        json.dumps(
            {
                "identity": proof_online,
                "observed_at": int(time.time()),
                "capacity": 4,
                "error": None,
            }
        ),
        encoding="utf-8",
    )

    with (
        patch("strider_console.api.platform_engine", return_value=engine),
        patch.dict("os.environ", {"CONSOLE_PUBLICATIONS": str(pub_root)}, clear=False),
    ):
        # 1. choices() 保持原有返回结构（不含 target_statuses）
        legacy = publications.choices("proj_diag", SECRET_REPO, "prod")
        assert len(legacy) == 1
        assert "target_statuses" not in legacy[0]
        assert legacy[0]["targets"] == ["dep_offline", "dep_online"]

        client = create_app().test_client()

        # 2. viewer/admin 不能访问 /artifacts
        assert (
            client.get(
                "/api/v1/projects/proj_diag/artifacts?environment=prod",
                headers={"Authorization": f"Bearer {vw_tok}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/api/v1/projects/proj_diag/artifacts?environment=prod",
                headers={"Authorization": f"Bearer {adm_tok}"},
            ).status_code
            == 403
        )

        # 3. operator 获取候选制品 + 在线心跳状态 + 脱敏诊断
        resp = client.get(
            "/api/v1/projects/proj_diag/artifacts?environment=prod",
            headers={"Authorization": f"Bearer {op_tok}"},
        )
        assert resp.status_code == 200
        raw_text = resp.get_data(as_text=True)
        # 零凭据与跨项目/跨环境隔离红线校验（含 monorepo 兄弟项目不泄露）
        assert "SUPER_SECRET_TOKEN_999" not in raw_text
        assert "git.internal" not in raw_text
        assert "other_secret_proj" not in raw_text
        assert "sibling_proj_in_same_repo" not in raw_text
        assert "rel_sibling_mono" not in raw_text
        assert "dep_other_proj_bad" not in raw_text
        assert "dep_staging_bad" not in raw_text

        body = resp.get_json()
        assert len(body["artifacts"]) == 1
        art = body["artifacts"][0]
        assert art["artifact_id"] == "rel_ok"
        assert art["targets"] == ["dep_offline", "dep_online"]
        assert art["target_statuses"]["dep_online"]["ready"] is True
        assert art["target_statuses"]["dep_online"]["capacity"] == 4
        assert art["target_statuses"]["dep_offline"]["ready"] is False
        assert art["target_statuses"]["dep_offline"]["reason"] == "publication_unavailable"

        diag_set = {
            (d["stage"], d["artifact_id"], d["target_id"], d["reason"])
            for d in body["diagnostics"]
        }
        assert ("artifact", "rel_unverified", None, "build_unverified") in diag_set
        assert ("artifact", "rel_reg_bad", None, "registry_mismatch") in diag_set
        assert ("target", "rel_unverified", "dep_for_unverified", "artifact_invalid") in diag_set
        assert ("target", "rel_does_not_exist", "dep_missing_build", "artifact_missing") in diag_set
        # 错引外部项目制品统一按 artifact_missing 呈现，绝不产生 stage=artifact 泄露或存在性 oracle
        assert ("target", "rel_other_proj", "dep_cross_ref_other", "artifact_missing") in diag_set
        assert not any(d["stage"] == "artifact" and d["artifact_id"] == "rel_other_proj" for d in body["diagnostics"])
        assert ("target", "rel_ok", "dep_bad_binding", "invalid_binding") in diag_set
