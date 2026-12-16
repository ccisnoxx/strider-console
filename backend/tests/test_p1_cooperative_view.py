"""P1 / WP1 回归测试：协作实例组汇总投影、按成员节点日志能力判定、按成员筛选日志与事件。"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa

from strider_console.api import create_app
from strider_console.models import (
    crawl_run,
    deployment,
    dispatch_outbox,
    execution,
    job,
    project,
    release,
    run_event,
    trigger_record,
)
from strider_console.services import access, logs
from tests._sqlite_compat import make_sqlite_engine


def _seed_cooperative_run(engine: sa.Engine, log_root: Path):
    now = datetime.now(UTC).replace(tzinfo=None)
    project_id = "proj_coop"
    env = "prod"
    run_id = "cr_" + "a" * 32
    seeder_exec = "exec_" + "1" * 32
    consumer0_exec = "exec_" + "2" * 32
    consumer1_exec = "exec_" + "3" * 32
    seeder_ctrl = "run_" + "1" * 32
    consumer0_ctrl = "run_" + "2" * 32
    consumer1_ctrl = "run_" + "3" * 32

    snapshot = {
        "project_id": project_id,
        "job_id": "job_coop_1",
        "job_revision": 1,
        "entry": "books",
        "spider_kind": "Spider",
        "parameters": {"threads": 2},
        "mutex_rules": {"overlap": "SKIP"},
        "resource_keys": [],
        "acceptance_rules": {},
        "recovery_mode": "none",
        "release": {
            "id": "rel_coop_1",
            "git_sha": "a" * 40,
            "image_digest": "sha256:" + "b" * 64,
            "lock_digest": "sha256:" + "c" * 64,
            "framework_version": "1.0.0a2+st402.1",
            "manifest_digest": "d" * 64,
            "registry_digest": "e" * 64,
        },
        "deployment": {
            "id": "dep_coop_1",
            "environment": env,
            "pool": "pool-a",
            "backend": "docker",
            "control_ref": "ctrl-1",
            "base_namespace": "proj_coop:prod:rel_coop_1:pool-a:dep_coop_1",
            "namespace": "proj_coop:prod:rel_coop_1:pool-a:dep_coop_1:node:node-1",
            "node": {"id": "node-1", "capacity": 4, "slot": 0},
            "config_revision": "cfg-1",
            "binding_revision": "bind-1",
            "bindings": {"app_redis": "r1", "app_mysql": "m1"},
        },
        "trigger_id": "tr_coop_1",
        "crawl_run_id": run_id,
        "runtime_run_id": "run_" + "0" * 32,
        "execution_id": seeder_exec,
        "control_run_id": seeder_ctrl,
        "members": [
            {
                "execution_id": seeder_exec,
                "control_run_id": seeder_ctrl,
                "role": "seeder",
                "slot": 0,
                "node": {"id": "node-1", "capacity": 4, "slot": 0},
            },
            {
                "execution_id": consumer0_exec,
                "control_run_id": consumer0_ctrl,
                "role": "consumer",
                "slot": 0,
                "node": {"id": "node-2", "capacity": 4, "slot": 1},
            },
            {
                "execution_id": consumer1_exec,
                "control_run_id": consumer1_ctrl,
                "role": "consumer",
                "slot": 1,
                "node": {"id": "node-3", "capacity": 2, "slot": 0},
            },
        ],
        "cooperation": {
            "runtime_run_id": "run_" + "0" * 32,
            "seeder_id": seeder_ctrl,
            "consumer_ids": [consumer0_ctrl, consumer1_ctrl],
            "binding_id": "bind_1",
            "snapshot_id": "snap_1",
        },
    }

    with engine.begin() as conn:
        conn.execute(project.insert().values(id=project_id, repository="repo_coop"))
        conn.execute(
            release.insert().values(
                id="rel_coop_1",
                project_id=project_id,
                git_sha="a" * 40,
                image_digest="sha256:" + "b" * 64,
                lock_digest="sha256:" + "c" * 64,
                manifest="apiVersion: strider.console/v1",
                registry={"books": "books:build"},
                framework_version="1.0.0a2+st402.1",
                validation={"verified": True},
            )
        )
        conn.execute(
            deployment.insert().values(
                id="dep_coop_1",
                project_id=project_id,
                release_id="rel_coop_1",
                environment=env,
                pool="pool-a",
                control_ref="ctrl-1",
                namespace="proj_coop:prod:rel_coop_1:pool-a:dep_coop_1",
                config_revision="cfg-1",
                binding_revision="bind-1",
                bindings={"app_redis": "r1", "app_mysql": "m1"},
                readiness={"ready": True, "backend": "docker"},
            )
        )
        conn.execute(
            job.insert().values(
                id="job_coop_1",
                project_id=project_id,
                deployment_id="dep_coop_1",
                revision=1,
                entry="books",
                parameters={"threads": 2},
                mutex_rules={"overlap": "SKIP"},
                acceptance_rules={},
                recovery_mode="none",
            )
        )
        conn.execute(
            trigger_record.insert().values(
                id="tr_coop_1",
                job_id="job_coop_1",
                trigger_key="manual:coop1",
                source="manual",
                caller="usr_op",
                request_digest="0" * 64,
                decision="ACCEPTED",
                response={
                    "project_id": project_id,
                    "environment": env,
                    "job_id": "job_coop_1",
                    "trigger_id": "tr_coop_1",
                    "crawl_run_id": run_id,
                    "decision": "ACCEPTED",
                },
            )
        )
        conn.execute(
            crawl_run.insert().values(
                id=run_id,
                trigger_id="tr_coop_1",
                runtime_run_id="run_" + "0" * 32,
                snapshot=snapshot,
                acceptance_status="PENDING",
            )
        )
        members = [
            (seeder_exec, seeder_ctrl, "seeder", 0, "succeeded", "VERIFIED", 0, 1, "node-1"),
            (consumer0_exec, consumer0_ctrl, "consumer", 0, "running", "PENDING", None, 1, "node-2"),
            (consumer1_exec, consumer1_ctrl, "consumer", 1, "failed", "VERIFIED", 1, 1, "node-3"),
        ]
        for eid, cid, role, slot, cstat, estat, ecode, epoch, nid in members:
            conn.execute(
                execution.insert().values(
                    id=eid,
                    crawl_run_id=run_id,
                    control_run_id=cid,
                    role=role,
                    slot=slot,
                    attempt=1,
                    control_ref="ctrl-1",
                    namespace=f"proj_coop:prod:rel_coop_1:pool-a:dep_coop_1:node:{nid}",
                    desired_state="RUN",
                    control_status=cstat,
                    activation_stage="activated",
                    owner_epoch=epoch,
                    exit_status=estat,
                    exit_code=ecode,
                    evidence_status="CONFIRMED" if estat == "VERIFIED" else "PENDING",
                    observed_at=now,
                )
            )
            conn.execute(
                dispatch_outbox.insert().values(
                    id=f"start_{eid[:12]}",
                    execution_id=eid,
                    action="START",
                    request_digest="f" * 64,
                    phase="CONFIRMED",
                )
            )

        # 写入组级事件（归档在 seeder 上）以及成员独立控制事件
        conn.execute(
            run_event.insert(),
            [
                {
                    "id": "ev_coop_group",
                    "crawl_run_id": run_id,
                    "execution_id": seeder_exec,
                    "source": "cooperation",
                    "owner_epoch": 1,
                    "event_key": "coop:aborting",
                    "occurred_at": now,
                    "observed_at": now,
                    "payload": {"outcome": "aborted"},
                },
                {
                    "id": "ev_c0_ctrl",
                    "crawl_run_id": run_id,
                    "execution_id": consumer0_exec,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": "ctrl:c0:running",
                    "occurred_at": now,
                    "observed_at": now,
                    "payload": {
                        "status": "running",
                        "activation_stage": "activated",
                        "termination_unverified": False,
                        "launch_pending": False,
                    },
                },
                {
                    "id": "ev_c1_ctrl",
                    "crawl_run_id": run_id,
                    "execution_id": consumer1_exec,
                    "source": "control",
                    "owner_epoch": 1,
                    "event_key": "ctrl:c1:failed",
                    "occurred_at": now,
                    "observed_at": now,
                    "payload": {
                        "status": "failed",
                        "activation_stage": "activated",
                        "termination_unverified": False,
                        "launch_pending": False,
                    },
                },
            ],
        )

        op_id = access.create_account(conn, "coop_op", "StrongPassword12345!")
        vw_id = access.create_account(conn, "coop_vw", "StrongPassword12345!")
        access.create_account(
            conn, "coop_admin", "StrongPassword12345!", [(project_id, env)]
        )
        # 直接授权成员（通过直接写入 member）
        from strider_console.models import member

        conn.execute(
            member.insert(),
            [
                {"project_id": project_id, "environment": env, "account_id": op_id, "role": "operator"},
                {"project_id": project_id, "environment": env, "account_id": vw_id, "role": "viewer"},
            ],
        )
        op_token = access.login(conn, "coop_op", "StrongPassword12345!")["access_token"]
        vw_token = access.login(conn, "coop_vw", "StrongPassword12345!")["access_token"]

    # 为 consumer0 写入本地中央 Journal 日志（node-2）
    c0_dir = logs.directory(log_root, consumer0_ctrl, 1, node_id="node-2")
    journal = logs.Journal(c0_dir, 65536, 3)
    with journal.writing():
        journal.emit(
            {
                "type": "log",
                "stream": "stdout",
                "level": "INFO",
                "message": "consumer-0-line",
                "at": 1700000001.0,
                "seq": 1,
            }
        )
        journal.emit({"type": "end", "seq": 2})

    return {
        "run_id": run_id,
        "seeder_exec": seeder_exec,
        "consumer0_exec": consumer0_exec,
        "consumer1_exec": consumer1_exec,
        "op_token": op_token,
        "vw_token": vw_token,
    }


def test_cooperative_group_projection_member_capabilities_and_isolation(tmp_path: Path):
    engine = make_sqlite_engine(tmp_path / "coop.db")
    log_root = tmp_path / "logs"
    seeded = _seed_cooperative_run(engine, log_root)

    proxies = json.dumps(
        {
            "node-1": {"base_url": "http://127.0.0.1:19101", "token": "tok1"},
            "node-2": {"base_url": "http://127.0.0.1:19102", "token": "tok2"},
        }
    )
    with (
        patch("strider_console.api.platform_engine", return_value=engine),
        patch.dict(
            "os.environ",
            {
                "CONSOLE_NODE_LOG_PROXIES": proxies,
            },
            clear=False,
        ),
    ):
        app = create_app()
        # 明确不配置中央日志卷与 Loki，以验证按成员节点的 proxy 判定准确性
        app.config["CONSOLE_LOG_ROOT"] = None
        app.config["CONSOLE_LOKI_URL"] = None
        client = app.test_client()

        # 1. operator 读取运行详情：返回完整协作组摘要、每成员节点与独立日志能力
        resp = client.get(
            f"/api/v1/runs/{seeded['run_id']}",
            headers={"Authorization": f"Bearer {seeded['op_token']}"},
        )
        assert resp.status_code == 200
        body = resp.get_json()
        assert body["cooperation"] == {
            "expected_size": 3,
            "seeder_execution_id": seeded["seeder_exec"],
            "consumer_count": 2,
            "active_count": 1,
            "succeeded_count": 1,
            "failed_count": 1,
            "stopped_count": 0,
            "not_started_count": 0,
            "unverified_count": 0,
            "unobserved_count": 0,
            "outcome": "aborting",
        }
        by_exec = {item["execution_id"]: item for item in body["attempts"]}
        assert by_exec[seeded["seeder_exec"]]["node"]["id"] == "node-1"
        assert by_exec[seeded["seeder_exec"]]["log_capabilities"] == {
            "available": True,
            "mode": "node_proxy",
            "reason": None,
        }
        assert by_exec[seeded["consumer0_exec"]]["node"]["id"] == "node-2"
        assert by_exec[seeded["consumer0_exec"]]["log_capabilities"]["mode"] == "node_proxy"
        # node-3 未配置代理且无中央卷/Loki，必须独立显示不可用而不是继承 seeder 的 node-1 状态
        assert by_exec[seeded["consumer1_exec"]]["node"]["id"] == "node-3"
        assert by_exec[seeded["consumer1_exec"]]["log_capabilities"] == {
            "available": False,
            "mode": "unconfigured",
            "reason": "remote_logs_unconfigured",
        }
        assert by_exec[seeded["consumer0_exec"]]["desired_state"] == "RUN"
        assert by_exec[seeded["consumer0_exec"]]["activation_stage"] == "activated"
        assert by_exec[seeded["consumer0_exec"]]["observed_at"] is not None

        # 2. viewer 读取运行详情：不暴露宿主机 node 详情，但可见协作汇总与状态
        vw_resp = client.get(
            f"/api/v1/runs/{seeded['run_id']}",
            headers={"Authorization": f"Bearer {seeded['vw_token']}"},
        )
        assert vw_resp.status_code == 200
        vw_body = vw_resp.get_json()
        assert vw_body["cooperation"]["expected_size"] == 3
        for member in vw_body["attempts"]:
            assert "node" not in member

        # 3. 按成员筛选事件：只包含该成员控制事件 + seeder 上的组级事件，不混入其他成员事件
        ev_c0 = client.get(
            f"/api/v1/runs/{seeded['run_id']}/events?execution_id={seeded['consumer0_exec']}",
            headers={"Authorization": f"Bearer {seeded['vw_token']}"},
        )
        assert ev_c0.status_code == 200
        ev_items = ev_c0.get_json()["items"]
        assert any(e["source"] == "cooperation" for e in ev_items)
        ctrl_statuses = [e["status"] for e in ev_items if e["source"] == "control"]
        assert ctrl_statuses == ["running"]

        # 4. 非本运行的 execution_id 严格拒绝 404
        ev_bad = client.get(
            f"/api/v1/runs/{seeded['run_id']}/events?execution_id=exec_nonexistent",
            headers={"Authorization": f"Bearer {seeded['vw_token']}"},
        )
        assert ev_bad.status_code == 404

        # 5. 开启中央日志卷后，可直接读取指定 consumer0 的成员日志
        app.config["CONSOLE_LOG_ROOT"] = str(log_root)
        log_resp = client.get(
            f"/api/v1/runs/{seeded['run_id']}/logs?execution_id={seeded['consumer0_exec']}&owner_epoch=1",
            headers={"Authorization": f"Bearer {seeded['vw_token']}"},
        )
        assert log_resp.status_code == 200
        log_events = log_resp.get_json()["events"]
        assert any(e.get("message") == "consumer-0-line" for e in log_events)
