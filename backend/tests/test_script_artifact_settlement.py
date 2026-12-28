"""Phase 2 WP9：script.artifact_check 独立产物结算闭环、快照冻结与 session_slot 互斥锁测试。"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import sqlalchemy as sa

from strider_console.adapters.strider import evidence as strider_evidence
from strider_console.manifest import parse_manifest
from strider_console.models import (
    account,
    crawl_run,
    deployment,
    deployment_default,
    execution,
    login_session,
    member,
    project,
    release,
    resource_claim,
)
from strider_console.node_agent import NodeLogProxyServer
from strider_console.services import (
    access,
    artifact_verifier,
    details,
    evidence as svc_evidence,
    jobs as svc_jobs,
    resources,
    schedules,
    settlement,
    triggers,
)
from tests.fixtures_release import CURRENT_STRIDER_VERSION as FW

SHA_A = "sha256:" + "a" * 64


def _artifact_manifest_yaml(project_id: str, *, allow_shared_session: bool = True) -> str:
    sess_block = (
        """      session:
        mode: shared_ref
        ref: mall_east_session
        restore_strategy: cookie_and_storage"""
        if allow_shared_session
        else "      session:\n        mode: per_run"
    )
    return f"""
apiVersion: strider.console/v1
project: {project_id}
framework:
  name: strider
  version: "{FW}"
entries:
  - name: price_export
    kind: PythonScript
    script:
      path: scripts/price_export.py
      arg_mode: cli_flags
      timeout_seconds: 600
      log_mode: structured_only
    execution:
      mode: oneshot
      replicas: 1
    runtime:
      stack: python
    connections: []
    capabilities:
      data_sources: [json_api]
      transport: http
      request_processor: python
{sess_block}
      telemetry:
        mode: none
    settlement:
      adapter: script.artifact_check
      version: "1"
      artifacts:
        - id: price_jsonl
          relative_path: "out/{{region}}/prices_{{biz_date}}.jsonl"
          format: jsonl
          required_fields: [sku_id, price]
          min_records: 2
          max_bytes: 1048576
    parameters:
      type: object
      additionalProperties: false
      properties:
        biz_date:
          type: string
          format: date
          default: "2026-06-01"
        region:
          type: enum
          values: [east, south]
          default: east
"""


def _seed_env(
    conn,
    *,
    backend: str = "local",
    allow_concurrent: bool = False,
    allow_shared_session: bool = True,
):
    suffix = uuid4().hex[:8]
    project_id = f"artdemo_{suffix}"
    rel_id = f"rel_{suffix}"
    dep_id = f"dep_{suffix}"
    acc_id = f"acc_{suffix}"
    tok = f"tok_{suffix}"
    manifest_text = _artifact_manifest_yaml(project_id, allow_shared_session=allow_shared_session)
    parsed = parse_manifest(manifest_text, framework_version=FW)
    entry = parsed.entries["price_export"]
    expected_contract = settlement.expected_script_contract(entry)
    assert expected_contract is not None

    conn.execute(project.insert().values(id=project_id, repository=f"https://example.com/{project_id}.git"))
    conn.execute(account.insert().values(id=acc_id, username=f"op_{suffix}", password_hash="x"))
    conn.execute(
        login_session.insert().values(
            token_hash=tok,
            account_id=acc_id,
            expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
        )
    )
    conn.execute(
        member.insert().values(
            account_id=acc_id,
            project_id=project_id,
            environment="prod",
            role="operator",
        )
    )
    conn.execute(
        release.insert().values(
            id=rel_id,
            project_id=project_id,
            git_sha="1" * 40,
            image_digest=SHA_A,
            lock_digest=SHA_A,
            manifest=manifest_text,
            registry={"price_export": "_strider_script_entries:price_export"},
            framework_version=FW,
            validation={
                "verified": True,
                "kind": "external_ci",
                "git_ref": "refs/heads/main",
                "image_id": SHA_A,
                "python_version": "3.12.13",
                "source_digest": SHA_A,
            },
        )
    )
    readiness = {
        "ready": True,
        "strict": True,
        "backend": backend,
        "entries": {"price_export": "PythonScript"},
        "entry_contracts": {"price_export": expected_contract},
        "resources": {},
        "python": "3.12.13",
        "strider": FW,
        "image_id": SHA_A,
    }
    if allow_shared_session:
        readiness["session_bindings"] = {
            "mall_east_session": {
                "provider": "external_vault",
                "scope": "project_env",
                "allow_concurrent": allow_concurrent,
                "refresh_owner": "single_refresher",
                "version_cas": True,
                "requires_manual_intervention": False,
            }
        }
    conn.execute(
        deployment.insert().values(
            id=dep_id,
            project_id=project_id,
            release_id=rel_id,
            environment="prod",
            pool="default",
            control_ref="ctrl_1",
            namespace=f"{project_id}:prod:{rel_id}:default:{dep_id}",
            config_revision="cfg_1",
            binding_revision="bind_1",
            bindings={},
            readiness=readiness,
        )
    )
    conn.execute(
        deployment_default.insert().values(
            project_id=project_id,
            environment="prod",
            deployment_id=dep_id,
            revision=1,
        )
    )
    return project_id, access.Session(acc_id, tok)


def test_default_python_script_adapter_remains_process_exit():
    assert settlement.default_adapter_for("PythonScript").adapter_id == "script.process_exit"
    art_adapter = settlement.get_adapter("script.artifact_check", "1")
    assert art_adapter is not None
    assert art_adapter.requires_artifact_check is True
    assert art_adapter.requires_mysql is False
    assert art_adapter.supported_rules == frozenset({"min_records"})


def test_create_job_update_policy_and_session_slot_mutex(console_engine):
    engine = console_engine
    with engine.begin() as conn:
        project_id, op = _seed_env(conn, allow_concurrent=False)

        # 门槛低于清单下限 (2) 必须拒绝
        res_bad, code_bad = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "prod",
                "entry": "price_export",
                "expected_default_revision": 1,
                "min_records": {"price_jsonl": 1},
            },
        )
        assert code_bad == 400
        assert res_bad["error"] == "invalid_delivery_rule"

        # 合法门槛 (>= 2) 创建两个共享同一 allow_concurrent=False 会话的作业
        res1, code1 = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "prod",
                "entry": "price_export",
                "expected_default_revision": 1,
                "parameters": {"biz_date": "2026-12-17", "region": "south"},
                "min_records": {"price_jsonl": 3},
            },
        )
        assert code1 == 201
        job1_id = res1["job_id"]

        res2, code2 = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "prod",
                "entry": "price_export",
                "expected_default_revision": 1,
                "parameters": {"biz_date": "2026-12-17", "region": "east"},
            },
        )
        assert code2 == 201
        job2_id = res2["job_id"]

        # 通过 update_job_policy 调高门槛
        upd, upd_code = schedules.update_job_policy(
            conn,
            op,
            job1_id,
            {"expected_revision": 1, "min_records": {"price_jsonl": 4}},
        )
        assert upd_code == 200
        assert upd["min_records"] == {"price_jsonl": "4"}

        # 作业列表和创建页透出 artifacts、min_records 与 session_binding
        page = svc_jobs.page(conn, op, project_id, "prod", job1_id)
        assert page["creation"]["entries"][0]["artifacts"][0]["id"] == "price_jsonl"
        assert page["creation"]["entries"][0]["session_binding"]["ref"] == "mall_east_session"
        j1_view = next(j for j in page["jobs"] if j["job_id"] == job1_id)
        assert j1_view["min_records"] == {"price_jsonl": "4"}
        assert j1_view["settlement_adapter"] == "script.artifact_check"

    # 触发作业 1：应冻结 artifact_contract（min_records=4, resolved_relative_path）并申请 session_slot
    t1 = triggers.submit(engine, op, job1_id, "k1", {})
    assert t1["decision"] == "ACCEPTED"
    run1_id = t1["crawl_run_id"]

    with engine.connect() as conn:
        snap1 = conn.scalar(sa.select(crawl_run.c.snapshot).where(crawl_run.c.id == run1_id))
        assert snap1["artifact_contract"]["artifacts"][0]["resolved_relative_path"] == (
            "out/south/prices_2026-12-17.jsonl"
        )
        assert snap1["artifact_contract"]["artifacts"][0]["min_records"] == 4
        assert snap1["session_binding"]["ref"] == "mall_east_session"
        assert snap1["session_binding"]["allow_concurrent"] is False
        s_key = resources.session_slot(project_id, "prod", "mall_east_session")
        assert s_key in snap1["resource_keys"]

    # 作业 1 仍持有 session_slot 时，作业 2 触发必须被跨作业互斥阻断（BLOCKED）
    t2 = triggers.submit(engine, op, job2_id, "k2", {})
    assert t2["decision"] == "BLOCKED"
    assert t2["reason"] == "resource_busy"


def test_artifact_check_end_to_end_passed_failed_unknown_and_remote_proxy(console_engine, tmp_path):
    engine = console_engine
    with engine.begin() as conn:
        project_id, op = _seed_env(conn, allow_concurrent=False)
        res, code = schedules.create_job(
            conn,
            op,
            {
                "project_id": project_id,
                "environment": "prod",
                "entry": "price_export",
                "expected_default_revision": 1,
                "parameters": {"biz_date": "2026-12-17", "region": "south"},
                "min_records": {"price_jsonl": 3},
            },
        )
        assert code == 201
        jid = res["job_id"]

    # --- 场景 1：本地核验通过（PASSED + 释放 session_slot + 详情透出 artifact_verdicts） ---
    t1 = triggers.submit(engine, op, jid, "pass_1", {})
    run1_id = t1["crawl_run_id"]
    with engine.connect() as conn:
        run_row = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run1_id)).one()
        exec_row = conn.execute(
            sa.select(execution).where(execution.c.crawl_run_id == run1_id)
        ).one()
    snap = run_row.snapshot
    art_root = tmp_path / "local_artifacts"
    run_dir = artifact_verifier.prepare_artifact_run_directory(art_root, snap["control_run_id"], 1)
    out_file = run_dir / "out/south/prices_2026-12-17.jsonl"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(
        '{"sku_id":"1","price":10}\n{"sku_id":"2","price":20}\n{"sku_id":"3","price":30}\n',
        encoding="utf-8",
    )

    facts_ok = strider_evidence.settlement(
        {"artifact_root": str(art_root)},
        snap,
        owner_epoch=1,
        exit_code=0,
        control_status="succeeded",
    )
    now_ts = time.time()
    obs_ok = {
        "source": "lookup",
        "control_run_id": snap["control_run_id"],
        "request_digest": "d",
        "status": "succeeded",
        "owner_epoch": 1,
        "observation": {
            "activation_stage": "activated",
            "launch_pending": False,
            "termination_unverified": False,
            "exit_proof": {"source": "local", "exit_code": 0, "observed_at": now_ts},
            "exit_code": 0,
            "finished_at": now_ts,
            "identity": {"pid": 12345},
            "receipt": {
                "run_id": snap["control_run_id"],
                "owner_epoch": 1,
                "status": "succeeded",
                "exit_code": 0,
                "run_result": None,
            },
            "receipt_at": now_ts,
        },
    }
    with engine.begin() as conn:
        svc_evidence.apply_observation(
            conn,
            exec_row,
            snap,
            obs_ok,
            facts_ok,
            {"observed_at": datetime.now(UTC).replace(tzinfo=None)},
        )
        acc = conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run1_id))
        assert acc == "PASSED"
        remaining_claims = conn.scalars(
            sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run1_id)
        ).all()
        assert remaining_claims == []  # job_slot 与 session_slot 全部释放
        det = details.detail(conn, op, run1_id)
        assert det["delivery_status"] == "complete"
        assert det["artifact_verdicts"][0]["status"] == "passed"
        assert det["artifact_verdicts"][0]["record_count"] == 3
        assert det["session_binding"]["ref"] == "mall_east_session"

    # --- 场景 2：记录不足（min_records=3 但只写 1 条）-> FAILED 且释放锁 ---
    t2 = triggers.submit(engine, op, jid, "fail_1", {})
    run2_id = t2["crawl_run_id"]
    with engine.connect() as conn:
        run2 = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run2_id)).one()
        exec2 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run2_id)).one()
    snap2 = run2.snapshot
    run_dir2 = artifact_verifier.prepare_artifact_run_directory(art_root, snap2["control_run_id"], 1)
    out_file2 = run_dir2 / "out/south/prices_2026-12-17.jsonl"
    out_file2.parent.mkdir(parents=True, exist_ok=True)
    out_file2.write_text('{"sku_id":"1","price":10}\n', encoding="utf-8")

    facts_fail = strider_evidence.settlement(
        {"artifact_root": str(art_root)},
        snap2,
        owner_epoch=1,
        exit_code=0,
        control_status="succeeded",
    )
    obs_fail = {
        **obs_ok,
        "control_run_id": snap2["control_run_id"],
        "observation": {
            **obs_ok["observation"],
            "receipt": {**obs_ok["observation"]["receipt"], "run_id": snap2["control_run_id"]},
        },
    }
    with engine.begin() as conn:
        svc_evidence.apply_observation(
            conn,
            exec2,
            snap2,
            obs_fail,
            facts_fail,
            {"observed_at": datetime.now(UTC).replace(tzinfo=None)},
        )
        assert (
            conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run2_id))
            == "FAILED"
        )
        assert (
            conn.scalars(
                sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run2_id)
            ).all()
            == []
        )

    # --- 场景 3：核验根目录未配置 -> UNKNOWN 且保留 session_slot 防止踩踏 ---
    t3 = triggers.submit(engine, op, jid, "unk_1", {})
    run3_id = t3["crawl_run_id"]
    with engine.connect() as conn:
        run3 = conn.execute(sa.select(crawl_run).where(crawl_run.c.id == run3_id)).one()
        exec3 = conn.execute(sa.select(execution).where(execution.c.crawl_run_id == run3_id)).one()
    snap3 = run3.snapshot
    facts_unk = strider_evidence.settlement(
        {},
        snap3,
        owner_epoch=1,
        exit_code=0,
        control_status="succeeded",
    )
    assert facts_unk["gaps"] == ["artifact_root_unconfigured"]
    obs_unk = {
        **obs_ok,
        "control_run_id": snap3["control_run_id"],
        "observation": {
            **obs_ok["observation"],
            "receipt": {**obs_ok["observation"]["receipt"], "run_id": snap3["control_run_id"]},
        },
    }
    with engine.begin() as conn:
        svc_evidence.apply_observation(
            conn,
            exec3,
            snap3,
            obs_unk,
            facts_unk,
            {"observed_at": datetime.now(UTC).replace(tzinfo=None)},
        )
        assert (
            conn.scalar(sa.select(crawl_run.c.acceptance_status).where(crawl_run.c.id == run3_id))
            == "UNKNOWN"
        )
        held = conn.scalars(
            sa.select(resource_claim.c.resource_key).where(resource_claim.c.crawl_run_id == run3_id)
        ).all()
        assert resources.session_slot(project_id, "prod", "mall_east_session") in held

    # --- 场景 4：Docker 远程节点经 NodeLogProxyServer 完成独立产物核验 ---
    remote_root = tmp_path / "remote_artifacts"
    remote_dir = artifact_verifier.prepare_artifact_run_directory(
        remote_root, snap["control_run_id"], 1, node_id="node-a"
    )
    rf = remote_dir / "out/south/prices_2026-12-17.jsonl"
    rf.parent.mkdir(parents=True, exist_ok=True)
    rf.write_text(
        '{"sku_id":"1","price":1}\n{"sku_id":"2","price":2}\n{"sku_id":"3","price":3}\n',
        encoding="utf-8",
    )
    proxy = NodeLogProxyServer(
        host="127.0.0.1",
        port=0,
        token="tok_remote_verify",
        log_root=tmp_path / "remote_logs",
        artifact_root=remote_root,
        node_id="node-a",
    )
    proxy.start()
    try:
        docker_snap = {
            **snap,
            "deployment": {**snap["deployment"], "backend": "docker", "node": {"id": "node-a"}},
        }
        remote_facts = strider_evidence.settlement(
            {
                "node_proxies": {
                    "node-a": {"base_url": proxy.base_url, "token": "tok_remote_verify"}
                }
            },
            docker_snap,
            owner_epoch=1,
            exit_code=0,
            control_status="succeeded",
        )
        assert remote_facts["gaps"] == []
        assert remote_facts["check"]["failures"] == []
        assert remote_facts["check"]["artifacts"][0]["status"] == "passed"
        assert remote_facts["check"]["artifacts"][0]["record_count"] == 3
    finally:
        proxy.stop()
