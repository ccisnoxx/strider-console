"""WP33 & WP35 校验测试：GitHub Actions 双库 CI 配置、Grafana 预置看板与真实 Prometheus 指标一致性。"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
_METRIC_NAME_RE = re.compile(r"\b(strider_[a-z0-9_]+)\b")


def _exported_metric_names() -> set[str]:
    """从 metrics.py 源码中提取所有真实导出的 Prometheus 指标名（含 Histogram 自动后缀）。"""
    src = (ROOT / "backend" / "src" / "strider_console" / "metrics.py").read_text(encoding="utf-8")
    names: set[str] = set()
    for m in re.finditer(r'add_metric\(\s*"(strider_[a-z0-9_]+)"', src):
        names.add(m.group(1))
    for m in re.finditer(r'add_histogram\(\s*"(strider_[a-z0-9_]+)"', src):
        base = m.group(1)
        names.update({base, f"{base}_bucket", f"{base}_sum", f"{base}_count"})
    return names


def test_github_actions_ci_matches_release_manifest_and_security_invariants():
    """校验 CI 工作流与复用 Action 严格对齐 release-manifest.json 版本、权限最小化且无非法 Docker 参数。"""
    manifest = json.loads((ROOT / "release-manifest.json").read_text(encoding="utf-8"))
    ci = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    action = yaml.safe_load(
        (ROOT / ".github" / "actions" / "setup-strider-env" / "action.yml").read_text(encoding="utf-8")
    )

    assert ci["permissions"] == {"contents": "read"}
    assert "concurrency" in ci
    jobs = ci["jobs"]
    assert {"frontend-build", "frontend-e2e", "backend-unit-and-offline-gates", "live-mysql8-and-redis7-e2e"} <= set(jobs)

    # 校验实机双库镜像版本与 release-manifest.json 精确一致
    live_job = jobs["live-mysql8-and-redis7-e2e"]
    assert live_job["services"]["mysql"]["image"] == manifest["services"]["mysql_image"]
    assert live_job["services"]["redis"]["image"] == manifest["services"]["redis_image"]

    # 防止将 mysqld 参数误放进 docker create 的 options 字段
    mysql_opts = live_job["services"]["mysql"].get("options", "")
    for bad_flag in ("--character-set-server", "--collation-server", "--default-time-zone"):
        assert bad_flag not in mysql_opts

    # 校验复用 Action 强制 HTTPS、防凭据进入 CLI argv 与交付摘要校验
    action_script = action["runs"]["steps"][1]["run"]
    assert "--proto '=https'" in action_script
    assert "--verify-file-sha256" in action_script
    assert "--require-exact-version" in action_script
    assert 'curl -K "$CURL_CFG" --proto \'=https\' --tlsv1.2' in action_script
    assert '::add-mask::${AUTH_B64}' in action_script
    assert "GIT_CONFIG_COUNT=1" in action_script
    assert 'git -C "$GIT_DIR" -c "http.extraHeader=' not in action_script

    # 校验关键门禁命令全部纳入 CI
    ci_text = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    for required_cmd in (
        "npm --prefix frontend run test",
        "npm --prefix frontend run build",
        "npm --prefix frontend run test:e2e",
        "scripts/verify-mysql-migrations --check-sql-offline",
        "pytest backend/tests",
        "scripts/verify-e2e-live",
        "strider_console.services.retention --dry-run",
    ):
        assert required_cmd in ci_text


def test_grafana_dashboards_and_prometheus_alerts_reference_only_real_metrics():
    """校验 Grafana Provisioning、两张预置看板与 prometheus-alerts.yaml 仅引用 metrics.py 真实导出的指标（零幽灵指标）。"""
    exported = _exported_metric_names()
    assert len(exported) >= 35

    # 1. 校验 compose.observability.yaml 挂载 provisioning 与 dashboards 为只读
    obs_compose = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "compose.observability.yaml").read_text(encoding="utf-8")
    )
    grafana_vols = obs_compose["services"]["grafana"]["volumes"]
    assert any("/etc/grafana/provisioning:ro" in v for v in grafana_vols)
    assert any("/var/lib/grafana/dashboards:ro" in v for v in grafana_vols)

    # 2. 校验 datasources.yaml 与 dashboards.yaml
    ds_cfg = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "grafana" / "provisioning" / "datasources" / "datasources.yaml").read_text(
            encoding="utf-8"
        )
    )
    ds_uids = {d["uid"] for d in ds_cfg["datasources"]}
    assert {"strider-prometheus", "strider-loki"} <= ds_uids

    db_prov = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "grafana" / "provisioning" / "dashboards" / "dashboards.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert db_prov["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"

    # 3. 校验全部 Grafana 看板 JSON 合法、datasource UID 匹配且每个 strider_* 指标均真实存在
    dashboards_dir = ROOT / "deploy" / "observability" / "grafana" / "dashboards"
    dashboard_files = sorted(dashboards_dir.glob("*.json"))
    assert len(dashboard_files) >= 2
    referenced_metrics: set[str] = set()
    for path in dashboard_files:
        board = json.loads(path.read_text(encoding="utf-8"))
        assert board.get("uid") and board.get("title")
        assert board.get("panels")
        for panel in board["panels"]:
            ds = panel.get("datasource") or {}
            if ds.get("uid"):
                assert ds["uid"] in ds_uids, f"{path.name} panel {panel.get('id')} unknown datasource {ds}"
            for target in panel.get("targets", []):
                expr = target.get("expr", "")
                for metric in _METRIC_NAME_RE.findall(expr):
                    referenced_metrics.add(metric)
                    assert metric in exported, f"幽灵指标 {metric} 出现在 {path.name}"

    assert "strider_retention_pruned_rows_total" in referenced_metrics
    assert "strider_business_runs_total" in referenced_metrics

    # 4. 校验 prometheus-alerts.yaml 中所有 strider_* 指标同样 100% 真实存在
    alerts_cfg = yaml.safe_load(
        (ROOT / "deploy" / "observability" / "prometheus-alerts.yaml").read_text(encoding="utf-8")
    )
    for group in alerts_cfg["groups"]:
        for rule in group["rules"]:
            expr = rule.get("expr", "")
            for metric in _METRIC_NAME_RE.findall(expr):
                assert metric in exported, f"幽灵指标 {metric} 出现在告警规则 {rule.get('alert')}"
