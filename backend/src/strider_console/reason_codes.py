"""稳定的控制面 reason code 注册表。

reason code 会进入 API、审计和告警。调用方应保存机器值，界面使用本表的阶段和下一步提示。
"""

from __future__ import annotations

from typing import TypedDict


class ReasonInfo(TypedDict):
    stage: str
    label: str
    next_action: str


REASON_CODES: dict[str, ReasonInfo] = {
    "no_default": {"stage": "deployment", "label": "未设置默认部署", "next_action": "先设置默认部署"},
    "deployment_missing": {"stage": "deployment", "label": "部署不存在", "next_action": "检查默认部署指针"},
    "deployment_not_ready": {"stage": "preflight", "label": "部署尚未就绪", "next_action": "查看部署预检"},
    "identity_missing": {"stage": "preflight", "label": "缺少部署身份证明", "next_action": "重新执行部署预检"},
    "manifest_invalid": {"stage": "preflight", "label": "发布清单无效", "next_action": "检查 manifest 和发布版本"},
    "release_unverified": {"stage": "preflight", "label": "发布版本未核验", "next_action": "完成 release 验证"},
    "registry_mismatch": {"stage": "runtime", "label": "运行入口注册不匹配", "next_action": "核对 registry digest 和入口工厂"},
    "entry_kind_mismatch": {"stage": "runtime", "label": "入口类型不匹配", "next_action": "重新生成 runtime readiness"},
    "script_contract_mismatch": {"stage": "runtime", "label": "脚本运行契约不匹配", "next_action": "核对 runner、artifact 和参数契约"},
    "entry_not_ready": {"stage": "preflight", "label": "入口尚未就绪", "next_action": "查看入口诊断"},
    "resource_busy": {"stage": "admission", "label": "资源仍被占用", "next_action": "等待资源释放或查看活跃运行"},
    "job_overlap": {"stage": "admission", "label": "作业重叠", "next_action": "查看重叠策略和等待槽"},
    "manual_verification_required": {"stage": "session", "label": "会话需要人工核验", "next_action": "在外部会话提供方完成核验"},
    "session_provider_probe_missing": {"stage": "session", "label": "缺少会话提供方探针", "next_action": "在节点 readiness 中提供 session provider metadata"},
    "session_provider_probe_invalid": {"stage": "session", "label": "会话提供方探针无效", "next_action": "检查 provider metadata 的版本、过期时间和能力字段"},
    "session_provider_mismatch": {"stage": "session", "label": "会话提供方不匹配", "next_action": "核对 targets.json 与节点实际 provider"},
    "session_provider_unreachable": {"stage": "session", "label": "会话提供方不可达", "next_action": "检查外部会话 provider 的网络和凭据权限"},
    "session_ref_missing": {"stage": "session", "label": "会话引用不存在", "next_action": "在外部会话 provider 创建或恢复该引用"},
    "session_expired": {"stage": "session", "label": "会话已过期", "next_action": "刷新外部会话并重新执行 readiness"},
    "session_provider_capability_missing": {"stage": "session", "label": "会话提供方能力不足", "next_action": "启用 version CAS 或调整 session binding 契约"},
    "secret_provider_probe_missing": {"stage": "secret", "label": "缺少 Secret Provider 探针", "next_action": "提供不含 secret 正文的 metadata"},
    "secret_provider_probe_invalid": {"stage": "secret", "label": "Secret Provider 探针无效", "next_action": "检查 Secret Provider metadata 和能力字段"},
    "secret_provider_unavailable": {"stage": "secret", "label": "Secret Provider 不可用", "next_action": "检查 Secret Provider 注入、网络和权限"},
    "secret_provider_unreachable": {"stage": "secret", "label": "Secret Provider 不可达", "next_action": "检查外部 Secret Provider 网络和权限"},
    "secret_provider_invalid_value": {"stage": "secret", "label": "Secret Provider 返回值无效", "next_action": "检查 Secret Provider 返回类型和读取契约"},
    "secret_ref_missing": {"stage": "secret", "label": "Secret 引用不存在", "next_action": "在外部 Secret Provider 创建或恢复该引用"},
    "secret_provider_capability_missing": {"stage": "secret", "label": "Secret Provider 能力不足", "next_action": "启用所需读取能力或调整 Secret binding 契约"},
    "node_helper_restart_budget_exhausted": {"stage": "request_processor", "label": "Node Helper 重启预算耗尽", "next_action": "检查 helper 版本和进程日志"},
}


def reason_info(code: str) -> ReasonInfo:
    return REASON_CODES.get(
        code,
        {"stage": "unknown", "label": code, "next_action": "查看运行事件和部署诊断"},
    )
