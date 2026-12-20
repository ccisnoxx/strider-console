# Reason Code Registry

控制面接口、触发记录、运行事件和告警使用稳定的机器 `reason` 值。前端显示中文标签和下一步动作，不能根据数据库异常文本推断状态。

当前注册表位于 `backend/src/strider_console/reason_codes.py`，前端映射由 `scripts/sync-reason-codes.py` 自动生成到 `frontend/src/utils/reasonCodes.ts`。新增 reason code 只修改后端注册表，然后运行 `python scripts/sync-reason-codes.py`。CI 会运行 `python scripts/sync-reason-codes.py --check`，同时扫描 Secret Provider 和 Session Provider reason namespace 中的所有字符串常量，阻止前端映射漂移或遗漏注册。

作业创建返回 `entry_not_ready` 时，响应同时包含 `diagnostics` 数组。每个诊断项包含入口、阶段、机器 reason 和下一步动作。机器 reason 适合审计和自动化，中文 label 只用于界面展示。

会话 readiness 失败使用 `session_provider_probe_missing`、`session_provider_unreachable`、`session_ref_missing`、`session_expired`、`manual_verification_required` 和 `session_provider_capability_missing` 等 reason。节点必须在 readiness checks 中提供不含会话 state 的 `session_providers` metadata。

普通 PythonScript 的 Secret Provider 通过 `capabilities.secret.ref` 声明。worker 从 `STRIDER_SECRET_PROVIDER_METADATA_FILE` 读取 metadata-only 探针，并在运行期从受控 `STRIDER_SECRET_PROVIDER_VALUE_DIR` 读取正文，写入权限为 `0400` 的临时文件后以 `STRIDER_SECRET_FILE` 传给脚本。readiness 失败时使用 `secret_provider_unavailable`、`secret_provider_probe_invalid`、`secret_ref_missing` 等稳定 reason，secret 正文不会进入 readiness、日志或运行快照。
