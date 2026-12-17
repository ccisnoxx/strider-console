# RFC-002 脚本与多运行时项目模板

本目录提供四类代表性 `PythonScript` 工程模板，直接对接 `./scripts/build-script-release` 完成不可变 CI 绑定打包与 Console 发布交接：

| 模板目录 | 展示能力 | 验收契约 |
|---|---|---|
| `examples/pure-python-script` | 零改造纯 Python 脚本、`cli_flags`、`format: date` 参数、`redacted_lines` 脱敏日志 | `script.process_exit`（`NOT_CONFIGURED`） |
| `examples/python-node-artifact` | Python + Node.js NDJSON Helper、`json_file` 参数、`runtime_attestation`、`TelemetryEmitter.emit_script_metric` | `script.artifact_check`（`jsonl` 独立只读验收） |
| `examples/python-browser-session` | Python + Browser、`browser-medium` 资源标签、零凭据 `session_bindings` 独占会话互斥锁 | `script.artifact_check`（`csv` 独立只读验收） |
| `examples/python-checkpoint-script` | Opt-in `file_cursor` 检查点原子读写（`STRIDER_CHECKPOINT_IN/OUT`）与 `STRIDER_DRY_RUN=1` 受控样本试运行 | `script.process_exit` + `file_cursor` 断点续跑 |

## CI 打包示例

以 `examples/python-node-artifact` 为例（在仓库根目录执行）：

```sh
./scripts/build-script-release \
  --project-dir examples/python-node-artifact \
  --release-id rel_node_001 \
  --repository https://example.com/demo_node_artifact.git \
  --git-ref refs/heads/main \
  --git-sha 1111111111111111111111111111111111111111 \
  --image-digest sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
  --image-id sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
  --node-version 22.14.0 \
  --npm-lock examples/python-node-artifact/package-lock.json \
  --baked-npm-lock-path /app/package-lock.json \
  --artifact-out /tmp/pub/artifacts.json \
  --baked-out /tmp/pub/baked.json
```

工具会自动执行以下闭环：
1. 校验 `manifest.yaml` 并调用 `strider_console.runners.bundler` 生成确定性 `_strider_script_entries.py` 与 `registry`；
2. 计算项目 `source_digest` 与 `package-lock.json` 的 `npm_lock_digest`，构造并校验 `runtime_attestation`；
3. 调用 `strider_console.services.publications._artifact()` 做 fail-fast 自检后输出 `artifacts.json` 条目与镜像内 `baked.json`。
