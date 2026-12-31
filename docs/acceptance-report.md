# 验收报告

## 当前验收入口

按待验收的提交定位 [CI](../.github/workflows/ci.yml) 运行，逐项核对[回归分组](delivery.md#github-actions-全量回归)。PR 的合并预览与 main 推送分别取证。后端日志中的 `COVERAGE` 是收集与分组核对结果，还需结合 `ci`、`extended` 实际通过记录及业务、容量、回退结果。构建时的本地镜像 ID 不能替代发布仓库中的制品摘要。

下表仅保留历史复核对象，不能将其证据状态外推至其他提交。

## 历史提交与同步

| 项目 | 结果 |
| --- | --- |
| `commit_sha` | `bdfb8913c6eb26cdd46fa1d3dcc9235cb6fa63d6` |
| 分支 | `main` |
| 远端 | `origin/main` |
| `migration_revision` | `0020` |
| `strider_release` | `master` / `7bd66bc3775b9b49b5985d5795030dcdb4ac876f` |
| `strider_wheel_sha256` | `sha256:68aa9c58d675e4132e5568f69e477d57b20c8c3346e4d0ec4f8fe88eec2f8602` |
| `image_digest` | `NOT_CAPTURED` |
| `workflow_run_id` | `NOT_CAPTURED` |
| `artifact_digest` | `NOT_CAPTURED` |

## 历史证据状态

`NOT_CAPTURED`。上表所列提交未记录完整的后端、前端、浏览器、迁移和真实依赖验收证据。此前 `a8614f7` 的本地结果不能作为本提交的验收证明。

## 验收证据要求

- `commit_sha`、`workflow_run_id` 和 `migration_revision`
- Strider release、wheel `sha256` 与内容摘要
- Console、NodeAgent 和 Worker 镜像摘要
- 后端、前端、迁移和浏览器测试汇总
- 每一项跳过测试的原因与风险
- 测试报告和构建产物摘要
- MySQL、Redis、Node 和浏览器版本

跳过 Redis 重启、浏览器首次缺少缓存或只执行本地自动化时，报告必须保留这些边界，不能标记为生产或 UAT 已验收。
