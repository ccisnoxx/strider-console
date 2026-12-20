# 验收报告

## 证据对象

本报告只描述当前 `main` 复核对象。旧报告中的测试结果不自动继承到当前提交。

## 提交与同步

| 项目 | 结果 |
| --- | --- |
| `commit_sha` | `bdfb8913c6eb26cdd46fa1d3dcc9235cb6fa63d6` |
| 分支 | `main` |
| 远端 | `origin/main` |
| `migration_revision` | `0020` |
| `strider_release` | `v1.0.0a2-st402.1` / `6f96104d0bd863a8d477f34138f6746d617b8b1f` |
| `strider_wheel_sha256` | `sha256:68aa9c58d675e4132e5568f69e477d57b20c8c3346e4d0ec4f8fe88eec2f8602` |
| `image_digest` | `NOT_CAPTURED` |
| `workflow_run_id` | `NOT_CAPTURED` |
| `artifact_digest` | `NOT_CAPTURED` |

## 当前状态

`NOT_CAPTURED`。本文件已绑定当前 GitHub `main` 提交，但完整后端、前端、浏览器、迁移和真实依赖验收证据仍需由 CI 生成。此前 `a8614f7` 的本地结果不能作为本提交的验收证明。

## 验收证据要求

- `commit_sha`、`workflow_run_id` 和 `migration_revision`
- Strider release、wheel `sha256` 与内容摘要
- Console、NodeAgent 和 Worker 镜像摘要
- 后端、前端、迁移和浏览器测试汇总
- 每一项跳过测试的原因与风险
- 测试报告和构建产物摘要
- MySQL、Redis、Node 和浏览器版本

跳过 Redis 重启、浏览器首次缺少缓存或只执行本地自动化时，报告必须保留这些边界，不能标记为生产或 UAT 已验收。
