# Strider Console

面向 Strider 的爬虫运行与数据交付管理平台。

## 目录结构

- `release-manifest.json`：联合发布清单，固定 Strider 提交/标签/摘要与协议能力矩阵
- `backend/`：Flask Web API、调度/派发后台进程、SQLAlchemy 模型、Alembic 迁移（`0001`～`0021`）与回归测试
- `frontend/`：Vue 3 + TypeScript + Element Plus 管理端界面
- `scripts/`：独立交付准备（`prepare-delivery`）与制品/能力校验（`verify-delivery`）脚本
- `deploy/compose/console.Dockerfile`：多阶段生产镜像（Gunicorn WSGI + 静态前端 + 构建期制品强校验）
- `deploy/compose/node-agent.Dockerfile`：远程执行节点专用镜像（固定版本 Docker CLI + 制品强校验，不含前端产物）
- `deploy/production/`：长期生产部署模板（MySQL + 迁移作业 + Web + Dispatcher + Nginx）
- `docs/`：独立交付复验手册（[delivery.md](docs/delivery.md)）与生产部署运维手册（[deployment.md](docs/deployment.md)）

## 快速准备与校验

当前清单锁定本地未发布的 Strider 1.0.0a4（bf2fc25），需取得同版 wheel 或含该提交的本地仓库。G1、G2、G3 已通过本地联合验收。正式源码交付仍需绑定 Console 提交复验，远端发布和生产切换另行确认。

在全新克隆目录按 `release-manifest.json` 构建隔离虚拟环境、校验 Strider 协议能力、构建前端并运行回归测试：

```sh
# 使用已归档 wheel 或本地 Strider Git 仓库（公开发布后可直接无参运行）
./scripts/prepare-delivery --wheel /path/to/strider-1.0.0a4-py3-none-any.whl
# 或：./scripts/prepare-delivery --strider-repo /path/to/strider
```

单独校验制品与已安装环境：

```sh
.venv/bin/python scripts/verify-delivery \
  --wheel .delivery/strider-1.0.0a4-py3-none-any.whl \
  --installed --require-exact-version
```

## 运行测试与构建

```sh
# 后端全量回归测试（含真实本地 redis-server 重启、分页边界、跨模式资源锁与故障恢复）
PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -v

# 前端类型检查与生产构建
npm --prefix frontend ci
npm --prefix frontend run build
```

## 生产部署

生产环境请使用多阶段镜像与 `deploy/production/compose.yaml`（Gunicorn WSGI + 独立 Dispatcher + Nginx 反代 + 持久化卷），不要在生产环境使用 `flask run`。完整部署步骤、细粒度资源锁准入、业务 Redis 持久身份初始化、人工核对结案、证据分页清理与当前版本实测验收矩阵见 [docs/deployment.md](docs/deployment.md) 与 [docs/delivery.md](docs/delivery.md)。
