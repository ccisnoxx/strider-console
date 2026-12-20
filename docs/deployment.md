# 生产部署与运维手册

本文档面向长期运行的生产环境，明确区分于临时验收环境。生产部署采用“独立迁移作业 + Gunicorn WSGI Web + 独立 Dispatcher 后台 + Nginx 反向代理”拓扑。

## 1. 运行拓扑与隔离边界

| 组件 | 入口 | 职责与隔离边界 |
| --- | --- | --- |
| `mysql`（平台库） | `mysql:8.4.6` | 仅保存 Console 元数据、运行快照、资源占用、归档证据与审计日志，不与业务爬虫表混库 |
| `migrate` | `alembic -c /console/alembic.ini upgrade head` | 一次性迁移容器；完成后才启动 `web` 与 `dispatcher` |
| `web` | `gunicorn ... strider_console.api:create_app()` | 处理认证、权限、只读详情、日志订阅与静态前端；**不加载业务爬虫代码，不持有控制路由凭据** |
| `dispatcher` | `python -m strider_console.dispatcher` | 持有 `CONSOLE_CONTROL_ROUTES`，执行计划推进、START/STOP 派发、证据核对、协作结算与恢复 |
| `proxy` | `nginx:1.27-alpine` | 对外暴露入口，转发 API 与静态资源，为 SSE 日志关闭代理缓冲 |

## 2. 环境变量说明

完整模板见 `deploy/production/.env.example`。

| 变量 | 适用服务 | 说明 |
| --- | --- | --- |
| `CONSOLE_MYSQL_HOST` / `PORT` / `USER` / `PASSWORD` / `DATABASE` | `migrate` / `web` / `dispatcher` | 平台专用 MySQL 连接参数（会话强制 UTC） |
| `CONSOLE_MIGRATE_MYSQL_USER` / `PASSWORD` | 仅 `migrate`（可选） | 迁移脚本会创建防篡改触发器；使用开启 binlog 的托管 MySQL 时可配置具备建触发器权限的迁移账号（内置 MySQL 模板已开启 `--log-bin-trust-function-creators=1`） |
| `CONSOLE_UI_ROOT` | `web` | 前端构建产物目录，镜像内默认 `/console/ui` |
| `CONSOLE_LOG_ROOT` | `web` | 本地或中央共享执行实例日志根目录（只读挂载） |
| `CONSOLE_NODE_LOG_PROXIES` | `web` / `dispatcher`（可选） | 远程 Docker 节点代理 JSON，格式 `{"<node_id>": {"base_url": "http://...", "token": "..."}}`（`web` 用于日志代理与汇总，`dispatcher` 用于 `POST /internal/artifacts/verify` 只读产物验收） |
| `CONSOLE_ARTIFACT_ROOT` | `node-agent` / 本地 `dispatcher`（可选） | `script.artifact_check` 单运行隔离产物根目录；Docker 节点模式下宿主机挂载路径须与容器内路径一致，并配合 `artifacts` GC 策略控制磁盘水位 |
| `CONSOLE_PUBLICATIONS` | `web` / `dispatcher` | 外部 CI 与节点心跳交接目录（只读挂载） |
| `CONSOLE_CONTROL_ROUTES` | 仅 `dispatcher` | 按 `deployment_id` 映射控制 Redis 与业务存储只读连接的 JSON |
| `CONSOLE_DISPATCHER_HEALTH_FILE` | 仅 `dispatcher` | 每轮主循环完成后原子刷新的心跳文件路径（用于容器健康检查） |
| `CONSOLE_ALERT_WEBHOOK` | 仅 `dispatcher` | 可选告警 Webhook 地址 |
| `CONSOLE_SCHEDULER_INTERVAL_SEC` / `CONSOLE_DISPATCH_*` | 仅 `dispatcher`（可选） | 独立计划推进间隔与各通道批次/耗时预算、路由并发、独立 `STOP` 执行池（`CONSOLE_DISPATCH_STOP_WORKERS`）、全局有界提交队列（`CONSOLE_DISPATCH_MAX_QUEUED_TASKS`）、总 I/O 截止时间（`CONSOLE_DISPATCH_IO_DEADLINE_SEC`）及指数退避参数（详见 `dispatcher/isolation.py`） |

## 3. 首次生产部署步骤

### 步骤 1：准备并校验 Strider 制品

在仓库根目录执行（离线/预发布时传入 `--wheel` 或 `--strider-repo`，参见 `docs/delivery.md`）：

```sh
./scripts/prepare-delivery --wheel /path/to/strider-1.0.0a2+st402.1-py3-none-any.whl
```

构建镜像时，`deploy/compose/console.Dockerfile` 会在镜像内再次运行 `scripts/verify-delivery --wheel` 与 `--installed --require-exact-version`，拒绝任何摘要或能力不符的制品。

### 步骤 2：配置生产环境文件

```sh
cp deploy/production/.env.example deploy/production/.env
# 编辑 deploy/production/.env，填写真实强口令、持久卷目录与 CONSOLE_CONTROL_ROUTES
```

### 步骤 3：构建镜像并执行数据库迁移

```sh
docker compose -f deploy/production/compose.yaml --env-file deploy/production/.env build
docker compose -f deploy/production/compose.yaml --env-file deploy/production/.env up -d mysql
docker compose -f deploy/production/compose.yaml --env-file deploy/production/.env run --rm migrate
```

### 步骤 4：创建初始账号

```sh
# 先在平台库 project 表登记首个项目，再创建该范围管理员（交互输入 15～256 位口令）
docker compose -f deploy/production/compose.yaml --env-file deploy/production/.env run --rm web \
  python -m flask --app strider_console.api create-account ops_admin --admin <project_id> prod
```

也可直接调用 `create-account <username>` 不带 `--admin` 创建账号，再由管理员通过接口授予 `operator` / `developer` / `viewer` 角色（口令要求 15～256 位可打印字符）。

### 步骤 5：初始化业务 Redis 持久数据集身份

每个接入平台的业务 Redis 数据库在首次预检和部署登记前，必须显式初始化持久数据集身份（写入持久化 Hash 键 `strider:console:dataset_identity`），控制台不会在只读核对路径中自动创建该键：

```sh
python -m strider_console.adapters.strider.redis_identity \
  --host <redis-host> --port 6379 --db 0 \
  init --dataset-id ds_<project>_prod --generation 1
```

只读查看当前身份与进程 `run_id`：

```sh
python -m strider_console.adapters.strider.redis_identity \
  --host <redis-host> --port 6379 --db 0 show
```

随后在外部部署计划（`targets.json`）的对应 Redis 绑定中填写相同的 `instance`（即 `dataset_id`）与 `generation`（如 `1`）。

### 步骤 6：启动服务并验证健康检查

```sh
docker compose -f deploy/production/compose.yaml --env-file deploy/production/.env up -d web dispatcher proxy
curl -fsS http://127.0.0.1:8080/healthz
```

预期返回 `{"database": "ok", "revision": "0020"}`。同时可通过 `docker compose -f deploy/production/compose.yaml ps` 确认 `mysql`、`web`、`dispatcher` 均为 `healthy`。

## 4. 新业务项目接入检查项

接入任意自定义项目（无须修改 Console 源码）前请确认：

1. 项目清单遵循 `strider.console/v1`，框架版本与发布清单一致；可选声明已登记的 `settlement: {adapter, version}`。
2. Worker 的所有输出 Pipeline 使用同库事务收据与 `strider_sink_commits` 提交证据表（`delivery_guarantee == "transactional"`）。
3. 使用 `RedisLeaseQueue` 的爬虫保持启用已完成请求墓碑（`completed_tombstone_ttl_seconds > 0`），确保业务 Redis 重启后可交叉核验已完成记录。
4. 若为 `BatchSpider`，必须配置有效的 `batch_runs_table`，否则预检与部署登记会在执行前拒绝。
5. 业务 Redis 已执行过 `redis_identity init`，且 RDB/AOF 持久化已启用。
6. 若需对高并发共享输出表放开整表独占，可在清单入口声明受控 `resources` 策略；`preflight.py` 与 `readiness.py` 会在隔离子进程中自动查询 MySQL `information_schema.COLUMNS` / `STATISTICS` 与 `MysqlPipeline.insert_policy` 生成并签发 `sink_isolation` 证明（含 `source: "information_schema"` 与 `verified_indexes`）：
   - 默认不声明即为 `exclusive_table`（整表独占）。
   - `partition_mutex`：声明已定义的有界整数 `partition_param` 与合法列名 `partition_column`。自动探测要求：`partition_column` 为 `NOT NULL`、至少存在一个全列覆盖该列的唯一索引（非前缀索引 `SUB_PART IS NULL`），且表上不得存在未包含 `partition_column` 的非自增代理唯一索引或函数唯一索引；否则预检与部署登记以 `isolation_unverified` 拒绝。
   - `concurrent_write`：仅允许幂等 `write_policy`（`upsert` 或 `ignore_duplicate`，禁止 `strict`）。自动探测要求 `MysqlPipeline.insert_policy` 与清单声明一致，且目标表除单列 `AUTO_INCREMENT PRIMARY KEY` 外至少存在一个业务唯一索引；结算期同时逐条核对实际提交的 `write_policy`，不符即以 `write_policy_mismatch` 拒绝结算。
   - 无论输出表采用何种策略，`TaskSpider` 的任务源表与 `BatchSpider` 的任务源表/批次协调器始终保持独占锁，不降级。

### 任务源和批次边界

`TaskSource` 与 `BatchCoordinator` 的库存、认领、死信、开批和关批由业务系统负责。Console 通过只读 settlement adapter 读取库存、派发和批次证据，负责调度、执行观察、结算和审计。任务源修复命令不混入只读结算路径，避免控制面在没有明确幂等键、权限和审计记录时修改业务数据。

### 会话和凭据提供方

Worker 通过 `SessionStoreAdapter` 对接外部会话提供方。Console 只保存 `provider`、`session_ref`、版本和能力元数据，不保存 Cookie、Token 或密钥。provider 必须实现 metadata-only 的 `fetch_metadata()`，`SessionCoordinator.preflight()` 不调用 `fetch()`，只返回 provider 可达性、引用是否存在、版本、过期时间、人工介入标记和能力列表，绝不读取或返回会话 state。部署 readiness 需要在节点 checks 中提供 `session_providers`，Console 会核验 provider、引用、可达性、过期时间、人工介入状态和能力。文件 CAS 和 Redis CAS 实现必须通过相同的租约、版本 CAS 和人工介入契约测试。

长期凭据使用 `SecretProviderAdapter` 对接外部 Secret Provider。预检只调用 `fetch_metadata()`，返回 provider、引用存在性、版本、过期时间和能力，不读取 secret 正文。运行期才允许调用 `resolve()`，返回值只能保留在 worker 的受控内存或文件描述符中，不能写入 Console 数据库、日志、遥测或运行快照。平台不会把 Secret Provider 当作会话存储，也不会在 readiness 报告中回传 secret 值。普通 PythonScript 可声明 `capabilities.secret.ref`，节点将 `STRIDER_SECRET_PROVIDER_METADATA_FILE`、`STRIDER_SECRET_PROVIDER_VALUE_DIR` 和 `STRIDER_SECRET_PROVIDER_NAME` 作为 worker 环境注入，runner 在启动脚本前读取正文并通过 `STRIDER_SECRET_FILE` 提供受控文件路径。metadata 文件和值目录必须以相同的容器路径同时挂载到 NodeAgent 和 Worker，`worker_env` 只传环境变量，不会自动创建 Docker volume。

节点配置可用 `secret_provider_mounts` 将这两个路径作为只读 bind mount 传给每个 Docker Worker。`source` 是 Docker daemon 所在主机可见的绝对路径，`target` 必须与 `worker_env` 中的容器路径一致。例如：

`STRIDER_SECRET_PROVIDER_METADATA_FILE`、`STRIDER_SECRET_PROVIDER_VALUE_DIR` 以及对应的两个 mount 必须成对配置。NodeAgent 会在启动前拒绝缺少任一项或 target 不一致的配置，避免 readiness 使用一组路径而 Worker 使用另一组路径。

```json
{
  "secret_provider_mounts": [
    {
      "source": "/srv/strider/secrets/metadata.json",
      "target": "/run/strider-secrets/metadata.json"
    },
    {
      "source": "/srv/strider/secrets/values",
      "target": "/run/strider-secrets/values"
    }
  ],
  "worker_env": {
    "STRIDER_SECRET_PROVIDER_METADATA_FILE": "/run/strider-secrets/metadata.json",
    "STRIDER_SECRET_PROVIDER_VALUE_DIR": "/run/strider-secrets/values"
  }
}
```

NodeAgent readiness 和 Docker Worker 使用同一组 `worker_env`。挂载参数由 `DockerLoggingBackend` 以只读 `--mount type=bind` 形式加入每次 Worker 启动命令，路径缺失仍由 readiness 和运行期 SecretProvider resolver 报告具体 reason。

## 5. 远程 Docker 执行节点部署与运维（`node_agent`）

对于 `backend: docker` 的远程执行部署，仓库提供正式可启动的节点单元 `python -m strider_console.node_agent`（独立节点镜像 `deploy/compose/node-agent.Dockerfile` 内置固定版本 Docker CLI，模板见 `deploy/production/node-agent.compose.yaml`，配置示例见 `deploy/production/node-agent.example.json` 与 `deploy/production/readiness-checks.example.json`），负责：

1. **部署与能力校验**：从共享交接目录（`CONSOLE_PUBLICATIONS`）读取 `artifacts.json` 与 `targets.json`，核验 `backend == "docker"` 与已安装 Strider 协议能力，启动时按 `verify_docker` 校验宿主机 Docker CLI 与 Engine 连通性，计算节点隔离命名空间 `<base_namespace>:node:<node_id>`。
2. **Supervisor 与日志采集初始化**：按节点容量初始化 `WorkerSupervisor` 与 `DockerLoggingBackend`（默认挂载 `/etc/strider-node/readiness-checks.json` 读取由 Worker 镜像 `readiness.inspect()` 产出的就绪证明）。
3. **周期心跳上报**：每隔 `heartbeat_interval_sec`（默认 5s，严格小于 15s TTL）原子写入 `<CONSOLE_PUBLICATIONS>/live/<deployment_id>/nodes/<node_id>/status.json` 与健康检查文件 `/tmp/node-agent.healthy`。
4. **受控日志代理、产物核验与跨主机 Loki 转发**：在 `log_proxy.port`（默认 `9100`）提供 `GET /internal/logs`、`POST /internal/artifacts/verify`（强制恒定时间 Bearer Token 鉴权、只读防逃逸与单运行隔离目录约束）、`GET /metrics`（含 `strider_artifact_storage_*` 与 `strider_artifact_pruned_*`）以及 `GET /healthz` 探针；节点周期维护按 `artifacts.max_total_bytes` / `max_age_seconds` / `min_grace_seconds` 安全清理已退出且过宽限期的历史产物目录（自动跳过活跃运行与读锁中的核验目录）；同时在节点模板内配套 `node-alloy` 边车同挂 `node_logs` 卷，将脱敏后的节点 Journal 分段推送至中央 Loki（通过 `LOKI_PUSH_URL` 指定）。
5. **重启重关联**：节点代理重启后，启动阶段与周期维护会扫描控制 Redis 中属于本节点（`host_id == node_id`）的活跃 `RUNNING`/`STOPPING` Docker 实例，幂等调用 `DockerLoggingBackend.reattach()`（保留既有分段与游标、单调延续事件序号、写入 `collector_reattached` 边界缺口，以已落盘的容器原生 `source_ts` 源时间水位经 `docker logs --follow --timestamps --since` 续采并对边界重叠行去重），同时触发 `supervisor.reconcile_runs()` 接管遗留容器对账。
6. **普通 Python 脚本与多运行时镜像接入**：项目模板（纯 Python、Python + Node.js 产物验收、Python + Browser 受控会话）及确定性 CI 交接工具 `./scripts/build-script-release` 见 `examples/README.md`。如需校验 `parquet` 产物，构建 `node-agent` / `console` 镜像时传入 `--build-arg INSTALL_PARQUET=1`。

启动与验收步骤：

```sh
cp deploy/production/node-agent.example.json deploy/production/node-agent.json
cp deploy/production/readiness-checks.example.json deploy/production/readiness-checks.json
# 填写 node_id、deployment_id、control_redis、log_proxy.token 与真实 readiness-checks.json，并设置 LOKI_PUSH_URL 指向中央 Loki
docker compose -f deploy/production/node-agent.compose.yaml build
docker compose -f deploy/production/node-agent.compose.yaml up -d
curl -fsS http://127.0.0.1:9100/healthz
# 登记节点进入部署池后即可承接派发
```

## 6. 备份、重启与灾难恢复

### 平台 MySQL 备份与恢复

- 定期对 `console_mysql_data` 执行逻辑一致性备份（`mysqldump --single-transaction --routines --triggers`）。
- 升级前先备份平台库，再运行 `migrate` 容器；若 `/healthz` 返回 `503 migration_required`，说明代码版本与数据库迁移版本不一致，应先完成迁移或回滚镜像。

### 业务 Redis 正常重启与主备切换

- **保留 RDB/AOF 数据的正常重启或主备切换**：`strider:console:dataset_identity` 中的 `dataset_id` 与 `generation` 随数据保留，仅进程 `run_id` 变化。Console 会检测到重启并在核验已完成/协作 ACK 证据完整后自动继续单实例结算、恢复、协作组结算与诊断，**不要**递增 `generation`。

### 业务 Redis 克隆、迁移或旧备份回档

- 若将业务 Redis 克隆到新实例、从历史备份回档，或进行存储迁移切换，必须在新环境显式递增数据集世代（或更换新 `dataset_id`），使旧世代未结算运行无法静默复用失真现场：

```sh
python -m strider_console.adapters.strider.redis_identity \
  --host <new-redis-host> --port 6379 --db 0 \
  rotate --expected-dataset-id ds_<project>_prod
```

- 即使操作人员在恢复旧备份时忘记递增世代，只要旧备份丢失了已提交或已投种的请求记录，Console 仍会在重启核验阶段以 `queue_evidence_lost`（结算）或 `queue_unverified`（恢复）保守阻断并保留资源占用。

### 人工核对与受控结案

当运行因证据保留窗口超时转入人工核对（`manual_review: true`）或因旧备份回档等不可自动恢复故障保留资源占用时，可通过平台人工核对工单完成受控处置：

1. 查询 `GET /api/v1/runs/<run_id>/manual-review` 获取当前仍被占用的资源键、精确 `expected_generations`、当前 `owner_epoch` 及缺失证据摘要。
2. 优先提交 `mode: "reverify"`（携带 `Idempotency-Key`）：由可信 `dispatcher` 在平台事务外重新查询控制端退出证明与业务队列/存储现场，若证据已补齐则沿标准状态机自动结算释放并追加 `manual_close`。
3. 若离线核实物理进程已退出且无可补齐的在线证据，由具备 `operator` 权限的操作人提交 `mode: "release_verified_exit"`，必须同时提供 `reason`、离线核查编号 `evidence_ref`、`expected_owner_epoch` 与 `expected_generations`。派发器会再次确认所有实例已退出、无在途队列/Outbox 租约且原代次未变化，然后释放原代占用并追加不可变 `manual_close` 事件；**该路径绝不将 `acceptance_status` 伪造为 `PASSED`**。

### 大运行证据分页查询与受控清理

- **运行事件分页**：`GET /api/v1/runs/<run_id>` 仅内联最近 100 条事件；超出时返回 `events_truncated: true`、`events_before_cursor` 与 `events_next_cursor`。调用 `GET /api/v1/runs/<run_id>/events?direction=desc&cursor=<events_before_cursor>` 可无重无漏回翻被截断的历史事件，调用 `?direction=asc&cursor=<events_next_cursor>` 可增量尾随新事件，并支持按 `source` 过滤。
- **提交明细分页**：`delivery_summary` 仅保留前 50 条提交编号预览及 `commit_range` / `commit_digest` / `watermark`；全量明细通过 `GET /api/v1/runs/<run_id>/commits` 按 `(sink_id, commit_id)` 游标分页读取（传入 `sink_id` 过滤时会校验游标归属，跨 `sink_id` 游标返回 HTTP 400）。
- **已结算明细与历史留存数据受控清理**：平台提供统一安全批清理模块 `strider_console.services.retention`，覆盖五类可增长历史表：`delivery_commit`（复用 `prune_settled_evidence`，保留 `delivery_summary`）、`run_checkpoint`（校验 7 项安全前提，绝不删活跃/未结案/在途恢复或被活跃子运行引用的检查点）、`run_quality_samples`（仅删 `finalized=True` 样本）、`alert_notification`（仅删 `sent_at IS NOT NULL` 已送达记录）与 `login_session`（仅删过期超宽限且无 `PENDING` 运维/诊断引用的会话）。
  - 预演统计（不删除）：`python -m strider_console.services.retention --dry-run --json`
  - 单次执行：`python -m strider_console.services.retention --json`
  - 后台定时自动维护（保守 opt-in，默认关闭）：在 `dispatcher` 环境变量设置 `CONSOLE_RETENTION_ENABLED=1`（可选调整 `CONSOLE_RETENTION_INTERVAL_SEC`、`CONSOLE_RETENTION_BATCH_LIMIT` 及各类保留天数）。

## 7. 版本升级、CI 门禁、产物只读访问与 E2E 核验

1. 按 `docs/delivery.md` 准备并核验新版本 `release-manifest.json` 对应的 Strider wheel；仓库已内置 `.github/workflows/ci.yml`（前端构建、后端全量回归 + 离线 DDL，以及基于实机 `mysql:8.4.6` + `redis:7.4.5-bookworm` Service Container 的迁移往返、`verify-e2e-live` 与留存清理干跑门禁）。
2. 备份平台 MySQL，构建新镜像并运行一次性 `migrate`（或先在测试库执行 `CONSOLE_MYSQL_HOST=... CONSOLE_MYSQL_PORT=3306 CONSOLE_MYSQL_USER=... CONSOLE_MYSQL_PASSWORD=... CONSOLE_MYSQL_DATABASE=... ./scripts/verify-mysql-migrations` 验证实机往返）。
3. 滚动重建 `web` 与 `dispatcher`，确认 `/healthz` 返回 `200`（`revision: "0020"`）且 `dispatcher` 心跳文件持续刷新。
4. 若本地部署需通过控制台提供已验收脚本产物的脱敏预览与审计下载，为 `web` 进程配置只读可访问的 `CONSOLE_ARTIFACT_ROOT`；Docker 节点池模式自动经 `CONSOLE_NODE_LOG_PROXIES` 访问节点代理的 `/internal/artifacts/{preview,download}` 端点。多节点共享外部会话使用 `RedisCasSessionStore` 时，必须对接独立业务会话 Redis，严禁复用 Console 控制 Redis。
5. 上线前可运行 `./scripts/verify-e2e-live --mode local-smoke`（可按需追加 `--mysql-url <dsn> --redis-url <url>`）执行交付兼容、三类代表任务与实机往返一站式门禁核验。
6. 若新部署与旧版本共享业务存储且发生协议切换，遵循平台 `cold_cutover_required` 保护：先排空并结算旧版本运行，再隔离存储完成冷切换。
