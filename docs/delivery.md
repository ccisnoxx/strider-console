# 独立交付与复验手册

本文档说明如何仅凭仓库内的联合发布清单完成 Strider Console 的独立构建、协议能力核验与回归复验。

## 1. 联合发布清单（`release-manifest.json`）

仓库根目录的 `release-manifest.json` 是跨仓交付的唯一事实源，固定了以下信息：

| 字段 | 作用 |
| --- | --- |
| `console.schema_revision` | 平台数据库要求的 Alembic 迁移版本（当前 `0019`） |
| `console.python_version` / `base_image` | 运行时 Python 与基础镜像版本 |
| `strider.commit` / `tag` / `version` | 固定依赖的 Strider 源码提交、不可变标签与精确包版本 |
| `strider.wheel_sha256` | 已发布 release wheel 文件的整包 SHA-256 |
| `strider.content_sha256` / `file_count` | wheel 中全部 `strider/**` 源码文件的确定性 SHA-256（不受 zip 构建时间戳影响） |
| `strider.published` | 上游 Strider 标签与 wheel 是否已公开发布可达 |
| `protocols.*` | 控制协议、证据 schema、存储 schema、Redis 持久身份、结算适配器版本与必需能力列表 |
| `services.*` | 验证配套的 Redis 与 MySQL 官方镜像版本 |

## 2. 独立构建与全新副本复验

在全新克隆的仓库根目录执行 `./scripts/prepare-delivery`。该脚本会自动读取 `release-manifest.json`，完成 wheel 获取、摘要校验、隔离虚拟环境安装、协议能力核验、前端构建与后端回归测试，并将已校验的 wheel 输出到 `.delivery/` 供镜像构建复用。

### 方式 A：上游公开后（`published: true`）全自动重建

```sh
./scripts/prepare-delivery --write-evidence .delivery/verification.json
```

脚本会从 `release-manifest.json` 的 `wheel_url` 下载 wheel，强校验整包 `wheel_sha256` 与确定性 `content_sha256`，创建 `.venv`，验证运行时能力矩阵并跑完全量回归测试。

### 方式 B：离线 / 预发布阶段使用已归档 wheel

```sh
./scripts/prepare-delivery \
  --wheel /path/to/strider-1.0.0a2+st402.1-py3-none-any.whl \
  --write-evidence .delivery/verification.json
```

`--wheel` 离线预制包路径与生产 `console.Dockerfile` 现已默认强制校验整包 `wheel_sha256`（`--strict-wheel-sha256` 仍保留兼容）。

### 方式 C：从固定 Strider Git 仓库重建 wheel 并逐文件核对

```sh
./scripts/prepare-delivery \
  --strider-repo /path/to/strider \
  --write-evidence .delivery/verification.json
```

脚本会验证指定仓库中存在 `strider.commit`（`6f96104d0bd863a8d477f34138f6746d617b8b1f`），通过 `git archive` 导出纯净源码树并用 `uv --no-cache build --wheel` 构建，再以显式源码重建溯源模式（`--strider-repo ... --allow-source-rebuild`）与该提交的 `git archive` 逐文件比对、核验 `content_sha256` 并在核验证据中记录新制品的完整 `wheel_sha256`。

## 3. 单独执行交付核验（`scripts/verify-delivery`）

```sh
# 1. 核验预制 wheel（默认同时强校验整包 wheel_sha256 与确定性 content_sha256）
python3 scripts/verify-delivery --wheel .delivery/strider-1.0.0a2+st402.1-py3-none-any.whl

# 1b. 若为本地从固定 Git 提交重建的 wheel，必须同时指定 --strider-repo 与 --allow-source-rebuild
python3 scripts/verify-delivery \
  --wheel .delivery/strider-1.0.0a2+st402.1-py3-none-any.whl \
  --strider-repo /path/to/strider \
  --allow-source-rebuild

# 2. 核验当前虚拟环境已安装的 Strider 满足全部必需协议能力与精确版本
.venv/bin/python scripts/verify-delivery --installed --require-exact-version

# 3. 核验上游公开标签与 wheel URL 可达性（只读）
python3 scripts/verify-delivery --check-remote

# 4. 生成绑定当前 Console 提交与制品摘要的复验证据
.venv/bin/python scripts/verify-delivery \
  --wheel .delivery/strider-1.0.0a2+st402.1-py3-none-any.whl \
  --installed --require-exact-version \
  --write-evidence .delivery/verification.json
```

后台派发进程启动时（`Control.__init__`）也会自动执行运行时能力矩阵探测；若误装不兼容的旧版 `strider`（例如缺少 `create_run_once`、`RedisCooperation` 或 `resolve_commit_evidence`），进程会直接失败退出，不会带着残缺协议运行。

## 4. 当前版本验收矩阵与实测记录

在保持 Web 进程不加载控制路由和业务代码的前提下，当前交付版本（Alembic 修订 `0019`）已补齐以下核心闭环并完成自动化与实栈复验：

| 验收域 | 覆盖能力与关键约束 | 回归与实栈验收依据 |
| --- | --- | --- |
| 通用项目结算与准入 | 可注册版本化结算适配器；未支持入口在发布/部署/触发前拒绝（HTTP 422）；非 `catalog` 项目完成首轮结算释放并启动第二轮 | `backend/tests/test_settlement_admission.py`、`backend/tests/test_non_catalog_end_to_end.py`；生产 Docker Compose 全栈双项目回归 |
| 业务 Redis 持久身份与重启恢复 | 拆分持久 `dataset_id + generation` 与临时 `process_run_id`；保留数据重启后单实例结算/恢复与协作组结算继续完成；旧备份丢证据以 `queue_evidence_lost` / `queue_unverified` 保守阻断 | `backend/tests/test_redis_identity_restart.py`、`backend/tests/test_core_contracts.py`；真实 `docker restart` 与旧 RDB 回档实栈验证 |
| 独立交付与生产部署 | 联合清单 `release-manifest.json`、双摘要校验、能力矩阵探测、多阶段 Gunicorn 非 root 镜像、PID 1 `SIGTERM` 优雅退出 | `backend/tests/test_delivery_pipeline.py`；`scripts/verify-delivery --installed --require-exact-version` |
| 调度与派发故障隔离 | 独立计划推进线程；STOP/START/对账/协作组独立批次与耗时预算；按路由并发配额、公平轮转与指数退避/半开探测 | `backend/tests/test_scheduler_isolation.py` |
| Docker 远程日志与结构化指标 | 节点侧非阻塞采集（`strider.event` / `strider.metric.json` 脱敏与单调序号）；支持中央 Journal 与受控节点代理（`CONSOLE_NODE_LOG_PROXIES`）；详情显式返回后端能力矩阵 | `backend/tests/test_docker_telemetry.py` |
| 人工核对与受控结案 | 工单化只读视图（有界读取最新 `assessment`）与 `reverify` / `release_verified_exit`；强校验 `expected_owner_epoch`、`expected_generations`、`evidence_ref` 与在途租约，不伪造 `acceptance_status=PASSED` | `backend/tests/test_manual_review_closure.py`；`backend/tests/test_final_acceptance_boundaries.py` |
| 证据增量化、封口与双向分页 | `adapters/strider/commits.py` 同只读快照游标分页与 `(COUNT, MIN, MAX)` 封口证明（未封口必报 `evidence_scan_incomplete`）；紧凑摘要（50 条内联预览、`commit_digest`、`receipt_digest`）；`detail()` 返回 `events_before_cursor`（配合 `direction=desc` 精准回翻截断历史）与 `events_next_cursor`（配合 `direction=asc` 增量尾随）；`/commits` 支持含冒号 `sink_id` 并拒绝跨 `sink_id` 游标；五重守卫 `prune_settled_evidence()` | `backend/tests/test_evidence_incremental_pagination.py`；`backend/tests/test_final_acceptance_boundaries.py`；真实 MySQL 8.4.6 350 条提交 5 批增量封口、双向事件分页与触发器/外键约束下受控清理实测 |
| 受信任细粒度资源锁与 InnoDB 并发 | `exclusive_table` / `partition_mutex` / `concurrent_write` 清单声明；`preflight.py` 自动查询 MySQL `information_schema.COLUMNS` / `STATISTICS` 与 `MysqlPipeline.insert_policy` 签发 `sink_isolation` 证明（经 `readiness.py` 与 `publications.py` 透传并拒绝 HTTP 422 `isolation_unverified`）；任务源与批次协调器永远独占、结算期核验实际 `write_policy`；`resources.reserve()` 按作业槽 -> 排序表锚点 -> 剩余键加锁并优先 `SELECT ... FOR UPDATE`，配合触发入口对冷启动 InnoDB 1213 死锁的有界重试 | `backend/tests/test_resource_lock_policies.py`、`backend/tests/test_preflight_isolation_probe.py`、`backend/tests/test_final_acceptance_boundaries.py`；真实 MySQL 8.4.6 9 种 DDL `information_schema` 探测实测、InnoDB 12 线程全向跨模式锁竞争与 15 轮双表反序并发压测零死锁、零双授 |
| TaskSpider / BatchSpider 零计数兼容 | 实证对齐 Strider `1.0.0a2+st402.1` 的 `RunResult.to_dict()` 双零省略行为：保留 `task.no_run_receipts` 与 `missing_evidence=source_settlement` 护栏，显式零账本下与 `BatchSpider` 共用统一源计数核对 | `backend/tests/test_core_contracts.py` |
| 统一任务执行与检查点/产物/会话闭环（RFC-002） | 零改造普通 Python 脚本 Runner、受控脚本产物独立核验/脱敏预览/摘要下载、Opt-in 检查点断点续跑时间线、受控共享会话池（Redis Lua CAS + 单刷新者）与样本试运行 Schema 漂移安全预填 | `backend/tests/test_verify_e2e_live.py`、`frontend/e2e/console-smoke.spec.ts`；`scripts/verify-e2e-live` |
| 生产治理与告警审计中心（WP42–WP44） | 单作用域操作审计中心、活跃/已恢复告警与三态通知投递中心（`0018` 扩宽 `reason VARCHAR(64)`）、作业定时计划受控批量暂停/恢复（`READ COMMITTED` + 逐作业修订 CAS） | `backend/tests/test_governance_and_batch_schedules.py`、`frontend/src/__tests__/Governance.test.ts` |
| 激活影响预检、受控回滚与 CI 服务令牌（WP45–WP46） | 预检与 `_activate()` 单源复用（`GET /api/v1/deployments/<id>/impact`）、受控回滚候选与 CAS 回滚；`0019` 新增单作用域 `service_token` 表（仅存 SHA-256 哈希，严禁 `deployment.activate`）与 `ix_audit_scope_action` 复合索引 | `backend/tests/test_activation_impact_and_rollback.py`、`backend/tests/test_service_tokens_0019.py`、`frontend/src/__tests__/VersionDialog.test.ts`、`frontend/src/__tests__/Members.test.ts` |

### 常规回归与核验命令

```sh
# 1. 后端全量测试（含 cron 时区夏令时、真实本地 redis-server 重启、自动索引探测、分页边界、跨模式锁、告警审计、WP45/WP46 回归）
PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -q

# 2. 前端 Vitest 单测、生产构建与 Playwright 浏览器 E2E
npm --prefix frontend run test
npm --prefix frontend run build
PLAYWRIGHT_CHANNEL=chrome npm --prefix frontend run test:e2e

# 3. Web 进程隔离检查（确保 API 进程不加载控制派发与执行端模块）
PYTHONPATH=backend/src .venv/bin/python -c "
import sys, strider_console.api
for mod in ('strider_console.adapters.strider.dispatch', 'strider_console.adapters.strider.output', 'strider_console.dispatcher'):
    assert mod not in sys.modules, f'unexpected import: {mod}'
print('Web isolation OK')
"

# 4. 联合发布清单、预制 wheel 与实机/本地端到端验收（支持叠加 --mysql-url / --redis-url / --check-remote / --require-published）
.venv/bin/python scripts/verify-e2e-live \
  --mode local-smoke \
  --wheel .delivery/strider-1.0.0a2+st402.1-py3-none-any.whl \
  --write-evidence .delivery/e2e-acceptance.json
```

### 当前已知交付边界

- **上游 Strider 候选发布状态**：`release-manifest.json` 中 `strider.published` 当前仍为 `false`，维护者需按第 5 节完成标签与 wheel 公开推送后，外部使用者方可在无本地输入条件下全自动重建。

## 5. 维护者公开发布 Strider 候选清单

当前 `release-manifest.json` 中 `strider.published` 为 `false`，表示固定候选尚未推送到公开上游仓库。维护者执行以下发布动作后，外部使用者即可零本地输入完成重建：

1. 在 Strider 上游仓库为固定提交打不可变注解标签并推送：
   ```sh
   git -C /path/to/strider tag -a v1.0.0a2-st402.1 6f96104d0bd863a8d477f34138f6746d617b8b1f -m "Strider 1.0.0a2+st402.1"
   git -C /path/to/strider push origin v1.0.0a2-st402.1
   ```
2. 创建对应 GitHub Release `v1.0.0a2-st402.1`，上传经 `verify-delivery --verify-file-sha256` 校验通过的 `strider-1.0.0a2+st402.1-py3-none-any.whl`（如需从全新构建重新生成，请同步更新 `release-manifest.json` 中的 `wheel_sha256`；`content_sha256` 保持不变）。
3. 将 `release-manifest.json` 中 `strider.published` 改为 `true`，运行只读验证确认公网可达：
   ```sh
   python3 scripts/verify-delivery --check-remote
   ```
4. 在全新远端克隆目录执行 `./scripts/prepare-delivery --write-evidence .delivery/verification.json` 与 `.venv/bin/python scripts/verify-e2e-live --require-published --check-remote --mysql-url <DSN> --redis-url <URL> --write-evidence .delivery/e2e-acceptance.json`，确认独立重建与全量实机回归全部通过。
