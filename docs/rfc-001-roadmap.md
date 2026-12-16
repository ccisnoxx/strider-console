# RFC-001：Strider Console 产品化演进路线图（P1–P5）与 P1 详细实施方案

> **基线提交**：`strider-console@2f02f01`（起始 Alembic 修订 `0011`，P1–P4 实施后推进至 `0015`；联合发布清单 [release-manifest.json](../release-manifest.json) 固定 `strider 1.0.0a2+st402.1`）  
> **文档状态**：P1–P4 Implemented（P1 `0012` / P2 `0013` / P3 `0014` / P4 `0015` 均已在单仓交付并通过回归与独立安全审计；P5 待业务诉求确认后立项）  
> **参考输入**：`feaplat` 产品操作流对照分析 + 当前代码库实证校准

---

## 1. 背景与不可妥协的架构护栏

`strider-console` 已完成高可靠执行内核建设：MySQL 权威裁决、不可变制品与冻结快照、资源代次与细粒度表锁（`exclusive_table` / `partition_mutex` / `concurrent_write`）、协作式 `seeder + consumer` 执行组、退出证明与交付证据分页、低基数 Prometheus / Alloy / Loki 可观测性以及 Alertmanager v2 业务事实告警。

本 RFC 的目标，是借鉴 `feaplat` 围绕爬虫开发者组织的工作流，将上述内核能力转化为**易接入、易配置、易观察、易协作、易排障**的日常产品体验。所有演进必须无条件遵守以下 **5 条架构不变量**：

1. **MySQL 唯一裁决源**：控制状态、退出证明（`exit_status` / `exit_verified_at`）、提交证据（`delivery_commit`）、资源占用（`resource_claim`）与人工核对审计以平台库为准，日志/指标仅用于观测与排障。
2. **Web 与控制面零业务执行、零构建、零凭据**：Web 进程绝不导入用户爬虫工厂、不接收 ZIP 做在线 `pip install`、不在平台库存储明文数据库密码/代理凭据/带凭据仓库 URL。
3. **不可变制品与冻结快照**：作业元数据、计划或默认部署变更，绝不回溯修改已受理 `crawl_run.snapshot` 及在途执行语义。
4. **低基数与默认脱敏**：Prometheus 严禁注入 `crawl_run_id` / `execution_id` / `url` / 任意业务字段值等高基数标签；日志与异常样本严禁绕过 [output.py](../backend/src/strider_console/adapters/strider/output.py) 的脱敏边界透出原始正文或凭据。
5. **RBAC 职责分离（SoD）**：沿用 [access.py](../backend/src/strider_console/services/access.py) 契约——`admin` 负责成员与只读审计，`operator` 负责发布/节点/全环境运行控制，`developer` 仅限 `test` 环境写操作，`viewer` 只读。

---

## 2. 总体演进路线图（P1–P5）

```mermaid
flowchart LR
    P1["P1: 现有能力产品化 (单仓 / Alembic 0012)"] --> P2["P2: 完整任务与调度策略 (单仓 / Alembic 0013)"]
    P2 --> P3["P3: 业务监控自动面板与时效分析 (单仓先行 / Alembic 0014)"]
    P2 --> P4["P4: 资源模板与 Docker 恢复闭环 (单仓 / Alembic 0015)"]
    P3 --> P5["P5: CI 触发向导、框架自动打点与常驻形态演进"]
    P4 --> P5
```

### 阶段总览矩阵

| 阶段 | 范围核心 | 涉及仓库 | 协议 / Schema 变更 | 核心前置依赖 |
|---|---|---|---|---|
| **P1** | 协作实例组视图、成员管理闭环、作业业务元数据+运行态同屏、制品/部署校验诊断 | `strider-console` | Alembic `0012`（全可空/默认新增列与索引） | 无（基于 `2f02f01` 直接开工） |
| **P2** | `manifest` 参数类型扩展、`date`/`interval` 调度、`mutex_rules` 激活（`SKIP`/`COALESCE_ONE`/`REPLACE`）、告警业务上下文增强 | `strider-console` | Alembic `0013`；`strider.console/v1` 向后兼容扩展或 `v1.1` | P1 业务元数据与作业状态投影 |
| **P3** | 业务监控四视图自动面板、严格字段质量（Telemetry v2 + 脱敏样本）、批次/任务速率与 ETA/停滞分析、6 步异常下钻 | `strider-console`（单仓先行，预留 `strider` 自动挂载协议） | Alembic `0014`（三张有界汇总表）+ `strider.console/v1` 可选 `monitoring:` 声明 | P1 业务元数据/协作组视图；P2 策略与告警底座 |
| **P4** | 白名单资源 Profile + 节点能力标签 + 结构化等待原因、Docker 节点 `recovery`/`diagnostics`、受控自动恢复策略 | `strider-console`（含 Node Agent） | Alembic `0015`；Node Agent 配置向后兼容扩展 | P1 成员/实例组视图；P2 策略模型 |
| **P5** | UI 触发外部 CI 回传制品向导、常驻消费者（`daemon`）期望状态与健康模型、运行期扩缩容 | `strider-console` + `strider`（常驻需框架支持） | `manifest` 生命周期扩展（与 `oneshot` 严格隔离） | 明确业务持续消费/自助接入诉求后启动 |

### 各阶段范围、依赖、验收标准与风险控制

#### P1：现有能力产品化与速赢闭环（详见第 3 节）
- **范围**：把后端已具备但前端未暴露的协作实例组、只差读接口的成员管理、作业日常可识别性（元数据+运行态同屏）、以及发布目录静默过滤排障全部打通。
- **验收标准**：
  1. 协作运行详情可看到全部 `seeder` / `consumer` 成员状态，并可一键切换任意成员查看日志与即时指标；
  2. `admin` 可在页面完成按用户名添加、角色变更、撤权与审计追溯，且无法撤掉最后一个管理员；
  3. 作业列表同屏展示业务名称/标签/负责人、活跃运行态与调度态，支持直接停止当前运行或带原因暂停计划；
  4. 版本登记弹窗可查看当前项目被过滤制品/目标的脱敏失败原因，并查看候选目标实时心跳就绪态。
- **主要风险与缓解**：Alembic `0011 -> 0012` 涉及 `/healthz`、`release-manifest.json`、文档与交付测试多处同步，按第 3.1 节清单统一更新并跑通 `verify-delivery`。

#### P2：完整任务运行与调度策略
- **范围**：
  1. **参数类型扩展**：[manifest.py](../backend/src/strider_console/manifest.py) 在 `integer` 基础上增加受控 `boolean`、`enum`（有界字符串枚举）与带长度/正则上限的 `string`（保持 `additionalProperties: false` 与保留键禁令）。
  2. **四种时间入口**：保留立即运行与 Cron，补齐 `date`（指定时间单次，含时区、错过是否执行、最晚启动截止时间）与 `interval`（一期先交付 `fixed_rate` 固定周期；`fixed_delay` 结束后延迟待明确失败/转人工态推进规则后二期交付）。
  3. **重叠策略激活**：真正消费 `job.mutex_rules`，支持 `SKIP`（默认）、`COALESCE_ONE`（单槽合并等待，至多保留 1 条待执行请求）、`REPLACE`（异步两阶段“停旧启新”：先向旧运行发 `STOP`，仅在旧运行达成 `exit_status == "VERIFIED"` 且正常释放 `resource_claim` 后由 Dispatcher 启新）。
  4. **告警上下文增强**：[alerts.py](../backend/src/strider_console/services/alerts.py) 注入作业业务名称、负责人、标签与异常阶段，保留低基数 Alertmanager labels，高基数细节放 annotations。
- **依赖**：P1.3 作业元数据模型与 `active_run` 状态查询机制。
- **验收标准**：`date`/`interval`/`cron` 均支持 5 次预览与完整 `trigger_record` 审计；`REPLACE` 绝不在旧运行退出未核实或转入 `manual_review` 时强抢锁；`COALESCE_ONE` 最多产生 1 个待执行槽位。
- **风险与缓解**：`REPLACE` 与并发手动触发可能竞争资源锁——独立持久化待替换意图并复用 `claim_lock_order()` 统一锁序。

#### P3：业务监控自动面板、严格字段质量与时效分析（Alembic `0014`）
- **范围**：
  1. **双通道字段质量与遥测协议（Telemetry v2）**：在 Console 侧 [telemetry.py](../backend/src/strider_console/telemetry.py) 先行交付 `FieldQualityTracker` 与 `TelemetryEmitter` 扩展（严格区分 `missing`、`null`、合法 `0`/`False`、空字符串/空集合、类型不匹配；标注提取/校验/已提交阶段与抽样率），存量 `strider 1.0.0a2+st402.1` 爬虫无需改动即可由通道 1 自动获得请求、权威产出与批次/任务时效视图；待上游 `strider` 发版后自动挂载通道 2。
  2. **Console 侧跨运行时序聚合与自动业务看板**：提供请求与解析、数据产出、字段质量、任务与批次四组自动视图及自定义业务指标声明渲染；Prometheus 仅暴露低基数维度。
  3. **异常诊断下钻链路**：支持从指标异常时段定位版本、受影响运行、实例日志及**脱敏结构化校验摘要**（字段名、规则码、期望/实际类型、脱敏记录哈希，不回传明文正文或 URL 参数）。
  4. **批次进度与 ETA 分析**：在 [BatchMonitor.vue](../frontend/src/components/BatchMonitor.vue) / [TaskMonitor.vue](../frontend/src/components/TaskMonitor.vue) 补充有效处理速率、最后有进度时间、预计完成时间与停滞提示；总量未知或样本不足时显式标注无法估算及原因。
- **依赖**：单仓先行交付；后续零代码字段质量自动打点依赖升级 `strider` 仓库并更新 [release-manifest.json](../release-manifest.json) 能力矩阵。
- **验收标准**：含 `0`/`False` 的合法字段有效率 100%；新爬虫上线自动呈现四组业务视图；通过低基数与敏感信息红线测试。
- **风险与缓解**：字段质量按有界汇总表聚合，单作业字段数设硬上限（64），异常样本上限 20 条，避免无界 Prometheus 标签爆炸。

#### P4：资源规格模板、Docker 分层诊断/重跑与受控自动恢复（Alembic `0015`）
- **范围**：
  1. **资源模板（Profile）与节点能力标签**：引入受控白名单模板（`http-small`、`http-medium`、`browser-medium`、`heavy-mem`），声明占用槽位数（`slots`）、要求节点标签（如 `browser` / `high-mem`）与受控容器参数映射（`--cpus`、`--memory`、`--memory-swap`、`--shm-size`、`--pids-limit`）。Node Agent 通过带 `request_digest` 核验的指针键查本地白名单渲染，绝不接受前端透传任意 `extra_run_args`，且协作组 `seeder` 固定使用 `http-small` 防普通节点超卖。
  2. **结构化调度等待原因**：细化 `NoCapacity` 为 `no_registered_nodes`、`all_nodes_draining`、`all_nodes_stale`、`no_matching_node_label`、`insufficient_slots`、`project_quota_exceeded`，并支持 `CONSOLE_PROJECT_SLOT_QUOTA` 跨池串行化项目配额。
  3. **Docker 节点分层 `diagnostics` 与跨节点 `rerun`**：
     - 放开 Docker 4 类只读诊断扫描及 `command` 回放、`uncertain` 核对；运行中 `request`/`event` 热重投因远程容器无本地 `.drain` 文件锁保守拦截（`remote_drain_unsupported`）；
     - 放开 Docker 单机、协作组及 `TaskSpider`/`BatchSpider` 跨故障节点漂移独立 `rerun`；
     - **实证框架硬边界**：已锁定 `strider==1.0.0a2+st402.1` 的 `WorkerSupervisor`（`supervisor.py:382-383`）硬拒绝在 `DockerExecutionBackend` 携带 `run_context` 且 `docker_worker.py` 未透传 `run_context`。因此在升级上游 `strider` 前，Docker 部署明确仅暴露 `["diagnostics", "rerun"]` 并拒绝 `recovery_mode != "none"`（本地进程后端保持完整原地 `recover` + `rerun`；Console 侧同节点多槽重占底座已预留）。
  4. **受控作业级自动恢复**：配置允许异常类型、最大重试次数、指数退避与上限、时间窗重启预算、以及 `auto_recovery_exhausted`/`auto_recovery_blocked` 告警；严格限定仅在 `exit_status == "VERIFIED"`（瞬态 `UNVERIFIED` 设 30s 宽限后阻断）且 `evidence_status != "CONFLICT"`、非用户主动 `STOP`、未转入 `manual_review` 时触发。
- **依赖**：P1.1 协作组视图、P2 策略与通知底座。
- **验收标准**：混合标签节点按高约束成员优先装箱且受控容器参数精确渲染；Docker 节点完成分层诊断与跨节点 `rerun`；自动恢复严格遵守预算、指数退避、安全硬闸门与并发精确一次语义。
- **风险与缓解**：采用离散槽位权重 + Profile 映射，保留现有 `resource_claim` 强一致账本，避免任意浮点装箱引发并发超卖。

#### P5：接入自动化与常驻形态演进
- **范围**：UI 触发外部 CI 回传不可变制品向导；按真实业务诉求引入与 `oneshot` 隔离的 `daemon` 常驻消费者模型（用户主动停止同步翻转期望状态防止自拉起）与运行期扩缩容。
- **Non-Goals（全路线图明确不做）**：不在 Console 内建 ZIP 解压与在线 `pip install`；不存明文数据库/代理凭据；不强绑 Docker Swarm；不纳入通用服务托管（端口/路由/负载均衡/滚动更新）。

---

## 3. P1 详细实施方案（WP1–WP4）

### 已确认设计决策

1. **成员列表只读范围（WP2）**：当前 `(project_id, environment)` 内所有已授权角色可只读 `GET .../members`（`member.list` 加入 `READ`），账号前缀检索与权限变更审计严格限定为 `admin`。
2. **元数据乐观锁修订号（WP3）**：`job` 表新增独立 `metadata_revision`，与代表执行契约的 `job.revision` 解耦，编辑业务元数据不污染执行快照也不与切换默认部署冲突。
3. **制品候选诊断心跳探活（WP4）**：`GET /projects/<id>/artifacts` 对静态校验通过的候选目标顺带执行本地 `live/<target_id>` 心跳状态探测，并在响应 `diagnostics` / 目标状态中脱敏返回。

### 3.1 迁移 `0012` 与跨文件同步清单

- `backend/migrations/versions/0012_job_metadata_and_indexes.py`（`down_revision = "0011"`）
- `backend/src/strider_console/models/__init__.py`
- `backend/src/strider_console/api/__init__.py`（`/healthz` 校验 `revision != "0012"`）
- `release-manifest.json`（`"schema_revision": "0012"`）
- `backend/tests/test_delivery_pipeline.py`、`backend/tests/test_stage5_acceptance.py`
- `README.md`、`docs/delivery.md`、`docs/deployment.md`

### 3.2 WP1（P1.1）：协作实例组视图与按成员切日志/指标

- **后端**：
  - `services/logs.py`：`capabilities_for()` 增加可选 `node_id: str | None = None`，按成员实际节点计算 `node_proxy`/`central_journal`/`loki`/`unconfigured`。
  - `services/details.py`：`attempts` 补充 `desired_state`、`activation_stage`、`evidence_status`、`observed_at`、`observation_failed_at` 及成员专属 `log_capabilities`；新增顶层 `cooperation` 汇总对象；`events_page()` 增加可选 `execution_id` 过滤（校验归属当前 `crawl_run_id`，非本运行返回 404）。
  - `api/triggers.py`：`/runs/<run_id>/events` 允许 `execution_id` 参数。
- **前端**：
  - `api/runs.ts`：补全 `Attempt` 与 `cooperation` 类型，`readLogs` / `readRunEvents` 支持指定目标成员。
  - 新增 `CooperativeGroup.vue`，在 `RunDetail.vue` 展示协作组汇总和成员表（角色、槽位、节点[仅运维者]、控制/退出状态、Owner、直达成员日志与事件）。
  - `InstanceLogs.vue` / `LogViewport.vue` 支持成员切换并按 `${execution_id}:${owner_epoch}` 重建流；`ExecutionEvents.vue` 支持协作运行按成员筛选事件。

### 3.3 WP2（P1.2）：成员管理闭环与防锁死保护

- **后端**：
  - `services/access.py` & `api/access.py`：
    - 新增 `GET /api/v1/projects/<p>/environments/<e>/members`（`member.list`，全角色可读，返回 `can_manage` 与成员列表含 `is_self`）；
    - 新增 `GET /api/v1/projects/<p>/environments/<e>/accounts?q=&limit=`（`member.grant`，仅 `admin`，前缀长度 2–64、转义 LIKE 通配符、`limit <= 20`）；
    - 新增 `GET /api/v1/projects/<p>/environments/<e>/member-audits?cursor=&limit=`（`member.audit.read`，仅 `admin`，游标分页读 `audit_log` 中 `member.*` 记录）；
    - 强化 `set_role()`：在 `project FOR UPDATE` 锁内校验最后一位 `admin` 不得被撤销或降级，否则抛 `409 last_admin_protected` 并记拒绝审计。
- **前端**：
  - `stores/session.ts` 保存 `accountId`；`api/index.ts` 支持 `'PUT' | 'PATCH' | 'DELETE'` 并补齐 `last_admin_protected` 提示。
  - 新增 `api/members.ts` 与 `views/Members.vue`，接入 `AppShell.vue`（导航项“成员与权限”）与 `ProjectDetail.vue`。

### 3.4 WP3（P1.3）：作业业务元数据与“运行态 + 调度态”同屏管理

- **迁移 `0012`**：
  - `job` 表新增：`display_name VARCHAR(128)`, `description VARCHAR(512)`, `owner_account_id VARCHAR(64) FK(account.id, ON DELETE SET NULL)`, `tags JSON`, `source_summary VARCHAR(256)`, `sink_summary VARCHAR(256)`, `runbook_note TEXT`, `metadata_revision BIGINT NOT NULL DEFAULT 1`。
  - `schedule` 表新增：`pause_reason VARCHAR(256)`。
  - `trigger_record` 新增索引 `ix_trigger_job_recent (job_id, created_at, id)`。
- **后端**：
  - `POST /api/v1/jobs` 可选接收业务元数据；新增 `PATCH /api/v1/jobs/<job_id>/metadata`（权限 `job.update`，与 `job.create` 一致；乐观锁 `expected_metadata_revision`，冲突返 `409 metadata_changed`；不修改 `job.revision` 与快照）。
  - `PUT /api/v1/jobs/<job_id>/schedule`：暂停时可选记录 `pause_reason`，启用时自动清空。
  - `GET /api/v1/projects/<p>/jobs`：返回业务元数据、负责人解析状态、`schedule.pause_reason`，并批量查询 `active_run`（通过 `resource_claim` 的 `job_slot` + 代表执行投影，含 `actions.stop` 与协作计数）与 `last_run` 摘要。
- **前端**：
  - `Jobs.vue` 增加快捷筛选（全部/我负责的/运行中/计划已暂停/近期异常/标签/搜索）、列表双状态列（运行态 + 调度态）、详情区直达“停止当前运行”与带原因“暂停计划”、以及“编辑信息”弹窗（新增 `EditJobMetadata.vue`）；`CreateJob.vue` 增加可选元数据折叠区。

### 3.5 WP4（P1.4）：发布与接入校验诊断可见化

- **后端**：
  - `services/publications.py`：保留 `choices()` 兼容，新增 `inspect_choices()` 返回 `(artifacts, diagnostics)`，仅纳入归属当前 `(project_id, environment)` 的脱敏校验失败项（`stage: "artifact" | "target"`）并为每个静态合法候选目标附加轻量本地 `live` 心跳状态（`target_statuses`）；严禁泄露其他项目 ID 或带凭据仓库 URL。
  - `services/projects.py`：`GET /projects/<p>/artifacts?environment=<e>` 返回 `{"artifacts": ..., "diagnostics": ...}`。
- **前端**：
  - `api/index.ts` 补齐诊断类型与完整中文原因/排查提示；
  - `VersionDialog.vue` 展示被过滤制品/目标诊断面板及候选目标在线心跳状态；
  - `ProjectDetail.vue` 部署列表直接展示未就绪原因简述。

### 3.6 验收门禁

1. `PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -v` 全量通过（含 WP1–WP4 专项单测）；
2. `.venv/bin/python scripts/verify-delivery --installed --require-exact-version`（或对应校验模式）与 `release-manifest.json` 校验一致；
3. `npm --prefix frontend run build` 零错误通过；
4. 权限、脱敏、并发锁序与 `git diff` 交付前复核无回归。
