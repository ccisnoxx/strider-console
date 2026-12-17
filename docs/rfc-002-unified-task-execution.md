# RFC-002：统一任务执行与多运行时扩展契约（程序入口、脚本运行器、结果与监控能力）

> **基线提交**：`strider-console@8a7913d`（Alembic 修订 `0015`，已完成 [RFC-001](./rfc-001-roadmap.md) P1–P4；联合发布清单 [release-manifest.json](../release-manifest.json) 固定 `strider==1.0.0a2+st402.1` / `6f96104d`）  
> **文档状态**：Phase 1–Phase 3 (Track A / Track B / Track C) Implemented（WP1–WP27 已在单仓交付并通过全量回归、交付校验与安全审计；Alembic 修订推进至 `0017`）  
> **适用范围**：在现有 `Job → Run → Execution` 权威内核上，统一承载 Strider 原生爬虫、零改造普通 Python 脚本以及 Python + Node.js / Browser 混合采集任务

---

## 1. 背景、基线对账与架构护栏

### 1.1 目标与核心问题

当前 `strider-console` 已形成围绕 `Strider` 四类爬虫（`AirSpider`、`Spider`、`TaskSpider`、`BatchSpider`）的完整生产级控制面，包括不可变制品交接、冻结快照、MySQL 资源锁账本、Docker 节点池与资源 Profile、四种时间调度与重叠策略、业务监控四视图及受控自动恢复。

但在实际业务采集场景中，还存在三类尚未被当前契约覆盖的诉求：
1. **零改造运行普通 Python 脚本**：只调 HTTP/JSON API、做轻量 HTML 解析或导出文件的脚本，无需继承 `Spider` 或接入 MySQL 事务收据表即可获得版本管理、参数校验、定时调度、节点运行、日志与退出观测。
2. **组合运行时与会话能力**：单个项目内同时包含 HTML、JSON API、动态 Cookie/会话准备，以及 Python 或 Node.js / 浏览器辅助处理逻辑，需要可验证的环境声明与整棵进程树停止清理。
3. **分级结果验收与可选监控**：平台必须明确区分“进程正常退出但未配置数据验收”“独立产物验收通过/失败”与“Strider 事务交付核验”，并明确区分“业务指标值为 0”与“脚本未接入该指标”。

### 1.2 基于 `8a7913d` 的基线对账（复用已有，不重复建设）

| 能力域 | `main@8a7913d` 现状 | 本 RFC 的增量范围 |
|---|---|---|
| 参数受控类型与凭据拦截 | **已有（P2）**：[manifest.py](../backend/src/strider_console/manifest.py) 已支持 `integer`/`boolean`/`enum`/防 ReDoS `string` 与敏感键拦截 | 仅补充受控 `date` 格式约束及脚本 CLI/JSON 参数映射规则 |
| 触发方式与重叠策略 | **已有（P2）**：手动、Cron、`date`、`interval` 与 `SKIP`/`COALESCE_ONE`/`REPLACE` | 直接复用，普通脚本无需另建调度器 |
| 资源规格与节点标签 | **已有（P4）**：[profiles.py](../backend/src/strider_console/profiles.py) 已提供 `http-small`/`http-medium`/`browser-medium`/`heavy-mem` 与 `browser`/`high-mem` 节点标签 | 与入口 `runtime.stack` 联动校验，复用 cgroup 白名单渲染 |
| 业务监控四视图与字段质量 | **已有（P3）**：[telemetry.py](../backend/src/strider_console/telemetry.py) 已提供零依赖 SDK 与 `FieldQualityTracker`，后端已有三张有界汇总表 | 扩展无队列脚本指标行协议与 `not_instrumented` 显式未接入态 |
| 程序入口声明与预检 | **缺口**：硬编码仅允许 4 类 Spider、强制 `connections` 非空及事务 `MysqlPipeline` | **契约一**：扩展 `PythonScript` 入口、允许空连接、拆分预检 |
| 普通脚本运行器与进程组停止 | **缺口**：无 `PythonScriptRunner`；`worker_entry.py` 丢弃 `run()` 返回值；`output.py` 默认将非结构化日志脱敏为 `[redacted]` | **契约二**：定义 `PythonScriptRunner` 生命周期、退出码映射、进程组清理与受控日志投影 |
| 多契约验收与能力驱动 UI | **缺口**：[settlement.py](../backend/src/strider_console/services/settlement.py) 与 [delivery.py](../backend/src/strider_console/services/delivery.py) 强绑定 Strider 事务表与 `RunResult` | **契约三**：注册 `script.process_exit` / `script.artifact_check` 适配器，新增 `NOT_CONFIGURED` 验收态 |

### 1.3 不可妥协的架构护栏（继承 RFC-001 并增补两条）

本 RFC 的全部实现必须无条件遵守以下 **7 条架构不变量**：

1. **MySQL 唯一裁决源**：控制状态、`exit_status`、`evidence_status`、`acceptance_status`、`resource_claim` 与人工核对以平台库为准；日志、指标与脚本自报进度绝不替代可信退出证明与独立验收。
2. **控制面零业务执行、零在线构建、零明文凭据**：Web 与调度进程绝不导入用户代码、不接收 ZIP 上传或在线 `pip`/`npm install`、不在平台库或作业快照中存储明文数据库密码、代理凭据、Cookie 或 Token。
3. **不可变制品与冻结快照**：运行环境（Python / Node / Browser 版本与依赖）在 CI 构建阶段确定并绑定 `image_id`；作业配置或默认版本变更绝不修改已受理 `crawl_run.snapshot`。
4. **低基数与默认脱敏**：Prometheus 指标绝不注入 `crawl_run_id`、`execution_id`、脚本路径或业务字段值；任何脚本日志不得绕过脱敏边界输出未受控正文或跨行凭据。
5. **RBAC 职责分离（SoD）**：完整沿用 [access.py](../backend/src/strider_console/services/access.py) 的四角色权限模型。
6. **Strider 事务交付零降级**：新增普通脚本契约时，既有 4 类 `strider.*.transactional` 适配器的准入、同库事务收据、队列连续性与缺口拦截规则**不得弱化**。
7. **整棵执行进程树可停可回收**：停止请求必须覆盖主 Python 进程及其拉起的 Node helper、浏览器进程，确认退出证明前保持 `stopping`，绝不把信号发送成功等同于进程已终止。

### 1.4 统一对象与运行链路总览

继续沿用现有 `Project → Release → Entry → Job → Run → Execution` 实体层次：同一已发布 `Entry` 可创建多个不同业务参数的 `Job`，每次触发生成冻结版本的 `Run`，底层可由 Strider 原生执行器或 `PythonScriptRunner` 承载。

```mermaid
flowchart TB
    J["Job 作业定义（入口、受控参数、调度、资源 Profile、验收规则）"] --> S["冻结快照 crawl_run.snapshot"]
    S --> D["Dispatcher + Control RunService"]
    D --> N["本地 Supervisor / 远程 Node Agent"]
    N --> WE["strider.control.worker_entry（激活握手 / 心跳 / 终态回执）"]
    WE --> SR["Strider 原生执行器（AirSpider / Spider / TaskSpider / BatchSpider）"]
    WE --> PR["PythonScriptRunner（进程组隔离 / 管道排空 / 超时与退出码映射）"]
    PR --> PY["业务 Python 脚本"]
    PY -.-> NH["可选 Node.js Helper"]
    PY -.-> BR["可选 Browser 上下文"]
    SR --> OBS["日志 Journal / Loki + Telemetry v2"]
    PR --> OBS
    SR --> ST1["settlement: strider.*.transactional"]
    PR --> ST2["settlement: script.process_exit / script.artifact_check"]
    ST1 --> UI["运行详情 / 监控 / 告警（按入口能力动态展示）"]
    ST2 --> UI
    OBS --> UI
```

---

## 2. 契约一：通用程序入口与能力声明契约

### 2.1 清单版本与向后兼容策略

继续沿用 `apiVersion: strider.console/v1`（在 `release-manifest.json` 的 `protocols` 中声明向后兼容的增量能力标记，或可选升级为 `manifest_schema_minor: 2`），确保**所有存量仅含 `spiders:` 的清单零修改通过校验**。

1. **顶层字段**：
   - 存量项目继续使用 `spiders: [...]`，所有项默认 `kind ∈ {"Spider", "AirSpider", "TaskSpider", "BatchSpider"}`。
   - 新项目或混合项目可使用 `entries: [...]`（允许在同一个 Release 中同时声明 Strider 入口与 `PythonScript` 入口）。
   - `spiders` 与 `entries` 在同一份清单中**二选一**（同时出现直接判 `ManifestError`，避免歧义与重名覆盖）。
   - 解析器内部统一映射为不可变 `EntrySpec` 数据类（`Manifest.entries: dict[str, EntrySpec]`，同时保留只读属性 `Manifest.spiders` 兼容现有调用方逐步迁移）。

### 2.2 `PythonScript` 入口清单 Schema

示例 YAML（与既有 Strider 入口共存于同一 `entries:` 列表）：

```yaml
apiVersion: strider.console/v1
project: commerce_crawler
framework:
  name: strider
  version: "1.0.0a2+st402.1"

entries:
  - name: daily_price_sync
    kind: PythonScript
    script:
      path: scripts/daily_price_sync.py   # path 与 module 二选一；相对项目根目录，禁止 .. 与绝对路径
      workdir: .                          # 可选，默认 "."，相对项目根目录
      arg_mode: cli_flags                 # cli_flags | json_file | env_only（默认 cli_flags）
      timeout_seconds: 1800               # 必填或默认 3600，允许范围 10..86400
      grace_period_seconds: 3             # 可选，默认 3，允许范围 1..60（NodeAgent 会自动扩展 Supervisor 宽限期防倒挂）
      log_mode: redacted_lines            # structured_only（默认） | redacted_lines
    execution:
      mode: oneshot                       # 一期固定 oneshot；daemon 归属 P5 独立立项
      replicas: 1                         # 一期固定 1
    runtime:
      stack: python-node                  # python | python-node | python-browser | python-node-browser
    resource_profile: http-medium         # 可选；含 browser 的 stack 默认推荐/校验 browser-medium
    connections: []                       # PythonScript 允许为空；若声明别名则仍走绑定核验
    capabilities:
      data_sources: [json_api, html]      # 可选枚举集合：html | json_api | mixed
      transport: http                     # 可选：http | browser | mixed
      request_processor: javascript       # 可选：none | python | javascript
      session:
        mode: per_run                     # none（默认） | per_run | shared_ref
        ref: null                         # 仅 shared_ref 时必填受控标识（非凭据原文）
        restore_strategy: cookie_and_storage  # 可选说明：none | cookies_only | storage_state | cookie_and_storage | custom
      telemetry:
        mode: sdk                         # none（默认） | sdk
      checkpoint:
        mode: none                        # 一期固定 none；未来支持外部检查点时扩展
    settlement:
      adapter: script.artifact_check      # script.process_exit（默认） | script.artifact_check
      version: "1"
      artifacts:                          # 仅 script.artifact_check 时必填（1..8 项）
        - id: price_jsonl
          relative_path: prices_{biz_date}.jsonl   # 相对运行隔离输出目录，仅允许引用已声明参数
          format: jsonl                            # jsonl | csv | json | parquet | file
          required_fields: [sku_id, price]         # 可选（jsonl/csv/json，最多 32 个字段名）
          min_records: 1                           # 可选默认 1，可被作业 acceptance_rules 覆盖提高门槛
          max_bytes: 536870912                     # 可选，默认 512 MiB，上限 4 GiB
    parameters:
      type: object
      additionalProperties: false
      properties:
        biz_date:
          type: string
          format: date                    # 语法糖：等价 pattern ^\d{4}-\d{2}-\d{2}$ 并校验合法日历日期
          minLength: 10
          maxLength: 10
          default: "2026-01-01"
        region:
          type: enum
          values: [east, south, north]
          default: east
        dry_run:
          type: boolean
          default: false
    monitoring:
      custom_metrics:
        - name: api_calls
          label: 接口调用次数
          kind: counter
          unit: 次
      sla:
        expected_duration_seconds: 600
        stall_timeout_seconds: 300
```

#### 字段校验硬规则

| 字段 | Strider 入口规则（保持不变） | `PythonScript` 入口规则（新增） |
|---|---|---|
| `kind` | `Spider` / `AirSpider` / `TaskSpider` / `BatchSpider` | `PythonScript` |
| 入口目标 | `factory: module:callable`（ASCII 标识符正则） | `script.path`（相对路径，仅 `[A-Za-z0-9_./-]`，须以 `.py` 结尾，禁止 `/`/`.` 开头或 `..`）或 `script.module`（合法点分模块名），二者互斥必填 |
| `queue` | 必须 `{"scope": "run"}` | **禁止或必须为 `{"scope": "none"}`**（无框架队列语义） |
| `recovery` | `{"mode": "none"}` 或 `Spider` 的 `modes` | 一期必须为 `{"mode": "none"}` 或省略 |
| `connections` | 必填非空（`AirSpider` 仅 `mysql`；其余 `mysql + redis`） | 允许空列表 `[]`；若声明别名则只接受 `mysql` / `redis` 且在部署 `bindings` 中核验 |
| `runtime.stack` | 可选，默认 `python`；可声明 `python-node` / `python-browser` / `python-node-browser` | 可选，默认 `python`；声明 `browser` 时强校验 `resource_profile` 具备 `browser` 节点标签要求（如 `browser-medium`） |
| `settlement` | 默认 `strider.<kind>.transactional` | 默认 `script.process_exit`；可选 `script.artifact_check` |
| `parameters` | 复用 P2 封闭对象、保留键禁令、敏感键/值正则 | 完全复用 P2 校验器，新增可选 `format: date` 日历校验；若 `artifact.relative_path` 引用 `{param}`，该参数必须为非空安全短串/枚举/日期且禁止含 `/` 或 `..` |

### 2.3 不可变制品绑定与 `worker_entry` 零改兼容方案

> **实证约束**：已锁定 `strider==1.0.0a2+st402.1` 的 `strider.control.worker_entry`（`worker_entry.py:344`）在非协作、非恢复模式下仅以 `target(run_id=run_id, parameters=parameters, stop_event=stop_event)` 调用 `registry[entry_name]` 指定的 `module:callable`，不会透传 `entry_name` 或外部脚本路径。同时 Console 严禁将脚本路径、解释器或命令混入业务 `parameters`。

为实现**业务脚本零改造 + `strider==1.0.0a2+st402.1` 内核零改动即可落地 Phase 1**，制品绑定采用如下不可变协议：

1. **构建期生成受控入口绑定模块（CI 侧）**：
   - CI 校验清单后，自动向不可变容器镜像内生成只读绑定模块（如 `_strider_script_entries.py`），为每个 `PythonScript` 入口生成一个绑定好不可变 `ScriptSpec` 的工厂函数：
     ```python
     from strider_console.runners.python_script import make_script_factory

     daily_price_sync = make_script_factory(
         entry_name="daily_price_sync",
         script_path="scripts/daily_price_sync.py",
         workdir=".",
         arg_mode="cli_flags",
         timeout_seconds=1800,
         grace_period_seconds=10,
         log_mode="redacted_lines",
         runtime_stack="python-node",
         artifact_specs=(...),
     )
     ```
   - `artifacts.json` 中的 `registry["daily_price_sync"]` 登记为 `"_strider_script_entries:daily_price_sync"`，随整个镜像进入 `source_digest` 与 `image_id` 校验。
   - **安全意义**：运行期任何 API、数据库记录或 Redis 控制命令都**无法篡改**实际执行的脚本文件、工作目录或解释器路径；控制面仍沿用统一的 `allowed_spiders=route["registry"]` 白名单机制。
   - **上游演进预留**：未来若上游 `strider` 原生支持在控制信封中透传 `entry_name` 与 `script_spec`，可无缝切换至直接调度内置工厂，无需改动清单与业务脚本。

2. **`artifacts.json` 可选运行时环境证明（`runtime_attestation`）**：
   - 当清单中任意入口声明 `runtime.stack != "python"` 时，`artifacts.json` 必须提供 `runtime_attestation` 对象并随 `baked` 固化在镜像内：
     ```json
     {
       "stacks": ["python", "python-node"],
       "node_version": "22.14.0",
       "npm_lock_digest": "sha256:...",
       "browser_engine": "chromium",
       "browser_version": "134.0.6998.35"
     }
     ```
   - `readiness.inspect()` 启动探测时校验镜像内实际 `node --version` / 浏览器可执行文件与 `runtime_attestation` 一致；不一致则拒绝部署就绪（`runtime_mismatch`）。
   - 环境选择严格发生在 CI 构建与镜像发布阶段，新建作业时只展示该入口已验证的运行时栈与匹配的 `resource_profile`，不允许运行期任意切换解释器或依赖。

### 2.4 预检分流契约（`preflight.py` / `readiness.py` / `publications.py`）

将当前单一的 Strider 预检拆分为**按入口类型分流的统一预检管线**：

| 预检阶段 | Strider 入口（保持不变） | `PythonScript` 入口（新增） |
|---|---|---|
| 1. 制品与环境核验 | `image_id`、`source_digest`、`lock_digest`、`python_version`、`strider` 版本 | 同左 + 若 `runtime.stack` 含 `node`/`browser`，探测对应二进制与版本匹配 `runtime_attestation` |
| 2. 工厂无副作用构造 | 调用工厂，验证 `state == "created"`、`seeded == 0`、`enqueued == 0`、`events == 0` | 调用工厂，验证返回对象为未启动的 `PythonScriptRunner`（`state == "created"`、`pid is None`） |
| 3. 静态目标核验 | 队列/Outbox 后端、墓碑 TTL、`MysqlPipeline`、事务证据表、`information_schema` 索引隔离 | 校验 `script.path` 存在且在发布根内无符号链接逃逸（或 `importlib.util.find_spec(module)` 存在）、`workdir` 为合法目录、`ScriptSpec` 与清单字段完全一致；若为 `script.artifact_check`，校验运行器声明的 `artifact_specs` 与清单一致且产物根目录可写（仅测试挂载点存在性，不产生业务文件） |
| 4. 连接绑定核验 | 强制核验 `mysql`（及 `redis`）实际实例与库名 | `connections == []` 时跳过；若声明了连接别名，核验 `bindings` 集合一致及对应库连通性 |
| 5. 部署能力签发 | 产出 `sink_targets`、`delivery`、`task_tables`、`batches`、`recovery`、`cooperation` | 产出 `entry_contracts[name] = {"runner": "python_script", "runtime_stack": ..., "settlement_adapter": ..., "log_mode": ..., "telemetry_mode": ..., "capabilities": ...}`；**不要求** `sink_targets` 或 `delivery: ["transactional"]` |

### 2.5 冻结运行快照（`crawl_run.snapshot`）扩展

在 [snapshots.py](../backend/src/strider_console/services/snapshots.py) 的 `snapshot` 中增量冻结以下只读字段（存量快照缺省时按 Strider 默认值兼容读取）：

```json
{
  "entry_kind": "PythonScript",
  "spider_kind": "PythonScript",
  "runner_type": "python_script",
  "runtime_stack": "python-node",
  "capabilities": {
    "data_sources": ["json_api", "html"],
    "transport": "http",
    "request_processor": "javascript",
    "session": {"mode": "per_run", "ref": null},
    "telemetry_mode": "sdk",
    "checkpoint_mode": "none"
  },
  "settlement": {
    "adapter_id": "script.artifact_check",
    "version": "1",
    "config_digest": "<sha256>"
  },
  "artifact_contract": {
    "root_ref": "run_artifacts",
    "artifacts": [
      {
        "id": "price_jsonl",
        "resolved_relative_path": "prices_2026-01-01.jsonl",
        "format": "jsonl",
        "required_fields": ["sku_id", "price"],
        "min_records": 1,
        "max_bytes": 536870912
      }
    ]
  }
}
```

> **兼容细节**：保留 `spider_kind` 字段并写入 `"PythonScript"`，使现有 `run_business_metrics.spider_kind`、历史查询与监控聚合无需破坏性改名即可统一索引；新增 `runner_type`（`"strider" | "python_script"`）作为后续代码首选分支键。

---

## 3. 契约二：`PythonScriptRunner` 与运行器生命周期契约

### 3.1 对象协议与 `worker_entry` 对接规范

`PythonScriptRunner` 由平台维护（位于 `strider_console.runners.python_script`），对外完全满足 `strider.control.worker_entry` 对象协议：

```python
class PythonScriptRunner:
    state: Literal["created", "running", "stopping", "exited"]
    spec: ScriptSpec  # 不可变配置，供 preflight 静态校验

    def run_blocking(self) -> None: ...
    def stop(self) -> None: ...
    def close(self) -> None: ...
```

#### 构造与状态约束
1. **构造期零副作用**：工厂调用后 `state == "created"`，不启动子进程、不创建网络/数据库连接、不提前写产物目录。
2. **单次执行幂等保护**：`run_blocking()` 只允许从 `created` 转入 `running`，重复调用抛 `RuntimeError`。
3. **退出码与异常映射硬规则**（针对 `strider==1.0.0a2+st402.1` 中 `worker_entry.py:368-382` 丢弃返回值的实证陷阱）：

| 子进程实际结果 | `stop_event` 状态 | `run_blocking()` 行为 | `worker_entry` 持久化终态回执 |
|---|---|---|---|
| 正常退出 `returncode == 0` | 未置位 | 正常返回 `None` | `status="succeeded"`, `exit_code=0`, `error=None` |
| 非零退出 `rc > 0` | 未置位 | 抛出 `SpiderRuntimeError(f"script_exit:{rc}", exit_code=rc)` | `status="failed"`, `exit_code=rc`, `error="script_exit:<rc>"` |
| 信号终止 `rc < 0`（如 `SIGKILL=-9` / OOM） | 未置位 | 抛出 `SpiderRuntimeError(f"script_signal:{abs(rc)}", exit_code=128 + abs(rc))` | `status="failed"`, `exit_code=128+sig`, `error="script_signal:<sig>"` |
| 超过 `timeout_seconds` | 未置位 | 执行进程组停止后，抛出 `SpiderRuntimeError("script_timeout", exit_code=124)` | `status="failed"`, `exit_code=124`, `error="script_timeout"` |
| 启动失败（解释器/路径错误） | 未置位 | 抛出 `SpiderRuntimeError("script_spawn_failed", exit_code=127)` | `status="failed"`, `exit_code=127`, `error="script_spawn_failed"` |
| 平台请求停止（`SIGTERM` 触发 `stop_event`） | 已置位 | `stop()` 清理进程组后正常退出 `run_blocking()` | `worker_entry` 检测 `signal_received[0]`，写入 `status="stopped"`, `exit_code=<实际码>` |

> **关键约束**：`PythonScriptRunner` 在未收到停止信号时，**绝不允许吞掉非零 `returncode` 或以返回值形式返回整数**；所有失败路径必须统一转换为携带精确整型 `exit_code` 的 `SpiderRuntimeError`。

### 3.2 结构化参数传递与执行环境隔离

1. **禁止 Shell 拼接**：始终通过 `subprocess.Popen(argv, shell=False, cwd=resolved_workdir, env=child_env, ...)` 启动固定解释器 `sys.executable`，绝不经过 `/bin/sh -c`。
2. **三种受控参数映射模式**：
   - `cli_flags`：按清单参数键字母序生成稳定 `argv`：
     - `integer` / `string` / `enum` → `["--<key>", str(value)]`
     - `boolean` → `["--<key>", "true" | "false"]`（固定显式值，避免脚本 `argparse` 对 flag 存在与否产生歧义）
   - `json_file`：在运行专属隔离临时目录（模式 `0700`）写入只读 JSON 文件 `params.json`（模式 `0400`），通过环境变量 `STRIDER_PARAMS_FILE` 传递给脚本；`close()` 时清理。
   - `env_only`：仅以 `STRIDER_PARAM_<KEY_UPPER>` 注入纯标量字符串值。
3. **平台运行上下文与产物路径注入（只读环境变量）**：
   - 沿用现有环境变量：`STRIDER_PROJECT_ID`、`STRIDER_ENVIRONMENT`、`STRIDER_DEPLOYMENT_ID`、`STRIDER_NODE_ID`、`STRIDER_CRAWL_RUN_ID`、`STRIDER_EXECUTION_ID`、`STRIDER_CONTROL_RUN_ID`、`STRIDER_OWNER_EPOCH`。
   - 新增脚本专属只读变量：
     - `STRIDER_ENTRY_NAME`：入口名；
     - `STRIDER_ARTIFACT_DIR`：仅当声明 `script.artifact_check` 时注入，指向本运行专属隔离输出目录（如 `<artifact_mount>/<crawl_run_id>/<execution_id>/<owner_epoch>`），禁止跨运行复用路径；
     - `STRIDER_SESSION_REF`：仅当声明 `session.mode == "shared_ref"` 时注入外部会话引用名（非凭据正文）。
   - 子进程环境按白名单过滤构造，屏蔽控制 Redis 密码等仅属于 Node Agent / 控制面的敏感变量。

### 3.3 多进程树停止与超时清理协议（Python + Node + Browser）

针对业务脚本可能拉起 Node helper 或无头浏览器（Chromium/Playwright）多级子进程的场景：

1. **进程组与容器双隔离**：
   - `Popen` 必须设置 `start_new_session=True`（POSIX `setsid()`），使业务 Python 进程成为独立进程组（PGID = child PID）的组长，其派生出的 Node helper 与浏览器进程默认继承同一进程组。
   - Docker Worker 镜像必须以 `--init`（或内置 `tini`）作为 PID 1，确保孤儿浏览器子进程能被回收；容器终止时 Docker Engine 销毁整个 PID namespace。
2. **两阶段优雅停止状态机**：
   ```mermaid
   stateDiagram-v2
       [*] --> CREATED
       CREATED --> RUNNING: run_blocking() spawn
       RUNNING --> STOPPING: stop() / stop_event / timeout
       RUNNING --> EXITED: child wait() 完成
       STOPPING --> SIGTERM_SENT: killpg(pgid, SIGTERM)
       SIGTERM_SENT --> EXITED: grace_period 内整组退出
       SIGTERM_SENT --> SIGKILL_SENT: grace_period 超时仍有存活
       SIGKILL_SENT --> EXITED: killpg(pgid, SIGKILL) + wait()
       EXITED --> [*]
   ```
   - `stop()` 必须线程安全且可重入（`worker_entry` 的 `_signal_relay_loop` 在后台线程调用 `obj.stop()`）。
   - 发送 `SIGTERM` 后循环轮询 `proc.poll()` 及同进程组存活检测（`os.killpg(pgid, 0)` 捕获 `ProcessLookupError` 确认整组清空），直到超时再升级为 `os.killpg(pgid, signal.SIGKILL)`。
   - 仅当 `proc.wait()` 完成且进程组已退出（或强制清理完成）后，`run_blocking()` 才允许返回，确保控制面在确认退出前维持 `stopping` 状态。

### 3.4 管道排空与日志脱敏边界（兼容 `output.py` 严格脱敏护栏）

> **实证约束**：当前 [output.py](../backend/src/strider_console/adapters/strider/output.py#L456-L468) 的 `_safe_log()` 执行 fail-closed 脱敏——任何不是 `strider.event <json>` 或遥测前缀的原始文本行都会被替换为 `"[redacted]"`。如果 `PythonScriptRunner` 仅将普通脚本的 `print()` 原样透传到 stdout，所有普通输出都会在 UI 中变成 `[redacted]`；而如果无节制地透传任意多行原始文本，则会破坏架构不变量 4（泄露跨行凭据/原始响应正文）。

因此，`PythonScriptRunner` 在输出转发层定义以下明确契约：

1. **双线程实时排空**：分别为子进程 `stdout` 和 `stderr` 启动独立守护读取线程，使用有界按行读取（单行上限 `MAX_LINE = 8192B`，超长行丢弃余段并向 `stdout` 发射一条 `runner.line_too_long` 结构化告警事件），严禁使用 `communicate()` 积压内存，避免 64 KB OS 管道缓冲区写满导致子进程死锁。
2. **结构化协议行优先直通**：
   - 子进程 `stdout` 符合 `strider.event `、`strider.script_metric.json `、`strider.metric.json `、`strider.field_quality.json `、`strider.quality_sample.json `、`strider.metrics.end `、`strider.metrics.unavailable` 前缀的行直接透传给外层采集器（由 `output.py` 执行既定解析、脱敏与强覆写 `control_run_id` / `execution_id` / `owner_epoch`）。
3. **非结构化普通输出按 `script.log_mode` 受控投影**：
   - **`structured_only`（默认，最高安全级别）**：
     - 仅输出 Runner 自身发射的受控生命周期事件（`script.started`、`script.stage`、`script.exited`、`script.timeout`、`script.stopped`、`script.process_tree_killed`）以及对 Python stderr traceback 的**安全结构化帧摘要**（仅提取 `relative_file:lineno in func` 与 `ExcType`，丢弃源码正文、变量值与异常参数正文）。
     - 其余未格式化原始输出留给 `output.py:_safe_log()` 处理为 `[redacted]`。
   - **`redacted_lines`（显式在清单开启，满足零改造脚本排查需求）**：
     - Runner 将单行文本按上限 256 字符截断，经本地脱敏器（复用 `SECRET_VALUE_RE` 抹除 URL/Authorization/Cookie/JWT/密钥赋值，并额外抹除长度 >= 32 的疑似高熵 token/hex/base64 片段）处理后，包装为 `strider.event` 行输出：
       - `component` 自动标注为 `python_stdout` / `python_stderr`（若脚本前缀采用约定的 `[node]` / `[browser]` 通道标记，可安全映射为 `node` / `browser`）；
       - `level` 默认 `stdout → INFO`、`stderr → WARNING`（检测到未捕获异常摘要时为 `ERROR`）；
       - 多行 Python traceback 折叠为单条 `event="script.traceback"` 结构化事件（仅保留最近 8 帧的相对路径/行号/函数名 + 脱敏异常类型），不逐行泄露多行上下文。
     - 输出速率施加有界令牌桶限流（例如每秒上限 200 行，超限时发射 `script.log_rate_limited` 汇总计数），防止死循环 `print` 洪泛 Journal 与 Loki。

### 3.5 Python + Node.js Helper 与动态会话的边界约定

为了把业务协议复杂度留在项目内、把环境与安全边界留在控制面，明确如下协作边界：

1. **Python ↔ Node.js Helper 约定（项目内实现，平台声明与观测）**：
   - Node 模块与 `package-lock.json` 随项目一起版本化，依赖摘要记入 `artifacts.json.runtime_attestation.npm_lock_digest`。
   - 推荐项目内使用行定界 JSON（NDJSON）通过独立管道与长驻子进程通信：协议输出走专用 stdout/fd，Node 诊断日志统一走 stderr 并经 Runner 标注 `component="node"`。
   - 每次 helper 调用由项目侧设置单次超时与请求/响应体上限；helper 作为子进程运行在同一进程组内，随 `PythonScriptRunner.stop()` 一并回收。
2. **动态 Cookie 与会话三层隔离边界**：
   - **长期凭据**（账号密码、API Key）：由运维/外部 Secret 注入节点或受控 Vault，绝不进入 Console 数据库、清单参数、快照或日志。
   - **可变会话**（Cookie、Access Token、Playwright `storage_state`）：
     - `session.mode: per_run`（默认）：会话完全隔离在单次执行内存/运行临时目录中，结束即销毁。
     - `session.mode: shared_ref`（二期受控复用）：Console 仅在部署绑定与快照中登记不可变 `session_ref` 标识与策略元信息（允许复用的作业范围、是否允许并发、刷新所有权模式），不落库任何 Cookie/Token 正文；并发任务共用同一外部会话存储时，应由外部会话协调组件实现**单刷新者互斥锁 + 版本号 CAS 校验**，防止并发覆盖失效。
     - 浏览器与 API 衔接（如 Playwright `browser_context.request` 复用 Cookie）：需在清单 `session.restore_strategy` 中显式声明会话恢复语义，不得假设复制 Cookie 即包含 `sessionStorage` 或完整前端应用态。
   - **请求临时数据**（签名、nonce、动态参数）：仅在单次请求处理内生成与消费，不持久化。

---

## 4. 契约三：多契约结果验收与可选监控能力契约

### 4.1 四维状态模型与 `acceptance_status` 六态真值表

保持控制面、执行面、业务结果面和观测面严格正交：

| 状态维度 | 权威来源 | 取值 |
|---|---|---|
| **调度状态** | `schedule.enabled` / `pause_reason` | 已启用 / 已暂停（含原因） |
| **执行状态** | `execution.control_status` / `desired_state` / `exit_status` / `exit_code` | `queued` / `running` / `stopping` / `succeeded` / `failed` / `stopped` + `exit_status`（`PENDING`/`VERIFIED`/`UNVERIFIED`/`NOT_STARTED`） |
| **业务验收状态** | `crawl_run.acceptance_status` + `snapshot.settlement.adapter_id` | `PENDING` / `PASSED` / `FAILED` / `UNKNOWN` / `NOT_APPLICABLE` / **`NOT_CONFIGURED`（新增）** |
| **观测状态** | `execution.observed_at` / `freshness` + `run_business_metrics.telemetry_completeness` | 新鲜度（`fresh`/`stale`）+ 遥测完整度（`complete`/`partial_gaps`/`legacy_only`/`unavailable`/`not_instrumented`） |

#### 全契约验收真值表

| 结算适配器 | 控制与退出事实 | 独立业务核验结果 | `acceptance_status` | `settled` / 释放资源锁 | 告警与自动恢复语义 |
|---|---|---|---|---|---|
| `script.process_exit` | `exit_status == "NOT_STARTED"` | — | `NOT_APPLICABLE` | `True` / 释放 | 正常未启动 |
| `script.process_exit` | `VERIFIED`, `CONFIRMED`, `control == "succeeded"`, `exit_code == 0` | 未配置独立业务验收 | **`NOT_CONFIGURED`** | `True` / 释放 | 正常结束不告警；UI 显式展示“退出码 0 · 业务验收未配置”，**绝不标为业务验收通过** |
| `script.process_exit` | `VERIFIED`, `exit_code != 0` 或 `control ∈ {"failed", "stopped"}` | — | `FAILED` | `True` / 释放 | 触发失败告警；允许受控 `rerun_only` 自动恢复（非用户主动 `STOP`） |
| `script.process_exit` | `UNVERIFIED` / 回执身份或退出码冲突 / 控制未终态 | — | `UNKNOWN` | `False` / 保留锁转人工核对 | 触发待核对告警；硬阻断自动恢复 |
| `script.artifact_check` | `VERIFIED`, `CONFIRMED`, `control == "succeeded"`, `exit_code == 0` | 所有声明产物独立核验通过 | `PASSED` | `True` / 释放 | 正常通过，归档产物校验摘要（SHA-256、字节数、记录数） |
| `script.artifact_check` | `VERIFIED`, `exit_code == 0` | 产物缺失、超限、格式错误、缺必需字段或记录数 `< min_records` | `FAILED` | `True` / 释放 | 触发验收失败告警，展示具体失败项（如 `artifact.price_jsonl.min_records`） |
| `script.artifact_check` | `VERIFIED`, `exit_code == 0` | 产物挂载点不可达 / 核验超时 / 路径冲突 | `UNKNOWN` | `False` / 保留锁转人工核对 | 触发待核对告警；硬阻断自动恢复 |
| `strider.*.transactional` | 任意 | 保持现有事务收据、队列连续性、任务/批次核验 | 保持既有 5 态不变 | 保持既有逻辑不变 | 零回归 |

> **关键不变量**：`NOT_CONFIGURED` 属于低基数枚举值（`acceptance_status` 枚举总数从 5 增至 6），完全符合 Prometheus 标签基数约束，同时彻底杜绝“脚本无验收配置却显示绿色已通过”的语义误导。

### 4.2 结算适配器扩展契约（`settlement.py` / `delivery.py` / `evidence.py`）

1. **适配器元数据扩展**（[settlement.py](../backend/src/strider_console/services/settlement.py#L23-L61)）：
   - `SettlementAdapter` 增加 `requires_mysql: bool = True`、`requires_run_result: bool = True`、`requires_artifact_check: bool = False`。
   - 既有 4 个 `strider.*.transactional` 适配器保持 `requires_mysql=True, requires_run_result=True` 不变。
   - 新增两个内置适配器：
     - `script.process_exit`（`version="1"`, `spider_kinds=("PythonScript",)`, `requires_redis=False`, `requires_mysql=False`, `requires_run_result=False`, `supported_rules=frozenset()`）
     - `script.artifact_check`（`version="1"`, `spider_kinds=("PythonScript",)`, `requires_redis=False`, `requires_mysql=False`, `requires_run_result=False`, `requires_artifact_check=True`, `supported_rules=frozenset({"min_records"})`）
2. **作业级验收门槛扩展（`acceptance_rules`）**：
   - Strider 入口继续支持 `{"min_inserted": {<sink_id>: <int>}}`。
   - `script.artifact_check` 入口支持 `{"min_records": {<artifact_id>: <int>}}`（不可低于清单声明下限，或按清单约束覆盖）。
   - `script.process_exit` 入口要求 `acceptance_rules == {}`（配置无关规则在建作业阶段直接返回 `422`）。
3. **独立产物核验规则（`script.artifact_check`，杜绝轻信脚本自报）**：
   - 脚本日志或 Telemetry 上报的“写入 1000 条”仅作为观测指标，**绝不作为验收凭据**。
   - 退出证明确认为 `VERIFIED` 且 `exit_code == 0` 后，由控制面/节点受信任核验组件在**平台数据库写事务外**以只读方式访问冻结快照指向的隔离目录 `<artifact_root>/<crawl_run_id>/<execution_id>/<owner_epoch>/`，逐项执行：
     1. 路径规范化与 `realpath` 前缀防逃逸检查（禁止符号链接指向运行目录外）；
     2. 文件存在性、普通文件校验与 `size_bytes <= max_bytes`；
     3. 计算文件 `sha256` 摘要；
     4. 按声明 `format` 流式计数并验证格式合法性（`jsonl` 逐行 JSON 解析、`csv` 表头与列解析、`json` 顶层数组/对象解析、`parquet` 元数据行数读取、`file` 仅验存在与非空/大小），抽检或全量核验 `required_fields`（仅核验键存在且符合非空规则，不回传原始记录正文）；
     5. 比较实际 `record_count >= effective_min_records`；
     6. 将脱敏后的有界验收摘要（`artifact_id`、`sha256`、`size_bytes`、`record_count`、`verdict`、`error_code`）写入 `run_event(source="assessment")` 归档。
4. **`resources.py` 无连接脚本锁键规则**：
   - 当 `PythonScript` 入口 `connections == []` 时，[resources.py](../backend/src/strider_console/services/resources.py) 仍正常申请 `job_slot(job_id)`（及 Docker 模式下的 `node_slot(...)`），不强求 `mysql`/`redis` 业务资源键；重叠策略（`SKIP`/`COALESCE_ONE`/`REPLACE`）与节点多槽配额完全照常生效。

### 4.3 可选轻量 Telemetry v2.1（无队列普通脚本协议）

为解决当前 [telemetry.py](../backend/src/strider_console/telemetry.py#L163-L188) 与 [output.py](../backend/src/strider_console/adapters/strider/output.py#L181-L185) 强制要求 `succeeded`/`failed`/`ready` 三个队列字段的问题，扩展零依赖 SDK（仍仅使用 Python 标准库）：

1. **新增结构化脚本进度行协议**：`strider.script_metric.json <json>`
   ```json
   {
     "sample": 3,
     "stage": "fetch_detail",
     "stage_status": "running",
     "processed": 420,
     "written": 415,
     "errors": 5,
     "last_progress_at": 1797440000.5,
     "custom": {
       "api_calls": 84,
       "js_sign_failures": 1
     },
     "artifact_reports": [
       {"id": "price_jsonl", "reported_records": 415}
     ]
   }
   ```
   - **字段约束**：
     - 仅 `sample`（单调正整数）为必填，**不再要求 `succeeded` / `failed` / `ready`**；
     - `stage`（安全短标识 `<=48` 字符，如 `env_init` / `session_prepare` / `request` / `parse` / `write` / `finalize` 或自定义阶段名）、`stage_status`（`running | ok | degraded | failed`）；
     - `processed`、`written`、`errors` 为可选非负整数（未上报时保持 `None`，绝不补 `0`）；
     - `custom` 复用现有上限（最多 16 项、非负有限数、拦截敏感键名）；
     - `artifact_reports` 仅记作“脚本自报参考值”，UI 明确标注“脚本自报”并与平台独立验收结果分栏展示。
   - **SDK 接口**：在 `TelemetryEmitter` 新增 `emit_script_metric(...)`（保留现有 `emit_metric(...)` 100% 兼容）；普通脚本亦可按需直接调用已有的 `emit_event(...)`、`TelemetryLogHandler`、`FieldQualityTracker`（字段质量与脱敏异常样本）。

2. **采集与汇总层明确区分四态**：
   - `output.py` 的 `Capture` 解析 `strider.script_metric.json ` 并写入 `RunTelemetrySummary`（`summary.json` 兼容 `schema_version: 2`，新增 `script_metric` 字段）。
   - `run_business_metrics.telemetry_completeness` 约束新增 `'not_instrumented'`：
     - `not_instrumented`：入口声明 `capabilities.telemetry.mode == "none"` 且未采集到任何脚本指标（前端直接显示“未接入业务进度”）；
     - `complete`：接入了指标或 Strider 遥测且无采样缺口；
     - `partial_gaps`：存在背压丢行、超长截断或采样不可用缺口；
     - `unavailable`：声明了 `sdk` 或 Strider 入口，但日志代理/摘要不可达；
     - `legacy_only`：存量 Strider 无 Telemetry v2 的兼容态。
   - 严禁把未上报的 `NULL` 渲染为 `0`；监控卡片与明细统一渲染 `0`（真实上报零值）vs `未接入`（`not_instrumented`）vs `数据缺口/过期`（`partial_gaps`/`stale`）。

### 4.4 能力驱动的操作矩阵与界面裁剪契约

前端不按硬编码类型猜测功能，而是严格消费后端下发的入口/运行 `capabilities` 契约：

| 操作或视图区域 | `AirSpider` | `Spider` | `TaskSpider` | `BatchSpider` | `PythonScript`（无改造） | `PythonScript`（+SDK / 产物） |
|---|---|---|---|---|---|---|
| 暂停调度 / 停止本轮 / 重新执行 | 支持 | 支持 | 支持 | 支持 | **支持** | **支持** |
| 恢复原运行（`recover`） | 本地支持 | 本地支持（声明 `recovery_modes`） | 不支持（仅重跑） | 不支持（仅重跑） | **隐藏**（`checkpoint=none`） | **隐藏**（一期 `none`） |
| 队列 / Outbox 诊断与重投 | 仅内存末次统计 | 支持 | 支持 | 支持 | **隐藏** | **隐藏** |
| 任务源 / 批次监控与 ETA | 隐藏 | 隐藏 | 任务源视图 | 批次视图 | **隐藏** | **隐藏**（仅在有进度样本时显示处理速率） |
| 事务提交证据（`delivery_commit`） | 支持 | 支持 | 支持 | 支持 | **隐藏** | **隐藏** |
| 产物验收面板（`artifact_verdicts`） | 隐藏 | 隐藏 | 隐藏 | 隐藏 | 显示“业务验收：未配置”提示 | **显示独立产物核验明细** |
| 实例日志与退出证明 | 支持 | 支持 | 支持 | 支持 | **支持**（含组件/阶段标签） | **支持**（含组件/阶段/结构化事件） |
| 业务质量与自定义指标 | 支持 | 支持 | 支持 | 支持 | 提示“未接入业务遥测” | **按实际已接入指标与阶段展示** |

#### 新建作业界面（[CreateJob.vue](../frontend/src/components/CreateJob.vue)）增量调整原则
- **保留单页分组折叠结构，不强拆为 6 步重型向导**，减少高频建任务操作路径。
- 选择入口后，顶部自动展示**只读能力摘要条**（运行器类型、已验证环境栈如 `Python + Node.js`、推荐资源规格、验收契约与观测能力提示，例如：“普通 Python 脚本 · 自动提供进程状态与日志 · 未配置独立数据验收与断点恢复”）。
- 按入口能力动态显隐区块：
  - `PythonScript` 自动隐藏“中断恢复方式”与“事务最低新增量”；
  - `script.artifact_check` 显示“产物最低记录数门槛（可选）”；
  - 含 `browser` 环境栈时自动过滤/锁定具备 `browser` 能力标签的资源 Profile。

---

## 5. 影响范围、分阶段实施路线与验收门禁

### 5.1 数据库与跨模块影响清单

- **数据库影响**：
  - **Phase 1（零 DDL / 保持 Alembic `0015`）**：经代码核实，`crawl_run.acceptance_status` 与 `run_business_metrics.acceptance_status` 均为 `VARCHAR(24)` 且无 SQL `CHECK` 约束，`run_business_metrics.spider_kind` 为 `VARCHAR(32)`，可直接容纳 `"NOT_CONFIGURED"` 与 `"PythonScript"`；入口契约摘要存入既有 `snapshot`/`readiness`/`validation` JSON，**无需执行表结构迁移**。
  - **Phase 2（Alembic `0016`）**：扩展 `run_business_metrics` 的 `ck_rbm_completeness` 约束纳入 `'not_instrumented'`，新增可选列 `current_stage VARCHAR(48)`、`script_processed BIGINT`、`script_written BIGINT`、`script_errors BIGINT`（均默认 `NULL`，零破坏性）。
- **受影响后端模块**：
  - 清单与发布：[manifest.py](../backend/src/strider_console/manifest.py)、[publications.py](../backend/src/strider_console/services/publications.py)、[preflight.py](../backend/src/strider_console/adapters/strider/preflight.py)、[readiness.py](../backend/src/strider_console/adapters/strider/readiness.py)
  - 运行器（新增）：`backend/src/strider_console/runners/python_script.py`（及对应 CI 绑定辅助生成脚本/工具）
  - 受理、资源与快照：[triggers.py](../backend/src/strider_console/services/triggers.py)、[resources.py](../backend/src/strider_console/services/resources.py)、[snapshots.py](../backend/src/strider_console/services/snapshots.py)、[jobs.py](../backend/src/strider_console/services/jobs.py)
  - 结算、证据与分发：[settlement.py](../backend/src/strider_console/services/settlement.py)、[delivery.py](../backend/src/strider_console/services/delivery.py)、[evidence.py](../backend/src/strider_console/adapters/strider/evidence.py)、[dispatch.py](../backend/src/strider_console/adapters/strider/dispatch.py)、[alerts.py](../backend/src/strider_console/services/alerts.py)
  - 遥测与详情投影：[telemetry.py](../backend/src/strider_console/telemetry.py)、[output.py](../backend/src/strider_console/adapters/strider/output.py)、[monitoring_rollup.py](../backend/src/strider_console/services/monitoring_rollup.py)、[details.py](../backend/src/strider_console/services/details.py)、[history.py](../backend/src/strider_console/services/history.py)
- **受影响前端模块**：
  - [CreateJob.vue](../frontend/src/components/CreateJob.vue)、[RunDetail.vue](../frontend/src/views/RunDetail.vue)、[RunStateSummary.vue](../frontend/src/components/shared/RunStateSummary.vue)、[DeliveryEvidence.vue](../frontend/src/components/DeliveryEvidence.vue)、[Monitoring.vue](../frontend/src/views/Monitoring.vue)、[runs.ts](../frontend/src/api/runs.ts)、[jobs.ts](../frontend/src/api/jobs.ts)

### 5.2 两阶段交付路线

```mermaid
flowchart LR
    P1["Phase 1: 单仓 MVP（零改造 Python 脚本闭环）"] --> P2["Phase 2: 产物验收 + 轻量 SDK + Node/Browser 运行时与会话引用"]
```

| 阶段 | 核心交付 | 是否依赖升级上游 `strider` |
|---|---|---|
| **Phase 1（单仓 MVP）** | `entries:` / `PythonScript` 清单解析与预检分流、`PythonScriptRunner`（进程组停止、管道排空、退出码映射、`structured_only`/`redacted_lines` 日志投影）、`script.process_exit` 结算适配器、`NOT_CONFIGURED` 验收态、无连接资源锁、前端能力摘要与动态显隐 | **否**（完全基于已锁定 `1.0.0a2+st402.1` 单仓交付） |
| **Phase 2（能力增强）** | `script.artifact_check` 独立产物核验（含防路径逃逸、SHA-256 与格式/条数抽检）、`strider.script_metric.json` 轻量 SDK 与 `not_instrumented` 监控汇总（Alembic `0016`）、`runtime_attestation`（Node/Browser 镜像预检与标签联动）、外部 `session_binding` 引用契约 | **否**（如需 Docker 原地 `recover` 或框架自动打点，另行合流上游 `strider` 发版） |

### 5.3 端到端代表性任务与硬验收门禁

最终验收必须贯通三类代表性任务，且通过以下 **8 条硬门禁**：

| 代表性任务 | 验收覆盖重点 |
|---|---|
| **任务 A：既有 Strider 任务**（如 `BatchSpider`） | 入口发现、事务收据、队列/批次监控、停止与严格交付核验零回归 |
| **任务 B：零改造普通 Python 脚本** | 无需继承框架；受控参数传递、实时日志、真实退出码、超时、重新执行与“业务验收未配置”展示 |
| **任务 C：Python + Node / Browser 混合任务** | `runtime_attestation` 预检、节点标签匹配、辅助进程日志归属、整棵进程树停止回收与独立产物验收 |

**8 条必须通过的验收断言**：
1. 零改造脚本正常退出（`exit_code == 0`），控制状态为 `succeeded`、`exit_status == "VERIFIED"`、`acceptance_status == "NOT_CONFIGURED"`，资源锁正常释放且不触发失败告警。
2. 脚本非零退出或超时，`PythonScriptRunner` 显式抛出带原始退出码（或 `124`）的 `SpiderRuntimeError`，外层准确记录 `control_status == "failed"`、`exit_code != 0` 与 `acceptance_status == "FAILED"`（绝不出现“非零退出却显示成功”）。
3. 向包含子进程（Node helper / 睡眠孙进程）的脚本发送停止后，整棵进程组收到 `SIGTERM` 并在宽限超时后强制 `SIGKILL`，在子进程组完全退出后才完成退出证明与资源释放。
4. 持续高速打印大流量 stdout/stderr（含超长行和模拟凭据文本）时，管道不死锁、内存不增长、敏感凭据与多行异常变量值不泄露至 Journal/Loki/API。
5. 未接入业务指标的普通脚本在运行详情与监控页显示 `not_instrumented`（未接入），相关业务计数保持 `NULL`，绝不显示虚假 `0`。
6. `script.artifact_check` 下，脚本自报“1000 条”但实际文件缺失或记录不足时，独立核验必须判 `FAILED`；路径包含 `..` 或符号链接逃逸时必须拦截失败。
7. 修改作业参数或切换默认部署版本后，已受理运行的 `crawl_run.snapshot`（含 `runner_type`、`runtime_stack`、`settlement`、`artifact_contract`）完全不变。
8. 原有全部回归测试套件（`pytest backend/tests`）、`verify-delivery` 与 `npm --prefix frontend run build` 零回归通过。

---

## 6. 已确认设计决策与 Phase 1 详细实施方案（WP1–WP6）

### 6.1 已确认设计决策

1. **普通脚本默认日志模式（`script.log_mode`）**：默认取 **`structured_only`**，严守 [output.py](../backend/src/strider_console/adapters/strider/output.py) 既有 fail-closed 脱敏基线；需要查看普通 `print`/`logging` 输出的脚本在清单中显式声明 `log_mode: redacted_lines`。
2. **进程完成契约正常退出终态**：在 `crawl_run.acceptance_status` 体系新增第 6 态 **`NOT_CONFIGURED`**（前端文案“未配置”），当 `script.process_exit` 验证 `exit_code == 0` 且无风险时落为 `NOT_CONFIGURED`，与业务验收通过（`PASSED`）及未启动/未开批（`NOT_APPLICABLE`）彻底区分。
3. **分阶段交付边界**：采用两阶段交付——**Phase 1** 聚焦单仓零改造 `PythonScript` + `script.process_exit` 全链路 MVP（不改上游 `strider`、零 Alembic 迁移）；`script.artifact_check` 独立产物核验、`strider.script_metric.json` 无队列 SDK 与 `not_instrumented`（Alembic `0016`）、`runtime_attestation` 强校验及外部 `session_binding` 归入 **Phase 2**。

### 6.2 Phase 1 工作包依赖关系

```mermaid
flowchart LR
    WP1["WP1: 清单入口模型与参数扩展"] --> WP2["WP2: PythonScriptRunner 运行器"]
    WP1 --> WP3["WP3: 预检分流与发布交接"]
    WP2 --> WP3
    WP1 --> WP4["WP4: 多契约结算、无连接锁与 NOT_CONFIGURED"]
    WP3 --> WP4
    WP4 --> WP5["WP5: 重跑、告警、诊断与投影联动"]
    WP5 --> WP6["WP6: 前端能力驱动展示与建作业适配"]
```

### 6.3 WP1：通用入口清单模型与参数扩展

- **目标**：在不破坏存量 `spiders:` 清单的前提下，支持声明 `PythonScript` 入口、`entries:` 列表、`format: date` 受控日期参数与入口能力元数据。
- **涉及文件**：
  - [backend/src/strider_console/manifest.py](../backend/src/strider_console/manifest.py)
  - 新增 `backend/tests/test_manifest_script.py`
- **具体改造**：
  1. 保留 `SUPPORTED_KINDS = ("Spider", "AirSpider", "TaskSpider", "BatchSpider")`，新增 `SCRIPT_KIND = "PythonScript"` 与 `ALL_ENTRY_KINDS`。
  2. 新增不可变数据类 `ScriptSpec`（校验 `path` 与 `module` 互斥；`path` 仅允许安全相对路径且以 `.py` 结尾、禁止 `/` 开头和 `..`；校验 `workdir`、`arg_mode ∈ {"cli_flags", "json_file", "env_only"}`、`timeout_seconds ∈ [10, 86400]`、`grace_period_seconds ∈ [1, 60]` 默认 `3`、`log_mode ∈ {"structured_only", "redacted_lines"}` 默认 `"structured_only"`）与 `EntryCapabilities`（`runtime_stack`、`data_sources`、`transport`、`request_processor`、`session_mode`、`telemetry_mode`、`checkpoint_mode`）。
  3. 扩展 `Spider`（或兼容别名 `Entry`）附加可选 `script: ScriptSpec | None = None`、`capabilities: EntryCapabilities`、`runtime_stack: str = "python"` 与 `runner_type` 只读属性（`"python_script"` / `"strider"`）；`Manifest` 同时提供 `entries` 与兼容属性 `spiders`（均返回全量入口映射），解析顶层 `entries:` 与 `spiders:` 二选一互斥。
  4. `PythonScript` 解析分支：允许 `connections: []`；禁止 `queue: {"scope": "run"}`（可省略或 `{"scope": "none"}`）；要求 `recovery` 省略或 `{"mode": "none"}`；`factory` 禁止出现在清单（由 CI 绑定到 `registry`）；默认 `settlement_adapter = "script.process_exit", settlement_version = "1"`；若 `runtime.stack` 含 `browser`，校验显式声明的 `resource_profile` 须包含 `browser` 节点标签（未声明时默认 `browser-medium`）。
  5. `BoundedString` 支持可选 `format: "date"`，使用 `^\d{4}-\d{2}-\d{2}$` 并经 `datetime.date.fromisoformat()` 验证真实日历日期（拒绝 `2026-02-30`）。
- **验证标准**：存量 `spiders:` 全部测试零回归；覆盖非法路径穿越、混用 `spiders`+`entries`、`PythonScript` 误配队列/恢复、无效日期字符串等拦截用例。

### 6.4 WP2：`PythonScriptRunner` 核心运行器与构建期工厂绑定

- **目标**：交付可被现有 `strider.control.worker_entry` 直接驱动的零改造普通 Python 脚本运行器，完整解决退出码映射、多进程树停止、管道排空与两档日志脱敏。
- **涉及文件**：
  - 新增 `backend/src/strider_console/runners/__init__.py`
  - 新增 `backend/src/strider_console/runners/python_script.py`
  - 新增 `backend/tests/test_python_script_runner.py`
- **具体改造**：
  1. 实现 `PythonScriptRunner`（`state`、`spec`、`run_blocking()`、`stop()`、`close()`）与工厂构造器 `make_script_factory(...)`：返回符合 `(*, run_id, parameters, stop_event)` 签名的可调用对象，构造期零副作用（`state == "created"`，不启子进程、不触碰外部资源）。
  2. 实现参数安全传递（`shell=False`，固定 `sys.executable`）：
     - `cli_flags`：按键排序渲染 `["--<key>", str(val)]`（布尔渲染 `"true"`/`"false"`）；
     - `json_file`：`0700` 临时目录内写 `0400` 只读 `params.json` 并注入 `STRIDER_PARAMS_FILE`，`close()` 清理；
     - `env_only`：注入 `STRIDER_PARAM_<UPPER>`。
     - 构造白名单子进程环境变量，透传 `STRIDER_PROJECT_ID`/`STRIDER_CRAWL_RUN_ID`/`STRIDER_EXECUTION_ID`/`STRIDER_CONTROL_RUN_ID`/`STRIDER_OWNER_EPOCH`/`STRIDER_ENTRY_NAME`，过滤控制面凭据。
  3. 实现进程组级停止与超时回收：`Popen(..., start_new_session=True)`；后台超时监视与线程安全可重入 `stop()` 向整组发送 `os.killpg(pgid, SIGTERM)`，在 `grace_period_seconds` 内轮询等待整组清空，超时升级 `SIGKILL` 并 `wait()` 回收；确认进程组退出后才结束 `run_blocking()`。
  4. 实现严格退出码映射：非零退出抛 `SpiderRuntimeError(f"script_exit:{rc}", exit_code=rc)`；负信号退出映射 `128 + abs(rc)`；超时清理后抛 `SpiderRuntimeError("script_timeout", exit_code=124)`；启动失败抛 `exit_code=127`；`stop_event` 触发时不误抛异常以便 `worker_entry` 记录 `STOPPED`。
  5. 实现双线程并发管道排空（单行上限 `8192B`，防管道写满死锁）与两档日志投影：
     - 直通子进程 `stdout` 中的既有 `strider.event ` / 遥测行；
     - `structured_only`（默认）：仅发射 Runner 生命周期事件与 Python stderr traceback 脱敏帧摘要（相对路径:行号/函数名 + 异常类型，不含局部变量与原始正文）；
     - `redacted_lines`：单行截断 256B + 凭据/高熵片段脱敏 + traceback 折叠为单条 `script.traceback` + 200 行/秒令牌桶限流，按 `component` 标明 `python_stdout`/`python_stderr`/`node`/`browser`。
- **验证标准**：单测直接集成真实 `strider.control.worker_entry._execute_worker_detailed()`，验证正常退出、非零退出、超时 `124`、带孙进程的进程组级停止回收、高吞吐大输出不死锁、凭据文本脱敏与两档 `log_mode` 行为。

### 6.5 WP3：预检分流、发布交接与只读就绪签发

- **目标**：打通外部 CI 交接目录（`artifacts.json`/`targets.json`）与部署就绪探针，使纯脚本项目和 Strider+脚本混合项目都能完成无副作用预检与发布激活。
- **涉及文件**：
  - [backend/src/strider_console/adapters/strider/preflight.py](../backend/src/strider_console/adapters/strider/preflight.py)
  - [backend/src/strider_console/adapters/strider/readiness.py](../backend/src/strider_console/adapters/strider/readiness.py)
  - [backend/src/strider_console/services/publications.py](../backend/src/strider_console/services/publications.py)
  - [backend/src/strider_console/services/releases.py](../backend/src/strider_console/services/releases.py)
  - 新增 `backend/tests/test_script_preflight_publications.py`
- **具体改造**：
  1. `publications.py`：
     - `_artifact()` 校验 `registry` 键集合与 `manifest.entries` 一致（Strider 入口须匹配 `entry.factory`，`PythonScript` 入口须为合法 `module:callable` 绑定标识）。
     - `_target()` 允许当所有入口 `connections` 并集为空时 `bindings == {}`。
     - `checked_deployment()` 按入口类型区分校验：仅当清单含 Strider 入口时校验顶层 `sink_targets` 与 `delivery == ["transactional"] * N`；对 `PythonScript` 入口校验 `checks["entry_contracts"][name]` 与清单声明完全一致，并写入 `readiness["entry_contracts"]`。
  2. `preflight.py`：
     - `_valid_bindings()` 对 `PythonScript` 允许空绑定（有声明连接时按 `mysql`/`redis` 校验）。
     - `inspect_worker()` 检测 `parameters["kind"] == "PythonScript"` 时走 `_observe_script(runner, ...)`：校验对象为 `PythonScriptRunner` 且 `state == "created"`、核验 `runner.spec` 与清单字段一致、核验 `script.path` 位于发布根内且 `realpath` 无符号链接逃逸（或 `importlib.util.find_spec(module)` 存在）、核验 `workdir` 为合法目录，随后调用 `runner.close()` 不启动子进程。
  3. `readiness.py`：`inspect()` 支持 Strider 与 `PythonScript` 混布，汇总 `entry_contracts`；仅在存在 Strider 入口时写入 `pipeline`/`sink_targets`/`delivery`。
  4. `releases.py`：部署创建与 `readiness` 白名单拷贝纳入 `entry_contracts`；默认版本切换时对全部入口复核多契约 `resolve_settlement()`。
- **验证标准**：验证纯脚本、纯 Strider、混合项目三类发布的完整交接与就绪签发；验证路径穿越、脚本缺失、非 `PythonScriptRunner` 伪造工厂、绑定不匹配均在预检/登记阶段被拒绝并返回脱敏原因。

### 6.6 WP4：多契约结算、无连接资源锁与 `NOT_CONFIGURED` 验收闭环

- **目标**：在平台核心结算、资源账本与快照冻结链路引入 `script.process_exit` 适配器与 `NOT_CONFIGURED` 验收态，且确保 Strider 原有事务交付逻辑零降级。
- **涉及文件**：
  - [backend/src/strider_console/services/settlement.py](../backend/src/strider_console/services/settlement.py)
  - [backend/src/strider_console/services/resources.py](../backend/src/strider_console/services/resources.py)
  - [backend/src/strider_console/services/snapshots.py](../backend/src/strider_console/services/snapshots.py)
  - [backend/src/strider_console/services/triggers.py](../backend/src/strider_console/services/triggers.py)
  - [backend/src/strider_console/services/delivery.py](../backend/src/strider_console/services/delivery.py)
  - [backend/src/strider_console/adapters/strider/evidence.py](../backend/src/strider_console/adapters/strider/evidence.py)
  - [backend/src/strider_console/services/evidence.py](../backend/src/strider_console/services/evidence.py)
  - 新增 `backend/tests/test_script_settlement_lifecycle.py`
- **具体改造**：
  1. `settlement.py`：
     - `SettlementAdapter` 增加 `requires_mysql: bool = True`、`requires_run_result: bool = True`；注册内置 `script.process_exit`（`version="1"`, `spider_kinds=("PythonScript",)`, `requires_redis=False`, `requires_mysql=False`, `requires_run_result=False`, `supported_rules=frozenset()`）。
     - `resolve_settlement()` 与 `verify_snapshot_settlement()` 按适配器标记分支：当 `not adapter.requires_mysql` 时跳过 `sink_targets` 与 `delivery == ["transactional"]` 强制检查，校验 `acceptance_rules in (None, {})` 并以稳定摘要冻结 `config_digest`（纳入 `entry_kind`、`log_mode`、`runtime_stack`）。
  2. `resources.py`：`resource_keys()` 允许 `kind == "PythonScript"` 且 `aliases == ()` 时仅申请 `job_slot(job_id)`（远程 Docker 模式按 `profiles` 叠加 `node_slot`）。
  3. `triggers.py`：`verified_entries()` 支持无 `sink_targets` 的 `PythonScript` 入口，核验 `readiness["entry_contracts"][name]` 与清单一致；`registry` 校验与 `manifest.entries` 对齐。
  4. `snapshots.py`：
     - `record_initial_run()` 在快照冻结 `entry_kind`、`runner_type`、`runtime_stack`、`capabilities`、`settlement`；
     - `local_operations` 对 `PythonScript` 设为 `["rerun"]`（不开放队列诊断与原地 `recovery`）；`supports_operation(snapshot, "recover")` 明确排除 `PythonScript`。
  5. `adapters/strider/evidence.py`：`settlement()` 当 `not adapter.requires_redis and not adapter.requires_mysql` 时不访问业务 Redis/MySQL，直接返回 `{"inventory": None, "check": {"tasks": None, "inputs": {}, "failures": [], "gaps": []}, "gaps": []}`。
  6. `services/delivery.py`：
     - `DELIVERY` 扩展纳入 `"not_applicable"`；
     - `assess_observation()` 通过 `verify_snapshot_settlement(snapshot)` 分流：当 `adapter is not None and not adapter.requires_run_result` 时，仅校验回执身份/代次/终态/退出码一致性，不检查 `missing_run_result`、`storage_unobserved` 与队列连续性；满足 `exit_status == "VERIFIED"`、`evidence_status == "CONFIRMED"`、`control_status == "succeeded"`、`exit_code == 0` 且无风险时返回 `acceptance_status = "NOT_CONFIGURED"`、`delivery_status = "not_applicable"`、`unsettled = []`；非零退出或 `failed`/`stopped` 返回 `FAILED`、`unsettled = []`；未核实或回执冲突返回 `UNKNOWN` 且保留锁转人工核对。
- **验证标准**：完整覆盖四类终态矩阵（`NOT_APPLICABLE` / `NOT_CONFIGURED` / `FAILED` / `UNKNOWN`）的资源锁释放与人工核对流转，并确认 Strider 事务验收全量单测零回归。

### 6.7 WP5：控制面周边联动（重跑、自动恢复、告警、诊断与投影）

- **目标**：消除控制面周边服务对“仅有 4 类 Spider + 必有 `sink_targets`/Redis + 仅 5 种验收态”的隐式假设，打通触发、重叠、重跑、自动恢复与告警闭环。
- **涉及文件**：
  - [backend/src/strider_console/dispatcher/recovery.py](../backend/src/strider_console/dispatcher/recovery.py)
  - [backend/src/strider_console/dispatcher/auto_recovery.py](../backend/src/strider_console/dispatcher/auto_recovery.py)
  - [backend/src/strider_console/services/alerts.py](../backend/src/strider_console/services/alerts.py)
  - [backend/src/strider_console/api/diagnostics.py](../backend/src/strider_console/api/diagnostics.py)
  - [backend/src/strider_console/services/jobs.py](../backend/src/strider_console/services/jobs.py)
  - [backend/src/strider_console/services/schedules.py](../backend/src/strider_console/services/schedules.py)
  - [backend/src/strider_console/services/history.py](../backend/src/strider_console/services/history.py)
  - [backend/src/strider_console/services/details.py](../backend/src/strider_console/services/details.py)
  - [backend/src/strider_console/services/monitoring_rollup.py](../backend/src/strider_console/services/monitoring_rollup.py)
  - 新增 `backend/tests/test_script_control_plane_integration.py`
- **具体改造**：
  1. `dispatcher/recovery.py`：`_validate_business_facts(..., fresh=True)` 通过 `verify_snapshot_settlement(snapshot)` 判断：当 `not adapter.requires_mysql and not adapter.requires_redis and fresh` 时直接放行（不校验 `sink_targets` 与 Redis 队列），确保手动“重新执行”与自动恢复 `rerun_only` 畅通；非 `fresh`（原地 `recover`）保持拦截。
  2. `services/alerts.py`：`_verdicts()` 更新为 `if acceptance in ("FAILED", "UNKNOWN", "PASSED", "NOT_CONFIGURED"): verdicts["delivery_abnormal"] = acceptance in ("FAILED", "UNKNOWN")`，确保 `NOT_CONFIGURED` 既不触发异常告警，也能在故障恢复后正确清除先前的 `delivery_abnormal`。
  3. `api/diagnostics.py`：对 `snapshot.get("spider_kind") == "PythonScript"` 直接拒绝框架队列/事件/不确定写入诊断请求并返回明确 `409` 错误码。
  4. `services/history.py`：`summary()` 将 `PythonScript` 的 `queue_backend` 修正为 `"none"`（不再落入 `else "redis"`），并投影 `runner_type`；`page()` 验收筛选白名单纳入 `"NOT_CONFIGURED"`。
  5. `services/jobs.py` / `services/schedules.py`：`_creation()` 为每个入口返回 `runner_type`、`runtime_stack`、`settlement_adapter`、`capabilities` 与 `sink_ids`；建作业校验对 `PythonScript` 禁止非 `"none"` 的 `recovery_mode`、禁止 `recover_only` 自动恢复策略、校验 `acceptance_rules == {}`。
  6. `services/details.py` & `services/monitoring_rollup.py`：详情接口透出 `runner_type`、`runtime_stack`、`settlement_adapter`、`capabilities`；无指标的 `PythonScript` 在汇总表中保持请求/产出列为 `NULL`（绝不补 `0`），`eta_status = "not_applicable"`。
- **验证标准**：集成测试覆盖手动触发、计划触发、`SKIP`/`COALESCE_ONE`/`REPLACE` 重叠、停止、重新执行、自动恢复 `rerun_only`、失败告警触发与 `NOT_CONFIGURED` 恢复消警、以及 `history`/`details` API 响应校验。

### 6.8 WP6：前端能力驱动展示与新建作业适配

- **目标**：在保持现有单页精简交互的前提下，按入口与运行的 `capabilities` 动态裁剪配置与详情视图，清晰呈现 `NOT_CONFIGURED` 状态。
- **涉及文件**：
  - [frontend/src/api/jobs.ts](../frontend/src/api/jobs.ts)、[frontend/src/api/runs.ts](../frontend/src/api/runs.ts)
  - [frontend/src/components/CreateJob.vue](../frontend/src/components/CreateJob.vue)、[frontend/src/components/shared/ParameterFields.vue](../frontend/src/components/shared/ParameterFields.vue)、[frontend/src/utils/params.ts](../frontend/src/utils/params.ts)
  - [frontend/src/components/shared/RunStateSummary.vue](../frontend/src/components/shared/RunStateSummary.vue)、[frontend/src/components/DeliveryEvidence.vue](../frontend/src/components/DeliveryEvidence.vue)
  - [frontend/src/views/RunDetail.vue](../frontend/src/views/RunDetail.vue)、[frontend/src/views/Runs.vue](../frontend/src/views/Runs.vue)、[frontend/src/views/Jobs.vue](../frontend/src/views/Jobs.vue)、[frontend/src/views/Overview.vue](../frontend/src/views/Overview.vue)、[frontend/src/views/Monitoring.vue](../frontend/src/views/Monitoring.vue)、[frontend/src/views/runs.css](../frontend/src/views/runs.css)
- **具体改造**：
  1. `api/runs.ts` & `api/jobs.ts`：`Verdict` 扩展 `'NOT_CONFIGURED'`（文案 `'未配置'`），`delivery` 映射新增 `not_applicable: '不适用'`；补齐 `runner_type`、`runtime_stack`、`settlement_adapter`、`capabilities` 类型定义。
  2. `CreateJob.vue` & `ParameterFields.vue`：
     - 选定入口后展示只读能力摘要提示（例如“普通 Python 脚本 · 自动提供进程状态与日志 · 未配置独立数据验收与断点恢复”）；
     - `PythonScript` 自动隐藏“中断恢复方式”与事务“最低新增量”，自动恢复策略仅开放 `rerun_only`；
     - `format: 'date'` 字符串参数渲染 `YYYY-MM-DD` 提示并在前端执行日历日期校验。
  3. `RunStateSummary.vue`、`DeliveryEvidence.vue`、`RunDetail.vue`：
     - 三轴状态条中，当 `settlement_adapter === 'script.process_exit'` 时，第二轴展示“不适用（进程完成契约）”，第三轴展示“未配置（退出码 0）”或“未通过 / 待核对”，不再显示误导性的“交付读数未知”；
     - `DeliveryEvidence.vue` 对 `script.process_exit` 不显示事务 `EvidenceTable` 与“未取得同代 RunResult”提示，改为展示进程完成契约与退出证明说明；
     - `RunDetail.vue` 按 `local_operations` 仅暴露可用操作（普通脚本仅开放“重新执行”，隐藏框架队列诊断）。
  4. `Runs.vue`、`Monitoring.vue`、`runs.css`：筛选下拉纳入 `NOT_CONFIGURED`；为 `[data-state="NOT_CONFIGURED"]` 与 `[data-state="not_applicable"]` 配置中性色标签；异常过滤仅计入 `FAILED`/`UNKNOWN`。
- **验证标准**：`npm --prefix frontend run build` 零 TypeScript / Vite 错误；手工或单测核对 `PythonScript` 与 Strider 两种作业创建与运行详情渲染符合预期。

### 6.9 Phase 1 交付验收门禁

1. `PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -v` 全量通过（含 WP1–WP5 全部新增专项测试与存量回归测试）；
2. `.venv/bin/python scripts/verify-delivery --installed --require-exact-version` 通过（Alembic 保持 `0015`、`release-manifest.json` 校验一致）；
3. `npm --prefix frontend run build` 零错误通过；
4. 独立安全与并发复核：验证路径穿越防逃逸、子进程凭据环境过滤、`structured_only`/`redacted_lines` 脱敏边界、进程组整树清理、以及既有 Strider 事务交付与资源锁零回归。

---

## 7. Phase 3 增量交付契约（Track A / Track B / Track C，Alembic `0017`）

### 7.1 Track A（WP14–WP17）：产物目录 GC、生产编排与 CI 模板体系
- `artifact_verifier.prune_artifact_directories()` 引入目录共享/排他锁、`min_grace_seconds`、fail-closed `active_checker` 与 `.gc-deleting-*` 原子墓碑，接入 `NodeAgent.prune_artifacts()` 与低基数 Prometheus 指标（`strider_artifact_storage_*`、`strider_artifact_pruned_*`、`strider_session_claims_held`）。
- 补齐生产 Compose、可选 Parquet 镜像参数（`ARG INSTALL_PARQUET=0`）、Alertmanager 规则与 `./scripts/build-script-release` CI 打包脚手架。

### 7.2 Track B（WP18–WP21）：Node.js Helper 轻协议、会话作用域与阶段异常诊断
- 新增 `runners/node_helper.py` + `runners/node_helper_host.mjs`（NDJSON 有界帧、单调用超时与整树回收、严格 Node 环境变量白名单与脱敏限流）。
- 新增 `runners/session_client.py`（进程外单刷新者 + CAS 版本锁 + `flag_manual_intervention` 人工风控闸门）并扩展 `session_slot` 支持 `project_env` / `deployment` / `job` 三类作用域。
- `services/monitoring.py` 新增脚本阶段级异常识别（`session_manual_intervention_required`、`session_refresh_failed`、`node_helper_errors`、`silent_zero_write`、`script_stage_errors`）并贯通监控大盘与异常下钻页。

### 7.3 Track C（WP22–WP27，Alembic `0017`）：受控样本试运行与 Opt-in 脚本检查点
- **受控样本试运行（`POST /api/v1/jobs/<job_id>/dry-run`）**：
  - 锚定既有 `Job`（权限 `run.dry_run` 与 `run.start` 同级，`trigger_record.source = "dry_run"`），强制 `allow_queue=False, allow_replace=False`，绝不进入等待槽或替换运行中的正式任务。
  - 五重隔离：`run_business_metrics.is_dry_run` 默认排除于监控 KPI / SLA / 字段趋势与健康基线对比；`services/alerts.py` 清空 `alert_due_at` 不写告警；`auto_recovery` 与 `snapshots.py` 跳过自动恢复与 `recover`；`services/jobs.py` 独立展示 `last_dry_run`；通过控制 Redis 绑定 `request_digest` 的运行指令下发 `STRIDER_DRY_RUN=1` 及仅允许收紧的 `STRIDER_DRY_RUN_TIMEOUT_SECONDS`。
- **Opt-in 脚本检查点（`capabilities.checkpoint.mode: "file_cursor"`）**：
  - `manifest.py` 允许 `PythonScript` 声明 `checkpoint: {mode: file_cursor, max_bytes: 1024..262144, format: json}`，在 Local 与 Docker 双后端同时放行 `recovery_mode = "file_cursor"`（不依赖上游 `strider` 的本地 `RunContext`）。
  - 权威状态落盘至 MySQL `run_checkpoint` 表（零凭据强校验：拒收敏感键名/值特征并标记 `INVALID / checkpoint_contains_secret`；深度 ≤ 8、节点 ≤ 256、有界字节上限），节点代理提供 Bearer 鉴权只读端点 `POST /internal/checkpoints/read`，Docker 模式挂载只读输入目录 `:ro`（`STRIDER_CHECKPOINT_IN`）与可写输出目录 `:rw`（`STRIDER_CHECKPOINT_OUT`）。
  - 恢复引擎（`dispatcher/recovery.py` 与 `dispatcher/auto_recovery.py`）支持跨节点漂移分配、缺失时回溯同运行最近有效 `COMMITTED` 游标、前序 `INVALID` 时 fail-closed 阻断，并同步扩展可运行模板 `examples/python-checkpoint-script/` 与 `./scripts/verify-mysql-migrations`（`0016 <-> 0017`）。

### 7.4 Track D（WP28–WP32，保持 Alembic `0017` 零 DDL）：生产运维闭环与端到端门禁
- **WP28 · Strider Runtime V2 自动遥测适配器（`telemetry_strider.py`）**：提供 `attach_runtime_telemetry(worker, ...)` 原地挂载方案（构造期零线程、零 I/O，保留原始类型身份以兼容 `preflight.py`），自动周期采样 `RuntimeExecutor.stats()`、串联 `RuntimeContext.hook_event_sink` 汇总解析器耗时/P95/解析错误/重试、支持叠加 `FieldQualityTracker` 自动冲刷与异常事件限流。
- **WP29 · 分布式 Redis CAS 会话存储与 Playwright 桥接**：在 `runners/session_client.py` 新增 `RedisCasSessionStore`（基于 Hash Tag `{ref}` 原子 Lua 脚本实现多节点单刷新者租约、版本号 CAS 与人工风控围栏，支持可选信封加密且绝不触碰 Console MySQL / 控制 Redis）；新增 `runners/browser_session.py` 按清单 `restore_strategy`（`none` / `cookies_only` / `storage_state` / `cookie_and_storage` / `custom`）恢复 Playwright 上下文、严格同源 `sessionStorage` 与 `context.request` 共用 Cookie 链路。
- **WP30 · 脚本阶段异常主动告警闭环**：将 `session_manual_intervention_required`（critical）、`node_helper_errors`（warning）与仅在 `VERIFIED` 成功终态判定的 `silent_zero_write`（warning）接入 `services/alerts.py` v2 状态机与 Alertmanager 低基数路由，随 `monitoring_rollup.rollup_runs()` 在独立短事务内自动触发与消警，严格隔离 `dry_run`。
- **WP31 · 受控产物脱敏预览与审计下载**：新增 RBAC 权限 `artifact.read`（全角色可预览脱敏样例）与 `artifact.download`（仅 `operator` 及测试环境 `developer`），打通 `NodeLogProxyServer`（`/internal/artifacts/{preview,download}`）、Console API（`GET /api/v1/runs/<id>/artifacts/<artifact_id>/{preview,download}`，含 `audit_log` 强审计与下载期 SHA-256 防篡改复核 `409 artifact_digest_mismatch`）与前端 `DeliveryEvidence.vue`。
- **WP32 · 三类代表任务 E2E 门禁与上游发版对齐**：新增 `./scripts/verify-e2e-live`（默认 `--mode local-smoke` 贯通交付校验、迁移 DDL、Strider V2 自动遥测、零改造脚本、检查点续跑与产物预览下载，并支持叠加 `--mysql-url` / `--redis-url` 实机核验）。上游 `strider` 正式制品发布对齐（将 `release-manifest.json` 的 `published: false` 升级为可复现公开/内网 wheel 发布包）及未来如需开放 Strider 原生爬虫的 Docker 原地 `RunContext` 恢复，单列独立上游里程碑推进，不阻塞 Console 生产投产。
