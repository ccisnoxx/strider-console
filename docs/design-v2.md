# Strider Console 技术设计 V2

**2026-12-13 · 设计基线**　适用内部团队、可信爬虫项目、单台 Linux 主机。对照 [Strider 1.0.0a2 / 7bd66bc][base]。下文的 Console 接口、清单和标为“新增”的框架能力都是实现要求，运行验收见[验收手册](acceptance.md)。

**首个用户故事**：值班人员看到昨天的商品目录采集产量下降，能查明实际使用的发布版、哪些步骤完成了、业务库中缺了哪几条数据，并知道现在能否安全地再次运行。

| 要做的决定 | 对应章节 |
| --- | --- |
| 哪个进程、哪个仓库拥有状态 | [架构](#1-架构) · [数据模型](#2-数据模型) |
| 哪个版本、哪些资源可以运行 | [接入与部署](#3-接入与部署) |
| 何时启动、停止，超时后怎么办 | [派发与取消](#4-派发与取消) · [状态与证据](#5-状态与证据) |
| 是否真正完成，能否重跑 | [交付与验收](#6-交付与验收) · [恢复与切换](#8-恢复与切换) |
| 管理端如何调用 | [管理接口](#7-管理接口) |

## 1. 架构

Console 决定何时运行哪个发布版，Strider Control 管进程，Runtime 管采集和结算。Console 停机时，已启动的 Worker 仍由独立 Supervisor 监管。平台恢复后先核对未决运行，再处理到期计划。

```mermaid
flowchart TB
    UI["Console Web"] --> API["Console API"]
    API --> DB[("平台 MySQL")]
    DB -->|读取待办| ENGINE["后台进程"]
    ENGINE --> AD["Strider Adapter"]
    AD --> RS["RunService"]
    RS --> CR[("控制 Redis")]
    CR --> SUP["WorkerSupervisor"]
    SUP --> W["Worker 子进程"]
    W --> RT["Runtime V2"]
    RT --> Q[("队列与事件")]
    RT --> T[("任务与批次")]
    RT --> S[("业务数据与收据")]
    W -.-> OBS["实例日志与遥测"]
    API -.->|按实例读取| OBS
    CI["外部 CI"] --> IMG[("不可变发布镜像")]
    IMG --> SUP
```

| 单元 | 决定与约束 |
| --- | --- |
| Web | Vue 3、TypeScript、Element Plus；有趋势数据再引入 ECharts。浏览器只访问 Console API。 |
| API | Flask、SQLAlchemy、Alembic、MySQL 8。校验项目和环境权限，事务内保存用户意图，不加载业务代码。 |
| 后台进程 | 与 API 共用 Python 包，独立启动。计划计算、派发、对账是三个职责，首版共用一个进程。通过适配器直接调用公开的 RunService，只有一条控制写入路径。 |
| 执行环境 | 外部 CI 构建，Compose 按发布修订运行 Supervisor；首版每个实例一个本地子进程。控制 Redis 与业务资源分别授权，不让 Web 进程操作 Docker。 |

**权威数据**：平台 MySQL 决定计划、意图、资源占用和业务验收；控制 Redis 决定 Run、命令、Owner 和激活阶段；任务源、批次协调器、业务库及收据决定各自的业务事实。Console 保存观察到的证据，不直接改框架 Redis Key、任务行或结算结果。平台派发 Outbox 与框架业务事件 Outbox 相互独立。

首版不自建 CI、通用脚本平台、微服务、独立 Agent 或第二套请求队列。Docker Compose 编排 Supervisor 与“一次运行创建一个 Docker 容器”是不同能力，后者属于 P4。

## 2. 数据模型

```mermaid
erDiagram
    PROJECT ||--o{ RELEASE : builds
    RELEASE ||--o{ DEPLOYMENT : deploys
    PROJECT ||--o{ JOB : defines
    DEPLOYMENT ||--o{ JOB : serves
    JOB ||--o| SCHEDULE : schedules
    JOB ||--o{ TRIGGER_RECORD : receives
    TRIGGER_RECORD ||--o| CRAWL_RUN : creates
    CRAWL_RUN ||--o{ EXECUTION : attempts
    EXECUTION ||--o{ DISPATCH_OUTBOX : requests
    CRAWL_RUN |o--o{ RESOURCE_CLAIM : holds
    CRAWL_RUN ||--o{ RUN_EVENT : records
    CRAWL_RUN ||--o{ DELIVERY_SUMMARY : delivers
```

### 身份与版本

| 标识 | 含义 | 何时变化 |
| --- | --- | --- |
| `trigger_id` | 一次触发决定，跳过也保留 | 新触发；同一请求重放不变 |
| `crawl_run_id` | 一轮业务采集，管理 API 中的 Run ID | 独立重跑换新；恢复沿用 |
| `runtime_run_id` | 队列、任务和收据使用的业务身份 | 与逻辑运行绑定，最长 64 字符，恢复沿用 |
| `execution_id` | 一个执行尝试 | 恢复、更换执行实例时换新 |
| `control_run_id` | Strider 可独立启停的 Run | 每个执行尝试一个；派发重试不变 |
| `owner_epoch` | 控制层给同一 Run 分配的所有权代次 | 由 Strider 接管时推进，不能当作平台的尝试号 |

首次单实例运行可令两个框架 ID 同为 `run_<uuid>`，分列保存。多副本和恢复必须通过可信上下文传递不同身份，不能从用户参数取值。一次触发最多产生一个逻辑运行；跳过、阻塞不创建空 Run。仅派发重试不增加执行尝试。

### 表与约束

所有时间以 UTC 保存，保留计划时区。标识列精确比较，不能把大小写不同的 ID 合并。唯一性靠数据库约束，不靠先查询。以下是逻辑合同，按任务逐步建表。

| 表 | 不变量和主要字段 |
| --- | --- |
| `project`、`member` | 仓库和项目身份；项目、用户、环境范围内的角色绑定唯一。连接只存引用。 |
| `release` | 项目、完整 Git SHA、镜像 digest、依赖锁、清单、注册表、框架版本及验证结果。内容不可变，同一提交重新构建可以是不同发布版。 |
| `deployment` | 每行一个不可变修订；环境、池、发布、控制存储引用及 namespace、配置修订、连接绑定、就绪证据。切换默认版本不改历史行。 |
| `deployment_default` | 项目、环境唯一的默认部署指针和修订号；切换时校验预期修订，与跟随原默认的作业一起提交。 |
| `job`、`schedule` | 入口、部署修订、参数、互斥与验收规则、修订号；计划保存时区、Cron、下一次 UTC 时刻、最近触发 ID、补跑窗口。首版每作业至多一条有效计划，按启用状态和到期时间索引。 |
| `trigger_record` | 唯一 `(job_id, trigger_key)`；来源、调用方、原请求摘要、计划时间、决定、阻塞方、原因、原响应。 |
| `crawl_run` | 触发 ID 和 Runtime ID 各自唯一；冻结执行快照、验收规则、恢复策略、父运行、验收结论。按快照项目、环境、受理时间和运行 ID 索引历史。 |
| `execution` | 控制 ID 全局唯一；运行内 `(role, slot, attempt)` 唯一；固定控制路由、目标状态、原始状态、激活阶段、代次、退出与证据状态、最后成功观测时间和后续核对失败时间。 |
| `dispatch_outbox` | 唯一 `(execution_id, action)`；动作、摘要、领取代次、租约、派发阶段、重试时间、确认结果。按阶段和到期时间索引。 |
| `resource_claim` | 每个规范资源一行当前占用，资源键唯一；持有运行、单调占用代次、保留原因。释放时按运行和代次条件更新，历史写入事件。 |
| `run_event` | 追加记录逻辑运行、可选执行实例、来源、代次、事件键、发生及观察时间、脱敏载荷。重复事件去重，矛盾内容另记冲突；首版兼作执行证据表。 |
| `delivery_commit` | 唯一 `(crawl_run_id, sink_id, commit_id)`；保留首次采信的提交事实，冲突读数随摘要修订另存。 |
| `delivery_summary` | 逻辑运行、目标端、统计范围和修订；保留统计来源、可空计数、歧义及覆盖范围。重复采样不累加，修订保留依据。 |
| `diagnostic_operation` | 单次诊断或处置，关联原运行、发起人、操作类型和诊断凭据。处置按同一对象版本唯一发送，未确认不重试。 |
| `audit_log` | 谁在什么项目、环境、时间，对哪个对象做了什么，理由、决定和结果；包括拒绝和人工核对。 |

运行列表和趋势从 MySQL 分页；对账器按未决执行 ID 定点查询，不能用控制 Redis 做历史报表。[按状态列举运行][list] 会先读该状态的集合再分页。

## 3. 接入与部署

### 项目声明

V2 是**设计文档版本**。首次项目协议仍为 `strider.console/v1`，由 Console 校验，框架无需解析 YAML。以下是 P1 的完整最小样例，入口仅供受信任的镜像内工厂加载。

```yaml
apiVersion: strider.console/v1
project: catalog
framework:
  name: strider
  version: "1.0.0a2"
spiders:
  - name: catalog_list
    kind: Spider
    factory: catalog.workers:build_list
    execution:
      mode: oneshot
      replicas: 1
    queue:
      scope: run
    recovery:
      mode: none
    connections: [catalog_redis, catalog_mysql]
    parameters:
      type: object
      additionalProperties: false
      properties:
        threads: {type: integer, minimum: 1, maximum: 16, default: 4}
```

- 发布时安全解析，拒绝重复键、未知版本、重复入口和未支持字段。P1 只接收上述对象及有界整数参数子集；缺省值由服务端显式填入，布尔值不得冒充整数。用户不能覆盖身份、执行路由、凭据或导入路径。上例固定旧基线，仅用于 G1a；G1b 重建并固定含新合同的实际框架版本。
- [工厂][worker] 接收关键字 `run_id, parameters, stop_event`，返回尚未启动的 V2 对象；首次运行显式传入原 ID，保持严格校验。示例队列 `catalog_list:<runtime_run_id>`；Worker 负责运行、停止及结果提取。保留项目原有本地启动入口。
- 清单是声明，能力以验证结果为准。隔离构建时验证入口；部署时在**同一子进程启动方式**下检查镜像、注册表、Python、Strider、连接别名、最终队列、Outbox、Pipeline 和收据能力。未通过不得就绪。检查结果只留非敏感标识、修订和能力。默认 [Worker 环境白名单][env] 不包含业务连接变量；按绑定显式注入，不能继承全部环境或静默回退本机。

**G1a 实现边界**：[样本工厂](../examples/catalog-crawler/catalog/workers.py)把真实 Spider 交给框架的 `LegacySpiderAdapter`，返回未启动的 V2 适配器。[预检](../backend/src/strider_console/adapters/strider/preflight.py)以同一 Python、`worker_entry` 和环境白名单调用检查入口，构造后读取实际队列与事务写入端，再关闭，绝不启动采集。这里的检查 ID 独立于随后由旧控制层分配的运行 ID；[控制用例](c1.md#sc-103)另外核对真实激活后的工厂身份、队列与写入。G1a 挂载工作区样本，不授予不可变发布版就绪资格。

**P2 双入口**：[SC-207](sc207.md#运行与接入) 用同一份[清单](../examples/catalog-crawler/strider-g2.yaml)登记 `catalog_list` 和 `catalog_air`。分别核验真实解析器、队列、事件后端、所需连接和同库事务目标。两者都占用相同的 MySQL 表，只有 Spider 占用业务 Redis 的队列及事件空间。受理时冻结已验证的类型、连接及恢复策略。

### 版本与资源路由

同一 ST-402 制品可以由本地 Supervisor 或 Docker 节点执行。只有受信部署计划显式指定 `backend: local` 时才走本地，不能同时声明协作或登记节点。省略时仍要求节点预检和配额。派发时比对实际路由与冻结快照；失联不能改投本地。

运行详情的 `local_operations` 取自冻结的部署能力：本地任务表预检通过才开放诊断，恢复入口及目标端预检通过才开放接续与重跑。保留 ST-301、ST-302 历史快照的原有能力。浏览器按此显示入口；服务端独立执行对象授权、能力和现场检查。

1. 外部 CI 从固定提交测试并构建镜像。Console 登记不可变发布版，不在每次执行前拉取分支。
2. 按环境、项目、发布修订和执行池划分控制 namespace。同一空间只允许相同注册表和兼容执行配置的 Supervisor；登记心跳、容量、镜像及配置修订。就绪失效时暂停新增派发，已在途运行继续按原路由对账。
3. 将连接别名解析成部署维护的稳定资源 ID。Redis 锁定位到实例、DB、实际队列和事件空间；任务源定位到实例、库、表或 Redis 源；批次还包含协调表和批次名。同一目标的两个别名必须映射到同一资源。控制 namespace 不代替业务锁。
4. [旧适配器][legacy] 会把显式 `redis_key` 或项目 `REDIS_KEY` 转为 queue_id；[Runtime][namespace] 再按显式 ID、worker group、默认按运行隔离的顺序解析。注入自定义队列时必须验证实际后端。无法证明隔离则拒绝并发；不关闭 `strict_run_id`，否则会掩盖归属错误。[跨运行错领可进入死信][strict]。

[SC-401 节点池](sc401.md)把计算配额放在项目、环境、池和节点下，同池部署共享。手动与计划触发在受理事务内按固定顺序锁定节点，选取预检、心跳和容量匹配且未停收的节点，冻结节点子 namespace 并取得有代次的计算槽。进入 `SENDING` 前再与停收串行核对。停收先提交则暂停未发送的 START；发送边界先提交则按原路由核对，不能改投另一节点。心跳超时只影响新增派发，不能清除占用。

## 4. 派发与取消

### 两层去重

**调用方 → Console**：手动触发键包含来源、已认证调用方和 `Idempotency-Key`，计划触发键包含来源、计划 ID 和计划 UTC 时刻。先鉴权，再核对原始调用内容；同键同内容返回原决定，同键不同内容返回 409。重放不读取最新默认值重新计算旧请求。跳过的决定也可重放。

**Console → Strider**：首次受理时冻结部署修订、控制存储与 namespace、入口、实际参数、发布和注册表摘要、配置与连接修订、运行身份、资源键、验收规则。派发摘要对这个不可变快照的规范表示计算，排除调用时间、租约等可变字段。P1 采用键排序、UTF-8、无多余空白的 JSON，数组顺序保留，不含浮点参数或秘密。两层摘要用途不同。

同一 MySQL 事务锁定计划（如有）和作业，按资源键固定顺序取得全部占用。计划重叠记 `SKIPPED`，无法取得所需资源或部署未就绪记 `BLOCKED`，不保留部分占用；选中则写触发、运行、执行、START 意图。计划同时推进下一时刻。事务内不调用控制层；触发唯一键冲突读取胜出决定。

### 创建合同与不明结果

[现有 create_run][create] 会生成新 UUID；[Redis 原子脚本][lua] 只处理其命名空间内的唯一性、限额和命令。G1a 仅验证单次调用，不在产品中提供自动退回旧接口的路径。

**Strider 新增** `create_run_once(run_id, spider_name, parameters, request_digest)`，只供可信派发器使用。保持原接口和已有记录兼容。复用白名单、参数校验和同客户端、同 namespace 的标准 Redis 原子路径。首次创建持久化不可变摘要；命中已有 ID 先核对入口、参数和摘要，一致则返回原记录（包括终态），不重复计配额或发命令；不一致拒绝。旧记录缺摘要、命令去重痕迹与 Run 不匹配或无法保证原子性时明确报不可确认，不伪造新成功。

```mermaid
sequenceDiagram
    participant D as 派发器
    participant M as 平台 MySQL
    participant S as Strider 控制层
    D->>M: 按代次领取 START
    D->>M: 仅当目标仍为 RUN，提交 SENDING
    D->>S: 固定路由、ID、摘要创建
    alt 已有明确结果
        S-->>D: 原记录或新记录
        D->>M: 核对身份后保存确认
    else 超时或进程崩溃
        D->>S: 对账器按原路由和 ID 查询
        D->>M: 匹配则确认，否则保留待核对
    end
    opt 目标已改为 STOP 且创建已确认
        D->>S: 对原控制 ID 请求停止
    end
```

| START 阶段 | 崩溃恢复与取消规则 |
| --- | --- |
| `PENDING / CLAIMED` | 未越过发送边界。租约到期可重新领取；取消事务可作废领取代次。旧领取者必须先按代次、目标状态和租约条件提交 `SENDING`，失败则禁止调用。 |
| `SENDING / UNKNOWN` | 可能已发出。即使只是写完 SENDING 就崩溃，也不能按普通租约过期回到待发。按原 ID 核对；查无记录、历史缺失或路由不可用时保留资源并告警。 |
| `CONFIRMED` | 原记录与快照匹配；转入运行对账。明确冲突转人工核对，不能覆盖原记录。 |
| `CANCELLED / REJECTED` | 仅用于已证明未发送的取消或明确无创建副作用的拒绝；记录依据后释放相应占用。 |

仅在确认请求未发出或收到明确的无副作用暂时拒绝时，才按原身份重试。G1b 不自动重发未知结果。控制记录保留期须覆盖最大对账窗口，命令去重时间不是运行历史保留时间。超过窗口不复用旧 ID。人工解除不明占用也必须确认旧派发者已隔离、没有延迟创建或活跃执行且业务资源满足释放条件；缺项仍阻塞。

### 停止

停止先提交 `desired_state=STOP`，对每个可能活跃的执行保存唯一 STOP 意图；重复提交不增加意图。取消与进入 SENDING 竞争同一行，只有一方能先成功。已在途时继续查原 ID，一旦出现就调用 [stop_run][stop]。404 不能否定迟到创建，202 不代表退出。终态先到则保留实际结果。发送 STOP 失败后核对状态，仍可停才向原实例重试。

在途取消保证持续追停，不能保证请求已越过发送边界后业务代码一定不会运行。部署验收用慢写测定停止预算：容器宽限期须覆盖 Supervisor 完整退出，Supervisor 的宽限期须覆盖 Runtime 排空、事件处理和回执。不能直接沿用 [Supervisor 的 5 秒][grace] 与 [Runtime 的 10 秒][drain] 默认值组合。

### 时间调度（P2）

首版手动和五段 Cron，默认 `SKIP`，同一作业不重叠，跨作业另查资源冲突。固定 IANA 时区，预览和实际调度共用同一算法；当地不存在的时间跳过，重复的当地时刻只触发第一次。以数据库时间判断到期。重启只补窗口内最近一次（默认 30 分钟），其余记录跳过原因；暂停期间不补。修改计划用修订号防覆盖，只重算未形成决定的触发。已受理运行继续使用原快照。暂不开放 QUEUE、REPLACE、PARALLEL。

## 5. 状态与证据

| 维度 | 值与解释 |
| --- | --- |
| 触发决定 | `ACCEPTED / SKIPPED / BLOCKED`，记录为什么触发或没触发；已受理后取消不改写历史决定。 |
| 目标状态 | `RUN / STOP`，由 Console 决定。 |
| 控制状态 | 未创建为空；原样保留 queued、running、stopping、succeeded、failed、stopped。 |
| 退出确认 | `PENDING / VERIFIED / UNVERIFIED / NOT_STARTED`；仅当已证明未产生子进程且不会迟到启动时判 NOT_STARTED。 |
| 证据归档 | `PENDING / CONFIRMED / INCOMPLETE / CONFLICT`；确认的是证据充分，失败也可以证据充分。 |
| 框架交付与业务验收 | 分别保存 Runtime 原值与平台规则结果，见[交付与验收](#6-交付与验收)。 |

**启动时间线**：平台受理 → 控制排队 → 领取 → 激活登记 → Worker 心跳 → Runtime 开始 → 排空 → 终态回执 → 退出核实。只显示已观察到的阶段。[领取时已有 running 和 started_at][claim]，[激活登记早于发送 ACTIVATE][activate]，心跳也可能早于工厂执行。不能据此推断已开始采集。缺少 Runtime 事件时其耗时留空。

**对账**：内部适配器读取包含 owner_epoch、activation_stage、launch_pending、termination_unverified 的[管理视图][views]，对用户重新裁剪。每实例串行应用观察；旧代只入历史，同代幂等合并，冲突保留两份证据。只凭观察时间不能推翻较强证据。控制终态不关闭缺证据的对账：同代[迟到回执][late]可以补充交付信息，不能把原失败静默改为成功。超出保留窗口转人工核对，未解决的占用不自动过期。

**观测新鲜度**：[SC-204](sc204.md#如何判断新鲜度) 从平台库读取最后一次成功观测。已观测到的活跃运行在后台核对失败或满 30 秒未更新时标为陈旧，不改写控制状态。迟到的活跃读数不能冲掉后续失败，迟到失败不能覆盖更新的成功观测。未观测、已知控制终态和退出确认分别表达。

**释放规则**：

- 启动仍在途、退出未确认、存在冲突时不启动替代实例。异主机失联可能出现 [failed 且退出未确认][lost]。Worker [在退出前写回执][receipt]，仅有回执、心跳消失、控制终态或框架配额下降均不足以证明进程退出。
- 计算槽位在确认未启动或取得同一实例、同代的后端退出证据后释放。G1b 由 Supervisor 在实际子进程回收后输出独立、可查询的退出证据；仅靠回执恢复终态时保持未核实。丢失现场时由能核实原进程身份的执行环境补证。
- 共享业务资源还要核对队列与未完成发布、任务派发、Outbox、未处置死信和不确定写入。无相关能力时明确记为不适用；读数未知不算排空。资源按持有者和占用代次分别释放。独立运行的私有空间保留用于诊断，不误锁无关资源。

G1b 仅对样本使用已验证的队列、事件和业务查询。未获得 P3 只读查询能力前，不自动解除其他共享资源的不明占用。平台只在可靠归档后按保留策略清理历史；未决执行、占用和恢复所需的最小证据不随日志轮转或事件正文过期而删除。

## 6. 交付与验收

### 三个问题分别回答

1. **执行是否完成？** 展示控制状态、退出码、退出确认和 [RunResult][result] 的 execution_status。
2. **数据是否交付？** 读取同代 terminal_receipt.run_result，保留 complete、partial_failure、failed、uncertain、incomplete、unknown。退出码 0、只有控制回执或无结果时不得推断完整交付。
3. **业务是否达标？** 按冻结规则核对目标端数据。G1 的商品目录要求本轮预定的 10 个业务键全部存在、各一条、值匹配，不能拿全表行数或请求成功数代替。

验收按以下顺序判定：未运行或已明确不适用 → `NOT_APPLICABLE`；仍在运行或等待正常回执 → `PENDING`；已有明确违反硬门槛的证据 → `FAILED`；其余必要证据缺失、矛盾或写入效果不明 → `UNKNOWN`；仅在全部必要条件有证据满足时 → `PASSED`。同时列出所有风险，不因优先级隐藏不确定写入。P1/P2 默认要求退出已核实、执行成功、交付完整、业务规则通过；独立检查 uncertain、pending_events、failed_events、missing_evidence、shutdown_incomplete、死信与结算。框架允许部分成功不改变平台验收。

### 目标端统计

G1 直接按运行身份核对隔离样本库。P2 引入按目标端和提交身份去重的持久摘要（[ST-201 写入端合同](st201.md#sc-205-接入合同)）；遥测快照不能充当提交凭证。不同目标端不可简单相加当作唯一商品数。以下是两条 UPSERT 无法精确拆分的示例：

```json
{
  "sink_id": "catalog.products",
  "evidence_source": "sink_commit",
  "committed_count": 2,
  "affected_rows": 2,
  "inserted_count": null,
  "updated_count": null,
  "breakdown_ambiguous": true
}
```

[MySQL 的影响行数][upsert] 可能同时符合“两条新增”和“一条更新、一条未变化”。保留原计数和歧义，未提供的维度用 null，不能补零。跨进程重放不能重复累计；证据覆盖不全时标缺口。若验收要求精确新增量，必须有额外目标端证据。

[SC-205](sc205.md#读取交付结果) 冻结部署预检的目标和按目标配置的 `min_inserted`。退出核实后，按请求和围栏逐组比对预留量与实际收据；缺失、冲突或不可读的证据均不能证明完整交付。只有覆盖完整、无歧义的精确新增量才能判定门槛达标或不足，否则该门槛为 `UNKNOWN`。评估事件引用各目标实际使用的摘要修订，重读相同输入不重复累计。

### 爬虫能力

| 类型 | 首次支持 | 验收与限制 |
| --- | --- | --- |
| Spider | P1 | 单进程多线程，按运行隔离投种和消费。请求计数不等于写入量。 |
| AirSpider | P2 | 默认内存队列；进程丢失不提供现场恢复。退出后 `inventory` 留空，按同代回执及目标端证据结算。只有退出摘要、没有 RunResult 时不释放业务表。 |
| [TaskSpider](sc301.md) | P3 | 统一 Runner，不调旧 monitor。任务源库存是整表快照，结算按原表和 `<runtime_run_id>:runner` 统计，done 包含失败；请求数独立。缺凭据不补零；与同代执行回执不符时只展示留存小计。 |
| [BatchSpider](sc302.md) | P3 | 常驻由协调器控制，禁重复 Cron；单批使用 keep_alive=false、max_batches=1。记录协调器、batch_id、batch_epoch、新开或接管、最终关批证据。 |

只读诊断不得触发建表或修复，例如 [MySQL run_counts][counts] 可能进入[初始化路径][ddl]。使用运行侧已取证结果或明确无写入的接口。[ST-301](st301.md) 的 `strider.diagnostics` 只统计留存凭据；非空计数不证明历史完整，不能覆盖 Runner 报告的结算缺口。未到开批时间可能直接得到 [complete][notdue]；区分未到期、接管原批、真实空批、正常关批、部分失败和缺少结算。接管是批次来源，不是结算结果。以[同批同代关批记录][batch] 去重，不能用下一批库存或仅凭本地 completed_batches 推断。缺少开批事实时显示待核对。

## 7. 管理接口

前缀 `/api/v1`。以下均是 Console 合同。浏览器不能指定任意 namespace、执行镜像、Python 模块、Shell 或控制 ID。P1 仅限隔离测试入口，P2 权限验收前不得开放共享访问。

| 接口 | 合同 |
| --- | --- |
| `POST /auth/login`、`POST /auth/logout` | [SC-201](sc201.md) 签发和注销会话；每次业务请求按账号和目标范围核对当前角色。 |
| `PUT /projects/{id}/environments/{env}/members/{account_id}`、同路径 `DELETE` | 由该范围管理员设置唯一角色或撤权；审计保留变更前后的角色。 |
| `GET /projects`、`GET /projects/{id}?environment=…` | [项目页](sc208.md)只列本人的项目和环境。详情返回该范围的角色、发布权限、默认修订和部署就绪状态。 |
| `GET /projects/{id}/artifacts?environment=…` | 运维者可选经校验的项目制品及对应环境的目标编号；不下发连接配置或工厂。选项不代表就绪。 |
| `POST /projects/{id}/releases`、`POST /deployments` | 按受信目录编号登记 CI 制品和部署修订；未就绪不得选用。 |
| `GET /deployments/{id}`、`POST /deployments/{id}/activate` | [SC-202](sc202.md) 查询现场就绪与当前默认修订；按预期修订切换，保留在途执行原路由。 |
| `GET /projects/{id}/jobs?environment=…` | [作业页](sc209.md)列当前环境的作业、计划和权限。可用 `job_id` 选择作业，按决定时的范围查最近十次触发。可创建时提供就绪入口、参数约束、目标编号和默认修订。 |
| `POST /jobs`、`PUT /jobs/{id}/schedule` | [SC-203](sc203.md) 按默认部署修订创建作业；按计划修订编辑、暂停或恢复，不改写已有决定。 |
| `POST /jobs/{id}/schedule/preview`、`GET /jobs/{id}/schedule` | 保存前预览未来五次当地时间与 UTC；查询计划、下次时刻和最近决定 ID。 |
| `POST /jobs/{id}/runs` | 必须有幂等键；受理返回 202，跳过或阻塞返回 200 和原因。返回 trigger_id、decision、可空 crawl_run_id；同键重放原结果，内容冲突 409。 |
| `GET /triggers/{id}`、`GET /runs` | 可查未生成运行的决定；[运行列表](sc204.md#查询接口)按受理时的项目和环境授权，按时间、控制状态和验收状态过滤，以受理时间和运行 ID 降序分页。 |
| `GET /runs/{id}` | 返回冻结版本、执行实例、各状态维度、证据时间、观测新鲜度、风险、验收依据、可用动作和禁用原因。[运行页](sc210.md)分列控制与退出、框架交付、业务验收，从禁用原因定位权限或执行证据。 |
| `POST /runs/{id}/stop` | 已提交停止意图返回 202；已有终态返回 200 和原结果。可重复调用，不承诺同步退出。 |
| `POST /runs/{id}/diagnostics`、`GET /runs/{id}/diagnostics/{operation_id}` | [分类诊断](sc303.md)读取命令、请求、事件或写入待核对，返回受控对象票据与禁用原因。 |
| `POST /runs/{id}/diagnostics/{scan_id}` | 运维者提交单个票据与对应动作。后台重查授权、资源代次及原始内容；成功入队和完成交付分别核对。 |
| `POST /runs/{id}/recover`、`POST /runs/{id}/rerun` | [恢复或独立重跑](sc304.md)。运维者提供幂等键和当前 `execution_id`，不接受新路由、投种进度或业务身份。 |
| `GET /runs/{id}/operations/{operation_id}` | 查看本次准入决定。受理后按返回的运行和执行 ID 查询实际派发、退出和验收。 |
| `GET /runs/{id}/logs` | 按执行实例查询或 SSE 订阅。游标含实例、文件代次与偏移；过期明确返回缺口和可用起点，不拼接其他运行。 |

认证后按项目、环境和对象逐级授权。只读者看脱敏结果；开发者管理测试作业；运维者执行获准环境的启停、发布和单对象补偿；管理员维护授权。写操作在执行时复查，按钮禁用不能替代服务端拒绝。参数、日志、回执与审计均不保存明文凭据或原始请求正文。

**日志与监控**：本地后端[没有按实例接管标准输出][stdio]。从 Worker 启动前就关联 stdout、stderr 和框架日志，按实例滚动、脱敏、持久保留。日志写入和遥测使用有界缓冲，超时丢样标缺口；可靠回执另走控制路径。默认每 10 秒采样一次，[executor.stats()][stats] 已含队列库存，另采 Sink 健康和事件库存。计数按实例和代次分段，分母为零留空，缺样不告警为零产量。首批告警覆盖逾期未启动、失败、退出未确认、交付异常；按作业、环境和原因去重，恢复后通知。[SC-206](sc206.md) 的告警只依据平台执行和结算事实；按实例的采样缺口不改变控制或交付结论。

## 8. 恢复与切换

**独立重跑**创建新的触发、运行身份和私有队列，链接父运行，默认复用原冻结快照；先核对仍被占用的共享资源和目标端业务键。**恢复**保留原逻辑运行、Runtime ID、版本、原队列和持久化状态，只换执行实例和控制 ID。**补采**确定失败对象和已提交范围后新建受限运行，历史结果不改写。

恢复必须同时证明旧进程退出、资源占用未移交、投种状态可恢复、事件与任务结算可追踪、目标写入可安全重试。未验证可信双 ID 上下文的部署不开放。以下能力由项目声明并经演练确认，默认 none：

| 模式 | 开放条件 |
| --- | --- |
| `none` | 禁止原运行恢复。 |
| `consume_only` | 有持久投种完成证据，恢复只消费。 |
| `deterministic_reseed` | 输入快照和种子 ID 可复现，重复投放及写入安全；不能仅依赖[有容量和时间限制的去重记录][dedup]。 |
| `checkpoint` | 已验证游标与投放之间的中断可恢复，不遗漏进度边界上的请求。 |

[ST-302 框架单项](st302.md)已在本地进程、单 Redis Spider 和有限有序请求流上验证这三种模式。可信派发器在首次创建时固定 `recovery_plan`，恢复时再传 `previous_control_run_id`。新控制 ID 对应一次独立执行，`run_context.runtime_run_id` 从前序继承；原三参数工厂不会被自动升级。新计划须由工厂显式声明，检查点投种器按 `resume_from` 生成后缀。Redis 同槽操作核对前序退出及进度快照、登记唯一后继并发布 START。[SC-304](sc304.md) 把首次快照和每次接续依据分开冻结。平台用原执行的同代退出证明核对控制记录；在平台事务内锁定原代次，业务资源不释放，计算槽不得被其他运行使用过。新尝试递增代次，旧尝试退出当前投影，不再释放或覆盖新尝试。成功请求按实例单列；目标端按原 Runtime 和提交编号累计。发送前取消的接续没有控制记录，下一次可回到最近一次已核实退出的前序；派发结果不明时禁止这样做。

控制命令、请求、业务事件三类死信分别诊断；只有原动作仍合法、有原始内容和重放依据才开放对应操作。请求重入队不重置已结算任务，事件重放不刷新旧任务预算。写入不确定时先核对目标和收据；人工确认完成不会补做写入。按资源代次审计每次处置。

**发布与回滚**：隔离业务版本只切换未来运行；共享状态先排空并验证兼容；框架存储协议变化执行[冷切换][cutover]及[迁移与回滚检查][migration]。冻结新增、补发和自动拉起，保留旧消费者排空；核对派发树、分片暂存、待确认发布和 ACK、Outbox、死信及收据。确认旧写者退出，做一致可恢复备份，显式迁移，单实例核验，最后解冻。未知读数阻断切换。回退代码不自动回退数据或数据库结构。

[SC-305 的准入与复现](sc305.md)把管理端切默认与离线迁移分开。只改默认时按持久存储实例串行检查，激活事务在锁定相关部署后读取最新已提交的使用关系。发现不同框架版本复用同库，或同框架不同发布复用已使用的任务源，返回 `409 cold_cutover_required`。普通目录的运行私有键仍按各自快照派发。离线演练在独占副本停写后保留源卷，恢复到新卷，不在 Web 或 Worker 启动时修改旧表。

**P4 边界**：远程 Worker 必须补齐认证、激活、代次绑定、心跳、终态交付回执与后端退出证据，不能只靠容器退出码。协作式 Spider 先证明单投种者、共享 Runtime ID、独立控制 ID、投种完成屏障、消费排空和全局结算；多副本任务源与批次另行验证。自动扩缩不属于首版。

[ST-401 Docker 单项](st401.md)中，Supervisor 先登记计划名，取得真实容器 ID 后才通过私有通道交接授权。独立 HTTPS 入口校验控制 ID、容器引用、代次、令牌和事件序号。`activation_stage=activated` 是控制登记，`worker_activated_at` 是远程 Worker 获准时间；心跳和终态回执分别记录。只有匹配启动身份、未重启且明确退出的 `docker.inspect` 证明才能释放已发出创建的框架占用。迟到创建按原计划名核对启动标签，再按完整 ID 追停；单次或连续查空均保留占用。框架证明不代替平台资源代次核对及业务验收。

[ST-402 协作运行](st402.md)使用固定成员。可信派发器先绑定一个全新 Runtime ID、一个投种控制 ID、消费者控制 ID、快照和输入数量，再逐成员按原路由可靠派发。各控制 ID 独立激活、占槽、接收回执及核实退出；严格 Spider 按共享 Runtime 访问同一 Redis 队列、事件箱和业务目标。投种者不处理请求，消费者不投种。只有投种流按声明数量正常结束、全员加入、请求和事件排空，成员才能正常退出。

派发器从首次派发起持续对账。成员在加入前失败或停止也会中止协作，不另选投种者。全组同代成功回执和退出证明齐备、无死信或未决工作、成功请求总数与唯一 ACK 数一致时，在业务 Redis 原子登记一次结算。去重证据保留至运行归档清理，不依赖有界完成墓碑。框架结算数含子请求，目标端新增量和结果等价性另行核对。

[SC-402 的 Docker 接入](sc402.md)只为固定的 `catalog_list` 样本启用。清单声明 `cooperative_consumers: 2`，受信部署还须显式指定 `cooperation: catalog_list`；作业不能改成员数量或角色。平台一次分配全组三个节点槽，冻结路由和身份，为每个成员分别持久化 START。失联时不改派；按同一运行展示仍可操作的成员，停止作用于整组。成功时用全组成功数验收双目标交付，按原代次释放。全员确认未创建时可直接归还占用；一旦有成员启动后失败，待全组退出核实才释放计算资源，业务占用留待核对。

## 9. 评审问题如何关闭

下表是设计决策与[任务编号](roadmap.md)的对应关系。设计已选定，只有[相应验收](acceptance.md)通过才能开放能力。

| A 阶段问题 | V2 处理 | 负责任务 |
| --- | --- | --- |
| S0-01、02 创建及取消 | 固定路由、双层去重、单向发送边界、未知不重发 | ST-101、SC-112～114 |
| S0-03、04 退出与迟到回执 | 独立退出证明、按代次归档和条件释放 | ST-102、SC-115 |
| S0-05 写入量 | 先实查业务键，再做有来源的交付摘要 | SC-116、ST-201、SC-205 |
| S0-06 投种恢复 | 默认关闭，按恢复合同逐项开放 | ST-302、SC-304 |
| S1-01～04 启动、声明、环境、能力 | 真实子进程探测，分阶段展示 | SC-101、SC-102、SC-115、SC-202 |
| S1-05～08 结算、日志、历史、切换 | 无副作用诊断、实例日志、平台历史、分类切换 | ST-103、ST-301、SC-117、SC-204、SC-301、SC-302、SC-305 |

[base]: https://github.com/ccisnoxx/strider/tree/7bd66bc3775b9b49b5985d5795030dcdb4ac876f
[list]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/store.py#L2651-L2684
[worker]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/worker_entry.py#L251-L307
[env]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/supervisor.py#L42-L64
[legacy]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/legacy_adapter.py#L230-L248
[namespace]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/runtime.py#L612-L624
[strict]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/lease_processor.py#L221-L247
[create]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/service.py#L45-L122
[lua]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/store.py#L1444-L1511
[stop]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/service.py#L136-L179
[grace]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/supervisor.py#L90-L108
[drain]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/runtime.py#L520-L552
[views]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/models.py#L127-L185
[claim]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/store.py#L1624-L1659
[activate]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/supervisor.py#L593-L670
[lost]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/supervisor.py#L1423-L1447
[receipt]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/worker_entry.py#L525-L567
[late]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/store.py#L1934-L1978
[result]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/runtime.py#L169-L214
[upsert]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/pipelines/mysql_pipeline.py#L409-L473
[counts]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/task_runtime.py#L1755-L1776
[ddl]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/task_runtime.py#L1685-L1706
[notdue]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/task_runtime.py#L6086-L6100
[batch]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/task_runtime.py#L6027-L6065
[stdio]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/control/execution.py#L382-L424
[stats]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/core/runtime.py#L2714-L2735
[dedup]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/strider/queue/base.py#L81-L110
[cutover]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/docs/review3-preflight.md#L39-L71
[migration]: https://github.com/ccisnoxx/strider/blob/7bd66bc3775b9b49b5985d5795030dcdb4ac876f/docs/review5-acceptance.md#L31-L46
