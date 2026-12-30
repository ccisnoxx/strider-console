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

清单已固定 [Strider 1.0.0a7 预发布](https://github.com/ccisnoxx/strider/releases/tag/v1.0.0a7)。按[独立交付手册](delivery.md)准备同版原件。生产切换仍须核对最终镜像并另行授权。

```sh
./scripts/prepare-delivery --write-evidence .delivery/verification.json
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

预期返回 `{"database": "ok", "revision": "0021"}`。同时可通过 `docker compose -f deploy/production/compose.yaml ps` 确认 `mysql`、`web`、`dispatcher` 均为 `healthy`。

## 4. 新业务项目接入检查项

接入任意自定义项目（无须修改 Console 源码）前请确认：

1. 项目清单遵循 `strider.console/v1`，框架版本与发布清单一致；可选声明已登记的 `settlement: {adapter, version}`。
2. Worker 的所有输出 Pipeline 使用同库事务收据与 `strider_sink_commits` 提交证据表（`delivery_guarantee == "transactional"`）。
3. 使用 `RedisLeaseQueue` 的爬虫保持启用已完成请求墓碑（`completed_tombstone_ttl_seconds > 0`），确保业务 Redis 重启后可交叉核验已完成记录。
   - 当前版本的 Spider 预检通过原生 `event_inventory` 核对 Worker 实际绑定的运行、队列命名空间、Redis 库和进程身份。直接传入未绑定的事件箱、绑定到其他运行或异库均拒绝登记。
   - 独占运行命名空间的普通 Spider（结算 v2、无协作、恢复模式 `none`）用原生 `queue_inventory` 和 `event_inventory` 检查整条命名空间，包括未绑定的事件。新运行必须确认库存为空，且无领取 fence、墓碑淘汰计数或基线。首次领取才建立基线，准入标记 `before_first_claim` 仅用于本次检查。即使旧墓碑已按 TTL 到期、淘汰数为零，也不能复用已领取的命名空间。
4. `BatchSpider` 必须使用 当前版本的单批协调器及 `strider_batch_runs`。重新预检后再登记，见[任务源和批次边界](#任务源和批次边界)。
5. 业务 Redis 已执行过 `redis_identity init`，且 RDB/AOF 持久化已启用。
6. 若需对高并发共享输出表放开整表独占，可在清单入口声明受控 `resources` 策略；`preflight.py` 与 `readiness.py` 会在隔离子进程中自动查询 MySQL `information_schema.COLUMNS` / `STATISTICS` 与 `MysqlPipeline.insert_policy` 生成并签发 `sink_isolation` 证明（含 `source: "information_schema"` 与 `verified_indexes`）：
   - 默认不声明即为 `exclusive_table`（整表独占）。
   - `partition_mutex`：声明已定义的有界整数 `partition_param` 与合法列名 `partition_column`。自动探测要求：`partition_column` 为 `NOT NULL`、至少存在一个全列覆盖该列的唯一索引（非前缀索引 `SUB_PART IS NULL`），且表上不得存在未包含 `partition_column` 的非自增代理唯一索引或函数唯一索引；否则预检与部署登记以 `isolation_unverified` 拒绝。
     受控分区要求预检及 Worker 实际连接都能核实目标表没有 BEFORE INSERT 或 BEFORE UPDATE 触发器。MySQL 8 的触发器目录会过滤不可见条目，空结果不能单独证明安全。仅认直接可核实的表或库级 TRIGGER 授权，或未开启部分撤销时的直接全局授权。仅通过角色可见或授权不明时保守拒绝。不要为通过预检临时扩大业务账号权限。出现 `partition_trigger_unverified` 时核实表定义与元数据可见性，无法满足条件则申请核准 `exclusive_table` 并重新预检。禁止在预检、运行和恢复期间改变表定义、索引或触发器。变更先停写、排空在途及恢复任务，变更后重新预检和发布部署。准入检查不持续监控 DDL。
   - `concurrent_write`：仅允许幂等 `write_policy`（`upsert` 或 `ignore_duplicate`，禁止 `strict`）。自动探测要求 `MysqlPipeline.insert_policy` 与清单声明一致，且目标表除单列 `AUTO_INCREMENT PRIMARY KEY` 外至少存在一个业务唯一索引；结算期同时逐条核对实际提交的 `write_policy`，不符即以 `write_policy_mismatch` 拒绝结算。
   - 无论输出表采用何种策略，`TaskSpider` 的任务源表与 `BatchSpider` 的任务源表/批次协调器始终保持独占锁，不降级。

清单锁定 `v1.0.0a7`（`0b83ab0`），沿用 a4、a5、a6 的五项协议和平台库修订 `0021`。下文的同版要求也适用于 a7。切换时应将各进程、镜像和部署清单一起对齐，保留历史快照的原版本。业务库收据续读触发器须另行获准并停写安装，未安装时完整读取。

### 从 a3 切换到 a4

**先核对版本和数据域。** a3（`210bb47`）和 a4（`bf2fc25`）均使用 Python 3.12、`strider.console/v1` 和平台库 `0021`。控制、证据、存储、Redis 身份、结算适配器依次从 `2/2/2/1/2` 变为 `3/2/3/1/2`。已完成 a3 迁移的标准库无需为这次协议切换新增 MySQL DDL 或 Redis 键。旧库仍须分别核对平台迁移、事务三表和任务、批次表。平台 `0020` 先按[平台迁移步骤](delivery.md#平台库从-0020-切换到-0021)处理。已写入新字段的库禁止直接降级。

1. 暂停手工、计划、自动恢复、重跑和等待槽晋升。由原版本处理已受理的请求。按运行及代次核对 START、租约、投种、队列、暂存、ACK、事件、提交与收据、退出证明、平台结算和占用。已完成墓碑与成功事件可保留。未决、缺证或计数冲突时停止推进，保留占用和原读端，禁止补零或批量改判。
2. 确认执行端与所有写者停写。同点保存平台库、业务库、控制和业务 Redis、部署及冻结配置、交付清单、wheel、镜像和读端。保留原备份，在派生副本验证可恢复性。先核实运行身份、代次、库存和提交，再开放写入。登录、原键回放和被拒请求也可能写入审计或触发记录，须在副本做探针。
3. 成套更新 API、Dispatcher、Supervisor、Node Agent、Worker 和清单，复核 Git、实装摘要、9 项原生能力和运行镜像。使用新发布 ID、独立控制命名空间，重新预检并注册部署。默认部署、作业或历史快照仍引用跨版共享的存储时，激活会被 `cold_cutover_required` 拒绝。仅排空队列无法解除引用。本轮验证使用独立业务库与新的业务 Redis 数据集。需要延续业务数据时，另行核对迁移与对账方案。
4. 新建作业、受理和激活要求发布版本匹配本端联合清单。旧心跳即使仍有效也无法准入，旧部署影响预检及回滚候选显示 `framework_version_mismatch`。新触发返回 `BLOCKED/deployment_not_ready`，仍可按原幂等键查询已有决定及历史详情。先验证一个普通运行的独立退出、业务提交、验收结果、资源释放和重启重读，再扩大范围。

**回退按写入时点决定。** 首次新写前，可用已验证的停写副本恢复整套旧端，重新预检后才允许恢复受理。已有新写时先冻结，使用新端排空或隔离，保存新域全部数据和配套读端。a3 无法从 a4 Docker 回执的 `run_result_json` 还原业务结果，禁止旧写端直接接管。旧域只能在独立副本恢复，恢复前核对新旧请求、审计、预算、占用和业务写入，防止跨域重复执行。代码回退不会撤销提交。无法确认无损衔接时维持暂停，保留新域，交由人工核对。

### 1.0.0a4 的事务结算 v2

新 Spider、AirSpider、TaskSpider 和 BatchSpider 事务运行冻结 `settlement.adapter_id`、字符串版本 `"2"` 及配置摘要。清单省略适配器时按类型选择 v2。PythonScript 仍用 v1。历史运行只按原快照的明确版本和配置读取，缺描述、版本未知或摘要不符保持未核实。历史事务 v1 不得在 a4 原地恢复或直接重跑。需要再次执行时须在排空旧写端、核销占用并重新预检后新建运行。

- 切换前停写、备份并核对未决数据。由写端在业务事务外准备同库 InnoDB 三表 `strider_task_fences`、`strider_sink_receipts` 和 `strider_sink_commits`。保留 a3 的身份列宽度、`utf8mb4_0900_bin` 排序规则、主键、收据唯一键和 `by_sink` 索引。不可另设会使不同收据或 fence 相互冲突的唯一键。Console 需要读取表及索引元数据的权限，预检和结算均不会建表或修复数据。
- 每个 sink 的新增收据、实际业务 DML 和对应提交必须由写端使用同一连接在同一事务提交。跨 sink 分别核对。一个请求可拆成多批，重试只对新增预留项出证。`commit_id` 用于遍历，首收据 ID 和 `statement_sizes` 分别记录批次起点与实际语句分段。`affected_rows` 不作为新增数。无法拆分时最低新增门槛为 `UNKNOWN`。
- 在同一只读快照核对请求、代次、首收据及预留总量。跨轮归档在封口时分页复核完整提交摘要，超出时间或收据预算保留未完成状态。只有两端均空才表示未写入，旧收据、缺表、缺提交和断连均不能证明空库或业务成功。
- 回退前先停止新写入并由原版本核销所有在途运行，保留三表及读取证据所需的程序版本。禁止旧写端接管 v2 在途数据。回退代码不会撤销已提交的业务写入。Console 平台库仍为 `0021`。

### a4 多目标事务写入的切换条件

- 业务工厂只负责装配，构造和关闭期间不得投种、写业务表或启动后台写入。默认参数的预检必须能枚举本入口全部静态管线和命名路由。实际参数可以选择其中的路由，但不能增删管线、改变物理表或切换收据库。不同输出集合应拆成独立入口或部署。禁止启用逐条指定管线的旧模式。每个冻结目标都须有可核对的证据，空目标缺少独立完成依据时保持未决。
- 为更新后的 Console 控制端、执行后端、业务工厂及 Worker 镜像建立**新 release_id 和独立控制命名空间**。先暂停旧受理，排空或隔离在途，核对旧的 START、未结算运行及原业务占用，保留读端。让旧节点只消费旧命名空间。确认旧执行器无法领取新命令，再完成全入口预检、逐表持锁和反例验证后开放新受理。回退时关闭新受理，按同一顺序用新版本核销或隔离新在途，保留原命名空间、证据和业务锁，不把新队列交给旧执行器。
- 新受理、重跑及恢复的 Spider 强制使用本版 Console 的 LoggingBackend 或 DockerLoggingBackend。控制 ID 使用 e 或 a 标记要求提供事务目标指令，a 同时要求试运行。指令绑定请求摘要，沿用七天有效期。缺失、过期、缺锁或摘要不符必须停止启动并核对原意图。旧版后端不识别标记，裸框架执行器不处理 Console 指令，均不能接入新队列。升级前遗留且未带标记的事务快照不得在新版重新发送 START。PythonScript 保持原指令合同。
- Worker 从实际收据事务库读取实例与库名，在运行前比较本次参数、运行 ID、目标集合及并发写策略。保持单次运行期间数据库端点和管线绑定稳定。遇到未冻结目标、收据与提交不符或资源换代时，先核对原执行和每张表的证据。计算槽已释放不代表业务锁可以释放，不得手工删除收据或挪用上一代的占用。

### 1.0.0a4 的本地与 Docker Spider 恢复和协作

启用原生恢复或协作前，工厂须能在预检时给出稳定的 `binding_id`、`snapshot_id` 和 `seed_count`。数量指该快照有序的根请求总数，范围为 0 至 2147483647 的整数。0 也须由投种器确认耗尽。未知、缺字段、布尔值、浮点数、字符串和越界值均不能用于新启动。历史残缺计划保留查询，重新预检并冻结完整声明后再创建新运行。没有原生计划的普通执行和 PythonScript 的 `file_cursor` 不使用此约定。

- 原地恢复的工厂通过 `__strider_recovery_plans__` 为每个声明模式提供一份原生 `RecoveryPlan`，各模式绑定同一快照及数量。`checkpoint` 从已确认的游标续种，`consume_only` 要求前序已耗尽，`deterministic_reseed` 从头生成并复用原运行的请求身份。各次执行使用独立控制 ID，保留业务运行 ID。
- 协作入口在 `execution` 指定 `cooperative_consumers`，部署目标选择 `backend: local` 或 `backend: docker`，并指定 `cooperation: <入口名>`。工厂接受 `control_run_id` 并声明例如 `factory.__strider_cooperation_binding__ = {"binding_id": "orders", "snapshot_id": "orders_v3", "seed_count": 3}`。按实际快照填值。成员共享业务运行 ID，各有独立的控制 ID。本地成员共享控制命名空间，容量和控制上限须容纳一名 seeder 和全部 consumer。组员激活齐全后才投种。独立重跑更换组和全部控制 ID，保留角色顺序和冻结快照。协作组不做原地恢复。
- 同一部署的两个协作组若各自启动部分成员，可能占满配额并互相等待。整表独占已串行化该入口。分区或并发写入的本地协作入口在受理时额外预占该部署的一个协作槽，随原组计算资源按代次释放。冲突的另一个作业返回 `resource_busy`，待原组释放后可重新触发。普通执行及其他部署不共享此槽。

#### Docker 节点准入与交接

- 声明原生投种能力的节点启用 `verify_docker`。Node Agent 按发布物核对不可变镜像 ID，再对该镜像执行离线探测，要求 Python 3.12、实装版本及原生协议与当前联合清单一致。使用预生成 checks 也须重新探测。运行镜像要能执行 `python`，并能从 Worker 网络访问控制 Redis 和业务服务。控制 Redis 与业务 Redis 可以分开，所有成员必须读到同一组业务队列与事件数据。
- 节点报告的 `docker_seed_protocol` 和稳定检查摘要 `node_checks` 随部署与投种快照冻结。派发器在现有控制 Redis 资源模板指针中附带部署身份和检查摘要。启动前按实际控制 ID 的请求摘要、模板、主机和代次复核。指针沿用七天有效期。过期、缺失或身份不符会阻止创建，须核实原启动意图与容器状态。切换前先排空旧命令，历史投种快照缺少证明时保留查询，重新预检并新建运行。
- 受理时从池内一次分配全组槽位，命名空间为 `<base_namespace>:node:<node_id>`。发出各成员 START 前复核整组的停收状态、容量与心跳，按消费者模板检查所需标签。首发前有节点不可用时等待恢复或取消。已有成员进入发送阶段时若同伴不再可发，拒绝未发成员并走组取消。已发成员须独立核实退出，保留尚未核销的业务占用。
- 单运行原地恢复复用原节点控制存储，可重分配该节点上的槽位。独立重跑可重新选择节点。协作只能按整组重跑。组结算须由所有成员本代回执给出相同封存，并用同一封存重读原生唯一 ACK。部分明细丢失时保持未决。详见[节点联合验收用例](../backend/tests/g2_acceptance.py)。

### 任务源和批次边界

当前版本的任务源、派发和开关批由 Worker 写入。Console 复用 `strider.diagnostics` 的四个只读入口，在同一个 MySQL 可重复读快照核对运行事实、收据和提交。核对期间不会建表、认领、续租、开批、封批或修复数据。平台库仍为 `0021`。

- **切换前**，由业务库写端停写、备份，准备标准 InnoDB 租约源、`strider_task_dispatches` 和 `strider_task_tree_nodes`。保留 a3 主键、精确身份列和状态非空约束。预检需要只读访问证据表及其元数据。工厂应先装配本次运行实际使用的 Runner，暴露 `runner`、`context`、`pipeline`，使用相同数据库对象和已绑定源表的派发存储。只支持 `state`、无自定义过滤的租约源。工厂装配和清理不得写业务数据。
- **TaskSpider** 还需由写端准备 `strider_task_run_results` 和 `strider_task_run_settlements`，保留二进制源表名及领取者键。整表库存按待办、领取中、成功和失败核算。本次运行只采信指定源表与 `runtime_run_id + ":runner"` 的终态和封账。尚无运行记录可用于新运行准入，结束时必须有明确封账，含真实零任务。活动派发、源未结清或未决树节点都会阻止结算。
- **BatchSpider** 使用 `max_batches=1`、`keep_alive=false` 和按批名隔离的协调表。`strider_batch_runs` 以运行、协调表和批名为主键，绑定 `source_table`。本地与同伴封批只按原批号和代次读取。同伴封批不能替本次运行证明业务提交。缺决定、错代、来源不符或证据不可用时保留未确认状态。
- **a4 任务类 v2 的队列凭据**　发送前和结算时都读原生队列、事件库存。根 ACK 未决、历史失败未消解、来源不符、读取失败或淘汰基线丢失均不得自动放行业务资源。直接产出 Item 可以没有请求领取，此时不补零淘汰量。只有同一数据集、代次及进程，回执确认零请求且本次执行从未观测到领取痕迹时才接受无基线。源表、派发、批次、提交和退出仍各自核验。一次真实领取后即使完成墓碑清空、容量淘汰为零，也不能证明空运行。详见[任务联合验收](../backend/tests/c10_chain.py)。
- **接管和释放**　控制租约过期、任务重新领取与批次换代分别核验。新 Worker 只能凭本代身份写入。独立退出已证实但派发未结清或业务证据缺失时，释放计算占用，保留任务源、输出表、队列、事件及适用的协调器占用。不得强制解锁后重投。任务类不支持普通 Spider 的原地恢复。
- **未到期** 需要 `not_due` 决定、零执行、无本次领取或派发、队列与事件无执行痕迹、所有目标的收据及提交均查实为空。框架在决定之前调用 `add_task`，在外层执行开始和结束回调。标准入口、默认任务与关闭钩子、无前后回调时，预检将解析后的参数摘要写入 `batch.not_due_parameters_digest` 并随结算配置冻结。自定义路径记为 `null`，正常开批仍可核验。未到期时若缺该证明、参数不同或路径自定义，保留 `UNKNOWN` 和占用。相同部署及参数下工厂必须稳定，不得按随机值、运行 ID 或外部开关替换钩子或绕过已声明的输出写库。
- **历史和回退** 保留原快照、日志、表及对应版本读端。旧部署缺少本轮预检字段时先重新预检，新启动不沿用历史配置。原始记录仍可查询，旧表无法证明身份或缺少凭据时不补零。回退前停止新写入，核销在途运行，禁止新旧写端混用。批次接管采用原生开批决定，未新增 Console 原地恢复模式。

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

**a4 任务类 v2 的额外条件**　新 TaskSpider、BatchSpider 发送前必须匹配部署冻结的 Redis 进程。重启或切换后先用新部署修订重新预检、登记和激活，再受理新任务。同一修订重复登记不会更新预检记录。过期身份在内部库存中记为 `queue_unverified`，精确准入拒绝原因为 `settlement_unverified`。不允许通过修改已冻结快照继续。运行期间进程变化且没有领取基线时，保留业务占用待核销。有请求时，即便未重启，完成墓碑与有基线的容量淘汰数之和也必须覆盖回执成功数。TTL 到期不会计入容量淘汰，保留期应覆盖执行与对账窗口。证据丢失后按人工核销流程核对退出、在途和业务写入，不能补造成功。

协作结算要求平台已经归档各成员本代的同一 `cooperation_seal`。自动结算和人工重查都将该值交给原生 `settle` 及 `queue_inventory`，核实运行、代次及独立 ACK。空组只有在封存完整时才能报告零。成员回执不齐、封存不符、ACK 头丢失或读取失败时保留未决和占用，不用业务 Redis 回填平台封存。部分取消组的人工核销只核实退出与在途事实，必须核对 `processing`、`pending_acks`、`pending_root_acks` 和 `leased`，不能产生组成功结论。现场取消与平台同代终态矛盾时拒绝核销。完整零 ACK 也不豁免冻结的业务收据与提交覆盖要求。

### 业务 Redis 克隆、迁移或旧备份回档

- 若将业务 Redis 克隆到新实例、从历史备份回档，或进行存储迁移切换，必须在新环境显式递增数据集世代（或更换新 `dataset_id`），使旧世代未结算运行无法静默复用失真现场：

```sh
python -m strider_console.adapters.strider.redis_identity \
  --host <new-redis-host> --port 6379 --db 0 \
  rotate --expected-dataset-id ds_<project>_prod
```

- 即使操作人员在恢复旧备份时忘记递增世代，只要旧备份丢失了已提交或已投种的请求记录，Console 仍会在重启核验阶段以 `queue_evidence_lost`（结算）或 `queue_unverified`（恢复）保守阻断并保留资源占用。

### 1.0.0a4 的独立退出与资源释放

Console 从原生 `RunRecord` 读取本代证明，核对 `AdminRunView`、控制 ID、请求摘要、冻结后端及节点。证明绑定原 `owner_epoch`、主机、Supervisor 和实际执行对象。进程须有 `local_process.poll`、PID 和进程出生时间，容器须有 `docker.inspect`、完整容器 ID 和有效的 `finished_at`。保留容器供 Supervisor 取证，避免提前自动删除。

- **等待退出**　Supervisor 先保存证明，再写终态并清空所有权租约。此间即使已有回执和证明，也保留占用。接管收尾沿用原执行身份。过期租约、停止命令成功、失联或容器查空均不足以释放。旧记录缺证明时不补签。
- **创建与停止竞争**　未认领即停止，或 Docker 在创建前原子撤回启动计划且无相反证据时，才可按未启动处理。创建结果不明或终止未核实时保留 `UNVERIFIED`。同代迟到的旧计划不能重置计时。不能用计划名替代容器 ID。
- **启动结果不明**　START 已记录 `invalid_record`、`missing_digest` 或 `creation_unconfirmed` 后，后续查无记录、控制端不可达或路由不可用都不能清除原有疑点。此时即使迟到的发送结果显示配额不足，也不会重新排队或按未启动释放占用。请按原控制 ID 和请求摘要核对创建结果。
- **分开核销**　普通执行核实物理退出后按原占用代次释放作业槽及对应节点槽。非零退出可为 `VERIFIED`，业务判为失败。缺回执、交付或库存证据时保留未结业务占用。同代退出码或执行身份矛盾转 `CONFLICT`。协作组仍须全组核对。
- **普通 Spider 的库存缺口**　普通运行结算缺淘汰基线时默认记 `queue_evidence_lost`，原生索引不一致或读取失败时记 `queue_unavailable`。保留缺失字段，不补零。未清的 `prior_failures` 或 `pending_root_acks` 分别记录原因并阻止业务核销。恢复读取后须重新核对库存和提交证据。只删除 processing 索引却保留原租约和正文时，人工核销也不能认定空闲。
- **普通 Spider 零请求**　仅限本版 Console 受控事务启动、非试运行、无协作和无恢复计划的 v2 普通 Spider。需要同代成功退出证明、完整的零执行回执和原业务占用。冻结的 Redis 数据集、世代、进程须一致，队列和事件全空，且没有首次领取留下的 fence、淘汰计数或基线。MySQL 同一只读快照须查实所有冻结目标没有收据、提交、范围外写入或本运行的 fence。核验完整后，各目标显示零提交及 `coverage.empty_execution`。无最低量或最低量为零可通过，正门槛判失败，两者均可结算并按代次释放。
- **历史与缺证**　同一执行任一代已观察到排队、领取、事件或存储写入迹象时，后续清空不能改判零执行。旧评估缺少活动记录也不自动升级。读失败、缺表或证据未齐时保留业务占用，待读取恢复后重核。不能用某一个未写入的目标替代整次零执行。此规则不改变恢复准入、协作唯一 ACK 和 Task、Batch 的任务账本条件。
- **Docker 激活与退出**　a4 Supervisor 先创建等待激活的容器，将实际容器 ID 绑定到控制记录，再经私有输入传递控制连接和本代启动信息。Worker 验证冻结计划后执行，向控制存储写终态回执。Supervisor 单独从 `docker.inspect` 核实退出并保存证明。只读到容器成功退出时，不能将业务验收置为 `PASSED`。切换或回退前核销在途运行，保留原版读端和证据，禁止旧写端覆盖新字段。

### 人工核对与受控结案

当运行因证据保留窗口超时转入人工核对（`manual_review: true`）或因旧备份回档等不可自动恢复故障保留资源占用时，可通过平台人工核对工单完成受控处置：

1. 查询 `GET /api/v1/runs/<run_id>/manual-review` 获取当前仍被占用的资源键、精确 `expected_generations`、当前 `owner_epoch` 及缺失证据摘要。
2. 优先提交 `mode: "reverify"`（携带 `Idempotency-Key`）：由可信 `dispatcher` 在平台事务外重新查询控制端退出证明与业务队列/存储现场，若证据已补齐则沿标准状态机自动结算释放并追加 `manual_close`。
3. 若离线核实物理进程已退出且无可补齐的在线证据，由具备 `operator` 权限的操作人提交 `mode: "release_verified_exit"`，必须同时提供 `reason`、离线核查编号 `evidence_ref`、`expected_owner_epoch` 与 `expected_generations`。派发器会再次确认所有实例已退出、无在途队列/Outbox 租约且原代次未变化，然后释放原代占用并追加不可变 `manual_close` 事件；**该路径绝不将 `acceptance_status` 伪造为 `PASSED`**。

### a4 恢复和重跑的精确准入

人工和自动恢复、独立重跑均在平台事务外读取现场证据。提交后继前会重新锁定执行并核对成员名单、各成员的 `owner_epoch`、启动认领代次及取证所用的前序执行身份。若出现 `stale_execution`，请刷新运行详情核对当前执行和已有后继，旧证据不能沿用到新代次。

普通观察、事件、详情和监控只读库存摘要。新启动和独立重跑须核实新命名空间及目标未被占用。原地恢复在决定后继和发送 START 前分别通过 `strider.exact_view` 取证。仅接收同一次会话的完整终页及正常退出。专用连接、只读事务和 Redis WATCH 在外部采集阶段关闭，临时磁盘索引用于分页核对平台已归档提交，不持久化明细副本。

- **范围与时点**　Redis 覆盖当前保留的 ready、delayed、completed 及待处理请求正文身份，同时监视数据集标识和事件状态。已有投种进度必须有控制端代次和数据集绑定，未确认的最后一项只允许按原身份核实。MySQL 使用同一 REPEATABLE READ 只读快照检查库、标准三表、冻结目标、范围外写入和收据，允许合法拆批。快照建立后的写入需在下一视图核实。物理空集无法单独证明历史未被回档。
- **双成员及多成员重跑**　工单先核空新命名空间。seeder 发送前已执行 prepare，a4 在成员未到齐时返回 `ack_evidence_incomplete`。仅在本次 F11 监视期间核实同一冻结组、代次、来源进程、未到齐的开放屏障、无投种与无 ACK 的三份完整准备记录后才可继续。该检查无法证明组成功或真零 ACK。结算必须另取封存和唯一 ACK。
- **预算**　每页由 `CONSOLE_EVIDENCE_BATCH_LIMIT` 控制，默认 500 行，范围 1 至 5000。每页原生输出最多 4 MiB。每段使用 `CONSOLE_EVIDENCE_MAX_RECEIPTS` 作为所有种类行合计上限，默认 50000 行，另限 64 MiB 和 `CONSOLE_EVIDENCE_TIME_BUDGET_SEC`，默认 2.5 秒。字节按原生紧凑 JSON 行计算。段内耗尽可用同一会话返回的游标继续，不能跨进程、重启或事务拼页。
- **总截止**　维护通道和 START 通道各受 `CONSOLE_DISPATCH_MAINTENANCE_IO_DEADLINE_SEC` 与 `CONSOLE_DISPATCH_IO_DEADLINE_SEC` 约束，默认均为 6 秒。直接调用未传总预算时最多 30 秒。耗尽总预算、断连、缺页、淘汰或监视失败时丢弃本次取证。校验在页间执行，不中断已经发出的 I/O。大运行需按同机实测给两个通道及数据库连接、临时磁盘预留容量，不能假设规模测试时间满足默认截止。
- **兼容与回退**　新恢复依据把 `exact_seal` 和 `prior_key_count` 冻结进新执行的请求身份，发送前重新核实。即使数量相同，正文、集合、运行、代次或进程身份变化也不能沿用原决定。正常重启后可以重建视图，已冻结的旧封存不能自动替换。历史数组仍可读，缺封存的在途旧恢复须先用原版排空或按受控核对流程处理。切换或回退前暂停新恢复和重跑，排空旧工单与 START，禁止新旧 Dispatcher 混跑。无需改表或重写历史快照。上述规则不改变脚本检查点、协作组唯一 ACK 或普通空运行的结算条件。

### 大运行证据分页查询与受控清理

- **运行事件分页**：`GET /api/v1/runs/<run_id>` 仅内联最近 100 条事件；超出时返回 `events_truncated: true`、`events_before_cursor` 与 `events_next_cursor`。调用 `GET /api/v1/runs/<run_id>/events?direction=desc&cursor=<events_before_cursor>` 可无重无漏回翻被截断的历史事件，调用 `?direction=asc&cursor=<events_next_cursor>` 可增量尾随新事件，并支持按 `source` 过滤。
- **提交明细分页**：`delivery_summary` 仅保留前 50 条提交编号预览及 `commit_range` / `commit_digest` / `watermark`；全量明细通过 `GET /api/v1/runs/<run_id>/commits` 按 `(sink_id, commit_id)` 游标分页读取（传入 `sink_id` 过滤时会校验游标归属，跨 `sink_id` 游标返回 HTTP 400）。
- **已结算明细与历史留存数据受控清理**：平台提供统一安全批清理模块 `strider_console.services.retention`，覆盖五类可增长历史表：`delivery_commit`（复用 `prune_settled_evidence`，保留 `delivery_summary`）、`run_checkpoint`（校验 7 项安全前提，绝不删活跃/未结案/在途恢复或被活跃子运行引用的检查点）、`run_quality_samples`（仅删 `finalized=True` 样本）、`alert_notification`（仅删 `sent_at IS NOT NULL` 已送达记录）与 `login_session`（仅删过期超宽限且无 `PENDING` 运维/诊断引用的会话）。
  - 预演统计（不删除）：`python -m strider_console.services.retention --dry-run --json`
  - 单次执行：`python -m strider_console.services.retention --json`
  - 后台定时自动维护（保守 opt-in，默认关闭）：在 `dispatcher` 环境变量设置 `CONSOLE_RETENTION_ENABLED=1`（可选调整 `CONSOLE_RETENTION_INTERVAL_SEC`、`CONSOLE_RETENTION_BATCH_LIMIT` 及各类保留天数）。

## 7. 版本升级、CI 门禁、产物只读访问与 E2E 核验

1. 按 `docs/delivery.md` 准备并核验新版本 `release-manifest.json` 对应的 Strider wheel；仓库已内置 `.github/workflows/ci.yml`（前端构建、后端全量回归 + 离线 DDL，以及基于实机 `mysql:8.4.6` + `redis:7.4.5-bookworm` Service Container 的迁移往返、`verify-e2e-live` 与留存清理干跑门禁）。
2. 构建新镜像。仅在可丢弃的隔离库使用 `./scripts/verify-mysql-migrations` 验证升降级。按[0021 切换说明](delivery.md#平台库从-0020-切换到-0021)暂停受理、核对在途和等待槽、停写并备份平台 MySQL，再运行一次性 `migrate`。
3. 用同一版本重建 `web` 与 `dispatcher`，避免旧写者继续派发。确认 `/healthz` 返回 `200`（`revision: "0021"`）且 `dispatcher` 心跳文件持续刷新。
4. 若本地部署需通过控制台提供已验收脚本产物的脱敏预览与审计下载，为 `web` 进程配置只读可访问的 `CONSOLE_ARTIFACT_ROOT`；Docker 节点池模式自动经 `CONSOLE_NODE_LOG_PROXIES` 访问节点代理的 `/internal/artifacts/{preview,download}` 端点。多节点共享外部会话使用 `RedisCasSessionStore` 时，必须对接独立业务会话 Redis，严禁复用 Console 控制 Redis。
5. 上线前可运行 `./scripts/verify-e2e-live --mode local-smoke`（可按需追加 `--mysql-url <dsn> --redis-url <url>`）执行交付兼容、三类代表任务与实机往返一站式门禁核验。
6. 若新部署与旧版本共享业务存储且发生协议切换，遵循平台 `cold_cutover_required` 保护：先排空并结算旧版本运行，再隔离存储完成冷切换。

## 8. Strider 1.0.0a7 的切换限制

a6 与 a7 的协议版本相同，制品摘要不同。使用 MySQL 初始化命令或驱动配置文件时，事务写入与收据须共用同一连接池。正式切换前停写，排空或隔离未决运行和工单，核实所有节点的配套制品，禁止新旧 Dispatcher 并行写入。回退时保留新证据，恢复匹配的 Console、清单、框架和镜像，旧端不得接管 a7 未决执行。

### START 与停止

平台库的 START 行在调用前持久化一次性 `start_permit_v1`，绑定领取代次、执行 ID、控制 ID 与摘要。最终核验和消费在同一短事务内完成，提交后才调用控制端。回查如遇同代未用许可，先核对原 ID 的创建记录及预留。无记录且无预留才能在 RUN 下重新领取并重走完整准入。非节点部署若带部署身份，消费许可前再次核对路由、修订、身份及最新就绪报告。报告过期、报错或身份变化时不创建控制对象。STOP 先冻结发送，核实未创建才撤销占用。已有记录继续跟踪原对象和退出证明。预留残缺、身份冲突、历史许可缺失，或许可已消费但回包丢失，都不凭空读补发。

依赖平台 MySQL 的连续历史与独占写端。**恢复平台库备份前必须停写，恢复后先隔离 Dispatcher 并离线核对在途 START。** 旧快照可能重新显示已使用的许可。核销前禁止恢复自动派发。该标志使用现有 JSON 字段，不迁移旧行。回退前以新读端核实所有未决许可，保留原代证据。

### 业务证据与运行约束

- 预检、部署修订和运行快照记录运行队列的完成保留秒数与容量。旧部署需重新预检并登记。旧运行的普通结算仍按可用证据核实，依赖 TTL 的恢复在缺少配置时阻断。过期与容量淘汰分别核对。内存 AirSpider 按实际队列和运行绑定的事件库存识别。
- Worker 在首个业务动作前核实真实连接、运行命名空间、派发及批次、静态目标与写入策略。受控并发或分区写入还须在事务中验证实际写入行。预检结束或守卫在启跑前拒绝时，通过框架的 `close_unstarted_worker` 释放默认任务工厂自建资源。借用资源由原持有方管理，自定义关闭钩子须自行完成清理。禁用墓碑、物理分区值会折叠或无法确认唯一性时，不能套用默认假设。
- 普通 Redis Spider 四种恢复设置均以原生库存结算。无恢复计划的空执行例外不扩展到恢复运行。无论 Redis 是否重启，任务直接输出仅在同一事务内能关联已提交派发与原任务身份时从请求完成下限剔除。直接 ID 与真实排队请求重名时报告 `queue_evidence_lost` 并保留业务占用。
- 后台 v2 单目标终检在同一只读快照按主键分段核对收据，默认 50000 条不再作为该路径的总上限。显式上限及精确准入的预算继续生效。超时或缺页不能当作完整交付。跨轮续读需要以下可选版本合同。
- 恢复工单保留原拒绝码，已知原因见 `result.evidence_reason`，自动恢复见 `detail`，发送前拒绝见未启动事件。请求集合不一致、已完成无提交和缺收据分别显示。新普通 Spider 允许凭已冻结并履行的逐请求证明核实分流、合法零输出和校验跳过。未确认的义务报 `output_pending`，证明与目标、行数或代次不符报 `output_mismatch`。旧队列仍按各目标请求集合一致、已完成必有提交核验。


### 逐请求恢复和后台收据续读

两仓须同时具备 `bind_output_routes(..., retain_proof=...)` 与 `receipt_progress`。升级前排空原执行、恢复工单和待发 START，旧运行留原读写端处理。可恢复的普通 Redis Spider 完成记录会将独立容量基线标为 `1:output:v1`。同一命名空间不能混写证明策略。部分写入后中断或改变路由不得靠重开租约消除原义务。首次决定后继和发送前各核一次完整 F11。即使合法零输出或校验跳过，终态记录、输出索引和完成墓碑也须对应，缺证不得恢复。最终业务门槛独立核算。回退前先用新读端排空，禁止重置基线或清除历史证明来切换版本。

新建的无恢复（`recovery_mode=none`）普通单 Redis 事务 Spider 在快照中冻结 `retain_output_proof=false`，通过既有运行指令和资源摘要交给 Worker。重试与 ACK 仍校验冻结义务、代次和围栏。成功后只保留原成功结果与完成墓碑，不追加 `output:` 索引和结果内的输出证明，容量基线仍为 `1`。此类运行不能原地恢复，可独立重跑。试运行、旧快照缺字段、协作和任务类保持原行为。

恢复后继 START 还要求两端同时支持 `exact_view(send_keys=...)`、`verify_send()` 和 `create_run_once(before_publish=..., attachments=...)`。新封存纳入成功尝试身份的摘要，旧封存无法替代新证明。同版本旧包也须通过能力检查。旧工单不得手动替换摘要，原配对排空或按受控退场流程处理。缺失冻结治理配置的旧快照仍可按原版读取，重新预检后仅新运行可取得新配置。

普通单 Redis Spider 恢复采用 Redis 6.0.9 及以上的监视语义，取证前另保留两条监视连接。标准 MySQL 8 InnoDB 账本需允许 REPEATABLE READ 下的锁定读。取证时以 NOWAIT 锁定本运行的收据及提交索引范围，可能暂时延迟并发写入。控制创建调用返回或抛错后、平台结算和再次取锁前即释放取证资源，提前退出也清理。清理异常记录日志，沿用原派发结果。发生争用、连接变化、证明过期或超过原截止则停止本次发送。协作组在资源检查后重新读取每位成员的报告，按同一时刻应用 15 秒限期。平台锁内不重扫业务库。普通恢复在消费许可前及控制端读取前序后各验证一次，模板和指令与 START 在同一控制脚本发布。最终检查与跨库命令之间仍有传输和进程调度间隔，故障后只按原 ID 和原许可查证，不能假定各存储共同提交。

跨轮核对仅适用于标准 MySQL 8 InnoDB 表及只读 REPEATABLE READ。可在另行批准的停写升级窗口，用专用连接对目标业务库显式执行一次 `strider.pipelines.receipt_progress.install_receipt_epoch(cursor)`，核对 `receipt_epoch(cursor)` 返回版本并验证可见性。该入口含 DDL，遇到同名对象即停止，部分安装须离线查明。平时启动、预检与结算均不改表。没有版本可见时每轮完整重读。后台默认每目标每轮最多 50000 条，每页至多 5000 条，受 2.5 秒证据预算和调度总截止共同约束。必须给全量统计、当轮提交复核和平台归档终检留出时间。极多提交的任务仍需单独验证。

新增的 `delivery_summary.basis.receipt_progress` 仅在同库、同运行、同目标、同内容提交、同变更版本和同收据总数下使用。每轮核实标准唯一键。页丢失、连接异常、来源改变或游标无效均不能拼接。仅位置和开放批次余额可留待复查，未封口保留业务占用。变更触发器覆盖普通 UPDATE、DELETE，新增由总数识别。禁止在有效期内绕过触发器做级联更改、TRUNCATE、换表、恢复备份或切换实例。维护时排空并重建全新版本，旧进度自动失效。回退到不支持续读的匹配版本前先停写排空，切换后只读完整快照，不据旧进度放行。
