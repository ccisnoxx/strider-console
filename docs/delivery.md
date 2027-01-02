# 独立交付与复验手册

本文档说明如何按联合发布清单完成 Strider Console 的独立构建、协议能力核验与回归复验。当前清单可直接下载 [Strider 1.0.0a7 预发布](https://github.com/ccisnoxx/strider/releases/tag/v1.0.0a7)的 wheel。

## 1. 联合发布清单（`release-manifest.json`）

仓库根目录的 `release-manifest.json` 是跨仓交付的唯一事实源，固定了以下信息：

| 字段 | 作用 |
| --- | --- |
| `console.schema_revision` | 平台数据库要求的 Alembic 迁移版本（当前 `0021`） |
| `console.python_version` / `base_image` | 运行时 Python 与基础镜像版本 |
| `strider.commit` / `tag` / `version` | 固定依赖的 Strider 源码提交、候选标识或公开标签与精确包版本 |
| `strider.wheel_sha256` | 交付原件 wheel 文件的整包 SHA-256 |
| `strider.content_sha256` / `file_count` | wheel 中全部 `strider/**` 源码文件的确定性 SHA-256（不受 zip 构建时间戳影响） |
| `strider.published` | 上游 Strider 标签与 wheel 是否已公开发布可达 |
| `protocols.*` | 控制协议、证据 schema、存储 schema、Redis 持久身份、结算适配器版本与必需能力列表 |
| `services.*` | 验证配套的 Redis 与 MySQL 官方镜像版本 |

## 2. 独立构建与全新副本复验

在全新克隆的仓库根目录执行 `./scripts/prepare-delivery`，当前版本默认采用方式 A。该脚本会自动读取 `release-manifest.json`，完成 wheel 获取、摘要校验、隔离虚拟环境安装、协议能力核验、前端构建与后端回归测试，并将已校验的 wheel 输出到 `.delivery/` 供镜像构建复用。

### 方式 A：从公开清单独立构建

```sh
unset CONSOLE_RELEASE_MANIFEST STRIDER_WHEEL STRIDER_REPO
./scripts/prepare-delivery --write-evidence .delivery/verification.json
```

脚本从清单的 `wheel_url` 下载 wheel，核对整包 `wheel_sha256` 和内容 `content_sha256`，创建 `.venv` 并验证运行时能力。报告在前端构建和后端回归前写入，须确认两者成功、末行输出 `PASS: prepare-delivery` 且退出码为 0。

### 方式 B：使用已归档的同版 wheel 原件

```sh
./scripts/prepare-delivery \
  --wheel /path/to/strider-1.0.0a7-py3-none-any.whl \
  --strider-repo /path/to/strider \
  --write-evidence .delivery/verification.json
```

`--wheel` 离线预制包路径与生产 `console.Dockerfile` 现已默认强制校验整包 `wheel_sha256`（`--strict-wheel-sha256` 仍保留兼容）。

### 方式 C：从固定 Strider Git 仓库重建 wheel 并逐文件核对

复建时单独存放 wheel、虚拟环境和报告，避免覆盖方式 B 的同名文件。

```sh
./scripts/prepare-delivery \
  --strider-repo /path/to/strider \
  --output-dir .delivery/rebuild \
  --venv .delivery/rebuild/venv \
  --write-evidence .delivery/rebuild/verification.json
```

脚本会验证指定仓库中存在 `strider.commit`（`0b83ab0886beb4e0ab848f6a9e3923732a404e8b`），通过 `git archive` 导出纯净源码树并用 `uv --no-cache build --wheel` 构建，再以显式源码重建溯源模式（`--strider-repo ... --allow-source-rebuild`）与该提交的 `git archive` 逐文件比对、核验 `content_sha256` 并在核验证据中记录新制品的完整 `wheel_sha256`。复建件仅用于核对源码，不得替代方式 A 或 B 的交付原件。

## 3. 单独执行交付核验（`scripts/verify-delivery`）

```sh
# 1. 核验预制 wheel（默认同时强校验整包 wheel_sha256 与确定性 content_sha256）
python3 scripts/verify-delivery --wheel .delivery/strider-1.0.0a7-py3-none-any.whl

# 1b. 若为本地从固定 Git 提交重建的 wheel，必须同时指定 --strider-repo 与 --allow-source-rebuild
python3 scripts/verify-delivery \
  --wheel .delivery/rebuild/strider-1.0.0a7-py3-none-any.whl \
  --strider-repo /path/to/strider \
  --allow-source-rebuild

# 2. 核验当前虚拟环境已安装的 Strider 满足全部必需协议能力与精确版本
.venv/bin/python scripts/verify-delivery --installed --require-exact-version

# 3. 仅在 published=true 后核验上游公开标签与 wheel URL 可达性（只读）
python3 scripts/verify-delivery --check-remote

# 4. 生成绑定当前 Console 提交与制品摘要的复验证据
.venv/bin/python scripts/verify-delivery \
  --wheel .delivery/strider-1.0.0a7-py3-none-any.whl \
  --installed --require-exact-version \
  --write-evidence .delivery/verification.json
```

### C01 实装准入

当前清单锁定签名标签 `v1.0.0a7`（`0b83ab0`），`published=true`。方式 A 下载的原件包含 188 个框架文件。可用下列命令额外核对冻结提交、整包及内容摘要和实装。旧版 [a6 预发布](https://github.com/ccisnoxx/strider/releases/tag/v1.0.0a6)（`98500c1`，188 个文件）不可替代。

```sh
.venv/bin/python scripts/verify-delivery \
  --wheel .delivery/strider-1.0.0a7-py3-none-any.whl \
  --strider-repo /path/to/strider --verify-file-sha256 --installed
```

- CLI 的 `--installed`、Dispatcher 的 Control 初始化、Node Agent 加载部署共用只读检查。清单按显式 `--manifest`、环境变量 `CONSOLE_RELEASE_MANIFEST`、项目文件的顺序选取。没有清单或无法读取即拒绝。实装必须精确匹配包版本、导入目录、框架文件数与内容摘要。兼容保留 `--require-exact-version`。部署发布物也必须指定相同版本。
- Console 支持的 API 为 `strider.console/v1`。控制、证据、存储、Redis 身份、Strider 事务结算适配器要求字符串 `"3"/"2"/"3"/"1"/"2"`。清单和 `strider.protocols.console_protocols()` 须各自匹配，完整列出九项能力且不重复。另核对原生接口、参数及控制记录的内存往返。即使九项能力齐全，a3 的控制与存储协议仍为 v2。a4、a5、a6 与 a7 的协议一致，版本和内容摘要不同。当前清单拒绝 a2、a3、a4、a5、a6 及缺证版本启动新执行。PythonScript 仍按 v1，历史事务结果须按原冻结版本读取。
- 原始 wheel 整包和 Git 对象在交付时校验。后台启动不依赖保留压缩包或 Git 目录，不发命令、不写业务表。探针不证明结算、独立退出、恢复或真实写入已完成。C01 不自动放行 G1，仍须验证新事务适配器、旧快照、协作证据、预检及完整业务链。

## 4. 验收矩阵与历史实测记录

下表列出 Alembic 修订 `0020` 的历史覆盖范围和复验入口。当前两仓的验收结论须以同一组制品的实际结果为准。

| 验收域 | 覆盖能力与关键约束 | 回归与实栈验收依据 |
| --- | --- | --- |
| 通用项目结算与准入 | 可注册版本化结算适配器；未支持入口在发布/部署/触发前拒绝（HTTP 422）；非 `catalog` 项目完成首轮结算释放并启动第二轮 | `backend/tests/test_settlement_admission.py`、`backend/tests/test_non_catalog_end_to_end.py`；生产 Docker Compose 全栈双项目回归 |
| 业务 Redis 持久身份与重启恢复 | 拆分持久 `dataset_id + generation` 与临时 `process_run_id`；保留数据重启后单实例结算/恢复与协作组结算继续完成；旧备份丢证据以 `queue_evidence_lost` / `queue_unverified` 保守阻断 | `backend/tests/test_redis_identity_restart.py`、`backend/tests/test_core_contracts.py`；真实 `docker restart` 与旧 RDB 回档实栈验证 |
| 独立交付与生产部署 | 联合清单 `release-manifest.json`、双摘要校验、能力矩阵探测、多阶段 Gunicorn 非 root 镜像、PID 1 `SIGTERM` 优雅退出 | `backend/tests/test_delivery_pipeline.py`；`scripts/verify-delivery --installed --require-exact-version` |
| 调度与派发故障隔离 | 独立计划推进线程；STOP/START/对账/协作组独立批次与耗时预算；START 按路由到期数量限制槽位，单条按主键领取并重新核验状态，保留并发配额、公平轮转与指数退避/半开探测 | `backend/tests/test_scheduler_isolation.py` |
| Docker 远程日志与结构化指标 | 节点侧非阻塞采集（`strider.event` / `strider.metric.json` 脱敏与单调序号）；支持中央 Journal 与受控节点代理（`CONSOLE_NODE_LOG_PROXIES`）；详情显式返回后端能力矩阵 | `backend/tests/test_docker_telemetry.py` |
| 人工核对与受控结案 | 工单化只读视图（有界读取最新 `assessment`）与 `reverify` / `release_verified_exit`；强校验 `expected_owner_epoch`、`expected_generations`、`evidence_ref` 与在途租约，不伪造 `acceptance_status=PASSED` | `backend/tests/test_manual_review_closure.py`；`backend/tests/test_final_acceptance_boundaries.py` |
| 证据增量化、封口与双向分页 | `adapters/strider/commits.py` 同只读快照游标分页与 `(COUNT, MIN, MAX)` 封口证明（未封口必报 `evidence_scan_incomplete`）；紧凑摘要（50 条内联预览、`commit_digest`、`receipt_digest`）；`detail()` 返回 `events_before_cursor`（配合 `direction=desc` 精准回翻截断历史）与 `events_next_cursor`（配合 `direction=asc` 增量尾随）；`/commits` 支持含冒号 `sink_id` 并拒绝跨 `sink_id` 游标；五重守卫 `prune_settled_evidence()` | `backend/tests/test_evidence_incremental_pagination.py`；`backend/tests/test_final_acceptance_boundaries.py`；真实 MySQL 8.4.6 350 条提交 5 批增量封口、双向事件分页与触发器/外键约束下受控清理实测 |
| 受信任细粒度资源锁与 InnoDB 并发 | `exclusive_table` / `partition_mutex` / `concurrent_write` 清单声明；`preflight.py` 自动查询 MySQL `information_schema.COLUMNS` / `STATISTICS` 与 `MysqlPipeline.insert_policy` 签发 `sink_isolation` 证明（经 `readiness.py` 与 `publications.py` 透传并拒绝 HTTP 422 `isolation_unverified`）；任务源与批次协调器永远独占、结算期核验实际 `write_policy`；`resources.reserve()` 按作业槽 -> 排序表锚点 -> 剩余键加锁。预占及恢复时的新节点槽先按主键插入或更新，再锁定读回持有者和代次，避免在不存在的键上先持有间隙锁。已有互斥锚点不因分区申请而推进代次，冲突回滚本次全部变更 | `backend/tests/test_resource_lock_policies.py`、`backend/tests/test_preflight_isolation_probe.py`、`backend/tests/test_final_acceptance_boundaries.py`；Stage5 要求六连接反序首次申请双表一次完成，一名持有者和五名明确冲突者。真实 MySQL 8.4.6 9 种 DDL `information_schema` 探测实测、InnoDB 12 线程全向跨模式锁竞争与 15 轮双表反序并发压测零死锁、零双授 |
| TaskSpider / BatchSpider 零计数兼容 | 实证对齐 Strider `1.0.0a2` 的 `RunResult.to_dict()` 双零省略行为：保留 `task.no_run_receipts` 与 `missing_evidence=source_settlement` 护栏，显式零账本下与 `BatchSpider` 共用统一源计数核对 | `backend/tests/test_core_contracts.py` |
| 统一任务执行与检查点/产物/会话闭环（RFC-002） | 零改造普通 Python 脚本 Runner、受控脚本产物独立核验/脱敏预览/摘要下载、Opt-in 检查点断点续跑时间线、受控共享会话池（Redis Lua CAS + 单刷新者）与样本试运行 Schema 漂移安全预填 | `backend/tests/test_verify_e2e_live.py`、`frontend/e2e/console-smoke.spec.ts`；`scripts/verify-e2e-live` |
| 生产治理与告警审计中心（WP42–WP44） | 单作用域操作审计中心、活跃/已恢复告警与三态通知投递中心（`0018` 扩宽 `reason VARCHAR(64)`）、作业定时计划受控批量暂停/恢复（`READ COMMITTED` + 逐作业修订 CAS） | `backend/tests/test_governance_and_batch_schedules.py`、`frontend/src/__tests__/Governance.test.ts` |
| 激活影响预检、受控回滚与 CI 服务令牌（WP45–WP46） | 预检与 `_activate()` 单源复用（`GET /api/v1/deployments/<id>/impact`）、受控回滚候选与 CAS 回滚；`0019` 新增单作用域 `service_token` 表（仅存 SHA-256 哈希，严禁 `deployment.activate`）与 `ix_audit_scope_action` 复合索引 | `backend/tests/test_activation_impact_and_rollback.py`、`backend/tests/test_service_tokens_0019.py`、`frontend/src/__tests__/VersionDialog.test.ts`、`frontend/src/__tests__/Members.test.ts` |

### 常规回归与核验命令

```sh
# 1. Flask 托管测试需要 frontend/dist，Redis 重启测试需要 PATH 中有 redis-server。
npm --prefix frontend ci --no-audit --no-fund
npm --prefix frontend run build
PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -q

# 2. 前端 Vitest 单测与 Playwright 浏览器 E2E
npm --prefix frontend run test
PLAYWRIGHT_CHANNEL=chrome npm --prefix frontend run test:e2e

# 3. Web 进程隔离检查（确保 API 进程不加载控制派发与执行端模块）
PYTHONPATH=backend/src .venv/bin/python -c "
import sys, strider_console.api
for mod in ('strider_console.adapters.strider.dispatch', 'strider_console.adapters.strider.output', 'strider_console.dispatcher'):
    assert mod not in sys.modules, f'unexpected import: {mod}'
print('Web isolation OK')
"

# 4. 方式 A 构建后，在同一副本执行公开来源与实机验收。迁移往返仅可使用可丢弃的独占测试库。
.venv/bin/python scripts/verify-e2e-live \
  --require-published --check-remote \
  --mysql-url "${TEST_MYSQL_URL:?}" --redis-url "${TEST_REDIS_URL:?}" \
  --write-evidence .delivery/e2e-acceptance.json
```

### GitHub Actions 全量回归

PR 和 main 的 [CI](../.github/workflows/ci.yml) 在 GitHub 托管运行器上执行。Action 使用原生 Node.js 24 运行时，前端项目仍用 Node.js 22。

- [Vitest 报告器](../frontend/ci-reporter.ts)核对原始状态、预期失败标志和重试次数，Playwright 逐条核对 JSON 报告。空报告、跳过、待实现、预期失败和重试后通过均不予接受。浏览器只安装项目使用的 Chromium headless shell。
- [浏览器系统依赖](../scripts/ci_playwright.py)在托管 Ubuntu 上并行刷新 APT 签名索引和构建前端。仅使用运行器的 `ubuntu.sources` 和本次作业独立的索引目录，避开预装的第三方软件源。只省去命令行提示所用的 command-not-found 元数据和翻译，保留所有发行版软件包索引。索引刷新、依赖查询、下载、安装和复查使用同一份 `APT_CONFIG`，任一索引获取失败仍阻断验收。为 `_apt` 在 `/tmp` 下单独建立可遍历的目录，仅存公开配置、索引与归档，随一次性运行器销毁。两者及迁移引用检查均通过后，用锁定的 Playwright 查询 Chromium 所缺的库、字体及升级项。只缓存 `.deb`，缓存键包含运行器架构与包清单摘要。PR 只读，只有 main 推送的浏览器作业通过后才保存。即使命中缓存也逐包按本轮索引验证 SHA-256。未命中时从 Ubuntu 官方主站最多并发预取 3 个包，缺项交给原 APT 源补齐。禁止安装阶段联网取包，安装后再次执行 `playwright install-deps --dry-run chromium`。日志 `PLAYWRIGHT_APT` 列出总包数、命中数及 APT 补取数。
- 常规后端作业在同一台 x64 主机并行构建 Console、Node Agent 和完整的扩展测试镜像。两份生产镜像在各自专属内容之前安装并核验相同 Python 依赖，供本轮 BuildKit 复用。扩展组直接核验 wheel、准备 MySQL 镜像、构建并核对实装。三份镜像都必须构建成功。检查 Node Agent 入口和内置的 Docker CLI，从 Console 镜像提取前端，检查派发入口、Alembic 版本和静态文件，再运行 Flask 验收。Redis 服务端来自清单固定的镜像。测试夹具核对回环端口上的 Redis 进程身份，使用临时目录。
- 仅 CI 通过 `-p ci_replay` 加载[分组插件](../scripts/ci_replay.py)。常规 JUnit 不允许重复、跳过或失败，[129 项 Redis 用例](../backend/tests/ci_redis_cases.txt)和两个 schema 检查必须各通过一次。再次开启 MySQL、Docker 和大规模开关收集完整参数名，逐名比对常规通过项及两份实机分组的并集。实机结果各自按清单验证，任何一组遗漏都不通过。
- 提取 Redis 并清理临时容器后，先确认引擎为空，再并行启动常规 pytest 和三份镜像构建。常规组不使用 Docker。Stage5 与扩展组分别等候同一把文件锁，并核对本轮成功记录。任一生产镜像构建、入口、静态文件或临时容器回收失败均留下空文件，阻断两组验收。核验成功并再次确认引擎为空后，[extended](../backend/tests/replay_extended.txt) 才接管空的独占引擎。常规与扩展分别生成 JUnit。等待两者结束后核对退出状态，任一失败均阻断验收。单目标和双目标核销在同一快照中直接统计总数与各目标的精确匹配数，计数之和不符即拒绝。更多目标仍按冻结范围分组。实机与扩展组还将 PyMySQL 连接告警作为测试错误。扩展组包括 6 项真实锁等待与超时、真实业务库直方图与深链接，以及 4 项 500,001 行回执核销，交叉验证两种提交密度与默认、指定时间预算。分容器时报告 MySQL 表空间大小，不能据此推算磁盘峰值。
- 专用作业的 `ci` 合并 [149 项交付专项](../backend/tests/replay_cases.txt)和 [131 项补充用例](../backend/tests/replay_ci_extra.txt)，使用正式 wheel、内部网络、临时 MySQL 和真实 Worker。280 项均须逐名通过，包括两项 500,001 行的 Worker 结算。
- 实机迁移作业核对已发布的 Strider 标签、源码、wheel 和安装结果，运行 MySQL 往返迁移、Redis Lua CAS 与保留策略试算，随后释放两套服务。两份生产 Compose 配置均用示例参数解析，镜像入口检查禁用网络，不启动生产栈。

新增测试默认在常规作业执行。若需独占环境，请同步调整清单和分组数量，保留完整参数 ID。

#### 业务链、容量与升级回退

PR、main 推送和手动 CI 均执行下表三组实机回归。三组分别使用原生 `ubuntu-26.04-arm` 托管运行器，减少不同 x64 处理器对批量读写和进程启动耗时的影响，每组限时 35 分钟。常规后端、扩展组、生产镜像入口和实机迁移仍在 x64 上验证。升级回退与前端构建同时启动，独占本机完成回退验收后再启动两套故障库。前端构建结束后启动容量、280 项实机及 G1 作业。恢复与任务链在 Playwright 作业结束后启动。两个前置作业失败时仍须分别运行后续验收，工作流取消时停止。宿主机只准备并验证 wheel，依赖安装、`pip check` 和实装兼容性探测均在重放镜像中执行。每台运行器只构建一次当前镜像，按表中顺序逐组执行。每组结束后检查容器、卷和自建网络均已清空。同一引用的新运行取消旧运行。任一组失败不会中止其他组，也不能通过整轮 CI。

CI 给重放入口传入 `--parallel`。同一运行器先独占完成三档容量验收。10 万条精确读取耗时达到 11 秒时，托管运行器上的[实机分组](../scripts/ci_replay.py)把 280 项分为三路。100 条一批的结算与 Stage5 及除 50,000 行分页边界外的 C06 同组，1000 条一批的结算排在其他本地 Worker 用例之后，第三路先执行 15 个无需 MySQL 的 Docker Worker 用例，再执行 C10、C11 及该分页边界用例。低于 11 秒时，托管组第一路执行 100 条一批的结算、C06、Stage5 和其他本地 Worker，第二路依次执行 Docker Worker、C10 与 C11、1000 条一批的结算。两路分别为 115、165 项。未先跑容量验收或本地并行快档仍各跑 140 项。两项 500,001 行结算位于不同组的开头和末尾。启动命令确认后，控制器直接等待子进程，每秒仍调用真实 Supervisor 处理续租和对账，保留 600 秒总时限及原退出证明要求。计时只影响调度，不改变测试预算。四组业务场景仍各按清单交错分成两份，每份有独立网络、凭据、服务、控制器和结果目录。所有分组结束并逐名核对完成记录后才通过。容量测试与升级回退始终独占运行器，默认本地重放仍串行。显式开启本地并行且达到 11 秒时，仍由两组独立数据库运行 132、133 项，第三组只运行 15 项无需数据库的 Docker 场景。

仅托管运行器并行执行的 280 项共用本轮独占的 MySQL 实例。控制器各有独立网络命名空间、私有 Redis 和结果目录。收据夹具按用例新建 UUID 命名的数据库并在结束后删除，通过只读挂载的 Unix socket 目录连接。只有 Stage5 所在的控制器接入临时内部网络，持有平台库的专用 TCP 凭据。各控制器退出并检查残留 Worker 后才回收 MySQL、卷和网络，任一路失败都阻断验收。其他重放组的数据库生命周期不变。

pytest 分组在同一次 Docker exec 中通过 TCP 探测独占 MySQL，最多 90 次，单次 exec 总超时 100 秒。托管的容量、280 项、扩展组与业务场景各用独占匿名卷，退出时连卷删除。每例仍单独建库。仅使用 UTC 数字偏移或系统时间，初始化跳过命名时区表。各库设置 `MALLOC_ARENA_MAX=2`，提交线程直接写 redo，日志缓冲区 8 MiB，保留逐笔刷盘、二进制日志同步及性能监测。使用 `fsync`，每个实例的少量连接共享一份打开表缓存，表定义缓存 400 项。默认未启用的全局语句长历史预留 256 条。

| 临时库 | 缓冲池 MiB | redo 容量 MiB | 打开表缓存 | 每表独立文件 |
| --- | ---: | ---: | ---: | --- |
| 280 项 | 96 | 128 | 1024 | 关 |
| 扩展 | 48 | 128 | 1024 | 开 |
| 容量 | 48 | 128 | 1024 | 开 |
| 业务场景 | 16 | 32 | 256 | 关 |

容量组保留三档全量读写和分组判据，扩展组保留表空间实测。280 项与扩展组结束时由 `MYSQL_CACHE` 报告缓冲池读、日志等待和表缓存计数。三组启动后通过 `MYSQL_RUNTIME` 核对上述 MySQL 变量、会话时区、命名时区行数和长历史消费者。升级回退、迁移门禁和本地重放配置不变。

托管 CI 并行执行时，业务场景每个独占实例只运行半份清单，最多 11 个场景。各场景使用不同的库名，语句摘要表按每个场景 512 条预留，默认未启用的全局语句长历史预留 256 条。保留逐线程历史、语句摘要和锁监测。每份清单完成后、回收实例前，通过 `BUSINESS_MYSQL` 核对逐笔刷盘、二进制日志同步、性能监测、缓冲池、表缓存分区、两项预留及两个消费者的实际状态。摘要为空或出现溢出合并行均阻断验收。

GitHub 托管的 280 项、扩展组和四组业务场景用 OpenSSL 默认目录按需读取系统根证书，避免 PyMySQL 每次创建 TLS 上下文时解析整个证书包。启动分组前，用当前重放镜像在无网络容器中根据系统证书包重建参照索引，逐组比对现有目录的证书内容，确认默认校验及主机名检查开启。校验失败直接终止。`REPLAY_CA` 报告根证书数、目录及两种方式创建默认上下文的平均 CPU 毫秒数。仅这些测试控制器设置空的 `SSL_CERT_FILE`，保留原来的 `SSL_CERT_DIR` 和显式证书参数。容量、升级回退、本地重放与生产镜像配置不变。

280 项的 C06 建库、写入和独立校验夹具只加载各自临时 MySQL 的公开 CA 证书并要求服务端证书校验。证书随 socket 卷回收。生产读端、Worker 和宿主机的信任设置保持不变。

两项大批量 Worker 场景在 JUnit 中记录 `WORKER_CPU`。它分别报告子进程 CPU 时间、退出后控制器核销的 CPU 时间及两段墙钟时间，单位均为秒。控制器从 Worker 退出到释放资源之间仍逐轮验证收据进度。MySQL、Redis 与其他进程的开销计入整机 `CI_USAGE`，两项指标不能相加。v2 收据需要总数时，在同一个只读快照内合并冻结范围检查和计数。跨轮必须重新读取，不以历史计数代替当前证据。

测试夹具仅复用 SQLite 建表后的空库字节和有限数量的 SQL 模板。每个内存库独立持有连接和数据页，文件库仍执行建表检查。恢复计时、调度和人工复核按场景创建所需角色，鉴权用例仍执行正式的账户创建、登录和授权流程。

[重放镜像](../backend/tests/replay.Dockerfile)在专用引擎内通过 BuildKit 挂载 pip 下载缓存。新旧 wheel 仍逐个验证，分别在干净基础镜像内安装和执行 `pip check`。构建时预编译应用和迁移，保留依赖字节码并缓存构建驱动实际导入的标准库模块，测试运行时仍禁止写入。

G2 恢复 Worker 有时只剩一条请求，可能在 Supervisor 返回前结束。验收夹具通过独占业务 Redis 按新控制 ID 确认就绪，控制器核对运行态、执行代次、容器引用、镜像和心跳后才放行。任一侧等候超过 18 秒即失败。原有退出证明及资源核销检查保持不变。

托管的 `g2`、`c10` 和 `faults` 将协作和接管场景错开，分别在第二路末尾运行 `conflict`、`batchtakeover` 和 `fresh`。故障组第二路先运行 `rerun_stop` 再运行 `race`，将 `group_backup` 移到 `auto` 后，减少与第一路的 `stop`、`wire` 同时拉起多个 Worker 的机会。[业务驱动](../backend/tests/replay_driver.py)在每个独立场景容器内预导入模块，确认父进程只有单线程后，用 `gc.freeze()` 避免循环回收写入导入阶段的共享页，再分别派生控制器和一次性派发进程。父进程不运行场景，不持有控制器创建的连接，不从已有 HTTP 线程的控制器直接派生。每次调用都通过本场景的匿名管道传递当前环境，在新子进程中执行 `strider_console.dispatcher --once` 模块入口，重新创建数据库连接、路由和派发状态。30 秒超时或非零退出均阻断验收。G1 每个场景的首次派发、升级回退和本地重放仍直接启动解释器。G1 后续派发使用同一个业务驱动，保留真实 Worker 与首次、重复结算核对。G1 的 STOP 场景在已进入运行态的 Spider 启动回调中报告就绪，等待控制信号和执行器停止，禁止投种。仍检查停止前的占用、停止回执、独立退出证明和零业务写入。

[运行器资源测量](../scripts/ci_resources.py)从主仓库检出完成后持续到最后一个业务步骤结束，包含该时段内的系统、Docker 引擎和容器。每个作业的 `CI_USAGE` 记录整机 CPU 秒、采样内存峰值（MiB）、样本数和最大采样间隔。CPU 统计 Linux `/proc/stat` 中的 user、nice、system、irq 与 softirq 增量，按系统时钟频率换算。内存每 250 毫秒读取一次 `MemTotal - MemAvailable`，更短的尖峰可能漏采。主机启动、服务预置、首次检出和 Action 收尾在测量范围外。

汇总时只累加各作业的 `job.cpu_seconds`。`ci` 是其中 280 项从开始到清理检查结束的子区间，不能重复相加。`CI_MEMORY_MIB` 从所示 Unix 秒起逐秒列出采样峰值，缺测为 `null`。按同一秒对齐后求和可估算多机同时占用，不能直接累加各自的整轮峰值。`CI_TIMINGS` 按分组列出各用例完整名称和 JUnit 耗时。`ci.complete` 为假时只保留故障诊断数据，不纳入通过样本。

在独占引擎校验 wheel 后，先准备当前分组所需的 MySQL 镜像。业务场景和升级回退还需要独立的 Redis 镜像。已有清单指定的本地标签时直接复用，缺失时在构建前拉取。仅对镜像拉取返回的 HTTP 502、503、504 网关或服务暂时不可用错误最多重试两次，其他错误立即失败。创建这些服务容器时禁止拉取，避免运行到后续分组才访问镜像仓库。

| 重放分组 | 验收内容 |
| --- | --- |
| `scale ci g1` | 0、1 万、10 万三档的摘要与精确读取，上述 280 项，11 个结算场景的首次和重复结算 |
| `g2 c10` | 8 个恢复场景，21 个任务和批次场景 |
| `upgrade faults` | a6 到 a7 冷切换与独立回退，清理后运行 16 个故障注入场景 |

[升级驱动](../scripts/replay_upgrade.py)使用独立的探针和完整恢复环境。探针核对未决阻断、原键重放和旧部署拒绝。完整恢复先停写并保存临时 MySQL 与 Redis 的数据卷，确认所有写端和数据库进程已退出，再用只读源卷复制。先验证备份可恢复，再核对冲突阻断、新域 Docker Worker 写入、从升级前副本回退和升级后证据保留。[阶段断言](../backend/tests/upgrade_acceptance.py)分别在配套镜像内执行。旧读端可解码保留的历史回执，禁止接管新执行。测试仅使用内部网络与一次性数据，不连接已部署实例。

### 当前已知交付边界

- **上游制品**　`strider.published=true` 表示 GitHub 标签与 wheel 已公开可用。用 `--check-remote` 检查远端可达性，按第 3 节核验制品和实装。生产切换另行验收。

#### 在专用引擎重放实机专项

在干净检出的仓库根目录运行 [replay-console](../scripts/replay-console)。使用 Python 3.12 和一次性、独占的 Linux Docker 引擎。默认交付重放要求本地镜像具备 RepoDigests。引擎须提供容器可用的 `/usr/bin/docker` 和 `/var/run/docker.sock`，允许在构建时安装 Python 依赖。须预先创建指向该引擎的独立 context，禁止指向共享环境。容器、卷和自建网络必须为空。以下镜像标签取自当前联合清单。

```bash
ctx=console-replay
for image in python:3.12.11-slim-bookworm redis:7.4.5-bookworm mysql:8.4.6; do
  docker --context "$ctx" pull "$image" || exit 1
done
python3.12 scripts/replay-console --context "$ctx" \
  --wheel .delivery/strider-1.0.0a7-py3-none-any.whl \
  --output .delivery/replay-$(date +%Y%m%d-%H%M%S)
```

入口校验 wheel 文件摘要并在新镜像内核验原生能力，生成驱动所需的冻结记录，无需历史验收目录。默认依次执行 [149 项必验集合](../backend/tests/replay_cases.txt)（`special`）、F11 三档规模（`scale`）、`g1`、`g2`、`faults` 和 `c10`。前两组逐项核对 JUnit，缺项、替换、重复、跳过或失败均不通过。其余组按场景核对驱动完成记录。仅无 Git 元数据的导出副本需显式传入 `--base-commit` 和 40 位基线提交，不能据此认定已正式提交。

输出目录必须尚不存在，保留本地日志和专项 XML。检查退出码、末行 `COMPLETE` 及引擎清理结果。结束后回收专用引擎。使用 `--suite` 选跑仅证明对应分组，可传入表中同一行的多个分组名。默认的 `all` 保留原有交付范围，须单独运行。`ci` 已含全部 149 项交付专项，不能与 `special` 合跑。

单独复现 `--suite extended` 前，请在同一检出构建 `frontend/dist`。驱动只将该目录和仓库中的断点示例复制到临时控制器。单独执行 `ci`、`extended` 只需本地镜像 ID，合跑业务场景还需镜像摘要。

单独复现 `--suite upgrade` 前，在 `.delivery/previous` 独立检出工作流锁定的 Console 提交 `73b46ab2655dfa3a69c17ff579a9fe007e871351`。脚本核对 HEAD 后导出旧源码和清单，下载并核对 a6 wheel 整包与内容摘要，单独构建旧镜像。升级组还要求两个版本的 MySQL、Redis 镜像一致。检查 `probe`、`roundtrip` 两轮的阶段记录与 `CLEAN`。下次变更版本配对时需同步复核切换断言及降级边界。

### 平台库从 0020 切换到 0021

升级前暂停新增受理、排程和派发，核对未决执行、恢复尝试与活跃等待槽，在写者退出后备份。先用隔离库运行 `scripts/verify-mysql-migrations`。该脚本包含降库步骤，只可用于可丢弃的测试库。业务库升级按部署手册执行，所有 Console 进程应使用同一修订。旧版写者不维护新增时点与胜出触发 ID，不能混跑。

- 新列均可空。[0021](../backend/migrations/versions/0021_recovery_and_pending.py) 不按创建时间补造历史异常，也不批量重排失败运行。旧执行若仍未核实，从首次可信观察开始计时并记录来源。已有阻断保留。切换前逐条核对旧的未决失败和占用。
- 新槽冻结胜出请求的参数和计划来源。旧单次入槽仍按原触发记录和参数增量处理。旧槽已合并且无法还原胜出者时，记录 `pending_origin_unknown` 并中止，需核对原请求与已发送的 STOP。排队截止限制受理与晋升，不撤销已受理的运行。
- 降回 0020 会删除本次新增的计时、评估进度与胜出来源。回退前停写、保存新事实，核对在途操作与可恢复的成套备份。无法无损恢复时保持暂停，不能直接降库继续派发。

## 5. 维护者公开发布 Strider 候选清单

以下流程仅适用于另行获准发布、已通过协议验证且尚未公开的新候选。执行前将示例的提交、标签、版本和 wheel 文件名替换为该候选的实际值。

1. 获准发布后，为已验收的固定提交创建不可变发布标签并核实其指向。不得将本地标识或分支名直接作为发布标签。
2. 由框架侧上传已验收的 wheel、sdist 和校验和。从公开地址下载并逐一比对原件，字节不同即停，不重写摘要。全部一致后才将真实标签和下载地址写入清单。
3. 确认远端来源可用后，将 `strider.published` 置为 true，再执行 `python3 scripts/verify-delivery --check-remote`。未通过时不得按公开发布交付。
4. 在全新远端克隆目录执行 `./scripts/prepare-delivery --write-evidence .delivery/verification.json` 与 `.venv/bin/python scripts/verify-e2e-live --require-published --check-remote --mysql-url <DSN> --redis-url <URL> --write-evidence .delivery/e2e-acceptance.json`，确认独立重建与全量实机回归全部通过。
