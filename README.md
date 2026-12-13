# Strider Console

面向 Strider 的爬虫运行与数据交付管理平台。值班人员可以从一次计划触发追到执行版本、运行现场、实际写入和可安全执行的下一步操作。

**[P1～P4 空环境复现](docs/clean-regression.md)**：Console `7443be9` × Strider `6f96104` 在重建依赖后通过 26/27 批，SC-305 旧端初始化失败。修正版本识别、协作启动时序并补齐准备流程和两项 Docker 专项后，[27 批及两项专项均有通过证据](docs/evidence/clean-7443be9-6f96104.json)。修复未计入原提交。首次兼容性修复见[上次回归](docs/regression.md)。

**P4 / G4 已关闭（Docker）。** [SC-402 集群验收](docs/sc402.md)使用 [ST-402 固定候选](docs/st402.md) `6f96104`。三轮对照中，单实例与一投种者、两消费者写出的商品键和价格完全一致。节点失联、派发器重启后没有重复启动，原节点补齐退出证明后全组只结算一次。详见[实测吞吐与资源消耗](docs/sc402.md#性能取舍)。

[ST-401 远程执行](docs/st401.md)已通过 [Docker 单项验收](docs/evidence/st401-d706ead420.json)。创建迟到、心跳中断、回执重送和暂时查无容器时，框架均保留配额，直到核实同代容器退出。[SC-401 节点池](docs/sc401.md)已用固定候选 `e4f3beb` 通过[两节点排空验收](docs/evidence/sc401-169308057417.json)。A 停收后 B 接新任务，A 仍按原路由核对退出和交付；最终两个节点的资源占用均归零。

**P3 / G3 七项均已单独验收。** [ST-301 框架查询](docs/st301.md)已通过[只读验收](docs/evidence/st301-9c3827823d.json)。[SC-301 任务监控](docs/sc301.md)已接入固定候选 `d19bced`。在运行详情中分别查看源库存、本轮任务结算和请求数。复用旧行后仍能查到原运行的失败；结算证据不足时显示未知。[SC-302 批次监控](docs/sc302.md)区分未到期、空批和缺证据，显示新开或接管、谁关批及原批的结算结果。[SC-303 诊断与补偿](docs/sc303.md)已通过[隔离演练](docs/evidence/sc303-ce5aa07b9e09.json)。从运行详情的「异常处置」按对象核对命令、请求、事件和不确定写入。G2 验收入口保留 `f71d6bb`。

[ST-302 框架恢复](docs/st302.md)已通过[隔离验收](docs/evidence/st302-4c3393fa0e.json)：检查点续投、去重失效后重投和只消费均已核对逐键结果，旧工厂兼容。候选 `1.0.0a2+st302.1` 已固定为本地提交 `0f78dfc`。[SC-304 恢复与重跑](docs/sc304.md)已通过[真实中断、并发接续与独立重跑](docs/evidence/sc304-667b65b19304.json)。恢复保留队列和已提交范围；独立重跑使用全新运行身份并关联父运行。

[SC-305 版本切换](docs/sc305.md)已通过[双向冷切换](docs/evidence/sc305-6c874d6e4baa.json)。切换默认部署只影响未来运行。不同框架版本共用存储时禁止直接切换；升级和回退均需排空、备份、异卷恢复验证和单实例对照。

**P2 / G2 已关闭。** [SC-211 内部 MVP 集成](docs/sc211.md)已通过[五组真实环境验收](docs/evidence/sc211-fa2a0c24f1d2.json)。

[身份与权限](docs/sc201.md)、[发布服务](docs/sc202.md)、[调度器](docs/sc203.md)、[查询服务](docs/sc204.md)、[SC-205 交付服务](docs/sc205.md)、[SC-206 监控告警](docs/sc206.md)、[SC-207 执行环境](docs/sc207.md)、[SC-208 项目页面](docs/sc208.md)、[SC-209 作业页面](docs/sc209.md)和 [SC-210 运行页面](docs/sc210.md)已通过单项验收。可以按实例追读指标，定位断流缺口，接收异常及恢复通知。控制 Redis 失联时仍能查历史。

[ST-201 框架写入端](docs/st201.md)已通过独立 MySQL 验收，候选固定为本地提交 `f71d6bb`。运行详情可按目标端追到提交编号和收据覆盖率。主表和镜像各写 10 件，商品数仍是 10；UPSERT 无法分清新增和更新时，不放行精确新增门槛。

**P1 / G1b 已关闭。** [SC-118 跨仓验收](docs/sc118.md)使用 [ST-103 固定候选](docs/st103.md) `dc40551`，AC01～AC15 全部通过。现在可以从手动触发追到实际执行、[实例日志与断线续读](docs/sc117.md)、退出证明和业务写入。

已入队的运行按原 ID 找回，创建不明时不补发；可以撤销未发送的启动，也可追停迟到的原实例。[运行详情](docs/sc115.md)将控制决定、进程退出、数据交付和业务验收分开展示。退出已核实但写入还未结算时，只释放作业计算槽。

**C1 / G1a 已通过。** 真实商品目录 Spider 经独立 Supervisor 运行，10 个预期键及价格全部与 MySQL 对上。实测还复现了 P07 失败、P05 慢写停止、Worker 缺回执和创建响应丢失。即使退出码为 0 且写满 10 条，缺少 Worker 回执时探针仍将交付标为未知。

[隔离执行环境](docs/sc207.md#运行与接入)可从空库启动 Web、后台和独立 Supervisor。Spider 使用 Redis 队列，AirSpider 使用内存队列；两者都写入真实 MySQL。执行 `./scripts/sc211 up` 后，按[项目页说明](docs/sc208.md#启动和使用)开户、选择制品并切换默认版本，再在[作业页](docs/sc209.md#创建预览与启动)配置计划或手动启动。点击运行编号，进入[运行页](docs/sc210.md)查看交付证据、实例日志或请求停止。仅启动内部执行环境用 `./scripts/sc207 up`。完整复测先按[空环境准备说明](docs/clean-regression.md#用新入口从零运行)指定独立框架克隆与专用 Colima 上下文：

```sh
./scripts/regression prepare   # 仅新副本：构建 wheel、依赖镜像并安装前端锁定依赖
./scripts/regression           # 用 6f96104 串行复跑 P1～P4；也可指定 sc118 sc211 等入口
./scripts/regression framework # Docker 生命周期、两种协作启动顺序

# 分阶段复现（各自原版本；未运行 prepare 时，管理端需先 npm --prefix frontend ci）
./scripts/sc402   # G4：Docker 三轮单实例与协作对照、节点失联、全局结算与资源采样
./scripts/sc401   # G4：专用 Docker 环境，两节点登记、配额、停收和原路由排空
./scripts/sc305   # G3：隔离副本冷切换、异卷恢复和保留数据回退
./scripts/sc304   # G3：检查点、只消费、确定性重投和独立重跑；加 up 可手动体验
./scripts/sc303   # G3：命令、请求、事件死信与写入待核对；隔离副本演练
./scripts/sc302   # G3：批次开关、接管、他人关批与缺回执；加 up 可手动体验
./scripts/sc301   # G3：任务源库存、本轮结算、请求数、证据缺口与行复用；加 up 可手动体验
./scripts/sc211   # G2 全流程：浏览器发布、调度、双入口写入、故障恢复与权限审计
./scripts/sc210   # G2：运行查询、实例日志、慢写停止、部分交付与缺回执
./scripts/sc209   # G2：浏览器配置作业、核对手动启动、逐次对照计划和在途暂停
./scripts/sc208   # G2：浏览器登记、切换、失败保留旧版本和真实 Worker 对照
./scripts/sc207   # G2：从空环境发布双入口，验证 Console 停机与 AirSpider 丢失现场
./scripts/sc205   # G2：双目标交付、提交去重、覆盖缺口与精确新增门槛
./scripts/sc206   # G2：实例指标、采样中断、告警去重和 Webhook 恢复通知
./scripts/sc204   # G2：同刻跨页、撤权、断联重登、迟到观测和原实例恢复
./scripts/sc203   # G2：Cron 预览、夏令时、暂停、补跑、双后台竞争和真实交付
./scripts/sc202   # G2：同提交重建、就绪失败、在途切换与新旧版本对照
./scripts/sc201   # G2：登录、跨项目权限、在途撤权、SSE 重连与审计
./scripts/sc118   # G1b：同一 ST-103 候选，完整执行 AC01～AC15

# 以下是各单项的独立复现入口，使用各自原先固定的版本
./scripts/sc111   # 平台库迁移、不可变快照、Flask 健康检查
./scripts/sc112   # 真实 HTTP 并发、触发重放、资源互斥、事务回滚
./scripts/sc113   # 固定候选：派发中断、路由切换、Console 重启
./scripts/sc114   # 停止竞态、激活前撤销、P05 慢写与超时
./scripts/sc115   # ST-102：真实退出、迟到回执、条件释放与旧代隔离
./scripts/sc116   # 真实采集、逐键交付验收、缺证据与故障对照
./scripts/sc117   # ST-103：并发实例日志、SSE 跨段续读、积压与指标缺口
./scripts/c1 all  # 旧版 Strider 真实采集与控制链路
```

各命令分别创建并回收测试服务。首次复现先看 [G2 依赖与执行步骤](docs/sc211.md#复现)或 [G1b 镜像、制品与运行命令](docs/sc118.md#复现)。单项环境见下表对应任务的“复现”一节。

| 想了解什么 | 从这里开始 |
| --- | --- |
| 如何登记节点、安全停收并确认排空 | [SC-401 节点池接口与复现](docs/sc401.md) · [两节点资源账及容器证明](docs/evidence/sc401-169308057417.json) |
| 如何核对投种完成、消费排空与全局结算 | [ST-402 框架合同与复现](docs/st402.md) · [成员回执及逐键证据](docs/evidence/st402-d334e1f73e.json) |
| 单实例和协作组如何选择，节点失联时看什么 | [SC-402 集群验收](docs/sc402.md) · [差集、资源曲线与退出证明](docs/evidence/sc402-63e995ae85de.json) |
| 如何完成内部 MVP 验收 | [SC-211 日常操作与复现](docs/sc211.md) · [触发、运行、通知与拒绝审计](docs/evidence/sc211-fa2a0c24f1d2.json) |
| 如何查运行、追读实例日志、请求停止和核对异常 | [SC-210 运行页面](docs/sc210.md) · [补证和慢写停止](docs/evidence/sc210-e66171e6eb47.json) · [部分交付](docs/evidence/sc210-d2cfb14211df.json) · [缺回执](docs/evidence/sc210-e39d13c54e8e.json) |
| 如何创建作业、预览计划、手动启动和暂停 | [SC-209 作业页面](docs/sc209.md) · [五次触发与在途暂停](docs/evidence/sc209-1b046ab6b798.json) |
| 如何在浏览器选制品和切换默认版本 | [SC-208 项目页面](docs/sc208.md) · [浏览器与实际运行版本](docs/evidence/sc208-cd216e083c00.json) |
| 如何启动隔离环境、运行两种爬虫 | [SC-207 执行环境](docs/sc207.md) · [进程、回执与中断对照](docs/evidence/sc207-04a908d552a7.json) |
| 如何核对各目标写入、判断新增量是否达标 | [SC-205 交付服务](docs/sc205.md) · [提交编号和摘要修订](docs/evidence/sc205-62a7b02dc470.json) |
| 如何查看实例指标、配置故障及恢复通知 | [SC-206 监控告警](docs/sc206.md) · [采样缺口和 Webhook 签收](docs/evidence/sc206-907970f8810f.json) |
| MySQL 写入能否区分新增和更新 | [ST-201 框架写入端](docs/st201.md) · [同事务、回滚与重放](docs/evidence/st201-181a9d3aa51e.json) |
| 如何翻查历史、区分陈旧状态与已确认终态 | [SC-204 查询接口](docs/sc204.md) · [查询范围、停机与恢复响应](docs/evidence/sc204-7ae62a1b0e8d.json) |
| 如何预览、修改或暂停计划，为什么没有补跑 | [SC-203 调度接口与语义](docs/sc203.md) · [时间表和 22 条触发记录](docs/evidence/sc203-16002e5b5128.json) |
| 如何登记制品、确认就绪、切换或保留旧版 | [SC-202 发布接口与部署接入](docs/sc202.md) · [镜像、就绪检查与两次真实执行](docs/evidence/sc202-f8c2a38a3cfa.json) |
| 如何开户、授权，撤权何时生效 | [SC-201 接口与权限表](docs/sc201.md) · [双项目实测和脱敏审计](docs/evidence/sc201-c93a8d877b54.json) |
| G1b 的 15 项判据和故障处理是否全部通过 | [SC-118 实测与修复记录](docs/sc118.md) · [逐项证据索引和现场摘要](docs/evidence/sc118-021168f7c87b.json) |
| 日志断线后怎样继续，缺失的指标怎样识别 | [SC-117 读取接口与接入方式](docs/sc117.md) · [游标、缺口与实际交付](docs/evidence/sc117-0bc3f5167d65.json) |
| 为什么进程已退出，替代运行仍被阻止 | [SC-115 详情查询和释放规则](docs/sc115.md) · [占用、证据与冲突对照](docs/evidence/sc115-37d1667bc835.json) |
| 何时可以撤销，停止后实际提交了哪些商品 | [SC-114 停止接口与实测](docs/sc114.md) · [停止时序与业务对照](docs/evidence/sc114-997a1dcf4c21.json) |
| 创建响应丢失、换版或重启后如何恢复 | [SC-113 运行与配置](docs/sc113.md) · [派发轨迹与控制记录](docs/evidence/sc113-267deea65709.json) |
| 固定身份创建能否避免重复启动 | [ST-101 框架候选与接续条件](docs/st101.md) · [并发、响应丢失与实际投种](docs/evidence/st101-ae6565bf09ae.json) |
| 工厂导入失败时如何定位实例 | [ST-103 输出绑定与接续条件](docs/st103.md) · [并发管道与回收证据](docs/evidence/st103-aae82fddcd95.json) |
| 有成功回执，Worker 是否真的退出了 | [ST-102 本地退出证明](docs/st102.md) · [回收前后与重启对照](docs/evidence/st102-a7a33c404842.json) |
| 如何判断数据是否真正交付 | [SC-116 判定表](docs/sc116.md) · [输入、回执与验收输出](docs/evidence/sc116-c5c563b29392.json) |
| 如何触发作业、查询决定、核对阻塞和回滚 | [SC-112 接口与实测](docs/sc112.md) · [HTTP 与数据库对照](docs/evidence/sc112-42089f4d3981.json) |
| 如何迁移平台库、核对换版前后的快照 | [SC-111 实测记录](docs/sc111.md) · [关键行对照](docs/evidence/sc111-0276f1a9f516.json) |
| 采集写了哪些键、停止时发生了什么 | [C1 实测记录](docs/c1.md) · [脱敏证据](docs/evidence/c1-1369fb8a9b5c.json) |
| 如何接入样本 | [G2 双入口清单](examples/catalog-crawler/strider-g2.yaml) · [C1 清单](examples/catalog-crawler/strider.yaml) · [Spider 与工厂](examples/catalog-crawler/catalog/workers.py) |
| 平台负责什么，哪些结果可以相信 | [V2 技术设计](docs/design-v2.md) |
| 在哪个仓库做什么，依赖谁，怎样算完成 | [开发任务与依赖](docs/roadmap.md) |
| 如何复现失败、核对结果和保存证据 | [验收手册](docs/acceptance.md) |

平台库需迁移至 [`0010`](docs/sc401.md#迁移)。健康检查无需身份，使用业务接口前先[登录并取得相应权限](docs/sc201.md#开户和登录)。Web 不直接调度或派发，须[单独启动后台进程](docs/sc113.md#启动后台进程)。[项目页](docs/sc208.md)、[作业页](docs/sc209.md)和[运行页](docs/sc210.md)由 Web 同源提供，未配置静态资源时仍只提供 API。
