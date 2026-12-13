# 从空环境复现 P1～P4 · 2026-12-14

[逐批证据](evidence/clean-7443be9-6f96104.json) · [验收手册](acceptance.md#跨阶段复测) · [上次跨仓回归](regression.md)

## 原候选 7443be9 的独立复现未通过

| 验收对象 | 实测结果 |
| --- | --- |
| 空克隆的原入口 | 首批 `c1-eaf722185744` 找不到被忽略的 wheel，退出 1。另两项框架专项的历史脚本也不在 Git 中。 |
| 重建输入后的原提交 | 原矩阵在 SC-305 退出 1，之前 24 批通过。独立续跑 `sc401 sc402` 均通过。合计 **22/23 个入口，26/27 批**。 |
| 修复与复测 | SC-305 补齐缺失的一批，SC-402 解决另外复现的启动竞争。复用未受影响的证据后，**23 个入口、27 批全部具备通过证据**。生命周期和协作两个专项单列，均通过。没有把不同副本拼成一次全绿执行。 |

主副本 `console` 自检出至结束没有修改受控文件，没有从原工作区带入未跟踪文件、旧镜像、卷或前端构建产物。第二份副本 `repair` 从同一提交重新克隆，使用另一空引擎。本轮只改 Console 验收脚本、样本中的启动屏障和文档，不改产品代码或框架。证据中 `fresh_checkout` 和 `unmodified_console` 属于原版；`uncommitted_harness` 为带本次改动的副本；`coverage` 逐项列出最终采信的批次，SC-305、402 取复测结果。

### 失败原因与对应复测

1. **启动依赖。** 原脚本直接复制 `.st402/artifacts/` 下的 wheel，依赖已构建的 C1 镜像，并固定了历史 Docker 上下文。`prepare` 现在可从两个仓库和公开依赖重建输入。第二副本未设置外部 wheel，使用新的专用上下文通过 C1、SC-211、SC-401。指定 `default` 时在运行之前退出 2。
2. **冷切换读错版本。** `sc305-c853b49637a3` 在准备旧端时退出。用失败镜像断网核实：安装元数据是 `1.0.0a2+st402.1`，实际从 `/prior` 导入的是 `1.0.0a2`，旧收据类不支持 `commit_table`。改由[旧端](../tests/integration/cold_worker.py)传入已核对的源码版本和提交，[建表与证据](../tests/integration/fixture.py)使用同一输入。复测 `sc305-88af49248765` 从全新卷完成旧版 → 候选 → 旧版，三次各 10 行、10 张收据，升级和回退前分别识别 10、20 张历史收据。普通 wheel 路径也在 `c1-1e4c62194879` 复测通过。
3. **协作组启动竞争。** 原版 `sc402-0b258af1a83c` 通过，但第二环境的 `sc402-9e003f6d5fb9` 第二轮协作缺少心跳证据。用 `sc402-9d16d4e065c0` 延后节点 B 至站点已响应 8 个请求，复现同一断言失败：消费者自激活至终态仅 404.5 毫秒，终态序号 1，未到首个 500 毫秒心跳且解析数为 0。[验收驱动](../tests/integration/sc402.py)现在对单实例和协作组都等每个成员实际到位、激活并上报心跳，再放行[样本](../examples/catalog-crawler/catalog/cooperation.py)。保留真实心跳、每个消费者均有处理记录和原有交付断言。投种者就位后再推迟 B 激活 2.3 秒，`sc402-ded5ce8f7878` 四组实测激活差 2.58～2.74 秒，均通过；撤掉注入，`sc402-c8c9a05ad3fe` 再次通过。
4. **两项 Docker 专项缺少入口。** 旧说明依赖本机的 `.st402/artifacts/gate/verify` 和 `.sc402/artifacts/gate/verify`。改用仓库内[独立进程与站点](../deploy/compose/framework.yaml)和[验收程序](../tests/integration/framework_check.py)。开发批 `lifecycle-a17adb6def4a` 漏计新增的激活前检查点，汇总失败；改为逐项核对 8 个具名窗口，复测结果见下表。

## 各阶段结论

| 范围 | 通过依据 |
| --- | --- |
| P1 · 5 批 | B01、B03 各交付 10 件，丢创建响应后只执行一次；B02 失败和慢停各写 9、5 件，写满但无回执仍未知。平台库迁移及竞争通过，SC-116 的 22 个判例含 4 组实际写入。SC-118 `sc118-bb1def30a9a1` 同一镜像完成 AC01～AC15，AC13 确实因资源冲突阻断。 |
| P2 · 13 批 | 撤权后操作与重放均为 403。P05 在途换版不改变旧快照；调度竞争一次受理，四次重叠跳过。UPSERT 一般交付通过、精确新增未知。SC-211 `sc211-c5df514c7379` 核对真实发布、Spider 和 AirSpider、证据中断与恢复、停止及 11 次拒绝。 |
| P3 · 7 批 | 同为 10 个请求，分别结算 2、3 条任务。复用后旧轮失败仍归旧轮。空批、失联、连续轮次分别留证。三类死信独立处置，不确定写入拒绝重试。两次确定性重投各请求 15、16 次；检查点、只消费和新身份重跑通过。SC-305 在断开业务 Redis 时仅报 `queue.unknown`，在途阻断；两次异卷恢复验证相等。 |
| P4 · 2 批 | SC-401 两节点排空，只有回执时保留 6 项占用。SC-402 两侧各三轮、两张表逐键和价格差集均为空。失联及派发器重启时保留 8 项占用，重复触发仍指向原运行，补证后只结算一次。投种失败不结算并保留 4 项业务占用。每次完整 SC-402 均核对 18 个真实容器、零重启。 |
| 生命周期 · `lifecycle-63b00a54e74c` | 6 份退出证明与引擎一致。11 项无效事件均返回 403。迟到创建前查空两次，未启业务；激活前、P05 提交前、两次查空、心跳断连、回执到达仍存活两次、退出暂查空，共 8 次均拒绝替代运行。回执落库 204，丢确认返回 503，重送 200；与首次应答前保存的记录一致。 |
| 协作 · `cooperation-cfb23601ee6a` | 两种启动顺序各 3 个独立控制身份、1 个共享 Runtime，真实租约分别属于两个消费者，处理 2、就绪 8。投种未封口时空队列不退出。缺成员或移去一条 ACK 均不结算，补回后 6 路并发只创建一份，重建协调器重放不新建。6 份容器证明均匹配。 |

SC-118 的 `release.git_sha` 标识样本发布用的 Console 基点；实际框架提交和版本见同一镜像下的五份 `groups` 记录。原提交的 12 批真实 Chrome 操作共 94 张截图，无浏览器脚本错误；SC-402 镜像内另跑后端测试 24 项通过。故障注入和定点复测不重复计入 27 批。

### 三轮中位数须按启动条件分别读

| 同一环境内的对照 | 容器窗口（秒） | 吞吐（件/秒） | Worker CPU（毫秒） | 并发采样峰值（MiB） |
| --- | ---: | ---: | ---: | ---: |
| 原提交 · 单实例 | 2.669 | 3.7468 | 107.9 | 45.76 |
| 原提交 · 协作 | 2.114 | 4.7302 | 148.9 | 135.95 |
| 同步启动 · 单实例 | 3.361 | 2.9750 | 112.6 | 45.69 |
| 同步启动 · 协作 | 2.890 | 3.4607 | 155.2 | 135.96 |

沿用[采样方法](sc402.md#性能取舍)，每轮 10 件，站点固定延迟 200 毫秒。容器窗口包含冷启动，新夹具也包含等待首个心跳的时间；CPU 和内存在屏障放行后的实际执行窗口采样。原提交与同步启动分别在 2 vCPU / 4 GiB、2 vCPU / 3 GiB 的专用虚拟机执行。按同步启动口径，协作吞吐中位数高 16.3%，Worker CPU 为 1.38 倍，并发内存峰值为 2.98 倍。两环境不直接横比，节点迟到和失联轮均不计入性能对照。

## 用新入口从零运行

首次加入[逐批证据](evidence/clean-7443be9-6f96104.json)的 Console 提交固定了本次修复和验收工具。用下列命令查出该候选，在全新克隆中检出它即可运行，无需应用本机补丁。若要核对原提交 `7443be9`，请用下节的做法。

```sh
git log -1 --diff-filter=A --format=%H -- docs/evidence/clean-7443be9-6f96104.json
```

1. 准备本地 Git 仓库和空目录。Console 基点 `7443be9bde5999408a3e3aac6b1ecca2090e3c78`；Strider `6f96104d0bd863a8d477f34138f6746d617b8b1f`。用 `git clone --no-local --single-branch --no-tags`，框架加 `-b codex/st-402`。保留完整祖先历史：SC-202 按该分支核对候选，C1 用 `7bd66bc` 建依赖层，SC-305 需要 `3cca7fc` 作冷切换旧端和回退端。验收容器实际加载 `1.0.0a2+st402.1`；SC-111、112 只检查平台库。
2. 本机使用 Git、Python 3.12、uv、OpenSSL（支持 `-addext`）、Node 24、npm、Chrome、Colima、Docker CLI、Compose 和 Buildx。构建时需能拉取基础镜像、Python 与 npm 依赖。此处验证从零重建，不要求离线，也不依赖预热镜像。
3. 从 Console 副本根目录运行。选择**尚不存在**的专用实例名，确认挂载只覆盖副本。框架仓库只由宿主机按提交归档，无需挂入容器。

```sh
export STRIDER_REPO="$(cd ../strider && pwd)"
unset STRIDER_WHEEL
profile=strider-clean-01
colima start "$profile" --activate=false --ssh-config=false \
  --cpu 2 --memory 4 --disk 20 --mount "$PWD:w"
export SC_DOCKER_CONTEXT="colima-$profile"
docker --context "$SC_DOCKER_CONTEXT" info --format '{{.Images}} images, {{.Containers}} containers'
docker --context "$SC_DOCKER_CONTEXT" volume ls -q
# 确认零镜像、零容器、无卷后，再执行下列命令
./scripts/regression prepare
./scripts/regression
./scripts/regression framework
```

- [prepare](../scripts/regression-prepare) 限全新副本：不要先装 `frontend/node_modules`，不要预放候选 wheel 或旧 C1 镜像。用 `git archive`、`uv --no-cache build` 重建 wheel，再按 Git 提交检查内容；用独立 npm 缓存执行 `npm ci`，无缓存构建依赖镜像。准备完可以多次运行验收，无需重复准备。
- [主入口](../scripts/regression) 无参数串行运行 23 个入口。可用 `./scripts/regression sc118 sc211 sc304 sc402` 定点复测。SC-210、302 各展开三批；SC-118 同镜像包含五组，不重复计批。单独运行阶段脚本仍按各自历史版本选版。
- [framework](../scripts/framework-check) 包含 `lifecycle` 和 `cooperation`，也可单独指定。HTTPS 事件服务、控制与业务 Redis、MySQL、真实 Worker 容器相互独立。只有专项驱动使用专用引擎套接字，Worker 只在业务网，不挂载引擎和服务端私钥。
- 入口须退出 0，逐批核对 `PASS` 和证据目录。在同一专用上下文用 `docker --context "$SC_DOCKER_CONTEXT" ps -a` 和 `docker --context "$SC_DOCKER_CONTEXT" volume ls` 核对回收，完成后 `colima stop "$profile"`。若冷切换中断，先按 [SC-305](sc305.md) 检查保留的现场，不能清空引擎后当作通过。

## 如何复核原提交的结果

在另一份**不含补丁**的 Console 空克隆中，仍使用上面的独立框架克隆。主副本对应 `strider-7443`，第二份对应 `strider-7443-fw`，两个引擎初始镜像与容器均为 0。主副本用独立 `DOCKER_CONFIG`，其中只链接已安装的 Compose 和 Buildx 插件，并将它自己的 `colima-strider-c1` 名称指向新实例的 Unix 套接字。原有同名上下文及已停止的旧实例不参与。不要在默认 Docker 配置下改写同名上下文。

在子 shell 中设置 `LAB` 为本次空目录、`profile` 为专用实例名、`STRIDER_REPO` 为完整克隆路径。下面的命令只为复核旧入口；使用新入口时不需做这些操作。

```sh
set -eu
mkdir -p "$LAB/docker/cli-plugins" "$LAB/src" "$LAB/dist"
for plugin in docker-buildx docker-compose; do
  ln -s "$HOME/.docker/cli-plugins/$plugin" "$LAB/docker/cli-plugins/"
done
export DOCKER_CONFIG="$LAB/docker"
docker context create colima-strider-c1 --docker "host=unix://$HOME/.colima/$profile/docker.sock"
export DOCKER_CONTEXT=colima-strider-c1
docker context inspect "$DOCKER_CONTEXT" --format '{{.Endpoints.docker.Host}}'
for ref in python:3.12.11-slim-bookworm redis:7.4.5-bookworm mysql:8.4.6; do
  docker pull "$ref"
done
git -C "$STRIDER_REPO" archive -o "$LAB/src.tar" 6f96104d0bd863a8d477f34138f6746d617b8b1f
tar -xf "$LAB/src.tar" -C "$LAB/src"
uv --no-cache build --wheel --out-dir "$LAB/dist" "$LAB/src"
export STRIDER_WHEEL="$LAB/dist/strider-1.0.0a2+st402.1-py3-none-any.whl"
npm --prefix frontend ci --cache "$LAB/npm-cache" --no-audit --no-fund
git clone --no-local --no-checkout "$STRIDER_REPO" .c1/strider
./scripts/c1 unit
./scripts/regression
```

原版运行至 SC-305 失败后，保持上述环境，单独执行 `./scripts/regression sc401 sc402`。见上方失败原因和复测批次。

两个框架 wheel 均从固定提交分别构建，框架包文件清单与内容逐一匹配（各 150 个）。`c1 unit` 的 10 项测试只用于准备旧依赖镜像，未计入主验收。测试站点使用 `catalog-c1-v2`；独立 Supervisor 对接实际 Redis、MySQL。Docker 29.5.2、Linux/aarch64、Python 3.12.11、MySQL 8.4.6、Redis 7.4.5，Node 24.16.0 驱动 Chrome 158.0.8127.108。

## 续接与现场

本机记录位于 `$HOME/strider-7443be9.v8uCzL/`。查看 `status.md` 获取批次与退出码；`logs/original.log` 是首次缺制品，`logs/matrix.log` 是原版到 SC-305 失败，`logs/remaining.log` 是未改动的 G4 续跑。复测见 `logs/coldfix.log`、`logs/verified402.log`，两项框架验收见 `logs/fwproof.log`。

按 JSON 的 `local_evidence` 从该目录检索原始证据，浏览器截图在 `tmp/strider-console/<批号>/`。SC-305 故障镜像检查见 `proof/old-module.txt`，SC-402 时间线和受控注入分别见 `logs/late402.log`、`logs/slow402.log`。完整复测后已回收两套临时虚拟机，检查时无容器或数据卷遗留。仅脱敏摘要放入仓库。

证据中的 `console_base` 是复测时的基点，`uncommitted_harness` 保留修复当时尚未提交的事实。新候选的独立复现仍待从该提交全新克隆后，依次执行准备、完整矩阵与两项框架专项。
