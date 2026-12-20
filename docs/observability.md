# 监控、日志与告警运维手册

本手册说明 Strider Console 的可观测性架构、数据职责边界、低基数指标约束、Grafana Alloy / Loki 接入方式与 Alertmanager 协议适配。

## 1. 数据职责边界（核心原则）

| 数据域 | 事实存储 | 用途与硬约束 |
| --- | --- | --- |
| 控制状态、退出证明、提交证据、资源代次、人工核对审计 | 平台 MySQL | **唯一权威裁决源**。日志出现“完成”、指标归零或看板变绿，均不可替代提交证明与退出证明。 |
| 推进延迟、吞吐、积压、路由退避、节点容量、采集健康 | Prometheus | 趋势分析、容量规划与基础设施/推进滞后告警；抓取独立 `/metrics`，不扫描业务库。 |
| 结构化事件日志、异常排障与历史追溯 | 节点 Journal + Alloy + Loki | 近期实时排障优先读 Journal / 受控节点代理；历史检索由 Console 后端鉴权后经 `LokiReader` 查询。 |
| 业务事实告警 | 平台 MySQL 告警 Outbox | `run_failed`、`exit_unverified`、`delivery_abnormal`、`start_overdue`（状态跃迁 + 续报）以及 `auto_recovery_exhausted`、`auto_recovery_blocked`、`replace_aborted`（策略阻断/耗尽事件）的唯一通知源，可直发自定义 Webhook 或适配 Alertmanager `/api/v2/alerts`。 |

## 2. 业务爬虫结构化发射 SDK（`strider_console.telemetry`）

业务项目应调用稳定 SDK 输出 `strider.event` 与 `strider.metric.json`，避免手拼字符串：

- `TelemetryIdentity.from_env()`：自动注入归属（`project`/`environment`/`deployment`/`node`）、逻辑运行（`crawl_run_id`）与具体执行（`execution_id`/`control_run_id`/`owner_epoch`）。
- `TelemetryEmitter`：线程安全发射单行结构化事件（支持 `trace_id`/`commit_id`/`ticket_id`/`evidence_ref` 关联引用）与单调递增采样序号的指标快照。
- `TelemetryLogHandler`：标准 Python `logging.Handler`，直接挂载到爬虫 logger。
- `PeriodicMetricSampler`：后台周期采样器；回调异常自动发 `strider.metrics.unavailable` 缺口而不影响 Worker 运行。

## 3. 独立 Prometheus Exporter 与低基数护栏

`/runs/<id>/metrics` 保留为单次运行的 Journal 过滤 JSON API；Prometheus 抓取使用独立文本格式（0.0.4）exporter：

- **平台侧（Dispatcher）**：设置 `CONSOLE_METRICS_BIND=0.0.0.0:9108` 与非空 `CONSOLE_METRICS_TOKEN` 启动 `MetricsServer`（`GET /metrics`）。非 loopback 监听缺少 token 时 Dispatcher 拒绝启动。默认通过 `MetricsSnapshotCache`（`CONSOLE_METRICS_REFRESH_SEC=10`）在后台定时生成快照，避免高频抓取冲击平台 MySQL，并同步暴露 `strider_metrics_snapshot_timestamp_seconds`、`strider_metrics_snapshot_age_seconds`、`strider_metrics_collection_duration_seconds`、`strider_metrics_collection_errors_total` 与 `strider_metrics_snapshot_stale` 自监控指标。
- **维护通道健康**：Dispatcher 为 diagnostics、recovery、auto-recovery、manual-review、monitoring-rollup 和 retention 记录最近开始、最近成功、最近失败及连续失败次数，暴露 `strider_maintenance_task_*` 指标。维护池同时暴露 `strider_maintenance_queue_depth`、`strider_maintenance_queue_running`、`strider_maintenance_queue_capacity` 和 `strider_maintenance_queue_lag_seconds`，其中滞后值表示最老排队任务等待 worker 的秒数。维护任务健康独立于业务运行状态，不能只依赖 Dispatcher 日志判断。
- **节点侧（Node Agent）**：复用 `NodeLogProxyServer` 的 `GET /metrics`（强制 Bearer Token 鉴权，配置 `metrics_refresh_interval_sec` 启用快照缓存隔离目录扫描），暴露节点容量、活跃采集器、重启续采数、背压丢弃、写入失败、采集中断、最新采样时间戳、本地 Journal 磁盘占用，以及活跃/历史双层去重累计的 `strider_worker_requests_succeeded_total` / `failed_total`。
- **低基数护栏**：`metrics.py` 显式禁止将 `crawl_run_id`、`execution_id`、`control_run_id`、`request_id`、`container_id`、`trace_id`、`url`、`error_message`、`field_name`、`parser_name`、`target_name` 写入指标标签；缺失数据仅暴露新鲜度时间戳与缺口，不填零掩盖。
- **业务监控有界汇总（Alembic `0014`）**：`run_business_metrics`、`run_field_quality`（单运行上限 64 字段，严格区分 `missing`/`null`/`empty`/`type_error`/`rule_error`/`valid` 且 `0`/`False` 计为合法）与 `run_quality_samples`（单运行上限 20 条脱敏结构化摘要，绝不存原始正文/值）由 Dispatcher 在事务外采摘、短事务落库，用于业务四视图与 6 步异常下钻；Prometheus 仅暴露作业/环境级低基数业务当前快照指标（`strider_business_runs_current`、`strider_business_items_committed_current`、`strider_business_stalled_runs`、`strider_business_field_anomaly_jobs`），默认排除 dry-run。

## 4. 日志采集、全局清理与授权 Loki 检索

- **采集器选型**：使用 **Grafana Alloy**（`deploy/observability/alloy.river`，替代已于 2026-03-02 结束生命周期的 Promtail），持久化 `/var/lib/alloy/data` 保存读取位置。提取低基数 `node`/`level` 后显式删除 `filename` 标签并启用 `stage.label_keep` 允许列表，防止运行路径进入 Loki 索引；同时通过 `stage.timestamp` 优先按容器原生 `source_ts`（回退 `ts_ns`）定标，各 Worker 宿主机通过 `node-agent.compose.yaml` 中的 `node-alloy` 推送至中央 Loki。
- **节点总容量清理**：在 `node-agent.json` 中配置 `logs.max_total_bytes` 与 `logs.max_age_seconds`，由 `prune_node_journals()` 周期清理历史目录；清理前通过非阻塞目录文件锁跳过活跃写入中的实例。
- **本地缓冲容量估算**：`缓冲容量 = 峰值日志字节率 × 可容忍下游中断时长 × 安全余量`（例如 100 条/秒 × 800 字节/条 × 3600 秒 ≈ 288 MB/小时原始增量，实测后按需调整 `max_total_bytes`）。
- **授权检索**：在 `web` 容器配置 `CONSOLE_LOKI_URL`（可选 `CONSOLE_LOKI_TOKEN`/`CONSOLE_LOKI_TENANT`）后，`GET /api/v1/runs/<id>/logs` 仍先经过 `logs.instance()` 项目/环境权限与审计校验，再由后端按已授权运行的 `control_run_id`、`owner_epoch` 与 `run_created_at` 构造受限 LogQL，绝不向前端暴露裸 Loki 查询入口。`LokiReader` 基于单调 `seq` 校验多段乱序补采完整性，缺段时返回 `closed=false`、`source_ended=true`、`ingestion_complete=false`，绝不过早封口。
- **实时日志传输**：`LogViewport.vue` 使用同一授权日志端点的 SSE 流接收历史页和后续事件，带 `Last-Event-ID` 游标恢复与 Bearer 鉴权。HTTP JSON 读取保留给外部历史查询，前端实时跟随不再以固定间隔轮询。
- **Loki 生产基线**：`deploy/observability/loki.yaml` 显式启用 `auth_enabled`、TSDB、compactor retention、7 天留存、查询条数/序列上限、摄取速率和文件系统容量边界。Alloy 与 Grafana 通过 `X-Scope-OrgID` 使用默认或显式租户 `strider-console`，Compose 将配置文件以只读方式挂载，避免回落到镜像默认配置。
- **前端三维状态语义**：`LogViewport.vue` 显式拆分传输状态（未配置/等待/跟随/暂停/不可达/已封口）、数据完整性（完整/日志缺口/指标缺样，即使封口或超 500 条窗口裁剪仍持久保留缺口事实）与指标新鲜度（最后采样时间与过期提示）。

## 5. 告警分级与 Alertmanager 适配

- **业务事实告警（MySQL Outbox + 周期状态同步）**：在 `dispatcher` 中设置 `CONSOLE_ALERT_WEBHOOK`；若对接 Alertmanager `/api/v2/alerts`，同时设置 `CONSOLE_ALERT_FORMAT=alertmanager` 与 `CONSOLE_PUBLIC_URL=https://console.example.com`。系统保留 Outbox 状态跃迁审计，同时由持久化 `alert_state` 驱动周期续报（默认每 60s 续报活跃告警并续期 `endsAt`，保持首次 `startsAt` 不变；恢复后在默认 180s 窗口内重报 `resolved` 以覆盖 Alertmanager 重启与瞬时网络抖动）。作业业务名称、负责人、标签、阶段（含 `auto_recovery` / `overlap_policy`）、已确认事实与自动恢复进度均写入 `payload` 与 Alertmanager `annotations`，`labels` 维持低基数指纹稳定。
- **策略阻断与预算耗尽告警（离散 Outbox 事件）**：
  - `auto_recovery_exhausted`（`critical`）：单链 `max_retries` 或作业滑动窗口 `window_max_restarts` 自动恢复预算耗尽；
  - `auto_recovery_blocked`（`warning`）：自动恢复命中安全硬闸门（超出宽限的 `exit_unverified`、`evidence_conflict`、`manual_review_open`）或节点容量/策略阻断；
  - `replace_aborted`（`warning`）：`REPLACE` 停旧启新因旧运行进入 `old_run_unverified` / `old_run_conflict` / `old_run_manual_review` 或 `replace_timeout` 保守中止且未强抢资源。
- **基础设施与推进告警（Prometheus）**：加载 `deploy/observability/prometheus-alerts.yaml`，所有规则携带 `source: metrics`，与业务事实告警（`source: business_fact`）职责分离、互不重复。

## 6. 预置 Grafana 看板与平台数据留存观测

- **开箱即用 Grafana Provisioning**：使用 `deploy/observability/compose.observability.yaml` 启动时，自动挂载只读数据源（Prometheus `strider-prometheus` + Loki `strider-loki`）与两张预置看板：
  - `Strider Console · 调度与基础设施运维总览`（`strider-console-operations.json`）：调度心跳、START/STOP P95 延迟、隔离池与路由退避、节点槽位与磁盘占用、产物 GC、留存清理与 Exporter 自监控；
  - `Strider Console · 业务采集健康与质量总览`（`strider-console-business.json`）：停滞运行、字段质量异常、终态验收分布（含 `NOT_CONFIGURED`）、权威数据提交速率与采集器背压。
- **平台留存清理指标**：开启 `CONSOLE_RETENTION_ENABLED=1` 后，Dispatcher 在独立 `maintenance` 池按节流周期安全清理超期已完结明细，并暴露低基数指标 `strider_retention_pruned_rows_total{target}`、`strider_retention_last_success_timestamp_seconds` 与 `strider_retention_errors_total`（异常触发 `StriderRetentionPruneErrors`）。
