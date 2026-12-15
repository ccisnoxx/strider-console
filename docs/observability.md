# 监控、日志与告警运维手册

本手册说明 Strider Console 的可观测性架构、数据职责边界、低基数指标约束、Grafana Alloy / Loki 接入方式与 Alertmanager 协议适配。

## 1. 数据职责边界（核心原则）

| 数据域 | 事实存储 | 用途与硬约束 |
| --- | --- | --- |
| 控制状态、退出证明、提交证据、资源代次、人工核对审计 | 平台 MySQL | **唯一权威裁决源**。日志出现“完成”、指标归零或看板变绿，均不可替代提交证明与退出证明。 |
| 推进延迟、吞吐、积压、路由退避、节点容量、采集健康 | Prometheus | 趋势分析、容量规划与基础设施/推进滞后告警；抓取独立 `/metrics`，不扫描业务库。 |
| 结构化事件日志、异常排障与历史追溯 | 节点 Journal + Alloy + Loki | 近期实时排障优先读 Journal / 受控节点代理；历史检索由 Console 后端鉴权后经 `LokiReader` 查询。 |
| 业务事实告警 | 平台 MySQL 告警 Outbox | `run_failed`、`exit_unverified`、`delivery_abnormal`、`start_overdue` 的唯一通知源，可直发自定义 Webhook 或适配 Alertmanager `/api/v2/alerts`。 |

## 2. 业务爬虫结构化发射 SDK（`strider_console.telemetry`）

业务项目应调用稳定 SDK 输出 `strider.event` 与 `strider.metric.json`，避免手拼字符串：

- `TelemetryIdentity.from_env()`：自动注入归属（`project`/`environment`/`deployment`/`node`）、逻辑运行（`crawl_run_id`）与具体执行（`execution_id`/`control_run_id`/`owner_epoch`）。
- `TelemetryEmitter`：线程安全发射单行结构化事件（支持 `trace_id`/`commit_id`/`ticket_id`/`evidence_ref` 关联引用）与单调递增采样序号的指标快照。
- `TelemetryLogHandler`：标准 Python `logging.Handler`，直接挂载到爬虫 logger。
- `PeriodicMetricSampler`：后台周期采样器；回调异常自动发 `strider.metrics.unavailable` 缺口而不影响 Worker 运行。

## 3. 独立 Prometheus Exporter 与低基数护栏

`/runs/<id>/metrics` 保留为单次运行的 Journal 过滤 JSON API；Prometheus 抓取使用独立文本格式（0.0.4）exporter：

- **平台侧（Dispatcher）**：设置 `CONSOLE_METRICS_BIND=0.0.0.0:9108` 启动 `MetricsServer`（`GET /metrics`），默认通过 `MetricsSnapshotCache`（`CONSOLE_METRICS_REFRESH_SEC=10`）在后台定时生成快照，避免高频抓取冲击平台 MySQL，并同步暴露 `strider_metrics_snapshot_timestamp_seconds`、`strider_metrics_snapshot_age_seconds`、`strider_metrics_collection_duration_seconds`、`strider_metrics_collection_errors_total` 与 `strider_metrics_snapshot_stale` 自监控指标。
- **节点侧（Node Agent）**：复用 `NodeLogProxyServer` 的 `GET /metrics`（强制 Bearer Token 鉴权，配置 `metrics_refresh_interval_sec` 启用快照缓存隔离目录扫描），暴露节点容量、活跃采集器、重启续采数、背压丢弃、写入失败、采集中断、最新采样时间戳、本地 Journal 磁盘占用，以及活跃/历史双层去重累计的 `strider_worker_requests_succeeded_total` / `failed_total`。
- **低基数护栏**：`metrics.py` 显式禁止将 `crawl_run_id`、`execution_id`、`control_run_id`、`request_id`、`container_id`、`trace_id`、`url`、`error_message` 写入指标标签；缺失数据仅暴露新鲜度时间戳与缺口，不填零掩盖。

## 4. 日志采集、全局清理与授权 Loki 检索

- **采集器选型**：使用 **Grafana Alloy**（`deploy/observability/alloy.river`，替代已于 2026-03-02 结束生命周期的 Promtail），持久化 `/var/lib/alloy/data` 保存读取位置。提取低基数 `node`/`level` 后显式删除 `filename` 标签并启用 `stage.label_keep` 允许列表，防止运行路径进入 Loki 索引；同时通过 `stage.timestamp` 优先按容器原生 `source_ts`（回退 `ts_ns`）定标，各 Worker 宿主机通过 `node-agent.compose.yaml` 中的 `node-alloy` 推送至中央 Loki。
- **节点总容量清理**：在 `node-agent.json` 中配置 `logs.max_total_bytes` 与 `logs.max_age_seconds`，由 `prune_node_journals()` 周期清理历史目录；清理前通过非阻塞目录文件锁跳过活跃写入中的实例。
- **本地缓冲容量估算**：`缓冲容量 = 峰值日志字节率 × 可容忍下游中断时长 × 安全余量`（例如 100 条/秒 × 800 字节/条 × 3600 秒 ≈ 288 MB/小时原始增量，实测后按需调整 `max_total_bytes`）。
- **授权检索**：在 `web` 容器配置 `CONSOLE_LOKI_URL`（可选 `CONSOLE_LOKI_TOKEN`/`CONSOLE_LOKI_TENANT`）后，`GET /api/v1/runs/<id>/logs` 仍先经过 `logs.instance()` 项目/环境权限与审计校验，再由后端按已授权运行的 `control_run_id`、`owner_epoch` 与 `run_created_at` 构造受限 LogQL，绝不向前端暴露裸 Loki 查询入口。`LokiReader` 基于单调 `seq` 校验多段乱序补采完整性，缺段时返回 `closed=false`、`source_ended=true`、`ingestion_complete=false`，绝不过早封口。
- **前端三维状态语义**：`LogViewport.vue` 显式拆分传输状态（未配置/等待/跟随/暂停/不可达/已封口）、数据完整性（完整/日志缺口/指标缺样，即使封口或超 500 条窗口裁剪仍持久保留缺口事实）与指标新鲜度（最后采样时间与过期提示）。

## 5. 告警分级与 Alertmanager 适配

- **业务事实告警（MySQL Outbox + 周期状态同步）**：在 `dispatcher` 中设置 `CONSOLE_ALERT_WEBHOOK`；若对接 Alertmanager `/api/v2/alerts`，同时设置 `CONSOLE_ALERT_FORMAT=alertmanager` 与 `CONSOLE_PUBLIC_URL=https://console.example.com`。系统保留 Outbox 状态跃迁审计，同时由持久化 `alert_state` 驱动周期续报（默认每 60s 续报活跃告警并续期 `endsAt`，保持首次 `startsAt` 不变；恢复后在默认 180s 窗口内重报 `resolved` 以覆盖 Alertmanager 重启与瞬时网络抖动）。
- **基础设施与推进告警（Prometheus）**：加载 `deploy/observability/prometheus-alerts.yaml`，所有规则携带 `source: metrics`，与业务事实告警（`source: business_fact`）职责分离、互不重复。
