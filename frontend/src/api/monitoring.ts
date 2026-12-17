import { request } from './index'
import type { Scope } from './jobs'

export type MonitoringWindow = '24h' | '7d' | '30d'

export type BusinessSummary = {
  duration_seconds: number | null
  requests_succeeded: number | null
  requests_failed: number | null
  parse_errors: number | null
  retries_total: number | null
  avg_latency_ms: number | null
  p95_latency_ms: number | null
  items_extracted: number | null
  items_validated: number | null
  items_committed: number | null
  field_quality_stage: 'extract' | 'validate' | 'commit' | 'mixed' | null
  field_sample_total: number | null
  field_sample_rate: number | null
  field_anomaly_count: number
  telemetry_completeness: 'complete' | 'partial_gaps' | 'legacy_only' | 'unavailable' | 'not_instrumented'
  work_total: number | null
  work_done: number | null
  work_todo: number | null
  work_doing: number | null
  work_failed: number | null
  effective_rate_per_min: number | null
  last_progress_at: string | null
  eta_seconds: number | null
  eta_status:
    | 'estimated'
    | 'completed'
    | 'stalled'
    | 'total_unknown'
    | 'insufficient_samples'
    | 'not_applicable'
  eta_reason: string | null
  overrun_risk: boolean
  slowest_parser: { name: string; avg_latency_ms: number } | null
  custom_metrics: Record<string, number>
  current_stage?: string | null
  script_processed?: number | null
  script_written?: number | null
  script_errors?: number | null
  script_artifact_reports?: { id: string; reported_records: number }[]
  is_dry_run?: boolean
  updated_at: string
}

export type RequestParsePoint = {
  crawl_run_id: string
  job_id: string
  job_label: string
  entry: string
  spider_kind?: string
  release_id: string
  git_sha: string
  started_at: string
  duration_seconds: number | null
  requests_succeeded: number | null
  requests_failed: number | null
  requests_dead: number | null
  requests_uncertain: number | null
  success_ratio: number | null
  parse_errors: number | null
  retries_total: number | null
  avg_latency_ms: number | null
  p95_latency_ms: number | null
  acceptance_status: string
  control_status: string | null
  telemetry_completeness?: BusinessSummary['telemetry_completeness']
  current_stage?: string | null
  script_processed?: number | null
  script_written?: number | null
  script_errors?: number | null
  field_anomaly_count: number
}

export type OutputPoint = {
  crawl_run_id: string
  job_id: string
  job_label: string
  entry: string
  release_id: string
  started_at: string
  items_extracted: number | null
  items_validated: number | null
  items_committed: number | null
  items_inserted: number | null
  items_updated: number | null
  items_ignored: number | null
  items_failed: number | null
  sink_breakdown: Record<
    string,
    {
      committed: number | null
      inserted: number | null
      updated: number | null
      ignored: number | null
      failed: number | null
      breakdown_ambiguous: boolean
    }
  >
}

export type FieldQualitySummaryItem = {
  job_id: string
  job_label: string
  target_name: string
  field_name: string
  field_type: string
  stage: 'extract' | 'validate' | 'commit'
  total_records: number
  valid_count: number
  missing_count: number
  null_count: number
  empty_count: number
  type_error_count: number
  rule_error_count: number
  valid_ratio: number | null
  prev_valid_ratio: number | null
  delta: number | null
  sample_rate: number
  min_valid_ratio: number | null
  is_anomalous: boolean
  latest_crawl_run_id: string
  latest_recorded_at: string
  points_count: number
}

export type ProgressBoardItem = {
  crawl_run_id: string
  job_id: string
  job_label: string
  entry: string
  spider_kind: string
  release_id: string
  started_at: string
  duration_seconds: number | null
  control_status: string | null
  acceptance_status: string
  telemetry_completeness?: BusinessSummary['telemetry_completeness']
  current_stage?: string | null
  script_processed?: number | null
  script_written?: number | null
  script_errors?: number | null
  stage_anomaly_codes?: string[]
  finalized: boolean
  work_total: number | null
  work_done: number | null
  work_todo: number | null
  work_doing: number | null
  work_failed: number | null
  effective_rate_per_min: number | null
  last_progress_at: string | null
  eta_seconds: number | null
  eta_status: BusinessSummary['eta_status']
  eta_reason: string | null
  overrun_risk: boolean
  slowest_parser: { name: string; avg_latency_ms: number } | null
}

export type CustomMetricSeries = {
  name: string
  label: string
  kind: 'counter' | 'gauge'
  unit: string
  group: string
  chart: 'line' | 'bar' | 'stat'
  points: {
    crawl_run_id: string
    job_id: string
    started_at: string
    release_id: string
    value: number
  }[]
}

export type ReleaseMarker = {
  crawl_run_id: string
  job_id: string
  job_label: string
  started_at: string
  from_release_id: string
  to_release_id: string
  git_sha: string
}

export type MonitoringOverview = {
  project_id: string
  environment: string
  job_id: string | null
  window: MonitoringWindow
  include_dry_run?: boolean
  generated_at: string
  jobs: { job_id: string; entry: string; display_name: string | null }[]
  kpi: {
    total_runs: number
    passed_runs: number
    not_configured_runs?: number
    not_instrumented_runs?: number
    failed_runs: number
    active_runs: number
    stalled_runs: number
    anomaly_runs: number
    stage_anomaly_runs?: number
    dry_run_runs?: number
    total_committed: number
    avg_success_ratio: number | null
  }
  completeness_counts: Record<string, number>
  request_parse_series: RequestParsePoint[]
  output_series: OutputPoint[]
  field_quality_summary: FieldQualitySummaryItem[]
  progress_board: ProgressBoardItem[]
  custom_metrics: CustomMetricSeries[]
  release_markers: ReleaseMarker[]
}

export type FieldTrendPoint = {
  crawl_run_id: string
  job_id: string
  entry: string | null
  release_id: string | null
  git_sha: string | null
  stage: 'extract' | 'validate' | 'commit'
  field_type: string
  started_at: string
  recorded_at: string
  total_records: number
  valid_count: number
  missing_count: number
  null_count: number
  empty_count: number
  type_error_count: number
  rule_error_count: number
  valid_ratio: number | null
  sample_rate: number
  min_valid_ratio: number | null
  is_anomalous: boolean
}

export type FieldTrendResponse = {
  project_id: string
  environment: string
  job_id: string | null
  target_name: string
  field_name: string
  stage: string | null
  window: MonitoringWindow
  points: FieldTrendPoint[]
}

export type ScriptStageAnomaly = {
  code:
    | 'session_manual_intervention_required'
    | 'session_refresh_failed'
    | 'node_helper_errors'
    | 'silent_zero_write'
    | 'script_stage_errors'
    | string
  severity: 'critical' | 'warning'
  stage: string | null
  count?: number
  processed?: number
  written?: number
}

export const stageAnomalyLabels: Record<string, string> = {
  session_manual_intervention_required: '外部共享会话需要人工介入（如验证/风控确认）',
  session_refresh_failed: '外部会话刷新失败',
  node_helper_errors: 'Node.js Helper 调用出现异常',
  silent_zero_write: '已处理数据但写入为 0（疑似静默空采）',
  script_stage_errors: '脚本阶段上报业务错误',
}

export type RunQualityDetail = {
  crawl_run_id: string
  project_id: string
  environment: string
  job_id: string
  entry: string
  spider_kind: string
  is_dry_run?: boolean
  acceptance_status: string
  created_at: string
  version: {
    release_id: string | null
    git_sha: string | null
    image_digest: string | null
    framework_version: string | null
    config_revision: string | null
    binding_revision: string | null
    parameters: Record<string, unknown>
  }
  previous_healthy: {
    crawl_run_id: string
    started_at: string
    release_id: string | null
    git_sha: string | null
    config_revision: string | null
    parameters: Record<string, unknown>
  } | null
  diff: {
    release_changed: boolean
    config_changed: boolean
    params_changed: boolean
    changed_param_keys: string[]
  }
  summary: BusinessSummary | null
  script_stage_anomalies?: ScriptStageAnomaly[]
  parsers: {
    name: string
    succeeded?: number
    errors?: number
    items?: number
    avg_latency_ms?: number
  }[]
  fields: {
    target_name: string
    field_name: string
    field_type: string
    stage: 'extract' | 'validate' | 'commit'
    total_records: number
    valid_count: number
    missing_count: number
    null_count: number
    empty_count: number
    type_error_count: number
    rule_error_count: number
    valid_ratio: number | null
    sample_rate: number
    min_valid_ratio: number | null
    is_anomalous: boolean
  }[]
  samples: {
    execution_id: string | null
    target_name: string
    parser_name: string | null
    field_name: string
    stage: 'extract' | 'validate' | 'commit'
    error_code: string
    expected_type: string | null
    actual_type: string | null
    record_fingerprint: string
    safe_hint: string | null
    occurred_at: string
  }[]
  can_rerun: boolean
}

export const stageLabels: Record<string, string> = {
  extract: '提取阶段',
  validate: '校验阶段',
  commit: '已提交阶段',
  mixed: '混合阶段',
}

export const errorCodeLabels: Record<string, string> = {
  missing: '字段缺失',
  null_value: '空引用 null',
  empty_value: '空串/空集合',
  type_mismatch: '类型不匹配',
  rule_failed: '业务规则不通过',
  parse_exception: '解析异常',
}

export const etaReasonLabels: Record<string, string> = {
  spider_kind_unbounded: '普通爬虫总量未知，无法估算 ETA',
  total_not_reported: '任务总量尚未上报，暂无法估算',
  warmup_window: '采样窗口不足（需至少 2 点且跨度 ≥ 30 秒）',
  zero_velocity: '近期处理速率为 0，暂无法估算',
  progress_unobserved: '运行中暂未采集到实时进度（存量爬虫将于退出后结算）',
  no_progress_window: '超过停滞阈值无新增进展',
  not_started: '本次运行未启动',
  script_uninstrumented: '普通脚本未接入业务进度上报',
  script_total_unbounded: '普通脚本未声明总量，按阶段与速率追踪',
}

export const completenessLabels: Record<BusinessSummary['telemetry_completeness'], string> = {
  complete: '完整业务遥测',
  partial_gaps: '部分遥测缺口',
  legacy_only: '存量兼容汇总',
  unavailable: '遥测不可用',
  not_instrumented: '未接入业务遥测',
}

export function formatDuration(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds)) return '—'
  const sec = Math.max(0, Math.round(seconds))
  if (sec < 60) return `${sec} 秒`
  const min = Math.floor(sec / 60)
  const remSec = sec % 60
  if (min < 60) return remSec ? `${min} 分 ${remSec} 秒` : `${min} 分钟`
  const hr = Math.floor(min / 60)
  const remMin = min % 60
  return remMin ? `${hr} 小时 ${remMin} 分` : `${hr} 小时`
}

export function formatRatio(ratio: number | null | undefined): string {
  if (ratio === null || ratio === undefined || !Number.isFinite(ratio)) return '—'
  return `${(ratio * 100).toFixed(1)}%`
}

export function formatEtaText(item: Pick<BusinessSummary, 'eta_status' | 'eta_seconds' | 'eta_reason'>): string {
  if (item.eta_status === 'estimated' && item.eta_seconds !== null) {
    return `预计剩余 ${formatDuration(item.eta_seconds)}`
  }
  if (item.eta_status === 'completed') return '已完成'
  if (item.eta_status === 'stalled') return '已停滞（超时无进展）'
  if (item.eta_status === 'not_applicable') return '不适用'
  return etaReasonLabels[item.eta_reason ?? ''] ?? '暂无法估算'
}

export function getMonitoringOverview(
  scope: Scope,
  opts: { jobId?: string; window?: MonitoringWindow } = {},
) {
  const q = new URLSearchParams({ environment: scope.environment })
  if (opts.jobId) q.set('job_id', opts.jobId)
  if (opts.window) q.set('window', opts.window)
  return request<MonitoringOverview>(
    `projects/${encodeURIComponent(scope.projectId)}/monitoring/overview?${q}`,
  )
}

export function getFieldTrend(
  scope: Scope,
  opts: { target: string; field: string; jobId?: string; stage?: string; window?: MonitoringWindow },
) {
  const q = new URLSearchParams({
    environment: scope.environment,
    target: opts.target,
    field: opts.field,
  })
  if (opts.jobId) q.set('job_id', opts.jobId)
  if (opts.stage) q.set('stage', opts.stage)
  if (opts.window) q.set('window', opts.window)
  return request<FieldTrendResponse>(
    `projects/${encodeURIComponent(scope.projectId)}/monitoring/fields?${q}`,
  )
}

export const getRunQuality = (runId: string) =>
  request<RunQualityDetail>(`runs/${encodeURIComponent(runId)}/quality`)
