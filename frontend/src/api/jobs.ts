import { request, type Detail } from './index'
import type { Status } from './runs'

export type Scope = { projectId: string; environment: string }
export const modes: Record<string, string> = {
  none: '不允许恢复',
  checkpoint: '检查点续投',
  consume_only: '只消费剩余请求',
  deterministic_reseed: '确定性重投',
  file_cursor: '文件游标检查点（file_cursor）',
}
export type OverlapMode = 'SKIP' | 'COALESCE_ONE' | 'REPLACE'
export type MutexRules = {
  overlap: OverlapMode
  wait_timeout_seconds?: number
  replace_timeout_seconds?: number
}
export const overlapLabels: Record<OverlapMode, string> = {
  SKIP: '跳过本次（SKIP）',
  COALESCE_ONE: '单槽合并等待（COALESCE_ONE）',
  REPLACE: '停旧启新（REPLACE）',
}
export type ResourceProfile = {
  name: string
  label: string
  description: string
  slots: number
  cpus: number
  memory_mb: number
  shm_mb: number | null
  pids_limit: number
  required_labels: string[]
}
export function formatProfileLimits(
  prof: Pick<ResourceProfile, 'cpus' | 'memory_mb'> & { shm_mb?: number | null },
): string {
  const base = `${prof.cpus} CPU / ${prof.memory_mb} MiB`
  return prof.shm_mb ? `${base} · shm ${prof.shm_mb} MiB` : base
}
export type AutoRecoveryStrategy = 'recover_then_rerun' | 'recover_only' | 'rerun_only'
export type AutoRecoveryTrigger = 'runtime_failed' | 'oom_killed' | 'delivery_incomplete'
export type AutoRecoveryPolicy = {
  enabled: boolean
  strategy: AutoRecoveryStrategy
  retry_on: AutoRecoveryTrigger[]
  max_retries: number
  initial_delay_seconds: number
  backoff_multiplier: number
  max_delay_seconds: number
  window_seconds: number
  window_max_restarts: number
  policy_revision?: number
}
export const autoRecoveryStrategyLabels: Record<AutoRecoveryStrategy, string> = {
  recover_then_rerun: '优先接续恢复，否则独立重跑',
  recover_only: '仅接续恢复（recover）',
  rerun_only: '仅独立重跑（rerun）',
}
export const autoRecoveryTriggerLabels: Record<AutoRecoveryTrigger, string> = {
  runtime_failed: '程序运行失败',
  oom_killed: '内存超限 OOM（exit 137）',
  delivery_incomplete: '交付验收未通过',
}
export type CapacityDetail = {
  pool?: string
  profile?: string
  node_id?: string
  required_labels?: string[]
  required_slots_per_worker?: number
  members?: number
  required_total_slots?: number
  registered_nodes?: number
  draining_nodes?: number
  stale_nodes?: number
  accepting_nodes?: number
  matching_nodes?: number
  free_slots?: number
  max_free_on_single_node?: number
  project_slot_quota?: number
  project_slots_used?: number
}
export type PendingTrigger = {
  id: string
  mode: 'COALESCE_ONE' | 'REPLACE'
  state: 'WAITING' | 'STOPPING_OLD'
  source: 'manual' | 'schedule' | 'rerun'
  caller?: string
  origin_trigger_id?: string
  selected_trigger_id?: string | null
  promoted_trigger_id?: string | null
  promoted_run_id?: string | null
  parameter_digest?: string
  parameter_keys?: string[]
  target_run_id: string | null
  coalesced_count: number
  deadline_at: string
  created_at: string
}
export type ReadinessDiagnostic = {
  name: string
  kind?: string
  stage: string
  reason: string
  next_action?: string
}
export type ArtifactSpec = {
  id: string
  relative_path: string
  format: 'jsonl' | 'csv' | 'json' | 'parquet' | 'file' | string
  required_fields: string[]
  min_records: number
  max_bytes: number
}
export type RuntimeAttestation = {
  stacks: string[]
  node_version?: string
  npm_lock_digest?: string
  browser_engine?: string
  browser_version?: string
}
export type SessionBindingMeta = {
  ref: string
  restore_strategy?: string | null
  provider: string
  scope: string
  allow_concurrent: boolean
  refresh_owner: string
  version_cas?: boolean
  requires_manual_intervention?: boolean
}
export type EntryCapabilities = {
  data_sources?: string[]
  transport?: string
  request_processor?: string
  session?: { mode: string; ref: string | null; restore_strategy?: string }
  telemetry_mode?: string
  checkpoint_mode?: string
  checkpoint_max_bytes?: number
  checkpoint_format?: string
}
export type ParamValue = number | boolean | string
export type ParamRule =
  | { type?: 'integer'; minimum: number; maximum: number; default: number }
  | { type: 'boolean'; default: boolean }
  | { type: 'enum'; values: string[]; default: string }
  | {
      type: 'string'
      minLength?: number
      maxLength: number
      pattern?: string
      format?: 'date'
      default: string
    }

export const exactRecoveryCondition =
  '接续前须核实队列历史、收据和提交。按请求分流、零输出和跳过校验需要完整的逐请求证明。旧运行要求各目标的请求集合一致，每个已完成请求都须有提交。'

export type Creation = {
  default_revision: number
  deployment_id: string
  runtime_attestation?: RuntimeAttestation
  entries: {
    name: string
    kind: string
    runner_type?: 'strider' | 'python_script' | string
    runtime_stack?: string
    settlement_adapter?: string
    script_log_mode?: 'structured_only' | 'redacted_lines'
    capabilities?: EntryCapabilities
    artifacts?: ArtifactSpec[]
    session_binding?: SessionBindingMeta
    recovery_modes: string[]
    default_resource_profile?: string
    sink_ids?: string[]
    parameters: Record<string, ParamRule>
  }[]
  sink_ids: string[]
}
export type ScheduleKind = 'cron' | 'interval' | 'date'
export type ScheduleSpecInput =
  | { kind?: 'cron'; cron: string; timezone: string }
  | { kind: 'interval'; interval_seconds: number; interval_mode?: 'fixed_rate'; timezone: string }
  | { kind: 'date'; run_at: string; timezone: string; catch_up_minutes?: number }

export type Schedule = {
  kind: ScheduleKind
  cron: string | null
  interval_seconds?: number | null
  interval_mode?: 'fixed_rate' | null
  run_at?: string | null
  timezone: string
  enabled: boolean
  revision: number
  next_at: string | null
  catch_up_minutes: number
  pause_reason?: string | null
}
export type JobOwner = {
  account_id: string
  username: string | null
  active_in_scope: boolean
}
export type JobMetadataInput = {
  display_name?: string | null
  description?: string | null
  owner_account_id?: string | null
  tags?: string[]
  source_summary?: string | null
  sink_summary?: string | null
  runbook_note?: string | null
}
export type ActiveRunSummary = {
  crawl_run_id: string
  is_dry_run?: boolean
  control_status: Status | null
  desired_state: string
  exit_status: 'PENDING' | 'VERIFIED' | 'UNVERIFIED' | 'NOT_STARTED'
  evidence_status: 'PENDING' | 'CONFIRMED' | 'INCOMPLETE' | 'CONFLICT'
  acceptance_status: 'PENDING' | 'PASSED' | 'FAILED' | 'UNKNOWN' | 'NOT_CONFIGURED' | 'NOT_APPLICABLE'
  freshness: 'fresh' | 'stale' | 'terminal' | 'unobserved'
  created_at: string
  actions: { stop: { enabled: boolean; disabled_reason: 'forbidden' | 'already_finished' | 'stop_requested' | null } }
  cooperation?: { total: number; active: number; failed: number; succeeded: number }
}
export type LastRunSummary = {
  crawl_run_id: string
  control_status: Status | null
  exit_status: 'PENDING' | 'VERIFIED' | 'UNVERIFIED' | 'NOT_STARTED'
  acceptance_status: 'PENDING' | 'PASSED' | 'FAILED' | 'UNKNOWN' | 'NOT_CONFIGURED' | 'NOT_APPLICABLE'
  created_at: string
}
export type Job = {
  job_id: string
  revision: number
  metadata_revision: number
  entry: string
  entry_kind?: string
  runner_type?: 'strider' | 'python_script' | string
  runtime_stack?: string
  settlement_adapter?: string
  capabilities?: EntryCapabilities
  recovery_modes?: string[]
  artifacts?: ArtifactSpec[]
  session_binding?: SessionBindingMeta
  runtime_attestation?: RuntimeAttestation
  display_name: string | null
  description: string | null
  owner_account_id: string | null
  owner: JobOwner | null
  tags: string[]
  source_summary: string | null
  sink_summary: string | null
  runbook_note: string | null
  recovery_mode: string
  resource_profile?: string | null
  effective_resource_profile?: ResourceProfile | null
  auto_recovery_policy?: AutoRecoveryPolicy | null
  mutex_rules: MutexRules
  deployment_id: string
  parameters: Record<string, ParamValue> | null
  parameter_schema?: Record<string, ParamRule> | null
  min_inserted: Record<string, string>
  min_records?: Record<string, string>
  schedule: Schedule | null
  active_run: ActiveRunSummary | null
  last_run: LastRunSummary | null
  last_dry_run?: LastRunSummary | null
  pending_trigger: PendingTrigger | null
}
export type Decision = {
  trigger_id: string
  source?: string
  is_dry_run?: boolean
  decision: 'ACCEPTED' | 'QUEUED' | 'SKIPPED' | 'BLOCKED'
  reason?: string
  crawl_run_id: string | null
  blocked_by?: string
  pending_trigger_id?: string
  replacing_run_id?: string
  deadline_at?: string
  capacity_detail?: CapacityDetail
}
export type DryRunHistoryItem = {
  crawl_run_id: string
  created_at: string
  control_status: Status | null
  exit_status: 'PENDING' | 'VERIFIED' | 'UNVERIFIED' | 'NOT_STARTED'
  exit_code: number | null
  acceptance_status: 'PENDING' | 'PASSED' | 'FAILED' | 'UNKNOWN' | 'NOT_CONFIGURED' | 'NOT_APPLICABLE'
  parameters: Record<string, ParamValue>
  dry_run_options?: { timeout_seconds?: number }
  duration_seconds: number | null
  script_processed: number | null
  script_written: number | null
  script_errors: number | null
  current_stage: string | null
}
export type JobPage = {
  role: Detail['role']
  can_start: boolean
  can_stop?: boolean
  can_schedule: boolean
  can_edit_metadata?: boolean
  creation: Creation | { reason: string; diagnostics?: ReadinessDiagnostic[] } | null
  jobs: Job[]
  selected_job_id: string | null
  recent: (Decision & {
    created_at: string
    scheduled_at: string | null
    source: 'manual' | 'schedule' | 'rerun' | 'auto_recovery' | 'dry_run'
  })[]
  recent_dry_runs?: DryRunHistoryItem[]
}
export type Preview = {
  as_of: string
  kind?: ScheduleKind
  times: { local: string; utc: string }[]
  latest_start_at?: { local: string; utc: string }
}

export function formatScheduleLabel(plan: Pick<Schedule, 'kind' | 'cron' | 'interval_seconds' | 'run_at' | 'timezone'>): string {
  const kind = plan.kind ?? 'cron'
  if (kind === 'interval' && plan.interval_seconds) {
    const sec = plan.interval_seconds
    if (sec % 86400 === 0) return `每 ${sec / 86400} 天（固定周期）`
    if (sec % 3600 === 0) return `每 ${sec / 3600} 小时（固定周期）`
    if (sec % 60 === 0) return `每 ${sec / 60} 分钟（固定周期）`
    return `每 ${sec} 秒（固定周期）`
  }
  if (kind === 'date' && plan.run_at) {
    const local = new Date(plan.run_at).toLocaleString('sv-SE', {
      timeZone: plan.timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
    })
    return `单次 · ${local}`
  }
  return plan.cron ?? '—'
}

export function jobs(scope: Scope, jobId?: string) {
  const query = new URLSearchParams({ environment: scope.environment })
  if (jobId) query.set('job_id', jobId)
  return request<JobPage>(`projects/${encodeURIComponent(scope.projectId)}/jobs?${query}`)
}

export const listResourceProfiles = () =>
  request<{ profiles: ResourceProfile[] }>('resource-profiles')

export function create(
  scope: Scope,
  revision: number,
  entry: string,
  parameters: Record<string, ParamValue>,
  minimum: Record<string, unknown>,
  mode: string,
  metadata?: JobMetadataInput,
  mutexRules?: MutexRules,
  resourceProfile?: string | null,
  autoRecoveryPolicy?: AutoRecoveryPolicy | null,
  minRecords?: Record<string, unknown>,
) {
  return request<{ job_id: string }>('jobs', {
    project_id: scope.projectId,
    environment: scope.environment,
    expected_default_revision: revision,
    entry,
    parameters,
    ...(mode !== 'none' && { recovery_mode: mode }),
    ...(mutexRules && mutexRules.overlap !== 'SKIP' && { mutex_rules: mutexRules }),
    ...(resourceProfile ? { resource_profile: resourceProfile } : {}),
    ...(autoRecoveryPolicy ? { auto_recovery_policy: autoRecoveryPolicy } : {}),
    ...(Object.keys(minimum).length && { min_inserted: minimum }),
    ...(minRecords && Object.keys(minRecords).length ? { min_records: minRecords } : {}),
    ...(metadata ?? {}),
  })
}

const jobPath = (job: Pick<Job, 'job_id'>) => 'jobs/' + encodeURIComponent(job.job_id)
export const preview = (job: Job, plan: ScheduleSpecInput) =>
  request<Preview>(jobPath(job) + '/schedule/preview', plan)
export const save = (
  job: Job,
  changes:
    | { enabled: boolean; pause_reason?: string | null }
    | (ScheduleSpecInput & { catch_up_minutes: number; enabled?: boolean; pause_reason?: string | null }),
) =>
  request<Schedule>(
    jobPath(job) + '/schedule',
    { expected_revision: job.schedule?.revision ?? 0, ...changes },
    { method: 'PUT' },
  )
export const updateMetadata = (job: Job, changes: JobMetadataInput) =>
  request<{ job_id: string; metadata_revision: number }>(
    jobPath(job) + '/metadata',
    { expected_metadata_revision: job.metadata_revision, ...changes },
    { method: 'PATCH' },
  )
export type PolicyPatch = {
  mutex_rules?: MutexRules
  resource_profile?: string | null
  recovery_mode?: string
  auto_recovery_policy?: AutoRecoveryPolicy | null
  min_records?: Record<string, unknown> | null
}
export const updatePolicy = (job: Job, patch: PolicyPatch) =>
  request<{
    job_id: string
    revision: number
    mutex_rules: MutexRules
    resource_profile: string | null
    recovery_mode?: string
    auto_recovery_policy: AutoRecoveryPolicy | null
    min_records?: Record<string, string>
  }>(
    jobPath(job) + '/policy',
    { expected_revision: job.revision, ...patch },
    { method: 'PATCH' },
  )
export const cancelPending = (job: Job) =>
  request<{ job_id: string; cancelled: boolean; pending_trigger_id?: string; previous_state?: string }>(
    jobPath(job) + '/pending/cancel',
    {},
  )
export type BatchScheduleResultItem = {
  job_id: string
  status: 'updated' | 'unchanged' | 'skipped' | 'conflict'
  reason?: string
  revision?: number
  current_revision?: number
  next_at?: string | null
  pause_reason?: string | null
}
export type BatchScheduleResponse = {
  project_id: string
  environment: string
  enabled: boolean
  summary: {
    requested: number
    updated: number
    unchanged: number
    skipped: number
    conflict: number
  }
  results: BatchScheduleResultItem[]
}
export const batchToggleSchedules = (
  scope: Scope,
  payload: {
    enabled: boolean
    job_ids: string[]
    pause_reason?: string | null
    expected_revisions?: Record<string, number>
  },
) =>
  request<BatchScheduleResponse>(
    `projects/${encodeURIComponent(scope.projectId)}/jobs/schedules/batch`,
    {
      environment: scope.environment,
      enabled: payload.enabled,
      job_ids: payload.job_ids,
      ...(!payload.enabled && payload.pause_reason !== undefined
        ? { pause_reason: payload.pause_reason }
        : {}),
      ...(payload.expected_revisions && Object.keys(payload.expected_revisions).length
        ? { expected_revisions: payload.expected_revisions }
        : {}),
    },
  )
export const start = (job: Pick<Job, 'job_id'>, key: string, parameters?: Record<string, ParamValue>) =>
  request<Decision>(jobPath(job) + '/runs', parameters ? { parameters } : {}, { key })
export const dryRun = (
  job: Pick<Job, 'job_id'>,
  key: string,
  options?: { parameters?: Record<string, ParamValue>; timeout_seconds?: number },
) =>
  request<Decision>(
    jobPath(job) + '/dry-run',
    {
      ...(options?.parameters ? { parameters: options.parameters } : {}),
      ...(options?.timeout_seconds !== undefined ? { timeout_seconds: options.timeout_seconds } : {}),
    },
    { key },
  )

const reasons: Record<string, string> = {
  job_overlap: '上次运行尚未结束',
  queued_waiting: '已有运行中实例，已进入单槽合并等待',
  coalesced_into_pending: '已合并到当前等待槽（仅保留最新参数）',
  replacing_active_run: '已向旧运行发出停止请求，等待可信退出后自动启动',
  holder_requires_manual_review: '旧运行处于未核验、冲突或人工核对状态，拒绝自动替换',
  old_run_unverified: '旧运行退出未核验，已保守中止替换',
  old_run_conflict: '旧运行证据冲突，已保守中止替换',
  old_run_manual_review: '旧运行已进入人工核对，已保守中止替换',
  replace_timeout: '等待旧运行可信退出超时，已中止替换',
  wait_timeout: '合并等待超时，排队触发已过期',
  forbidden: '当前角色无停止运行权限，不能执行停旧启新',
  resource_busy: '所需资源正被其他作业占用',
  node_quota: '远程节点并发配额已满',
  node_unavailable: '暂无就绪远程执行节点',
  no_registered_nodes: '节点池中暂无已登记节点',
  all_nodes_draining: '全部执行节点均处于停收排空状态',
  all_nodes_stale: '全部执行节点心跳已过期或能力核验不一致',
  no_matching_node_label: '缺少具备所需标签的可用节点',
  insufficient_slots: '单节点空闲槽位不足以容纳当前资源规格',
  project_quota_exceeded: '项目/环境并发槽位配额已用满',
  deployment_not_ready: '部署未就绪',
  unsupported_settlement: '当前入口缺少匹配的结算能力',
  invalid_job_parameters: '作业参数不符合当前版本',
  schedule_scope_changed: '作业环境已变更',
  misfire_expired: '已超出补跑窗口',
  misfire_superseded: '已有更新的计划时刻',
}
export const labels = { ACCEPTED: '已受理', QUEUED: '已排队', SKIPPED: '已跳过', BLOCKED: '已阻塞' }
export function formatCapacityDetail(detail?: CapacityDetail): string {
  if (!detail) return ''
  const parts: string[] = []
  if (detail.profile) parts.push(`规格 ${detail.profile}`)
  const needSlots = detail.required_total_slots ?? detail.required_slots_per_worker
  if (needSlots) parts.push(`需 ${needSlots} 槽`)
  if (detail.required_labels?.length) parts.push(`需标签 ${detail.required_labels.join('/')}`)
  if (detail.max_free_on_single_node !== undefined) {
    parts.push(`最大单节点可用 ${detail.max_free_on_single_node} 槽`)
  }
  if (detail.project_slot_quota !== undefined && detail.project_slots_used !== undefined) {
    parts.push(`配额 ${detail.project_slots_used}/${detail.project_slot_quota}`)
  }
  return parts.join(' · ')
}
export const explanation = (record: Decision) => {
  if (!record.reason) return record.crawl_run_id
  const base = reasons[record.reason] ?? record.reason
  const detailText = formatCapacityDetail(record.capacity_detail)
  return detailText ? `${base}（${detailText}）` : base
}
