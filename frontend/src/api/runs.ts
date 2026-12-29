import { request, requestBlob, RequestError } from './index'
import { expired, session } from '../stores/session'
import type {
  AutoRecoveryPolicy,
  EntryCapabilities,
  RuntimeAttestation,
  Scope,
  SessionBindingMeta,
} from './jobs'
import type { BusinessSummary } from './monitoring'

export const states = {
  unobserved: '未观测', queued: '排队中', running: '运行中', stopping: '停止中',
  succeeded: '已成功', failed: '已失败', stopped: '已停止',
}
export const verdicts = {
  PENDING: '待验收',
  PASSED: '已通过',
  FAILED: '未通过',
  UNKNOWN: '待核对',
  NOT_CONFIGURED: '未配置',
  NOT_APPLICABLE: '不适用',
}
export const evidence = { PENDING: '等待证据', CONFIRMED: '执行证据已确认', INCOMPLETE: '缺少证据', CONFLICT: '证据冲突' }
export const exits = { PENDING: '等待退出', VERIFIED: '退出已核实', UNVERIFIED: '退出未核实', NOT_STARTED: '未启动' }
export const delivery = {
  complete: '完整交付', partial_failure: '部分交付', failed: '交付失败',
  incomplete: '交付未完成', uncertain: '写入待核对', unknown: '交付未知',
  not_applicable: '不适用',
}
export type Status = keyof typeof states
type Verdict = keyof typeof verdicts
export type Run = {
  project_id: string; environment: string; created_at: string
  trigger_id: string; trigger: { source: string; scheduled_at: string | null }
  is_dry_run?: boolean
  crawl_run_id: string; parent_run_id: string | null; job_id: string; job_revision: number; entry: string
  spider_kind?: string; runner_type?: 'strider' | 'python_script' | string; settlement_adapter?: string
  queue_backend?: string; recovery_mode?: string
  deployment_id: string
  release: { id: string; git_sha: string; framework_version: string; image_digest: string; git_ref?: string }
  runtime_run_id: string; execution_id: string; control_run_id: string; owner_epoch: number | null
  desired_state: string; dispatch_phase: string; control_status: Status | null; activation_stage: string | null
  observed_at: string | null; observation_failed_at: string | null
  freshness: 'fresh' | 'stale' | 'terminal' | 'unobserved'; stale_reason: string | null
  exit_status: keyof typeof exits; exit_code: number | null
  evidence_status: keyof typeof evidence; acceptance_status: Verdict
  actions: { stop: { enabled: boolean; disabled_reason: 'forbidden' | 'already_finished' | 'stop_requested' | null } }
}
type Counts = Record<string, number | null>
type Target = {
  sink_id: string; target_table: string; evidence_source: string; revision: number
  committed_count: number | null; inserted_count: number | null; updated_count: number | null
  affected_rows: number | null; breakdown_ambiguous: boolean | null
  commit_ids: string[]; commit_count?: number; commit_ids_truncated?: boolean
  commit_range?: { first: string; last: string } | null; commit_digest?: string | null
  watermark?: { cursor: string | null; sealed: boolean; source_total: number | null }
  min_inserted: { minimum: number; verdict: Verdict } | null
  coverage: { covered: number | null; receipts: number | null; complete: boolean; gaps: string[]; conflicting_ids?: string[]; conflict_count?: number }
}
type Claim = { kind: string; generation: number }
type RecordEvent = {
  source: string; owner_epoch: number | null; occurred_at: string | null; observed_at: string
  action?: string; status?: string; reason?: string; evidence_reason?: string; exit_code?: number | null; backend?: string
  activation_stage?: string; acceptance_status?: Verdict; released?: Claim[]
  delivery_revisions?: Record<string, number>
  checkpoint_id?: string; state?: string; mode?: string; attempt?: number
  payload_sha256?: string; payload_bytes?: number; cursor_summary?: CheckpointCursorSummary; error_code?: string
  operator_id?: string; evidence_ref?: string; outcome?: string
}
export type ManualReviewTicket = {
  crawl_run_id: string; execution_id: string; control_run_id: string
  owner_epoch: number | null; control_status: Status | null; exit_status: keyof typeof exits
  evidence_status: keyof typeof evidence; acceptance_status: Verdict; settled: boolean
  open: boolean; closed: boolean
  held_claims: { resource_key: string; kind: string; generation: number; reason: string | null }[]
  expected_generations: Record<string, number>
  missing_evidence: { delivery_status: keyof typeof delivery; risks: string[]; conflicts: string[] }
  eligible_modes: {
    reverify: { enabled: boolean; disabled_reason: string | null }
    release_verified_exit: { enabled: boolean; disabled_reason: string | null }
  }
  operations: {
    id: string; execution_id: string; account_id: string; state: 'PENDING' | 'ACCEPTED' | 'REJECTED'
    reason: string | null; created_at: string; result: Record<string, unknown> | null
  }[]
}
export type RunOperation = {
  id: string; kind: string; state: 'PENDING' | 'ACCEPTED' | 'REJECTED'
  reason: string | null; result: Record<string, unknown> | null
}
export type LogCapability = {
  available: boolean
  mode: 'local_journal' | 'central_journal' | 'node_proxy' | 'loki' | 'unconfigured'
  reason: string | null
}
export type BackendCapabilities = {
  execution_backend: 'local' | 'docker' | string
  logs: LogCapability
  metrics: { available: boolean; mode: string; structured: boolean; reason: string | null }
  cooperation: boolean; recovery: boolean
}
export type CheckpointCursorSummary = {
  key_count: number
  keys: string[]
  preview: Record<string, string | number | boolean | null>
}
export type AttemptCheckpoint = {
  checkpoint_id: string
  state: 'COMMITTED' | 'INVALID' | 'MISSING' | string
  payload_sha256: string | null
  payload_bytes: number | null
  cursor_summary: CheckpointCursorSummary | null
  error_code: string | null
  verified_at: string | null
}
export type CheckpointHistoryItem = {
  checkpoint_id: string
  execution_id: string
  attempt: number
  owner_epoch: number
  state: 'COMMITTED' | 'INVALID' | 'MISSING' | string
  payload_sha256: string | null
  payload_bytes: number | null
  cursor_summary: CheckpointCursorSummary | null
  error_code: string | null
  verified_at: string | null
  is_selected_recoverable: boolean
}
export type RunCheckpointOverview = {
  mode: 'file_cursor' | string
  recoverable: boolean
  state: 'COMMITTED' | 'INVALID' | 'MISSING' | 'UNOBSERVED' | string
  checkpoint_id: string | null
  source_execution_id: string | null
  source_attempt: number | null
  payload_sha256: string | null
  payload_bytes: number | null
  cursor_summary: CheckpointCursorSummary | null
  verified_at: string | null
  error_code: string | null
  history?: CheckpointHistoryItem[]
  history_total?: number
  history_truncated?: boolean
}
export type Attempt = {
  attempt: number
  execution_id: string
  control_run_id: string
  role?: 'seeder' | 'consumer' | 'worker' | string
  slot?: number
  node?: { id: string; capacity?: number; slot?: number; slots?: number[] }
  desired_state?: string
  control_status?: Status | null
  activation_stage?: string | null
  exit_status: keyof typeof exits
  exit_code: number | null
  evidence_status?: keyof typeof evidence
  owner_epoch?: number | null
  observed_at?: string | null
  observation_failed_at?: string | null
  log_capabilities?: LogCapability
  resume_from: number | null
  prior_key_count?: number | null
  prior_keys?: string[] // 旧版详情响应
  checkpoint_id?: string
  checkpoint?: AttemptCheckpoint
}
export type CooperationSummary = {
  expected_size: number
  seeder_execution_id: string
  consumer_count: number
  active_count: number
  succeeded_count: number
  failed_count: number
  stopped_count: number
  not_started_count: number
  unverified_count: number
  unobserved_count: number
  outcome:
    | 'running'
    | 'partial_pending'
    | 'aborting'
    | 'member_failed'
    | 'aborted'
    | 'not_started'
    | 'unverified'
    | 'settled_succeeded'
    | 'settled_failed'
    | 'awaiting_settlement'
    | 'unknown'
}
export type FrozenResourceProfile = {
  name: string
  slots: number
  cpus: number
  memory_mb: number
  shm_mb?: number | null
  pids_limit?: number
  required_labels: string[]
}
export type AutoRecoveryAttempt = {
  id: string
  crawl_run_id: string
  root_crawl_run_id: string
  policy_revision: number
  attempt_no: number
  strategy: 'recover' | 'rerun'
  trigger_reason: 'runtime_failed' | 'oom_killed' | 'delivery_incomplete' | 'unsafe_state'
  state: 'SCHEDULED' | 'EXECUTING' | 'ACCEPTED' | 'BLOCKED' | 'EXHAUSTED' | 'CANCELLED'
  scheduled_at: string
  source_execution_id: string
  target_execution_id: string | null
  target_crawl_run_id: string | null
  detail: string | null
  created_at: string
  updated_at: string
}
export type AutoRecoveryStatus = {
  state: AutoRecoveryAttempt['state'] | 'PENDING' | 'WAITING' | 'NOT_REQUIRED' | 'UNKNOWN'
  reason?: string | null
  check_in_seconds?: number
  attempt?: AutoRecoveryAttempt
}
export type FrozenArtifactItem = {
  id: string
  resolved_relative_path: string
  format: string
  required_fields: string[]
  min_records: number
  max_bytes: number
}
export type FrozenArtifactContract = {
  root_ref: string
  artifacts: FrozenArtifactItem[]
}
export type ArtifactVerdict = {
  id: string
  resolved_relative_path: string
  format: string
  status: 'passed' | 'failed' | 'gap' | string
  sha256: string | null
  size_bytes: number | null
  record_count: number | null
  min_records: number
  missing_fields_count: number
  error_code: string | null
}
export type Detail = Run & {
  capabilities?: BackendCapabilities
  runtime_stack?: string
  entry_capabilities?: EntryCapabilities
  runtime_attestation?: RuntimeAttestation
  session_binding?: SessionBindingMeta
  artifact_contract?: FrozenArtifactContract
  artifact_verdicts?: ArtifactVerdict[]
  dry_run_options?: { timeout_seconds?: number }
  checkpoint?: RunCheckpointOverview
  cooperation?: CooperationSummary
  business_summary?: BusinessSummary
  local_operations: ('diagnostics' | 'recovery' | 'rerun')[]
  parameters: Record<string, number | boolean | string>; config_revision: string; binding_revision: string
  seeds: { cursor: number | null; complete: boolean } | null
  attempts: Attempt[]
  instance: { role: string; slot: number; attempt: number; node?: { id: string; capacity?: number; slot?: number; slots?: number[] } }
  resource_profile?: FrozenResourceProfile
  auto_recovery_policy?: AutoRecoveryPolicy
  auto_recovery_status?: AutoRecoveryStatus
  auto_recovery_attempts?: AutoRecoveryAttempt[]
  schedule: {
    kind?: 'cron' | 'interval' | 'date'
    cron?: string | null
    interval_seconds?: number | null
    interval_mode?: string | null
    run_at?: string | null
    timezone: string
    revision: number
  } | null
  run_result: {
    execution_status: Status | null; succeeded: number | null; dead: number | null; uncertain: number | null
    source_failed?: number | null; source_succeeded?: number | null
    pending_events: number | null; failed_events: number | null; missing_evidence: string[] | null
  } | null
  delivery_status: keyof typeof delivery; delivery_summaries?: Target[]
  risks: string[]; conflicts: string[]; settled: boolean; manual_review: boolean; manual_closed?: boolean
  batch_monitor?: {
    coordinator: string; batch_name: string; origin: 'new' | 'takeover' | 'not_due' | null
    batch_id: string | null; batch_epoch: number | null; closed_by: 'local' | 'peer' | null
    settlement: { total: number; done: number; succeeded: number; failed: number } | null
    retained?: Partial<{ total: number; done: number; succeeded: number; failed: number }> | null
    missing: string | null; confirmed: boolean
  }
  task_monitor?: {
    stock: { total: number; done: number; succeeded: number; failed: number; doing: number; todo: number } | null
    settlement: { done: number; succeeded: number; failed: number } | null
    retained: Partial<{ done: number; succeeded: number; failed: number }> | null
    stock_missing: string | null; confirmed: boolean; missing: string | null
  }
  inventory: { queue: Counts; outbox: Counts; task_dispatch?: Counts | 'NOT_APPLICABLE' | null } | null
  held: (Claim & { reason: string })[]; events: RecordEvent[]
  events_total?: number; events_truncated?: boolean
  events_before_cursor?: string | null; events_next_cursor?: string | null
}
export type LogEvent = {
  cursor: string; at?: number; observed_at?: number; source_ts?: string; stream?: string; seq?: number
} & (
  { type: 'log'; message: string; level?: string; event?: string; component?: string; fields?: Record<string, string | number | boolean> }
  | { type: 'gap'; reason: string; count?: number; metrics_lost?: boolean; source?: string; exit_code?: number; permanent?: boolean; lost_seq_from?: number; lost_seq_to?: number }
  | { type: 'metric'; sample: number; succeeded: number; failed: number; ready: number; processing?: number
      success_ratio: number | null; sink_pending?: number; events_pending?: number; custom?: Record<string, number> }
  | { type: 'script_metric'; sample: number; stage?: string; stage_status?: string; processed?: number; written?: number; errors?: number; custom?: Record<string, number> }
  | { type: 'end' }
)

export function utc(value: string | null) {
  return value ? value.slice(0, 19).replace('T', ' ') : '—'
}
export function control(run: Run) {
  if (run.exit_status === 'NOT_STARTED') return exits.NOT_STARTED
  const state = states[run.control_status ?? 'unobserved']
  return run.freshness === 'stale' ? '上次：' + state : state
}

export type Filters = {
  status: string
  acceptance_status: string
  source?: string
  include_dry_run?: '' | '0' | '1'
  from: string
  to: string
  limit: number
}
export function listRuns(scope: Scope, filters: Filters, cursor?: string) {
  const args = new URLSearchParams({
    project_id: scope.projectId, environment: scope.environment, limit: String(filters.limit),
  })
  for (const key of ['from', 'to'] as const) {
    if (filters[key]) args.set(key, new Date(filters[key] + 'Z').toISOString())
  }
  if (filters.status) args.set('status', filters.status)
  if (filters.acceptance_status) args.set('acceptance_status', filters.acceptance_status)
  if (filters.source) args.set('source', filters.source)
  if (filters.include_dry_run) args.set('include_dry_run', filters.include_dry_run)
  if (cursor) args.set('cursor', cursor)
  return request<{ items: Run[]; next_cursor: string | null }>('runs?' + args)
}
const path = (id: string) => 'runs/' + encodeURIComponent(id)
export const runDetail = (id: string) => request<Detail>(path(id))
export const stopRun = (id: string) =>
  request<Pick<Run, 'control_status' | 'exit_status' | 'desired_state'>>(path(id) + '/stop', {})
export const manualReviewTicket = (id: string) =>
  request<ManualReviewTicket>(path(id) + '/manual-review')
export const submitManualReview = (
  id: string,
  body: {
    execution_id: string
    mode: 'reverify' | 'release_verified_exit'
    reason: string
    evidence_ref?: string
    expected_owner_epoch?: number
    expected_generations?: Record<string, number>
  },
  key: string,
) => request<RunOperation>(path(id) + '/manual-review', body, { key })
export const readRunOperation = (runId: string, operationId: string) =>
  request<RunOperation>(path(runId) + '/operations/' + encodeURIComponent(operationId))
export function readRunEvents(
  runId: string,
  opts: {
    cursor?: string
    limit?: number
    source?: string
    direction?: 'asc' | 'desc'
    executionId?: string
  } = {},
) {
  const args = new URLSearchParams()
  if (opts.cursor) args.set('cursor', opts.cursor)
  if (opts.limit) args.set('limit', String(opts.limit))
  if (opts.source) args.set('source', opts.source)
  if (opts.direction) args.set('direction', opts.direction)
  if (opts.executionId) args.set('execution_id', opts.executionId)
  const q = args.toString()
  return request<{
    items: RecordEvent[]
    next_cursor: string | null
    tail_cursor?: string | null
    has_more: boolean
    total_count: number
    direction?: 'asc' | 'desc'
  }>(
    path(runId) + '/events' + (q ? '?' + q : ''),
  )
}
export function readRunCommits(runId: string, opts: { sinkId?: string; cursor?: string; limit?: number } = {}) {
  const args = new URLSearchParams()
  if (opts.sinkId) args.set('sink_id', opts.sinkId)
  if (opts.cursor) args.set('cursor', opts.cursor)
  if (opts.limit) args.set('limit', String(opts.limit))
  const q = args.toString()
  return request<{
    items: { sink_id: string; commit_id: string; committed_count: number; inserted_count: number | null; status: string }[]
    next_cursor: string | null; has_more: boolean; total_count: number
  }>(path(runId) + '/commits' + (q ? '?' + q : ''))
}

export type PermanentLogGap = {
  reason: string
  from_seq?: number
  to_seq?: number
  count: number
}

export type ArtifactPreview = {
  id: string
  format: string
  resolved_relative_path: string
  size_bytes: number
  preview_supported: boolean
  reason?: string
  rows: unknown[]
  truncated: boolean
  redacted: boolean
}

export function previewArtifact(runId: string, artifactId: string, maxRows = 20) {
  return request<ArtifactPreview>(
    `${path(runId)}/artifacts/${encodeURIComponent(artifactId)}/preview?max_rows=${maxRows}`,
  )
}

export function downloadArtifact(runId: string, artifactId: string) {
  return requestBlob(`${path(runId)}/artifacts/${encodeURIComponent(artifactId)}/download`)
}

export function readLogs(
  run: Detail,
  cursor?: string,
  target?: { execution_id: string; owner_epoch: number },
) {
  const executionId = target?.execution_id ?? run.execution_id
  const ownerEpoch = target?.owner_epoch ?? run.owner_epoch
  const args = new URLSearchParams({
    execution_id: executionId,
    owner_epoch: String(ownerEpoch),
  })
  if (cursor) args.set('cursor', cursor)
  return request<{
    events: LogEvent[]
    closed: boolean
    next_cursor: string | null
    gap?: string
    source_ended?: boolean
    ingestion_complete?: boolean
    history_complete?: boolean
    permanent_gaps?: PermanentLogGap[]
    confirmed_seq?: number
    highest_seen_seq?: number
    end_seq?: number
  }>(
    path(run.crawl_run_id) + '/logs?' + args,
  )
}

export type LogStreamFrame = {
  id?: string
  event?: string
  data: LogEvent
}

/** 使用带鉴权的 fetch 流读取 SSE。EventSource 无法携带控制台 Bearer token。 */
export async function subscribeLogs(
  run: Detail,
  cursor: string | undefined,
  target: { execution_id: string; owner_epoch: number },
  onFrame: (frame: LogStreamFrame) => boolean | void,
  signal: AbortSignal,
) {
  const args = new URLSearchParams({
    execution_id: target.execution_id,
    owner_epoch: String(target.owner_epoch),
  })
  if (cursor) args.set('cursor', cursor)
  const actor = session.value
  const response = await fetch('/api/v1/' + path(run.crawl_run_id) + '/logs?' + args, {
    headers: {
      Accept: 'text/event-stream',
      ...(actor && { Authorization: 'Bearer ' + actor.token }),
      ...(cursor && { 'Last-Event-ID': cursor }),
    },
    signal,
  })
  if (response.status === 401 && actor && actor === session.value) {
    session.value = undefined
    expired.value = true
  }
  if (response.status === 204) return
  if (!response.ok || !response.body) {
    throw new RequestError('实时日志流不可用。', undefined, response.status)
  }
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  let id: string | undefined
  let event: string | undefined
  let data: string[] = []
  const dispatch = () => {
    if (!data.length) return true
    let payload: LogEvent
    try {
      payload = JSON.parse(data.join('\n')) as LogEvent
    } catch {
      data = []
      return true
    }
    const keep = onFrame({ id, event, data: payload })
    id = undefined
    event = undefined
    data = []
    return keep !== false
  }
  try {
    while (true) {
      const result = await reader.read()
      if (result.done) break
      buffer += decoder.decode(result.value, { stream: true })
      const lines = buffer.split(/\r?\n/)
      buffer = lines.pop() ?? ''
      for (const line of lines) {
        if (line === '') {
          if (!dispatch()) return
        } else if (line.startsWith(':')) {
          continue
        } else if (line.startsWith('id:')) {
          id = line.slice(3).trim()
        } else if (line.startsWith('event:')) {
          event = line.slice(6).trim()
        } else if (line.startsWith('data:')) {
          data.push(line.slice(5).trimStart())
        }
      }
    }
    buffer += decoder.decode()
    if (buffer) {
      data.push(buffer)
      dispatch()
    }
  } finally {
    reader.releaseLock()
  }
}
