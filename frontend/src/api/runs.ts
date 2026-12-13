import { request } from './index'
import type { Scope } from './jobs'

export const states = {
  unobserved: '未观测', queued: '排队中', running: '运行中', stopping: '停止中',
  succeeded: '已成功', failed: '已失败', stopped: '已停止',
}
export const verdicts = {
  PENDING: '待验收', PASSED: '已通过', FAILED: '未通过', UNKNOWN: '待核对', NOT_APPLICABLE: '不适用',
}
export const evidence = { PENDING: '等待证据', CONFIRMED: '执行证据已确认', INCOMPLETE: '缺少证据', CONFLICT: '证据冲突' }
export const exits = { PENDING: '等待退出', VERIFIED: '退出已核实', UNVERIFIED: '退出未核实', NOT_STARTED: '未启动' }
export const delivery = {
  complete: '完整交付', partial_failure: '部分交付', failed: '交付失败',
  incomplete: '交付未完成', uncertain: '写入待核对', unknown: '交付未知',
}
export type Status = keyof typeof states
type Verdict = keyof typeof verdicts
export type Run = {
  project_id: string; environment: string; created_at: string
  trigger_id: string; trigger: { source: string; scheduled_at: string | null }
  crawl_run_id: string; parent_run_id: string | null; job_id: string; job_revision: number; entry: string
  spider_kind?: string; queue_backend?: string; recovery_mode?: string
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
  affected_rows: number | null; breakdown_ambiguous: boolean | null; commit_ids: string[]
  min_inserted: { minimum: number; verdict: Verdict } | null
  coverage: { covered: number | null; receipts: number | null; complete: boolean; gaps: string[]; conflicting_ids?: string[] }
}
type Claim = { kind: string; generation: number }
type RecordEvent = {
  source: string; owner_epoch: number | null; occurred_at: string | null; observed_at: string
  action?: string; status?: string; reason?: string; exit_code?: number | null; backend?: string
  activation_stage?: string; acceptance_status?: Verdict; released?: Claim[]
  delivery_revisions?: Record<string, number>
}
export type Detail = Run & {
  local_operations: ('diagnostics' | 'recovery')[]
  parameters: Record<string, number>; config_revision: string; binding_revision: string
  seeds: { cursor: number | null; complete: boolean } | null
  attempts: {
    attempt: number; execution_id: string; control_run_id: string; exit_status: keyof typeof exits
    exit_code: number | null; resume_from: number | null; prior_keys: string[]
  }[]
  instance: { role: string; slot: number; attempt: number }
  schedule: { cron: string; timezone: string; revision: number } | null
  run_result: {
    execution_status: Status | null; succeeded: number | null; dead: number | null; uncertain: number | null
    source_failed?: number | null; source_succeeded?: number | null
    pending_events: number | null; failed_events: number | null; missing_evidence: string[] | null
  } | null
  delivery_status: keyof typeof delivery; delivery_summaries?: Target[]
  business: {
    committed_count: number; catalog_revision: number
    diff: { missing: string[]; extra: string[]; duplicates: string[]
      mismatch: { key: string; expected_cents: number; actual_cents: number }[] }
    receipt_diff: { missing: string[]; extra: string[] } | null
  } | null
  risks: string[]; conflicts: string[]; settled: boolean; manual_review: boolean
  batch_monitor?: {
    coordinator: string; batch_name: string; origin: 'new' | 'takeover' | 'not_due' | null
    batch_id: string | null; batch_epoch: number | null; closed_by: 'local' | 'peer' | null
    settlement: { total: number; done: number; succeeded: number; failed: number } | null
    missing: string | null; confirmed: boolean
  }
  task_monitor?: {
    stock: { total: number; done: number; succeeded: number; failed: number; doing: number; todo: number } | null
    settlement: { done: number; succeeded: number; failed: number } | null
    retained: { done: number; succeeded: number; failed: number } | null
    stock_missing: string | null; confirmed: boolean; missing: string | null
  }
  inventory: { queue: Counts; outbox: Counts; task_dispatch?: Counts | 'NOT_APPLICABLE' | null } | null
  held: (Claim & { reason: string })[]; events: RecordEvent[]
}
export type LogEvent = {
  cursor: string; at?: number; stream?: string
} & (
  { type: 'log'; message: string } |
  { type: 'gap'; reason: string; count?: number; metrics_lost?: boolean } |
  { type: 'metric'; sample: number; succeeded: number; failed: number; ready: number; processing?: number
    success_ratio: number | null; sink_pending?: number; events_pending?: number } |
  { type: 'end' }
)

export function utc(value: string | null) {
  return value ? value.slice(0, 19).replace('T', ' ') : '—'
}
export function control(run: Run) {
  if (run.exit_status === 'NOT_STARTED') return exits.NOT_STARTED
  const state = states[run.control_status ?? 'unobserved']
  return run.freshness === 'stale' ? '上次：' + state : state
}

export type Filters = { status: string; acceptance_status: string; from: string; to: string; limit: number }
export function listRuns(scope: Scope, filters: Filters, cursor?: string) {
  const args = new URLSearchParams({
    project_id: scope.projectId, environment: scope.environment, limit: String(filters.limit),
  })
  for (const key of ['from', 'to'] as const) {
    if (filters[key]) args.set(key, new Date(filters[key] + 'Z').toISOString())
  }
  if (filters.status) args.set('status', filters.status)
  if (filters.acceptance_status) args.set('acceptance_status', filters.acceptance_status)
  if (cursor) args.set('cursor', cursor)
  return request<{ items: Run[]; next_cursor: string | null }>('runs?' + args)
}
const path = (id: string) => 'runs/' + encodeURIComponent(id)
export const runDetail = (id: string) => request<Detail>(path(id))
export const stopRun = (id: string) =>
  request<Pick<Run, 'control_status' | 'exit_status' | 'desired_state'>>(path(id) + '/stop', {})

export function readLogs(run: Detail, cursor?: string) {
  const args = new URLSearchParams({
    execution_id: run.execution_id, owner_epoch: String(run.owner_epoch),
  })
  if (cursor) args.set('cursor', cursor)
  return request<{ events: LogEvent[]; closed: boolean; next_cursor: string | null; gap?: string }>(
    path(run.crawl_run_id) + '/logs?' + args,
  )
}
