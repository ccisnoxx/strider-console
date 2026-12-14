import { request, type Detail } from './index'

export type Scope = { projectId: string; environment: string }
export const modes: Record<string, string> = {
  none: '不允许恢复', checkpoint: '检查点续投', consume_only: '只消费剩余请求', deterministic_reseed: '确定性重投',
}
type Rule = { minimum: number; maximum: number; default: number }
export type Creation = {
  default_revision: number
  deployment_id: string
  entries: { name: string; kind: string; recovery_modes: string[]; sink_ids?: string[]; parameters: Record<string, Rule> }[]
  sink_ids: string[]
}
type Calendar = { cron: string; timezone: string }
export type Schedule = Calendar & {
  enabled: boolean
  revision: number
  next_at: string | null
  catch_up_minutes: number
}
export type Job = {
  job_id: string
  revision: number
  entry: string
  recovery_mode: string
  deployment_id: string
  parameters: Record<string, number> | null
  min_inserted: Record<string, string>
  schedule: Schedule | null
}
export type Decision = {
  trigger_id: string
  decision: 'ACCEPTED' | 'SKIPPED' | 'BLOCKED'
  reason?: string
  crawl_run_id: string | null
  blocked_by?: string
}
export type JobPage = {
  role: Detail['role']
  can_start: boolean
  can_schedule: boolean
  creation: Creation | { reason: string } | null
  jobs: Job[]
  selected_job_id: string | null
  recent: (Decision & {
    created_at: string; scheduled_at: string | null; source: 'manual' | 'schedule' | 'rerun'
  })[]
}
export type Preview = { as_of: string; times: { local: string; utc: string }[] }

export function jobs(scope: Scope, jobId?: string) {
  const query = new URLSearchParams({ environment: scope.environment })
  if (jobId) query.set('job_id', jobId)
  return request<JobPage>(`projects/${encodeURIComponent(scope.projectId)}/jobs?${query}`)
}

export function create(scope: Scope, revision: number, entry: string,
  parameters: Record<string, number>, minimum: Record<string, unknown>, mode: string) {
  return request<{ job_id: string }>('jobs', {
    project_id: scope.projectId, environment: scope.environment,
    expected_default_revision: revision, entry, parameters,
    ...(mode !== 'none' && { recovery_mode: mode }),
    ...(Object.keys(minimum).length && { min_inserted: minimum }),
  })
}

const jobPath = (job: Job) => 'jobs/' + encodeURIComponent(job.job_id)
export const preview = (job: Job, plan: Calendar) =>
  request<Preview>(jobPath(job) + '/schedule/preview', plan)
export const save = (job: Job, changes: { enabled: boolean } | (Calendar & { catch_up_minutes: number })) =>
  request<Schedule>(jobPath(job) + '/schedule', {
    expected_revision: job.schedule?.revision ?? 0, ...changes,
  }, { method: 'PUT' })
export const start = (job: Job, key: string) =>
  request<Decision>(jobPath(job) + '/runs', {}, { key })

const reasons: Record<string, string> = {
  job_overlap: '上次运行尚未结束',
  resource_busy: '所需资源正被其他作业占用',
  deployment_not_ready: '部署未就绪',
  unsupported_settlement: '当前入口缺少匹配的结算能力',
  invalid_job_parameters: '作业参数不符合当前版本',
  schedule_scope_changed: '作业环境已变更',
  misfire_expired: '已超出补跑窗口',
  misfire_superseded: '已有更新的计划时刻',
}
export const labels = { ACCEPTED: '已受理', SKIPPED: '已跳过', BLOCKED: '已阻塞' }
export const explanation = (record: Decision) => record.reason
  ? reasons[record.reason] ?? record.reason : record.crawl_run_id
