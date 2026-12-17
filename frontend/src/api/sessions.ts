import { request } from './index'
import type { Scope } from './jobs'
import type { Status } from './runs'

export type SessionActiveLock = {
  crawl_run_id: string
  job_id: string | null
  entry: string | null
  generation: number
  reason: string | null
  control_status: Status | null
  exit_status: string
  acceptance_status: string
  held_since: string | null
  held_seconds: number
}

export type SessionManualAlert = {
  job_id: string
  crawl_run_id: string | null
  starts_at: string | null
  confirmed_facts: string | null
}

export type SessionBoundJob = {
  job_id: string
  entry: string
  display_name: string | null
  deployment_id: string
}

export type SessionLatestRun = {
  crawl_run_id: string
  job_id: string
  entry: string
  control_status: Status | null
  acceptance_status: string
  started_at: string | null
}

export type SessionPoolItem = {
  ref: string
  scope: 'project_env' | 'deployment' | 'job' | string
  scope_target_id: string | null
  provider: string | null
  allow_concurrent: boolean
  refresh_owner: string | null
  version_cas: boolean
  restore_strategy: string | null
  declared_manual_intervention: boolean
  config_conflict?: boolean
  status: 'manual_intervention_required' | 'locked_exclusive' | 'degraded' | 'healthy' | 'idle'
  manual_intervention_active: boolean
  manual_alerts: SessionManualAlert[]
  active_lock: SessionActiveLock | null
  bound_jobs: SessionBoundJob[]
  recent_runs_7d: number
  manual_intervention_runs_7d: number
  refresh_failed_runs_7d: number
  latest_run: SessionLatestRun | null
  disposal_guidance: string[]
}

export type SessionStatusPage = {
  project_id: string
  environment: string
  role: string
  window_days: number
  summary: {
    total_pools: number
    manual_intervention_count: number
    locked_exclusive_count: number
    degraded_count: number
    bound_jobs_count: number
  }
  sessions: SessionPoolItem[]
}

export function listSessions(scope: Scope) {
  const query = new URLSearchParams({ environment: scope.environment })
  return request<SessionStatusPage>(
    `projects/${encodeURIComponent(scope.projectId)}/sessions?${query}`,
  )
}
