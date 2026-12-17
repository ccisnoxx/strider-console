import { request } from './index'
import type { Scope } from './jobs'

export type AuditItem = {
  id: number
  action: string
  actor_id: string | null
  actor_username: string | null
  object_id: string | null
  object_username: string | null
  role: string | null
  previous_role: string | null
  new_role: string | null
  decision: 'ALLOW' | 'DENY' | string
  reason: string
  result: string
  trigger_id: string | null
  created_at: string | null
}

export type AuditPage = {
  project_id: string
  environment: string
  role: string
  include_reads: boolean
  items: AuditItem[]
  has_more: boolean
  next_cursor: number | null
}

export type AlertItem = {
  job_id: string
  entry: string
  job_display_name: string
  reason: string
  active: boolean
  severity: 'critical' | 'warning' | string
  stage: string
  stage_label: string
  starts_at: string | null
  resolved_at: string | null
  crawl_run_id: string | null
  confirmed_facts: string | null
  next_step: string
}

export type AlertNotificationItem = {
  id: number
  job_id: string
  job_display_name: string
  reason: string
  severity: 'critical' | 'warning' | string
  stage: string
  stage_label: string
  transition: 'firing' | 'resolved' | string
  delivery_state: 'sent' | 'retrying' | 'pending'
  attempts: number
  retry_at: string | null
  sent_at: string | null
  checked_at: string | null
  crawl_run_id: string | null
  confirmed_facts: string | null
}

export type AlertsPage = {
  project_id: string
  environment: string
  role: string
  can_read_audits: boolean
  summary: {
    active_alerts_count: number
    critical_active_count: number
    pending_notifications_count: number
    retrying_notifications_count: number
    sent_notifications_24h: number
  }
  alerts: AlertItem[]
  notifications: AlertNotificationItem[]
}

export function listAlerts(
  scope: Scope,
  filters: { state?: 'all' | 'active' | 'resolved'; jobId?: string; reason?: string; limit?: number } = {},
) {
  const query = new URLSearchParams({ environment: scope.environment })
  if (filters.state && filters.state !== 'all') query.set('state', filters.state)
  if (filters.jobId) query.set('job_id', filters.jobId)
  if (filters.reason) query.set('reason', filters.reason)
  if (filters.limit) query.set('limit', String(filters.limit))
  return request<AlertsPage>(`projects/${encodeURIComponent(scope.projectId)}/alerts?${query}`)
}

export function listAudits(
  scope: Scope,
  filters: {
    action?: string
    decision?: '' | 'ALLOW' | 'DENY'
    actor?: string
    objectId?: string
    includeReads?: boolean
    cursor?: number | null
    limit?: number
  } = {},
) {
  const query = new URLSearchParams({ environment: scope.environment })
  if (filters.action) query.set('action', filters.action)
  if (filters.decision) query.set('decision', filters.decision)
  if (filters.actor) query.set('actor', filters.actor)
  if (filters.objectId) query.set('object_id', filters.objectId)
  if (filters.includeReads) query.set('include_reads', 'true')
  if (filters.cursor) query.set('cursor', String(filters.cursor))
  if (filters.limit) query.set('limit', String(filters.limit))
  return request<AuditPage>(`projects/${encodeURIComponent(scope.projectId)}/audits?${query}`)
}
