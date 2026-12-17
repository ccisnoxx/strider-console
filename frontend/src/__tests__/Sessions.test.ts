import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { RequestError, type Detail as ProjectDetail } from '../api'
import type { SessionStatusPage } from '../api/sessions'

const listSessionsMock = vi.fn()
vi.mock('../api/sessions', () => ({
  listSessions: (...args: unknown[]) => listSessionsMock(...args),
}))

import Sessions from '../views/Sessions.vue'

const scope: ProjectDetail = {
  project_id: 'proj_d2',
  repository: 'https://example.com/d2.git',
  environment: 'prod',
  role: 'viewer',
  can_publish: false,
  default_revision: 1,
  default_deployment_id: 'dep_prod',
  deployments: [],
}

function makePage(): SessionStatusPage {
  return {
    project_id: 'proj_d2',
    environment: 'prod',
    role: 'viewer',
    window_days: 7,
    summary: {
      total_pools: 2,
      manual_intervention_count: 1,
      locked_exclusive_count: 1,
      degraded_count: 1,
      bound_jobs_count: 2,
    },
    sessions: [
      {
        ref: 'mall_cookie',
        scope: 'project_env',
        scope_target_id: null,
        provider: 'redis_vault',
        allow_concurrent: false,
        refresh_owner: 'single_refresher',
        version_cas: true,
        restore_strategy: 'storage_state',
        declared_manual_intervention: true,
        config_conflict: true,
        status: 'manual_intervention_required',
        manual_intervention_active: true,
        manual_alerts: [
          {
            job_id: 'job_mall_a',
            crawl_run_id: 'run_lock_1',
            starts_at: '2026-12-17T01:00:00Z',
            confirmed_facts: '控制态 failed',
          },
        ],
        active_lock: {
          crawl_run_id: 'run_lock_1',
          job_id: 'job_mall_a',
          entry: 'resumable_script',
          generation: 2,
          reason: 'session_exclusive',
          control_status: 'running',
          exit_status: 'PENDING',
          acceptance_status: 'PENDING',
          held_since: '2026-12-17T00:00:00Z',
          held_seconds: 4000,
        },
        bound_jobs: [
          { job_id: 'job_mall_a', entry: 'resumable_script', display_name: '华东商品同步', deployment_id: 'dep_prod' },
        ],
        recent_runs_7d: 5,
        manual_intervention_runs_7d: 1,
        refresh_failed_runs_7d: 2,
        latest_run: {
          crawl_run_id: 'run_latest_1',
          job_id: 'job_mall_a',
          entry: 'resumable_script',
          control_status: 'failed',
          acceptance_status: 'FAILED',
          started_at: '2026-12-17T01:05:00Z',
        },
        disposal_guidance: ['在外部受控会话存储中完成人工核验。'],
      },
      {
        ref: 'partner_api',
        scope: 'deployment',
        scope_target_id: 'dep_prod',
        provider: 'external_vault',
        allow_concurrent: true,
        refresh_owner: 'single_refresher',
        version_cas: false,
        restore_strategy: 'cookies_only',
        declared_manual_intervention: false,
        config_conflict: false,
        status: 'healthy',
        manual_intervention_active: false,
        manual_alerts: [],
        active_lock: null,
        bound_jobs: [
          { job_id: 'job_partner', entry: 'partner_sync', display_name: '合作方同步', deployment_id: 'dep_prod' },
        ],
        recent_runs_7d: 3,
        manual_intervention_runs_7d: 0,
        refresh_failed_runs_7d: 0,
        latest_run: null,
        disposal_guidance: [],
      },
    ],
  }
}

describe('Sessions.vue pooling, deep links, and polling resilience', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    listSessionsMock.mockReset()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('renders pools, conflict badge, filters, and emits open-job with exact job_id', async () => {
    listSessionsMock.mockResolvedValue(makePage())
    const wrapper = mount(Sessions, { props: { scope } })
    await flushPromises()

    expect(wrapper.text()).toContain('mall_cookie')
    expect(wrapper.text()).toContain('跨部署配置冲突')
    expect(wrapper.text()).toContain('在外部受控会话存储中完成人工核验')
    expect(wrapper.findAll('.session-card')).toHaveLength(2)

    // 切换到「待人工介入」筛选
    const manualBtn = wrapper.findAll('.preset-chip')[1]
    await manualBtn.trigger('click')
    expect(wrapper.findAll('.session-card')).toHaveLength(1)

    // 点击绑定作业筹码触发 open-job(job_id) 深链
    await wrapper.find('.job-link-chip').trigger('click')
    expect(wrapper.emitted('open-job')).toEqual([['job_mall_a']])
  })

  it('preserves rendered view on transient 503 polling failure and clears view on 403', async () => {
    listSessionsMock
      .mockResolvedValueOnce(makePage())
      .mockRejectedValueOnce(new RequestError('服务暂时不可用', 'storage_error', 503))
      .mockRejectedValueOnce(new RequestError('权限已撤销', 'forbidden', 403))

    const wrapper = mount(Sessions, { props: { scope } })
    await flushPromises()
    expect(wrapper.findAll('.session-card')).toHaveLength(2)

    // 15s 自动轮询遭遇瞬时 503：保留页面 KPI 和处置指引，仅顶部提示错误，并排程 30s 退避重试
    await vi.advanceTimersByTimeAsync(15000)
    await flushPromises()
    expect(wrapper.find('[role="alert"]').text()).toContain('服务暂时不可用')
    expect(wrapper.findAll('.session-card')).toHaveLength(2)

    // 30s 退避重试遭遇 403 权限撤销：立即清空旧数据避免越权残留
    await vi.advanceTimersByTimeAsync(30000)
    await flushPromises()
    expect(wrapper.find('[role="alert"]').text()).toContain('权限已撤销')
    expect(wrapper.findAll('.session-card')).toHaveLength(0)
  })
})
