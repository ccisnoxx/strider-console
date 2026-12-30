import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { RequestError, type Detail as ProjectDetail } from '../api'
import type { AlertsPage, AuditPage } from '../api/governance'

const listAlertsMock = vi.fn()
const listAuditsMock = vi.fn()

vi.mock('../api/governance', () => ({
  listAlerts: (...args: unknown[]) => listAlertsMock(...args),
  listAudits: (...args: unknown[]) => listAuditsMock(...args),
}))

import Governance from '../views/Governance.vue'

function makeScope(role: ProjectDetail['role'] = 'operator'): ProjectDetail {
  return {
    project_id: 'proj_gov',
    repository: 'https://example.com/gov.git',
    environment: 'prod',
    role,
    can_publish: false,
    default_revision: 1,
    default_deployment_id: 'dep_prod',
    deployments: [],
  }
}

function makeAlertsPage(): AlertsPage {
  return {
    project_id: 'proj_gov',
    environment: 'prod',
    role: 'operator',
    can_read_audits: true,
    summary: {
      active_alerts_count: 1,
      critical_active_count: 1,
      pending_notifications_count: 0,
      retrying_notifications_count: 1,
      sent_notifications_24h: 2,
    },
    alerts: [
      {
        job_id: 'job_mall_a',
        entry: 'resumable_script',
        job_display_name: '华东商品同步',
        reason: 'session_manual_intervention_required',
        active: true,
        severity: 'critical',
        stage: 'session_prepare',
        stage_label: '会话准备阶段',
        starts_at: '2026-12-17T01:00:00Z',
        resolved_at: null,
        crawl_run_id: 'run_al_1',
        confirmed_facts: '控制态 failed',
        next_step: '完成外部会话人工核验。',
      },
    ],
    notifications: [
      {
        id: 101,
        job_id: 'job_mall_a',
        job_display_name: '华东商品同步',
        reason: 'session_manual_intervention_required',
        severity: 'critical',
        stage: 'session_prepare',
        stage_label: '会话准备阶段',
        transition: 'firing',
        delivery_state: 'retrying',
        attempts: 2,
        retry_at: '2026-12-17T01:05:00Z',
        sent_at: null,
        checked_at: '2026-12-17T01:00:00Z',
        crawl_run_id: 'run_al_1',
        confirmed_facts: '控制态 failed',
      },
    ],
  }
}

function makeAuditsPage(): AuditPage {
  return {
    project_id: 'proj_gov',
    environment: 'prod',
    role: 'operator',
    include_reads: false,
    items: [
      {
        id: 501,
        action: 'schedule.write',
        actor_id: 'usr_1',
        actor_username: 'gov_op',
        object_id: 'job_mall_a',
        object_username: null,
        role: 'operator',
        previous_role: null,
        new_role: null,
        decision: 'ALLOW',
        reason: 'role_permits',
        result: 'batch_pause:2/2',
        trigger_id: null,
        created_at: '2026-12-17T02:00:00Z',
      },
    ],
    has_more: false,
    next_cursor: null,
  }
}

describe('Governance.vue alerts center and audit log', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    listAlertsMock.mockReset()
    listAuditsMock.mockReset()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('renders alerts, notifications, deep links, and loads audit log for operator', async () => {
    listAlertsMock.mockResolvedValue(makeAlertsPage())
    listAuditsMock.mockResolvedValue(makeAuditsPage())

    const wrapper = mount(Governance, { props: { scope: makeScope('operator') } })
    await flushPromises()

    expect(wrapper.text()).toContain('共享会话待人工介入')
    expect(wrapper.text()).toContain('重试中（2 次）')

    // 点击共享会话跳转与关联作业跳转
    await wrapper.find('.alert-card-links .job-link-chip').trigger('click')
    expect(wrapper.emitted('open-job')).toEqual([['job_mall_a']])
    await wrapper.findAll('.alert-card-links .job-link-chip')[1].trigger('click')
    expect(wrapper.emitted('open-sessions')).toEqual([[]])

    // 切换至操作审计日志 Tab
    const auditTab = wrapper.findAll('[role="tab"]')[1]
    await auditTab.trigger('click')
    await flushPromises()

    expect(listAuditsMock).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('batch_pause:2/2')
    expect(wrapper.text()).toContain('gov_op')
  })

  it('blocks audit tab queries for viewer role (least privilege) and clears view on 403', async () => {
    listAlertsMock.mockResolvedValueOnce(makeAlertsPage())
    const wrapper = mount(Governance, { props: { scope: makeScope('viewer') } })
    await flushPromises()

    await wrapper.findAll('[role="tab"]')[1].trigger('click')
    await flushPromises()

    expect(listAuditsMock).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('仅对本环境')

    // 切回告警页遭遇 403 时清空旧数据
    listAlertsMock.mockRejectedValueOnce(new RequestError('权限不足', 'forbidden', 403))
    await wrapper.findAll('[role="tab"]')[0].trigger('click')
    await flushPromises()
    expect(wrapper.findAll('.alert-card')).toHaveLength(0)
    expect(wrapper.find('[role="alert"]').text()).toContain('权限不足')
  })

  it('新查询失败时翻页仍使用当前列表对应的条件和游标', async () => {
    listAlertsMock.mockResolvedValue(makeAlertsPage())
    listAuditsMock.mockResolvedValueOnce({ ...makeAuditsPage(), has_more: true, next_cursor: 500 })
      .mockRejectedValueOnce(new RequestError('服务暂不可用', 'storage_error', 503))
      .mockResolvedValueOnce(makeAuditsPage())
    const wrapper = mount(Governance, { props: { scope: makeScope() } })
    await wrapper.findAll('[role="tab"]')[1].trigger('click')
    await flushPromises()
    await wrapper.get('select[aria-label="按决策筛选"]').setValue('DENY')
    await wrapper.get('.audit-filter-form').trigger('submit')
    await flushPromises()
    expect(wrapper.text()).toContain('服务暂不可用')
    await wrapper.get('.audit-more button').trigger('click')
    expect(listAuditsMock).toHaveBeenLastCalledWith(
      expect.anything(), expect.objectContaining({ decision: undefined, cursor: 500 }),
    )
    wrapper.unmount()
  })

  it('reuses applied audit filters on cursor pagination and drops stale in-flight audit response after role downgrade (P2 #7 & #8)', async () => {
    listAlertsMock.mockResolvedValue(makeAlertsPage())
    listAuditsMock
      .mockResolvedValueOnce({
        ...makeAuditsPage(),
        has_more: true,
        next_cursor: 500,
      })
      .mockResolvedValueOnce({
        ...makeAuditsPage(),
        items: [{ ...makeAuditsPage().items[0], id: 499 }],
        has_more: false,
        next_cursor: null,
      })

    const wrapper = mount(Governance, { props: { scope: makeScope('operator') } })
    await flushPromises()
    await wrapper.findAll('[role="tab"]')[1].trigger('click')
    await flushPromises()

    // 修改筛选框但未点「查询」，直接点「加载更早记录」：必须沿用上次已提交筛选（decision=undefined）而非未提交的 DENY
    await wrapper.find('select[aria-label="按决策筛选"]').setValue('DENY')
    await wrapper.find('.audit-more button').trigger('click')
    await flushPromises()
    expect(listAuditsMock).toHaveBeenLastCalledWith(
      expect.objectContaining({ projectId: 'proj_gov', environment: 'prod' }),
      expect.objectContaining({ decision: undefined, cursor: 500 }),
    )

    // 模拟在途审计请求期间角色降权为 viewer：迟到响应不得回写审计列表
    let resolveStale!: (v: AuditPage) => void
    listAuditsMock.mockReturnValueOnce(new Promise<AuditPage>(r => { resolveStale = r }))
    await wrapper.find('.audit-filter-form').trigger('submit')
    await wrapper.setProps({ scope: makeScope('viewer') })
    resolveStale(makeAuditsPage())
    await flushPromises()

    expect(wrapper.text()).not.toContain('batch_pause:2/2')
  })
})
