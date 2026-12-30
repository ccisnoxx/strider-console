import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { manualReviewTicket, submitManualReview, runDetail, type AutoRecoveryAttempt, type AutoRecoveryStatus, type Detail, type ManualReviewTicket } from '../api/runs'
import RunDetail from '../views/RunDetail.vue'
import RunIssues from '../components/RunIssues.vue'
import RecoveryActions from '../components/RecoveryActions.vue'
import { makeRun } from './runFixture'

vi.mock('../api/runs', async importOriginal => ({
  ...await importOriginal<typeof import('../api/runs')>(),
  runDetail: vi.fn(), manualReviewTicket: vi.fn(), submitManualReview: vi.fn(),
}))
const read = vi.mocked(runDetail)

function attempt(state: AutoRecoveryAttempt['state'], id = 'current'): AutoRecoveryAttempt {
  return {
    id, state, attempt_no: 1, strategy: 'rerun', policy_revision: 1, trigger_reason: 'oom_killed',
    crawl_run_id: 'first', root_crawl_run_id: 'first', source_execution_id: 'exec_test',
    target_crawl_run_id: state === 'ACCEPTED' ? 'successor' : null, target_execution_id: null,
    detail: null, scheduled_at: '2026-12-26T10:00:00Z', created_at: '', updated_at: '',
  }
}

function failed(status?: AutoRecoveryStatus, overrides: Partial<Detail> = {}) {
  return makeRun({
    crawl_run_id: 'first', settled: true, acceptance_status: 'FAILED', control_status: 'failed',
    exit_status: 'VERIFIED', dispatch_phase: 'CONFIRMED', evidence_status: 'CONFIRMED',
    auto_recovery_policy: {
      enabled: true, strategy: 'rerun_only', max_retries: 2, retry_on: ['oom_killed'],
      initial_delay_seconds: 10, backoff_multiplier: 2, max_delay_seconds: 60,
      window_max_restarts: 3, window_seconds: 3600,
    },
    auto_recovery_status: status, auto_recovery_attempts: status?.attempt ? [status.attempt] : [],
    ...overrides,
  })
}

function open() {
  return mount(RunDetail, {
    props: { id: 'first', role: 'viewer' },
    global: { stubs: { DeliveryEvidence: true, ElButton: true } },
  })
}

function deferred() {
  let resolve!: (d: Detail) => void
  const promise = new Promise<Detail>(done => { resolve = done })
  return { promise, resolve }
}

describe('运行详情刷新', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    read.mockReset()
  })
  afterEach(() => { vi.useRealTimers() })

  it('取消组补证后按工单代次提交，缺库存或派发在途时禁止核销', async () => {
    const generations = { sink: 3 }
    const ticket: ManualReviewTicket = {
      crawl_run_id: 'first', execution_id: 'seeder', control_run_id: 'ctrl', owner_epoch: 0,
      control_status: null, exit_status: 'NOT_STARTED', evidence_status: 'CONFIRMED',
      acceptance_status: 'UNKNOWN', settled: false, open: true, closed: false,
      held_claims: [{ resource_key: 'sink', generation: 3, kind: 'mysql', reason: 'cooperation_aborted' }],
      expected_generations: generations, operations: [],
      missing_evidence: { delivery_status: 'unknown', risks: ['cooperation_aborted'], conflicts: [] },
      eligible_modes: {
        reverify: { enabled: true, disabled_reason: null },
        release_verified_exit: { enabled: true, disabled_reason: null },
      },
    }
    vi.mocked(manualReviewTicket).mockResolvedValue(ticket)
    vi.mocked(submitManualReview).mockResolvedValue({
      id: 'op', kind: 'manual_review', state: 'ACCEPTED', reason: 'manual_verified_release', result: null,
    })
    const run = failed(undefined, { manual_review: true, spider_kind: 'Spider', settled: false,
      acceptance_status: 'UNKNOWN', risks: ['cooperation_aborted'], inventory: null })
    const wrapper = mount(RunIssues, {
      props: { run, role: 'operator' },
      global: { stubs: {
        ActionDialog: { template: '<div><slot/><slot name="footer"/></div>' },
        ElButton: { template: '<button><slot/></button>' }, ResourceClaimList: true,
      } },
    })
    await flushPromises()
    expect(wrapper.text()).toContain('协作组已中止')
    await wrapper.findAll('button').find(b => b.text().includes('退出已核实后核销'))!.trigger('click')
    vi.mocked(manualReviewTicket).mockResolvedValueOnce({ ...ticket, expected_generations: { sink: 4 } })
    await wrapper.setProps({ run: { ...run } })
    await flushPromises()
    expect(wrapper.find('[data-test="manual-review-submit"]').exists()).toBe(false)
    expect(wrapper.text()).toContain('占用代次已变化')
    await wrapper.setProps({ run })
    await flushPromises()
    await wrapper.findAll('button').find(b => b.text().includes('退出已核实后核销'))!.trigger('click')
    const submit = () => wrapper.get('[data-test="manual-review-submit"]')
    expect(submit().attributes('disabled')).toBeDefined()
    const queue = { processing: 0, pending_acks: 0 }
    const inventory = { queue: { ...queue, pending_root_acks: 0 }, outbox: { leased: 0 } }
    const cooperation = {
      expected_size: 2, seeder_execution_id: 'seeder', consumer_count: 1, active_count: 0,
      succeeded_count: 0, failed_count: 1, stopped_count: 0, not_started_count: 1,
      unverified_count: 0, unobserved_count: 0, outcome: 'aborted' as const,
    }
    for (const counts of [queue, { ...queue, pending_root_acks: 1 }]) {
      await wrapper.setProps({ run: { ...run, cooperation, inventory: { ...inventory, queue: counts } } })
      await flushPromises()
      expect(submit().attributes('disabled')).toBeDefined()
    }
    for (const dispatch of [null, { active: 0, unsettled: 1, pending_nodes: 0 }]) {
      await wrapper.setProps({ run: { ...run, spider_kind: 'TaskSpider', inventory: { ...inventory, task_dispatch: dispatch } } })
      await flushPromises()
      expect(submit().attributes('disabled')).toBeDefined()
    }
    await wrapper.setProps({ run: { ...run, cooperation, inventory } })
    await flushPromises()
    expect(submit().attributes('disabled')).toBeUndefined()
    const inputs = wrapper.findAll('input')
    await inputs[0]!.setValue('核销')
    await inputs[1]!.setValue('INC-1')
    await submit().trigger('click')
    await flushPromises()
    expect(submitManualReview).toHaveBeenCalledWith('first', expect.objectContaining({
      execution_id: 'seeder', expected_owner_epoch: 0, expected_generations: generations,
    }), expect.any(String))
    wrapper.unmount()
  })

  it.each<[Partial<Detail['attempts'][number]>, string]>([
    [{ prior_key_count: 100000 }, '接续前已提交 100000 件'],
    [{ prior_key_count: 0 }, '接续前已提交 0 件'],
    [{ prior_key_count: null }, '接续前提交数量未知'],
    [{ prior_keys: ['first', 'second'] }, '接续前已提交 2 件'],
  ])('执行沿革展示接续数量并兼容旧响应 %o', async (counts, expected) => {
    const initial = {
      attempt: 1, execution_id: 'old', control_run_id: 'old-run', resume_from: null,
      exit_status: 'VERIFIED' as const, exit_code: 1,
    }
    read.mockResolvedValueOnce(failed(undefined, {
      recovery_mode: 'checkpoint',
      attempts: [
        initial,
        { ...initial, ...counts, attempt: 2, execution_id: 'exec_test', control_run_id: 'new-run', resume_from: 87 },
      ],
    }))
    const wrapper = open()
    await flushPromises()
    await wrapper.findAll('button').find(button => button.text() === '执行与事件')!.trigger('click')
    expect(wrapper.text()).toContain(expected)
    expect(wrapper.text()).toContain('从游标 87 续投')
    wrapper.unmount()
  })

  it('首次待评估、等待补证、退避、执行、后继依次可见，历史前 20 条不影响当前结果', async () => {
    const history = Array.from({ length: 20 }, (_, i) => attempt('CANCELLED', 'old' + i))
    read.mockResolvedValueOnce(failed({ state: 'PENDING' }))
      .mockResolvedValueOnce(failed({ state: 'WAITING', reason: 'waiting_for_exit', check_in_seconds: 1 }))
      .mockResolvedValueOnce(failed({ state: 'SCHEDULED', attempt: attempt('SCHEDULED'), check_in_seconds: 60 }))
      .mockResolvedValueOnce(failed({ state: 'EXECUTING', attempt: attempt('EXECUTING') }))
      .mockResolvedValueOnce(failed({ state: 'ACCEPTED', attempt: attempt('ACCEPTED') }, { auto_recovery_attempts: history }))
    const wrapper = open()
    await flushPromises()
    expect(wrapper.text()).toContain('等待首次恢复评估')
    await vi.advanceTimersByTimeAsync(3000)
    expect(wrapper.text()).toContain('等待退出证明')
    await vi.advanceTimersByTimeAsync(3000)
    expect(wrapper.findAll('.ar-row')).toHaveLength(1)
    expect(wrapper.text()).toContain('退避等待')
    await vi.advanceTimersByTimeAsync(29999)
    expect(read).toHaveBeenCalledTimes(3)
    await vi.advanceTimersByTimeAsync(1)
    expect(wrapper.text()).toContain('核验执行中')
    await vi.advanceTimersByTimeAsync(3000)
    expect(wrapper.text()).toContain('已触发恢复')
    expect(wrapper.get('[data-state="FAILED"]').text()).toBe('未通过')
    await wrapper.get('.ar-row button').trigger('click')
    expect(wrapper.emitted('open')).toEqual([['successor']])
    expect(vi.getTimerCount()).toBe(0)
    wrapper.unmount()
  })

  it.each(['BLOCKED', 'CANCELLED', 'EXHAUSTED'] as const)('终态 %s 不被其他执行的待办带动', async state => {
    read.mockResolvedValue(failed({ state, attempt: attempt(state) }, {
      auto_recovery_attempts: [attempt('SCHEDULED', 'other')],
    }))
    const wrapper = open()
    await flushPromises()
    await vi.advanceTimersByTimeAsync(90000)
    expect(read).toHaveBeenCalledTimes(1)
    expect(vi.getTimerCount()).toBe(0)
    wrapper.unmount()
  })

  it('旧接口缺少本次状态时可手动刷新，人工核对优先，保留原业务状态', async () => {
    read.mockResolvedValueOnce(failed())
      .mockResolvedValueOnce(failed({ state: 'PENDING' }, { manual_review: true, settled: false }))
      .mockResolvedValueOnce(failed({ state: 'NOT_REQUIRED', reason: 'policy_mismatch' }))
    const wrapper = open()
    await flushPromises()
    expect(wrapper.text()).toContain('接口未提供本次恢复状态')
    expect(wrapper.text()).not.toContain('无需自动恢复')
    const refresh = wrapper.findAll('button').find(item => item.text() === '刷新运行详情')!
    await refresh.trigger('click')
    await flushPromises()
    expect(wrapper.get('.issue-entry').text()).toContain('需人工核对')
    await vi.advanceTimersByTimeAsync(60000)
    expect(read).toHaveBeenCalledTimes(2)
    await refresh.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('无需自动恢复')
    expect(wrapper.text()).toContain('未命中策略')
    expect(vi.getTimerCount()).toBe(0)
    wrapper.unmount()
  })

  it('原地接续关闭时，仍显示独立重跑策略和人工核对阻断', async () => {
    const blocked = { ...attempt('BLOCKED'), detail: 'manual_review_open' }
    read.mockResolvedValueOnce(failed({ state: 'BLOCKED', attempt: blocked }, {
      spider_kind: 'Spider', recovery_mode: 'none', local_operations: ['recovery', 'rerun'],
      manual_review: true, settled: false, held: [{ kind: 'mysql', generation: 1, reason: 'nonzero_exit' }],
    }))
    const wrapper = open()
    await flushPromises()
    expect(wrapper.text()).toContain('未开启原地接续')
    expect(wrapper.text()).toContain('仅独立重跑')
    expect(wrapper.text()).toContain('安全阻断')
    expect(wrapper.text()).toContain('结算前不能独立重跑')
    wrapper.unmount()
  })

  it('人工核销后保持未结算和未知验收，停止轮询', async () => {
    read.mockResolvedValue(failed({ state: 'UNKNOWN' }, {
      manual_closed: true, settled: false, acceptance_status: 'UNKNOWN', held: [],
    }))
    const wrapper = open()
    await flushPromises()
    expect(wrapper.text()).toContain('已人工结案')
    expect(wrapper.get('[data-state="UNKNOWN"]').text()).toBe('待核对')
    expect(wrapper.text()).not.toContain('已结算')
    expect(vi.getTimerCount()).toBe(0)
    wrapper.unmount()
  })

  it('角色变化使旧停止确认失效，并按当前权限重读运行', async () => {
    read.mockResolvedValueOnce(failed(undefined, { actions: { stop: { enabled: true, disabled_reason: null } } }))
      .mockResolvedValueOnce(failed(undefined, { actions: { stop: { enabled: false, disabled_reason: 'forbidden' } } }))
    const wrapper = mount(RunDetail, {
      props: { id: 'first', role: 'operator' },
      global: { stubs: { DeliveryEvidence: true, ActionDialog: { template: '<div><slot name="footer" /></div>' } } },
    })
    await flushPromises()
    await wrapper.findAll('button').find(b => b.text() === '停止运行')!.trigger('click')
    expect(wrapper.text()).toContain('确认停止')
    await wrapper.setProps({ role: 'viewer' })
    await flushPromises()
    expect(wrapper.text()).not.toContain('确认停止')
    expect(wrapper.text()).toContain('无停止权限')
    expect(read).toHaveBeenCalledTimes(2)
    wrapper.unmount()
  })

  it('切换运行后迟到的旧响应不能替换页面或重启定时器', async () => {
    const old = deferred()
    read.mockReturnValueOnce(old.promise)
      .mockResolvedValueOnce(failed({ state: 'NOT_REQUIRED' }, { crawl_run_id: 'new', entry: '新运行' }))
    const wrapper = open()
    await wrapper.setProps({ id: 'new' })
    await flushPromises()
    old.resolve(failed({ state: 'PENDING' }))
    await flushPromises()
    expect(wrapper.get('h2').text()).toBe('新运行')
    expect(read.mock.calls).toEqual([['first'], ['new']])
    expect(vi.getTimerCount()).toBe(0)
    wrapper.unmount()
  })

  it('慢请求期间无重复轮询，操作完成后只合并重读一次，卸载清理计时', async () => {
    const slow = deferred()
    read.mockResolvedValueOnce(failed({ state: 'PENDING' }))
      .mockReturnValueOnce(slow.promise)
      .mockResolvedValueOnce(failed({ state: 'EXECUTING', attempt: attempt('EXECUTING') }))
    const wrapper = open()
    await flushPromises()
    await vi.advanceTimersByTimeAsync(30000)
    expect(read).toHaveBeenCalledTimes(2)
    const recovery = wrapper.getComponent(RecoveryActions)
    recovery.vm.$emit('refresh')
    recovery.vm.$emit('refresh')
    expect(read).toHaveBeenCalledTimes(2)
    slow.resolve(failed({ state: 'NOT_REQUIRED' }))
    await flushPromises()
    expect(read).toHaveBeenCalledTimes(3)
    expect(wrapper.text()).toContain('核验执行中')
    wrapper.unmount()
    expect(vi.getTimerCount()).toBe(0)
  })

  it('卸载后完成的在途请求不再排程', async () => {
    const slow = deferred()
    read.mockReturnValueOnce(slow.promise)
    const wrapper = open()
    wrapper.unmount()
    slow.resolve(failed({ state: 'PENDING' }))
    await flushPromises()
    expect(vi.getTimerCount()).toBe(0)
  })
})
