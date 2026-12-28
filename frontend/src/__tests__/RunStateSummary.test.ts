import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'
import CooperativeGroup from '../components/CooperativeGroup.vue'
import RunStateSummary from '../components/shared/RunStateSummary.vue'
import { makeRun } from './runFixture'

describe('RunStateSummary', () => {
  it('renders dispatch, activation and next-step state', () => {
    const wrapper = mount(RunStateSummary, { props: { run: makeRun() } })

    expect(wrapper.text()).toContain('派发 正在发送')
    expect(wrapper.text()).toContain('激活 正在创建')
    expect(wrapper.text()).toContain('下一步：等待 Dispatcher 完成派发')
  })

  it('does not wait for dispatch after a definitive rejection', () => {
    const run = makeRun({ dispatch_phase: 'REJECTED', exit_status: 'NOT_STARTED' })
    const wrapper = mount(RunStateSummary, { props: { run } })
    expect(wrapper.text()).toContain('派发已拒绝')
    expect(wrapper.text()).not.toContain('等待 Dispatcher 完成派发')
  })

  it('preserves conservative next action for unknown control state', () => {
    const wrapper = mount(
      RunStateSummary,
      { props: { run: makeRun({ dispatch_phase: 'UNKNOWN', activation_stage: 'unknown' }) } },
    )

    expect(wrapper.text()).toContain('派发 派发待核对')
    expect(wrapper.text()).toContain('激活 激活待核对')
    expect(wrapper.text()).toContain('等待控制端确认，必要时进入人工核对')
  })
})

describe('CooperativeGroup', () => {
  it('keeps failed acceptance visible after all members have exited successfully', () => {
    const run = makeRun({
      settled: true,
      acceptance_status: 'FAILED',
      cooperation: {
        outcome: 'settled_failed',
        expected_size: 2, seeder_execution_id: 'seed', consumer_count: 1,
        active_count: 0, succeeded_count: 2, failed_count: 0, stopped_count: 0,
        not_started_count: 0, unverified_count: 0, unobserved_count: 0,
      },
    })
    const wrapper = mount(CooperativeGroup, { props: { run } })
    expect(wrapper.get('.coop-title .status').text()).toBe('整组已结算 · 业务验收失败')
    expect(wrapper.text()).not.toContain('整组已成功结算')
  })
})
