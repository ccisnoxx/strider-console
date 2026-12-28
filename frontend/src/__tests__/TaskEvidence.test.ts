import { mount } from '@vue/test-utils'
import { describe, expect, it } from 'vitest'
import BatchMonitor from '../components/BatchMonitor.vue'
import TaskMonitor from '../components/TaskMonitor.vue'
import { makeRun } from './runFixture'

describe('任务和批次诊断', () => {
  it('历史未确认的任务凭据只展示为待核对记录', () => {
    const run = makeRun({
      exit_status: 'VERIFIED',
      task_monitor: {
        stock: null, stock_missing: null, confirmed: false, missing: 'dispatch_pending',
        settlement: { done: 3, succeeded: 2, failed: 1 }, retained: null,
      },
    })
    const wrapper = mount(TaskMonitor, { props: { run } })
    expect(wrapper.text()).toContain('待核对记录 3 条')
    expect(wrapper.text()).toContain('仍有派发')
    expect(wrapper.findAll('strong')[1].text()).toBe('未知')
  })

  it('关批代次核实后才展示已结算产量', async () => {
    const counts = { total: 5, done: 5, succeeded: 4, failed: 1 }
    const run = makeRun({
      exit_status: 'VERIFIED',
      batch_monitor: {
        coordinator: 'orders', batch_name: 'daily', batch_id: '7', batch_epoch: 3,
        origin: 'takeover', closed_by: 'peer', missing: 'receipt_mismatch', confirmed: false,
        settlement: null, retained: counts,
      },
    })
    const wrapper = mount(BatchMonitor, { props: { run } })
    expect(wrapper.text()).toContain('待核对记录 5 / 5')
    expect(wrapper.text()).not.toContain('已结算')
    await wrapper.setProps({ run: { ...run, batch_monitor: {
      ...run.batch_monitor!, missing: null, confirmed: true, settlement: counts, retained: null,
    } } })
    expect(wrapper.text()).toContain('已结算 5 / 5')
    expect(wrapper.text()).toContain('其他执行者关批')
    expect(wrapper.text()).not.toContain('待核对记录')
  })
})
