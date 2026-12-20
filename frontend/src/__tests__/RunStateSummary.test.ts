import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'
import RunStateSummary from '../components/shared/RunStateSummary.vue'
import type { Detail } from '../api/runs'

function makeRun(overrides: Partial<Detail> = {}): Detail {
  return {
    project_id: 'proj_test',
    environment: 'prod',
    created_at: '2026-12-19T00:00:00Z',
    trigger_id: 'tr_test',
    trigger: { source: 'manual', scheduled_at: null },
    crawl_run_id: 'run_test_123456789',
    parent_run_id: null,
    job_id: 'job_test',
    job_revision: 1,
    entry: 'catalog',
    deployment_id: 'dep_test',
    release: { id: 'rel_test', git_sha: 'a'.repeat(40), framework_version: '1.0', image_digest: 'sha256:test' },
    runtime_run_id: 'runtime_test',
    execution_id: 'exec_test',
    control_run_id: 'control_test',
    owner_epoch: 1,
    desired_state: 'RUN',
    dispatch_phase: 'SENDING',
    control_status: 'running',
    activation_stage: 'spawning',
    observed_at: '2026-12-19T00:00:05Z',
    observation_failed_at: null,
    freshness: 'fresh',
    stale_reason: null,
    exit_status: 'PENDING',
    exit_code: null,
    evidence_status: 'PENDING',
    acceptance_status: 'PENDING',
    actions: { stop: { enabled: true, disabled_reason: null } },
    local_operations: [],
    parameters: {},
    config_revision: 'cfg_1',
    binding_revision: 'bind_1',
    seeds: null,
    attempts: [],
    instance: { role: 'worker', slot: 0, attempt: 1 },
    schedule: null,
    run_result: null,
    delivery_status: 'incomplete',
    inventory: null,
    risks: [],
    conflicts: [],
    settled: false,
    manual_review: false,
    held: [],
    events: [],
    ...overrides,
  }
}

describe('RunStateSummary', () => {
  it('renders dispatch, activation and next-step state', () => {
    const wrapper = mount(RunStateSummary, { props: { run: makeRun() } })

    expect(wrapper.text()).toContain('派发 正在发送')
    expect(wrapper.text()).toContain('激活 正在创建')
    expect(wrapper.text()).toContain('下一步：等待 Dispatcher 完成派发')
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
