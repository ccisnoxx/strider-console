import { describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import * as api from '../api'
import RecoveryActions from '../components/RecoveryActions.vue'
import type { Detail } from '../api/runs'

const ActionDialogStub = {
  template:
    '<div class="action-dialog-stub"><div class="ad-title">{{ title }}</div><slot /><slot name="footer" /></div>',
  props: ['title', 'scope', 'identifier', 'consequence', 'tone', 'width', 'busy', 'error'],
  emits: ['close'],
}

function makeRun(overrides: Partial<Detail> = {}): Detail {
  return {
    project_id: 'proj_a',
    environment: 'prod',
    created_at: '2026-12-17T00:00:00Z',
    trigger_id: 'trig_1',
    trigger: { source: 'manual', scheduled_at: null },
    crawl_run_id: 'run_cp_1',
    parent_run_id: null,
    job_id: 'job_1',
    job_revision: 1,
    entry: 'resumable_sync',
    spider_kind: 'PythonScript',
    runner_type: 'python_script',
    settlement_adapter: 'script.process_exit',
    recovery_mode: 'file_cursor',
    entry_capabilities: { checkpoint_mode: 'file_cursor', checkpoint_max_bytes: 65536 },
    deployment_id: 'dep_1',
    release: {
      id: 'rel_1',
      git_sha: '1'.repeat(40),
      framework_version: '1.0.0a2',
      image_digest: 'sha256:' + 'a'.repeat(64),
    },
    runtime_run_id: 'rt_1',
    execution_id: 'exec_2',
    control_run_id: 'ctrl_2',
    owner_epoch: 2,
    desired_state: 'RUN',
    dispatch_phase: 'CONFIRMED',
    control_status: 'failed',
    activation_stage: null,
    observed_at: '2026-12-17T00:05:00Z',
    observation_failed_at: null,
    freshness: 'terminal',
    stale_reason: null,
    exit_status: 'VERIFIED',
    exit_code: 1,
    evidence_status: 'CONFIRMED',
    acceptance_status: 'FAILED',
    actions: { stop: { enabled: false, disabled_reason: 'already_finished' } },
    parameters: { limit: 10 },
    instance: { attempt: 2, slot: 0, role: 'worker' },
    held: [],
    local_operations: ['recovery', 'rerun'],
    seeds: null,
    targets: [],
    attempts: [
      {
        attempt: 1,
        execution_id: 'exec_1',
        control_run_id: 'ctrl_1',
        exit_status: 'VERIFIED',
        exit_code: 1,
        resume_from: null,
        checkpoint_id: undefined,
      },
      {
        attempt: 2,
        execution_id: 'exec_2',
        control_run_id: 'ctrl_2',
        exit_status: 'VERIFIED',
        exit_code: 1,
        resume_from: null,
        checkpoint_id: 'cp_1',
      },
    ],
    checkpoint: {
      mode: 'file_cursor',
      recoverable: true,
      state: 'COMMITTED',
      checkpoint_id: 'cp_1',
      source_execution_id: 'exec_1',
      source_attempt: 1,
      payload_sha256: 'sha256:' + 'f'.repeat(64),
      payload_bytes: 64,
      cursor_summary: { key_count: 1, keys: ['page'], preview: { page: 42 } },
      verified_at: '2026-12-17T00:03:00Z',
      error_code: null,
      history_total: 55,
      history_truncated: true,
      history: [
        {
          checkpoint_id: 'cp_1',
          execution_id: 'exec_1',
          attempt: 1,
          owner_epoch: 1,
          state: 'COMMITTED',
          payload_sha256: 'sha256:' + 'f'.repeat(64),
          payload_bytes: 64,
          cursor_summary: { key_count: 1, keys: ['page'], preview: { page: 42 } },
          error_code: null,
          verified_at: '2026-12-17T00:03:00Z',
          is_selected_recoverable: true,
        },
        {
          checkpoint_id: 'cp_2',
          execution_id: 'exec_2',
          attempt: 2,
          owner_epoch: 2,
          state: 'MISSING',
          payload_sha256: null,
          payload_bytes: null,
          cursor_summary: null,
          error_code: 'checkpoint_missing',
          verified_at: '2026-12-17T00:05:00Z',
          is_selected_recoverable: false,
        },
      ],
    },
    events: [],
    events_has_more: false,
    events_next_cursor: null,
    ...overrides,
  } as Detail
}

describe('RecoveryActions.vue checkpoint timeline & labels', () => {
  it('renders file_cursor labels, timeline anchor badge, and truncation hint', () => {
    const wrapper = mount(RecoveryActions, {
      props: { run: makeRun(), operator: true },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    const text = wrapper.text()
    expect(text).toContain('按检查点续跑')
    expect(text).toContain('忽略检查点重跑')
    expect(text).toContain('已确认可接续')
    expect(text).toContain('续跑锚点')
    expect(text).toContain('page=42')
    expect(text).toContain('共 55 条')

    const rows = wrapper.findAll('.cp-table tbody tr')
    expect(rows).toHaveLength(2)
    expect(rows[0].text()).toContain('首次执行')
    expect(rows[1].text()).toContain('cp_1')
  })

  it('distinguishes UNOBSERVED state badge and non-first uninjected attempts', () => {
    const wrapper = mount(RecoveryActions, {
      props: {
        run: makeRun({
          attempts: [
            {
              attempt: 1,
              execution_id: 'exec_1',
              control_run_id: 'ctrl_1',
              exit_status: 'VERIFIED',
              exit_code: 1,
              resume_from: null,
              prior_keys: [],
              checkpoint_id: undefined,
            },
            {
              attempt: 2,
              execution_id: 'exec_2',
              control_run_id: 'ctrl_2',
              exit_status: 'VERIFIED',
              exit_code: 1,
              resume_from: null,
              prior_keys: [],
              checkpoint_id: undefined,
            },
          ],
          checkpoint: {
            mode: 'file_cursor',
            recoverable: false,
            state: 'UNOBSERVED',
            checkpoint_id: null,
            source_execution_id: null,
            source_attempt: null,
            payload_sha256: null,
            payload_bytes: null,
            cursor_summary: null,
            verified_at: null,
            error_code: 'checkpoint_unobserved',
            history: [
              {
                checkpoint_id: 'cp_inv_2',
                execution_id: 'exec_2',
                attempt: 2,
                owner_epoch: 2,
                state: 'INVALID',
                payload_sha256: null,
                payload_bytes: 100,
                cursor_summary: null,
                error_code: 'checkpoint_contains_secret',
                verified_at: '2026-12-17T00:05:00Z',
                is_selected_recoverable: false,
              },
            ],
          },
        }),
        operator: true,
      },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })

    expect(wrapper.text()).toContain('待在线核验')
    expect(wrapper.text()).not.toContain('未提交游标')
    // 第 2 次尝试无注入游标应标为「未注入」而非「首次执行」
    const rowText = wrapper.find('.cp-table tbody tr').text()
    expect(rowText).toContain('未注入')
    expect(rowText).not.toContain('首次执行')
  })

  it('hides recover action for dry_run runs', () => {
    const wrapper = mount(RecoveryActions, {
      props: { run: makeRun({ is_dry_run: true }), operator: true },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    expect(wrapper.text()).not.toContain('按检查点续跑')
    expect(wrapper.text()).toContain('忽略检查点重跑')
  })
})

it.each([
  ['different_sink_requests', '各写入目标的请求集合不一致'],
  ['incomplete_index', '队列索引引用的记录缺失'],
  ['evicted_or_missing_baseline', '容量淘汰或缺少基线'],
  ['missing_queue_governance', '缺少队列保留策略'],
  ['queue_changed', '发送前队列或事件证据已变化'],
])('shows the relevant START rejection for %s', (reason, message) => {
  const run = makeRun({
    spider_kind: 'Spider', recovery_mode: 'checkpoint', exit_status: 'NOT_STARTED', checkpoint: undefined,
    events: ['missing_receipts', reason].map((evidence_reason, i) => ({
      source: 'console', action: i ? '2:not_started' : 'not_started', reason: 'target_unverified',
      evidence_reason, owner_epoch: null, occurred_at: null, observed_at: '2026-12-17T00:05:00Z',
    })),
  })
  const wrapper = mount(RecoveryActions, { props: { run, operator: true } })
  expect(wrapper.text()).toContain('需要完整的逐请求证明')
  expect(wrapper.text()).toContain('旧运行要求各目标的请求集合一致')
  expect(wrapper.text()).toContain(message)
  expect(wrapper.text()).not.toContain('提交对应的收据缺失')
})

it('shows the specific evidence reason returned by a recovery operation', async () => {
  const run = makeRun({
    spider_kind: 'Spider', recovery_mode: 'checkpoint', checkpoint: undefined,
    held: [{ kind: 'sink', generation: 2, reason: 'recovery' }], seeds: { cursor: 1, complete: true },
  })
  const request = vi.spyOn(api, 'request').mockResolvedValueOnce({
    state: 'REJECTED', reason: 'unsupported_settlement', result: { evidence_reason: 'missing_queue_governance' },
  })
  const wrapper = mount(RecoveryActions, {
    props: { run, operator: true }, global: { stubs: { ActionDialog: ActionDialogStub } },
  })
  try {
    const click = (text: string) => wrapper.findAll('button').find(b => b.text() === text)!.trigger('click')
    await click('恢复运行')
    await click('确认恢复运行')
    await flushPromises()
    expect(request).toHaveBeenCalledOnce()
    expect(wrapper.text()).toContain('缺少队列保留策略')
  } finally {
    wrapper.unmount()
    request.mockRestore()
  }
})

it.each(['retry', 'owner-changed'])('重跑受理后按工单轮询，处理查询失败和代次变化 %s', async scenario => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
  const request = vi.spyOn(api, 'request')
    .mockResolvedValueOnce({ id: 'op', state: 'PENDING' })
    .mockRejectedValueOnce(new Error('查询中断'))
    .mockResolvedValueOnce({ id: 'op', state: 'ACCEPTED', result: { crawl_run_id: 'child' } })
  const wrapper = mount(RecoveryActions, {
    props: { run: makeRun(), operator: true }, global: { stubs: { ActionDialog: ActionDialogStub } },
  })
  try {
    const click = (text: string) => wrapper.findAll('button').find(b => b.text() === text)!.trigger('click')
    await click('忽略检查点重跑')
    await click('确认忽略检查点重跑')
    await flushPromises()
    if (scenario === 'owner-changed') {
      await wrapper.setProps({ run: makeRun({ owner_epoch: 3 }) })
      await vi.advanceTimersByTimeAsync(800)
      expect(request).toHaveBeenCalledOnce()
      expect(wrapper.find('.action-dialog-stub').exists()).toBe(false)
      expect(wrapper.emitted('open')).toBeUndefined()
    } else {
      await vi.advanceTimersByTimeAsync(800)
      await click('确认忽略检查点重跑')
      await flushPromises()
      expect(request.mock.calls.map(([path]) => path)).toEqual([
        'runs/run_cp_1/rerun', 'runs/run_cp_1/operations/op', 'runs/run_cp_1/operations/op',
      ])
      expect(wrapper.emitted('open')).toEqual([['child']])
    }
  } finally {
    wrapper.unmount()
    request.mockRestore()
    vi.useRealTimers()
  }
})
