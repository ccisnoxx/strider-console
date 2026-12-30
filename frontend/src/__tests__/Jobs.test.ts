import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { session } from '../stores/session'
import { RequestError } from '../api'
import type { JobPage } from '../api/jobs'

const jobsMock = vi.fn()
const startMock = vi.fn()
const dryRunMock = vi.fn()
const createMock = vi.fn()
const batchToggleMock = vi.fn()

vi.mock('../api/jobs', async importOriginal => {
  const actual = await importOriginal<typeof import('../api/jobs')>()
  return {
    ...actual,
    listResourceProfiles: async () => ({ profiles: [] }),
    jobs: (...args: unknown[]) => jobsMock(...args),
    create: (...args: unknown[]) => createMock(...args),
    dryRun: (...args: unknown[]) => dryRunMock(...args),
    start: (...args: unknown[]) => startMock(...args),
    batchToggleSchedules: (...args: unknown[]) => batchToggleMock(...args),
  }
})

vi.mock('../api/members', () => ({ listMembers: async () => ({ members: [] }) }))

import CreateJob from '../components/CreateJob.vue'
import Jobs from '../views/Jobs.vue'
import SchedulePreview from '../components/shared/SchedulePreview.vue'

const ActionDialogStub = {
  template:
    '<div class="action-dialog-stub"><div class="ad-title">{{ title }}</div><slot /><slot name="footer" /></div>',
  props: ['title', 'scope', 'identifier', 'consequence', 'tone', 'width', 'busy', 'error'],
  emits: ['close'],
}

function makeJobPage(pending_trigger: JobPage['jobs'][number]['pending_trigger'] = null): JobPage {
  return {
    role: 'operator',
    can_start: true,
    can_stop: true,
    can_schedule: true,
    can_edit_metadata: true,
    creation: null,
    selected_job_id: 'job_mall_a',
    jobs: [
      {
        job_id: 'job_mall_a',
        revision: 2,
        metadata_revision: 1,
        entry: 'resumable_script',
        runner_type: 'python_script',
        display_name: '华东商品同步',
        description: null,
        owner_account_id: null,
        owner: null,
        tags: [],
        source_summary: null,
        sink_summary: null,
        runbook_note: null,
        recovery_mode: 'file_cursor',
        mutex_rules: { overlap: 'SKIP' },
        deployment_id: 'dep_prod',
        parameters: { limit: 50, dry_flag: false },
        parameter_schema: {
          limit: { type: 'integer', minimum: 1, maximum: 500, default: 50 },
          dry_flag: { type: 'boolean', default: false },
        },
        min_inserted: {},
        schedule: {
          kind: 'cron',
          cron: '0 * * * *',
          timezone: 'UTC',
          enabled: true,
          revision: 3,
          next_at: '2026-12-17T03:00:00Z',
          catch_up_minutes: 30,
        },
        active_run: null,
        last_run: null,
        pending_trigger,
      },
    ],
    recent: [],
    recent_dry_runs: [
      {
        crawl_run_id: 'run_dry_drift_1',
        created_at: '2026-12-17T02:00:00Z',
        control_status: 'succeeded',
        exit_status: 'VERIFIED',
        exit_code: 0,
        acceptance_status: 'PASSED',
        parameters: { limit: 15, dry_flag: 'false' as unknown as boolean, old_key: 'legacy' },
        dry_run_options: { timeout_seconds: 90 },
        duration_seconds: 12,
        script_processed: 15,
        script_written: 15,
        script_errors: 0,
        current_stage: 'export',
      },
    ],
  }
}

describe('Jobs.vue dry-run promote, drift guard, idempotency, and initialJobId', () => {
  beforeEach(() => {
    jobsMock.mockReset()
    startMock.mockReset()
    dryRunMock.mockReset()
    createMock.mockReset()
    batchToggleMock.mockReset()
    session.value = {
      name: 'op_user',
      accountId: 'acc_1',
      token: 'tok_test',
      starts: new Map(),
      dryRuns: new Map(),
    }
  })

  it('loads initialJobId on mount, warns on schema drift, and submits safe formal params', async () => {
    jobsMock.mockResolvedValue(makeJobPage())
    startMock.mockResolvedValue({
      trigger_id: 'tr_new',
      decision: 'ACCEPTED',
      crawl_run_id: 'run_formal_new',
    })

    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod', initialJobId: 'job_mall_a' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()

    expect(jobsMock).toHaveBeenCalledWith(
      expect.objectContaining({ projectId: 'proj_d2', environment: 'prod' }),
      'job_mall_a',
    )
    expect(wrapper.text()).toContain('近期样本试运行对比')
    expect(wrapper.text()).toContain('run_dry_drift_')

    // 点击「用此参数正式执行」打开确认弹窗，展示 Schema 漂移提示且不把 "false" 反转成 true
    const promoteBtn = wrapper.find('.dry-run-compare-table button.el-button')
    await promoteBtn.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('参数 Schema 漂移提示')
    expect(wrapper.text()).toContain('dry_flag')
    expect(wrapper.text()).toContain('old_key')

    // 提交表单：验证向后端发送的 dry_flag 为安全的 false 且 limit 为试运行的 15
    await wrapper.find('#manual-start-form').trigger('submit')
    await flushPromises()

    expect(startMock).toHaveBeenCalledTimes(1)
    expect(startMock.mock.calls[0][2]).toEqual({ limit: 15, dry_flag: false })
  })

  it.each([true, false])('创建并试运行只在原页面仍有效时触发，离开页面 %s', async leave => {
    const page = makeJobPage()
    page.creation = {
      default_revision: 2, deployment_id: 'dep_prod', sink_ids: [],
      entries: [{ name: 'books', kind: 'Spider', parameters: {}, recovery_modes: [] }],
    }
    jobsMock.mockResolvedValue(page)
    let created!: () => void
    createMock.mockImplementationOnce(() => new Promise(resolve => {
      created = () => resolve({ job_id: 'job_created' })
    }))
    dryRunMock.mockResolvedValueOnce({ decision: 'ACCEPTED', trigger_id: 'tr_dry', crawl_run_id: 'dry_new' })
    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()
    await wrapper.findAll('button').find(b => b.text() === '创建作业')!.trigger('click')
    await flushPromises()
    const option = wrapper.findAll('#job-form label').find(label => label.text().includes('创建后立即'))!
    await option.get('input').setValue(true)
    await wrapper.get('#job-form').trigger('submit')
    if (leave) wrapper.unmount()
    created()
    await flushPromises()
    if (leave) {
      expect(dryRunMock).not.toHaveBeenCalled()
    } else {
      expect(dryRunMock).toHaveBeenCalledWith({ job_id: 'job_created' }, expect.any(String), expect.objectContaining({ parameters: {} }))
      expect(wrapper.emitted('run')).toEqual([['dry_new']])
      expect(session.value!.dryRuns.size).toBe(0)
      wrapper.unmount()
    }
  })

  it('试运行丢失应答后重进作业页，以原参数、超时和幂等键核对原决定', async () => {
    jobsMock.mockResolvedValue(makeJobPage())
    dryRunMock.mockRejectedValueOnce(new Error('连接中断'))
      .mockResolvedValueOnce({ decision: 'ACCEPTED', trigger_id: 'tr_dry', crawl_run_id: 'dry_1' })
    const open = () => mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    let wrapper = open()
    await flushPromises()
    const click = (label: string) => wrapper.findAll('button').find(b => b.text() === label)!.trigger('click')
    await click('样本试运行')
    await wrapper.get('#dry-run-form input[placeholder^="留空按默认"]').setValue('90')
    await wrapper.get('#dry-run-form').trigger('submit')
    await flushPromises()
    expect(dryRunMock.mock.calls[0][2]).toMatchObject({ timeout_seconds: 90, parameters: { limit: 50 } })
    wrapper.unmount()
    wrapper = open()
    await flushPromises()
    await click('核对上次试运行')
    await flushPromises()
    expect(dryRunMock.mock.calls[1].slice(1)).toEqual(dryRunMock.mock.calls[0].slice(1))
    expect(wrapper.text()).not.toContain('核对上次试运行')
    expect(startMock).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it.each(['success', 'rejected'])('切换环境后忽略原启动的迟到响应并保留待核对键 %s', async state => {
    jobsMock.mockResolvedValue(makeJobPage())
    let finish!: () => void
    startMock.mockImplementation(() => new Promise((resolve, reject) => {
      finish = () => state === 'success'
        ? resolve({ decision: 'ACCEPTED', trigger_id: 'tr_1', crawl_run_id: 'old_run' })
        : reject(new RequestError('旧作业不可用', 'forbidden', 403))
    }))
    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()
    await wrapper.get('.dry-run-compare-table button.el-button').trigger('click')
    await wrapper.get('#manual-start-form').trigger('submit')
    const id = 'job_mall_a'
    const starts = session.value!.starts
    expect(starts.get(id)?.key).toEqual(startMock.mock.calls[0][1])
    await wrapper.setProps({ environment: 'test' })
    await flushPromises()
    if (state === 'rejected') starts.set(id, { key: 'later-decision' })
    finish()
    await flushPromises()
    expect(starts.get(id)?.key).toBe(state === 'success' ? startMock.mock.calls[0][1] : 'later-decision')
    expect(jobsMock).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).not.toContain('旧作业不可用')
    wrapper.unmount()
  })

  it('disables dry-run promote button while a manual start idempotency key is pending', async () => {
    session.value!.starts.set('job_mall_a', { key: 'idem-pending-1', parameters: { limit: 50, dry_flag: false } })
    jobsMock.mockResolvedValue(makeJobPage())

    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()

    const promoteBtn = wrapper.find('.dry-run-compare-table button.el-button')
    expect(promoteBtn.attributes('disabled')).toBeDefined()
  })

  it('submits controlled batch schedule pause with expected_revisions and pause_reason', async () => {
    jobsMock.mockResolvedValue(makeJobPage())
    batchToggleMock.mockResolvedValue({
      project_id: 'proj_d2',
      environment: 'prod',
      enabled: false,
      summary: { requested: 1, updated: 1, unchanged: 0, skipped: 0, conflict: 0 },
      results: [{ job_id: 'job_mall_a', status: 'updated', revision: 4, next_at: null, pause_reason: '站点维护' }],
    })

    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()

    await wrapper.find('.job-row-check').trigger('change')
    expect(wrapper.text()).toContain('已选 1 个作业')

    await wrapper.find('.batch-actions button').trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('批量暂停定时计划')

    const reasonInput = wrapper.find('.action-dialog-stub input')
    await reasonInput.setValue('站点维护')
    const confirmBtns = wrapper.findAll('.action-dialog-stub button')
    await confirmBtns[confirmBtns.length - 1].trigger('click')
    await flushPromises()

    expect(batchToggleMock).toHaveBeenCalledWith(
      expect.objectContaining({ projectId: 'proj_d2', environment: 'prod' }),
      {
        enabled: false,
        job_ids: ['job_mall_a'],
        pause_reason: '站点维护',
        expected_revisions: { job_mall_a: 3 },
      },
    )
    expect(wrapper.text()).toContain('批量暂停计划完成：更新 1 个')
  })

  it('prunes hidden selections on filter change and omits empty pause_reason (P2 #5 & #6)', async () => {
    jobsMock.mockResolvedValue(makeJobPage())
    batchToggleMock.mockResolvedValue({
      project_id: 'proj_d2',
      environment: 'prod',
      enabled: false,
      summary: { requested: 1, updated: 0, unchanged: 1, skipped: 0, conflict: 0 },
      results: [{ job_id: 'job_mall_a', status: 'unchanged', revision: 3 }],
    })

    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()

    // 勾选作业后留空暂停原因确认：不得发送 pause_reason 字段覆盖原暂停说明
    await wrapper.find('.job-row-check').trigger('change')
    await wrapper.find('.batch-actions button').trigger('click')
    await flushPromises()
    const confirmBtns = wrapper.findAll('.action-dialog-stub button')
    await confirmBtns[confirmBtns.length - 1].trigger('click')
    await flushPromises()

    expect(batchToggleMock).toHaveBeenCalledWith(
      expect.objectContaining({ projectId: 'proj_d2', environment: 'prod' }),
      {
        enabled: false,
        job_ids: ['job_mall_a'],
        expected_revisions: { job_mall_a: 3 },
      },
    )

    // 再次勾选后切换筛选使作业隐藏：选中集合应同步裁剪，隐藏批量栏
    await wrapper.find('.job-row-check').trigger('change')
    expect(wrapper.text()).toContain('已选 1 个作业')
    const pausedPresetBtn = wrapper.findAll('.preset-chip').find(b => b.text() === '计划已暂停')!
    await pausedPresetBtn.trigger('click')
    await flushPromises()
    expect(wrapper.find('.batch-actions').exists()).toBe(false)
  })

  it('renders pending trigger source, digest, parameter keys and original trigger', async () => {
    jobsMock.mockResolvedValue(
      makeJobPage({
        id: 'pt_waiting_1',
        mode: 'COALESCE_ONE',
        state: 'WAITING',
        source: 'manual',
        caller: 'ops-console',
        origin_trigger_id: 'tr_original_1',
        selected_trigger_id: 'tr_manual_2',
        promoted_trigger_id: null,
        promoted_run_id: null,
        parameter_digest: 'abcdef1234567890',
        parameter_keys: ['biz_date', 'limit'],
        target_run_id: null,
        coalesced_count: 2,
        deadline_at: '2026-12-19T01:00:00Z',
        created_at: '2026-12-19T00:30:00Z',
      }),
    )

    const wrapper = mount(Jobs, {
      props: { projectId: 'proj_d2', environment: 'prod' },
      global: { stubs: { ActionDialog: ActionDialogStub } },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('来源 手动')
    expect(wrapper.text()).toContain('调用方 ops-console')
    expect(wrapper.text()).toContain('参数摘要 abcdef123456')
    expect(wrapper.text()).toContain('参数字段 biz_date、limit')
    expect(wrapper.text()).toContain('原触发 tr_original_1')
    expect(wrapper.text()).toContain('当前触发 tr_manual_2')
    expect(wrapper.text()).toContain('已合并 2 次重叠触发')
  })
})

it('shows the zero-window polling tolerance and the local acceptance deadline', () => {
  const wrapper = mount(SchedulePreview, {
    props: {
      kind: 'date', cron: '', intervalUnit: 'minutes', intervalValue: '1', runAtLocal: '',
      timezone: 'Asia/Shanghai', writable: true, catchUpMinutes: '0',
      preview: {
        as_of: '2026-12-26T09:00:00Z',
        times: [{ utc: '2026-12-26T10:00:00Z', local: '2026-12-26T18:00:00+08:00' }],
        latest_start_at: { utc: '2026-12-26T10:01:00Z', local: '2026-12-26T18:01:00+08:00' },
      },
    },
  })
  expect(wrapper.text()).toContain('60 秒轮询宽限')
  expect(wrapper.text()).toContain('最晚受理时间 2026-12-26 18:01:00+08:00')
  expect(wrapper.text()).toContain('2026-12-26 10:01:00 UTC')
})

it('仅在选择普通 Spider 接续时提示分流、零输出和旧运行的限制', async () => {
  const wrapper = mount(CreateJob, {
    props: {
      scope: { projectId: 'books', environment: 'prod' },
      options: {
        default_revision: 1, deployment_id: 'd1', sink_ids: ['main'],
        entries: [{ name: 'books', kind: 'Spider', parameters: {}, recovery_modes: ['checkpoint'] }],
      },
    },
    global: { stubs: { ActionDialog: ActionDialogStub, ElButton: true, ElInput: true, ParameterFields: true } },
  })
  await flushPromises()
  const recovery = wrapper.findAll('select').find(field => field.find('option[value="checkpoint"]').exists())!
  expect(wrapper.text()).not.toContain('逐请求证明')
  await recovery.setValue('checkpoint')
  expect(wrapper.text()).toContain('按请求分流、零输出和跳过校验需要完整的逐请求证明')
  expect(wrapper.text()).toContain('旧运行要求各目标的请求集合一致')
  await recovery.setValue('none')
  expect(wrapper.text()).not.toContain('逐请求证明')
  wrapper.unmount()
})
