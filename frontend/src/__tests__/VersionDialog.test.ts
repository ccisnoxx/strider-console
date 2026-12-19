import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import type { ActivationImpact, Check, Detail } from '../api'

const checkMock = vi.fn()
const deploymentImpactMock = vi.fn()
const activateMock = vi.fn()
const choicesMock = vi.fn()
const registerMock = vi.fn()

vi.mock('../api', async () => {
  const actual = await vi.importActual<typeof import('../api')>('../api')
  return {
    ...actual,
    check: (...args: unknown[]) => checkMock(...args),
    deploymentImpact: (...args: unknown[]) => deploymentImpactMock(...args),
    activate: (...args: unknown[]) => activateMock(...args),
    choices: (...args: unknown[]) => choicesMock(...args),
    register: (...args: unknown[]) => registerMock(...args),
  }
})

import VersionDialog from '../components/VersionDialog.vue'

function makeScope(): Detail {
  return {
    project_id: 'proj_rel',
    repository: 'repo_rel',
    environment: 'prod',
    role: 'operator',
    can_publish: true,
    default_revision: 2,
    default_deployment_id: 'dep_v2',
    rollback_candidate: {
      deployment_id: 'dep_v1',
      release_id: 'rel_v1',
      git_sha: '1'.repeat(40),
      ready: true,
      reason: null,
      source: 'previous_active',
    },
    deployments: [],
  }
}

function makeCheck(depId = 'dep_v3'): Check {
  return {
    deployment_id: depId,
    release_id: depId === 'dep_v1' ? 'rel_v1' : 'rel_v3',
    environment: 'prod',
    git_sha: '3'.repeat(40),
    git_ref: 'refs/tags/v3',
    image_digest: 'sha256:' + '3'.repeat(64),
    default_revision: 2,
    default_deployment_id: 'dep_v2',
    ready: true,
    reason: null,
    capacity: 4,
    observed_at: 1766000000,
    checks: { python: '3.12', strider: '1.0.0a2+st402.1', entries: { script_sync: 'PythonScript' } },
  }
}

function makeImpact(overrides: Partial<ActivationImpact> = {}): ActivationImpact {
  return {
    deployment_id: 'dep_v3',
    release_id: 'rel_v3',
    environment: 'prod',
    git_sha: '3'.repeat(40),
    git_ref: 'refs/tags/v3',
    image_digest: 'sha256:' + '3'.repeat(64),
    framework_version: '1.0.0a2+st402.1',
    default_deployment_id: 'dep_v2',
    default_release_id: 'rel_v2',
    default_revision: 2,
    is_already_default: false,
    is_rollback: false,
    can_activate: true,
    can_publish: true,
    ready: true,
    reason: null,
    observed_at: 1766000000,
    capacity: 4,
    route_conflict: { blocked: false, causes: [] },
    blockers: [],
    summary: {
      following_jobs_count: 2,
      compatible_jobs_count: 2,
      incompatible_jobs_count: 0,
      jobs_with_diffs_count: 1,
      pinned_other_jobs_count: 1,
      already_on_target_jobs_count: 0,
    },
    session_binding_diff: {
      added: [{ ref: 'mall_extra', after: { scope: 'job', max_concurrency: 1 } }],
      removed: [],
      changed: [],
    },
    jobs: [
      {
        job_id: 'job_sync_1',
        display_name: '华东商品同步',
        entry: 'script_sync',
        compatible: true,
        has_diff: true,
        issues: [],
        parameter_diff: {
          added_defaults: [{ key: 'dry_hint', default: false }],
          removed_keys: [],
          default_changed: [{ key: 'limit', before: 20, after: 50 }],
          constraint_changed: [],
        },
        entry_changes: [{ field: 'runtime_stack', before: 'python', after: 'python-node' }],
      },
      {
        job_id: 'job_ok_2',
        display_name: '静态脚本',
        entry: 'legacy_script',
        compatible: true,
        has_diff: false,
        issues: [],
        parameter_diff: {
          added_defaults: [],
          removed_keys: [],
          default_changed: [],
          constraint_changed: [],
        },
        entry_changes: [],
      },
    ],
    jobs_truncated: false,
    ...overrides,
  }
}

describe('VersionDialog WP45 activation impact and rollback', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('shows parameter and session binding diffs and allows activation when precheck passes', async () => {
    checkMock.mockResolvedValueOnce(makeCheck('dep_v3'))
    deploymentImpactMock.mockResolvedValueOnce(makeImpact())
    activateMock.mockResolvedValueOnce({ deployment_id: 'dep_v3', revision: 3, updated_jobs: 2 })

    const wrapper = mount(VersionDialog, {
      props: { scope: makeScope(), initial: { id: 'dep_v3', confirm: true } },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('预检通过，可安全切换')
    expect(wrapper.text()).toContain('共享会话绑定变化')
    expect(wrapper.text()).toContain('mall_extra')
    expect(wrapper.text()).toContain('华东商品同步')
    expect(wrapper.text()).toContain('dry_hint')
    expect(wrapper.text()).toContain('另有 1 个跟随原默认的作业完全兼容且无参数/契约变化')

    const confirmBtn = wrapper.findAll('button').find(b => b.text().includes('确认切换'))
    expect(confirmBtn).toBeDefined()
    await confirmBtn!.trigger('click')
    await flushPromises()

    expect(activateMock).toHaveBeenCalledTimes(1)
    expect(wrapper.emitted('close')?.[0]?.[0]).toContain('已切换至 dep_v3')
  })

  it('blocks activation button when incompatible jobs or cold cutover blockers exist', async () => {
    checkMock.mockResolvedValueOnce(makeCheck('dep_v3'))
    deploymentImpactMock.mockResolvedValueOnce(
      makeImpact({
        can_activate: false,
        route_conflict: { blocked: true, causes: ['protocol_change'] },
        blockers: [
          { code: 'cold_cutover_required', causes: ['protocol_change'] },
          { code: 'incompatible_job', count: 1 },
        ],
        summary: {
          following_jobs_count: 1,
          compatible_jobs_count: 0,
          incompatible_jobs_count: 1,
          jobs_with_diffs_count: 0,
          pinned_other_jobs_count: 0,
          already_on_target_jobs_count: 0,
        },
        jobs: [
          {
            job_id: 'job_legacy',
            display_name: '历史脚本',
            entry: 'legacy_script',
            compatible: false,
            has_diff: false,
            issues: [{ code: 'entry_missing', message: '目标版本中不存在入口 legacy_script' }],
            parameter_diff: {
              added_defaults: [],
              removed_keys: [],
              default_changed: [],
              constraint_changed: [],
            },
            entry_changes: [],
          },
        ],
      }),
    )

    const wrapper = mount(VersionDialog, {
      props: { scope: makeScope(), initial: { id: 'dep_v3', confirm: true } },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('存在阻断项，已禁止切换')
    expect(wrapper.text()).toContain('跨框架协议版本变更')
    expect(wrapper.text()).toContain('目标版本中不存在入口 legacy_script')
    // 阻断时不得展示确认切换/设为默认按钮
    const confirmBtn = wrapper
      .findAll('button')
      .find(b => b.text().includes('确认切换') || b.text().includes('设为默认'))
    expect(confirmBtn).toBeUndefined()
  })

  it('supports controlled rollback flow with rollback copy and confirmation', async () => {
    checkMock.mockResolvedValueOnce(makeCheck('dep_v1'))
    deploymentImpactMock.mockResolvedValueOnce(
      makeImpact({
        deployment_id: 'dep_v1',
        release_id: 'rel_v1',
        is_rollback: true,
        session_binding_diff: { added: [], removed: [], changed: [] },
        jobs: [],
        summary: {
          following_jobs_count: 2,
          compatible_jobs_count: 2,
          incompatible_jobs_count: 0,
          jobs_with_diffs_count: 0,
          pinned_other_jobs_count: 0,
          already_on_target_jobs_count: 0,
        },
      }),
    )
    activateMock.mockResolvedValueOnce({ deployment_id: 'dep_v1', revision: 3, updated_jobs: 2 })

    const wrapper = mount(VersionDialog, {
      props: { scope: makeScope(), initial: { id: 'dep_v1', confirm: true, rollback: true } },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('回滚默认版本')
    expect(wrapper.text()).toContain('回滚影响预检')
    const confirmBtn = wrapper.findAll('button').find(b => b.text().includes('确认回滚'))
    expect(confirmBtn).toBeDefined()
    await confirmBtn!.trigger('click')
    await flushPromises()

    expect(activateMock).toHaveBeenCalledTimes(1)
    expect(wrapper.emitted('close')?.[0]?.[0]).toContain('已回滚至 dep_v1')
  })

  it('hides stale green impact box after activation failure and respects backend unchanged count when truncated', async () => {
    checkMock.mockResolvedValueOnce(makeCheck('dep_v3'))
    deploymentImpactMock.mockResolvedValueOnce(
      makeImpact({
        is_rollback: false,
        jobs_truncated: true,
        summary: {
          following_jobs_count: 250,
          compatible_jobs_count: 250,
          incompatible_jobs_count: 0,
          jobs_with_diffs_count: 220,
          unchanged_compatible_jobs_count: 30,
          pinned_other_jobs_count: 0,
          already_on_target_jobs_count: 0,
        },
      }),
    )
    const { RequestError } = await import('../api')
    activateMock.mockRejectedValueOnce(new RequestError('默认版本已被其他人更改', 'default_changed', 409))

    // 即使 initial.rollback 为 true，后端返回 is_rollback=false 时应以真实后端状态为准
    const wrapper = mount(VersionDialog, {
      props: { scope: makeScope(), initial: { id: 'dep_v3', confirm: true, rollback: true } },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('另有 30 个跟随原默认的作业完全兼容且无参数/契约变化')
    expect(wrapper.text()).toContain('切换默认版本')

    const confirmBtn = wrapper.findAll('button').find(b => b.text().includes('确认切换'))
    await confirmBtn!.trigger('click')
    await flushPromises()

    // 切换失败后必须隐藏过期的绿色预检面板
    expect(wrapper.text()).toContain('默认版本已被其他人更改')
    expect(wrapper.text()).not.toContain('预检通过，可安全切换')
  })
})
