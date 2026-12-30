import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { RequestError, type Detail } from '../api'
import type {
  CreatedServiceToken,
  MemberAuditsPage,
  MembersPage,
  ServiceTokensPage,
} from '../api/members'

const listMembersMock = vi.fn()
const listMemberAuditsMock = vi.fn()
const listServiceTokensMock = vi.fn()
const createServiceTokenMock = vi.fn()
const revokeServiceTokenMock = vi.fn()
const grantMemberMock = vi.fn()
const searchAccountsMock = vi.fn()

vi.mock('../api/members', async () => {
  const actual = await vi.importActual<typeof import('../api/members')>('../api/members')
  return {
    ...actual,
    listMembers: (...args: unknown[]) => listMembersMock(...args),
    searchAccounts: (...args: unknown[]) => searchAccountsMock(...args),
    grantMember: (...args: unknown[]) => grantMemberMock(...args),
    listMemberAudits: (...args: unknown[]) => listMemberAuditsMock(...args),
    listServiceTokens: (...args: unknown[]) => listServiceTokensMock(...args),
    createServiceToken: (...args: unknown[]) => createServiceTokenMock(...args),
    revokeServiceToken: (...args: unknown[]) => revokeServiceTokenMock(...args),
  }
})

import Members from '../views/Members.vue'

function makeScope(role: Detail['role'] = 'admin'): Detail {
  return {
    project_id: 'proj_ci',
    repository: 'repo_ci',
    environment: 'prod',
    role,
    can_publish: false,
    default_revision: 1,
    default_deployment_id: 'dep_prod',
    deployments: [],
  }
}

function makeMembersPage(canManage: boolean): MembersPage {
  return {
    project_id: 'proj_ci',
    environment: 'prod',
    role: canManage ? 'admin' : 'operator',
    can_manage: canManage,
    members: [
      { account_id: 'usr_1', username: 'ci_admin', role: 'admin', is_self: canManage },
    ],
  }
}

function makeAuditsPage(): MemberAuditsPage {
  return { items: [], next_cursor: null, has_more: false }
}

function makeTokensPage(): ServiceTokensPage {
  return {
    project_id: 'proj_ci',
    environment: 'prod',
    can_manage: true,
    active_count: 1,
    max_active_tokens: 20,
    profiles: [
      {
        profile: 'readonly_ci',
        label: '只读观测（readonly_ci）',
        description: '仅允许只读查询。',
      },
      {
        profile: 'release_publisher',
        label: 'CI 制品发布（release_publisher）',
        description: '禁止直接激活默认版本。',
      },
    ],
    items: [
      {
        token_id: 'tok_existing_1',
        name: 'gh-actions-pub',
        profile: 'release_publisher',
        token_prefix: 'stc_abcd1234',
        status: 'active',
        created_by: 'usr_1',
        created_by_username: 'ci_admin',
        created_at: '2026-12-17T01:00:00Z',
        expires_at: '2027-01-16T01:00:00Z',
        last_used_at: null,
        revoked_at: null,
        revoked_by: null,
        revoked_by_username: null,
      },
    ],
  }
}

describe('Members WP46 CI/CD Service Tokens UI', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('allows admin to create (with one-time reveal and wipe on close) and revoke a service token', async () => {
    listMembersMock.mockResolvedValue(makeMembersPage(true))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValue(makeTokensPage())
    const created: CreatedServiceToken = {
      token_id: 'tok_new_2',
      project_id: 'proj_ci',
      environment: 'prod',
      name: 'ci-new-bot',
      profile: 'release_publisher',
      token_prefix: 'stc_98765432',
      token: 'stc_98765432_ONE_TIME_SECRET_TOKEN_BODY_123456',
      created_at: '2026-12-17T02:00:00Z',
      expires_at: '2027-01-16T02:00:00Z',
    }
    createServiceTokenMock.mockResolvedValueOnce(created)
    revokeServiceTokenMock.mockResolvedValueOnce(undefined)

    const wrapper = mount(Members, { props: { scope: makeScope('admin') } })
    await flushPromises()

    expect(wrapper.text()).toContain('CI/CD 服务令牌')
    expect(wrapper.text()).toContain('gh-actions-pub')
    expect(wrapper.text()).toContain('stc_abcd1234…')

    // 打开签发弹窗
    const issueBtn = wrapper.findAll('button').find(b => b.text().includes('签发令牌'))
    expect(issueBtn).toBeDefined()
    await issueBtn!.trigger('click')
    await flushPromises()

    const nameInput = wrapper.find('input[aria-label="令牌名称"]')
    await nameInput.setValue('ci-new-bot')
    const confirmIssue = wrapper.findAll('button').find(b => b.text().includes('确认签发'))
    await confirmIssue!.trigger('click')
    await flushPromises()

    expect(createServiceTokenMock).toHaveBeenCalledWith(
      { projectId: 'proj_ci', environment: 'prod' },
      { name: 'ci-new-bot', profile: 'release_publisher', expires_in_days: 30 },
    )
    // 一次性展示完整明文令牌
    expect(wrapper.text()).toContain(created.token)
    expect(wrapper.text()).toContain('仅在此弹窗展示一次')

    // 关闭弹窗后必须立即清除明文，不可再残留在 DOM 或 notice 中
    const closeReveal = wrapper.findAll('button').find(b => b.text().includes('我已妥善保存'))
    await closeReveal!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).not.toContain(created.token)

    // 吊销现有令牌
    const revokeBtn = wrapper.findAll('button').find(b => b.text().trim() === '吊销')
    expect(revokeBtn).toBeDefined()
    await revokeBtn!.trigger('click')
    await flushPromises()

    const confirmRevoke = wrapper.findAll('button').find(b => b.text().includes('确认吊销'))
    await confirmRevoke!.trigger('click')
    await flushPromises()
    expect(revokeServiceTokenMock).toHaveBeenCalledWith(
      { projectId: 'proj_ci', environment: 'prod' },
      'tok_existing_1',
    )
  })

  it('检索变更后立即撤销原目标，查询完成前或失败后不能授权旧账号', async () => {
    listMembersMock.mockResolvedValue(makeMembersPage(true))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValue(makeTokensPage())
    const account = (name: string) => ({ items: [{ account_id: name, username: name, current_role: null }] })
    let complete!: (res: ReturnType<typeof account>) => void
    searchAccountsMock.mockResolvedValueOnce(account('alice'))
      .mockRejectedValueOnce(new Error('查询失败'))
      .mockImplementationOnce(() => new Promise(resolve => { complete = resolve }))
    const wrapper = mount(Members, { props: { scope: makeScope() } })
    await flushPromises()
    const button = (label: string) => wrapper.findAll('button').find(b => b.text() === label)!
    await button('添加 / 授权成员').trigger('click')
    const search = async (q: string) => {
      await wrapper.get('input[aria-label="按用户名前缀检索"]').setValue(q)
      await wrapper.get('.member-search-row').trigger('submit')
      await flushPromises()
    }
    await search('al')
    expect(button('确认授权').attributes('disabled')).toBeUndefined()
    for (const q of ['b', 'br', 'bo']) {
      await search(q)
      expect(button('确认授权').attributes('disabled')).toBeDefined()
      expect(wrapper.text()).not.toContain('alice')
      await button('确认授权').trigger('click')
    }
    expect(grantMemberMock).not.toHaveBeenCalled()
    complete(account('bob'))
    await flushPromises()
    await button('确认授权').trigger('click')
    await flushPromises()
    expect(grantMemberMock).toHaveBeenCalledWith(expect.anything(), 'bob', 'viewer')
    expect(wrapper.text()).toContain('已将 bob 授权')
    wrapper.unmount()
  })

  it('在同一批结果中切换账号时，按新目标重置角色，不能继承上一人的管理员权限', async () => {
    listMembersMock.mockResolvedValue(makeMembersPage(true))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValue(makeTokensPage())
    searchAccountsMock.mockResolvedValueOnce({ items: [
      { account_id: 'usr_1', username: 'ci_admin', current_role: 'admin' },
      { account_id: 'usr_2', username: 'ci_new', current_role: null },
      { account_id: 'usr_3', username: 'ci_ops', current_role: 'operator' },
    ] })
    const wrapper = mount(Members, { props: { scope: makeScope() } })
    await flushPromises()
    await wrapper.findAll('button').find(b => b.text() === '添加 / 授权成员')!.trigger('click')
    await wrapper.get('input[aria-label="按用户名前缀检索"]').setValue('ci')
    await wrapper.get('.member-search-row').trigger('submit')
    await flushPromises()
    const [account, role] = wrapper.findAll('select')
    expect(role.element.value).toBe('admin')
    await account.setValue('usr_3')
    expect(role.element.value).toBe('operator')
    await role.setValue('admin')
    await account.setValue('usr_2')
    expect(role.element.value).toBe('viewer')
    await wrapper.findAll('button').find(b => b.text() === '确认授权')!.trigger('click')
    await flushPromises()
    expect(grantMemberMock).toHaveBeenCalledWith(expect.anything(), 'usr_2', 'viewer')
    wrapper.unmount()
  })

  it.each([403, 404])('明确失权后清除管理数据，忽略并行查询的迟到结果 %s', async status => {
    listMembersMock.mockResolvedValue(makeMembersPage(true))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValue(makeTokensPage())
    const wrapper = mount(Members, { props: { scope: makeScope() } })
    await flushPromises()
    expect(wrapper.text()).toContain('gh-actions-pub')
    let finish!: () => void
    listServiceTokensMock.mockImplementationOnce(() => new Promise(resolve => {
      finish = () => resolve(makeTokensPage())
    }))
    await wrapper.findAll('button').find(b => b.text() === '刷新令牌')!.trigger('click')
    const failure = new RequestError('访问已失效', undefined, status)
    if (status === 403) listMemberAuditsMock.mockRejectedValueOnce(failure)
    else listMembersMock.mockRejectedValueOnce(failure)
    const refresh = status === 403 ? '刷新审计' : '刷新'
    await wrapper.findAll('button').find(b => b.text() === refresh)!.trigger('click')
    await flushPromises()
    finish()
    await flushPromises()
    expect(wrapper.text()).toContain('访问已失效')
    expect(wrapper.text()).not.toContain('ci_admin')
    expect(wrapper.text()).not.toContain('gh-actions-pub')
    expect(wrapper.text()).not.toContain('添加 / 授权成员')
    expect(wrapper.text()).not.toContain('CI/CD 服务令牌')
    wrapper.unmount()
  })

  it('本人角色变更后同步刷新项目权限并撤下原管理视图', async () => {
    const admins = makeMembersPage(true)
    admins.members.push({ account_id: 'usr_2', username: 'second', role: 'admin', is_self: false })
    listMembersMock.mockResolvedValueOnce(admins).mockResolvedValueOnce(makeMembersPage(false))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValue(makeTokensPage())
    const wrapper = mount(Members, { props: { scope: makeScope() } })
    await flushPromises()
    await wrapper.get('table[aria-label="成员列表"] .actions button').trigger('click')
    await wrapper.get('select').setValue('operator')
    await wrapper.findAll('button').find(b => b.text() === '保存变更')!.trigger('click')
    await flushPromises()
    expect(grantMemberMock).toHaveBeenCalledWith(expect.anything(), 'usr_1', 'operator')
    expect(wrapper.emitted('refresh')).toEqual([[]])
    expect(wrapper.text()).not.toContain('CI/CD 服务令牌')
    wrapper.unmount()
  })

  it('hides service tokens section and does not fetch tokens for non-admin roles', async () => {
    listMembersMock.mockResolvedValue(makeMembersPage(false))

    const wrapper = mount(Members, { props: { scope: makeScope('operator') } })
    await flushPromises()

    expect(listServiceTokensMock).not.toHaveBeenCalled()
    expect(wrapper.text()).not.toContain('CI/CD 服务令牌')
  })

  it('drops in-flight plaintext token on scope change and allows closing reveal modal while list refreshes', async () => {
    listMembersMock.mockResolvedValue(makeMembersPage(true))
    listMemberAuditsMock.mockResolvedValue(makeAuditsPage())
    listServiceTokensMock.mockResolvedValueOnce(makeTokensPage())

    let resolveCreate!: (val: CreatedServiceToken) => void
    createServiceTokenMock.mockImplementationOnce(
      () => new Promise<CreatedServiceToken>(resolve => { resolveCreate = resolve }),
    )

    const wrapper = mount(Members, { props: { scope: makeScope('admin') } })
    await flushPromises()

    const issueBtn = wrapper.findAll('button').find(b => b.text().includes('签发令牌'))
    await issueBtn!.trigger('click')
    await wrapper.find('input[aria-label="令牌名称"]').setValue('race-bot')
    await wrapper.findAll('button').find(b => b.text().includes('确认签发'))!.trigger('click')

    // 请求在途时切换环境，迟到的明文响应必须被彻底丢弃
    listServiceTokensMock.mockResolvedValueOnce(makeTokensPage())
    await wrapper.setProps({ scope: { ...makeScope('admin'), environment: 'test' } })
    resolveCreate({
      token_id: 'tok_stale',
      project_id: 'proj_ci',
      environment: 'prod',
      name: 'race-bot',
      profile: 'release_publisher',
      token_prefix: 'stc_stale123',
      token: 'stc_stale123_MUST_NEVER_APPEAR_ON_NEW_SCOPE_1234',
      created_at: '2026-12-17T03:00:00Z',
      expires_at: '2027-01-16T03:00:00Z',
    })
    await flushPromises()
    expect(wrapper.text()).not.toContain('stc_stale123_MUST_NEVER_APPEAR_ON_NEW_SCOPE_1234')

    // 再次签发：即使后台刷新列表挂起，一次性明文弹窗也必须可立即关闭
    createServiceTokenMock.mockResolvedValueOnce({
      token_id: 'tok_fast',
      project_id: 'proj_ci',
      environment: 'test',
      name: 'fast-bot',
      profile: 'readonly_ci',
      token_prefix: 'stc_fast1234',
      token: 'stc_fast1234_CLOSE_WHILE_REFRESHING_TOKEN_123456',
      created_at: '2026-12-17T03:05:00Z',
      expires_at: '2027-01-16T03:05:00Z',
    })
    listServiceTokensMock.mockImplementationOnce(() => new Promise(() => {}))
    await wrapper.findAll('button').find(b => b.text().includes('签发令牌'))!.trigger('click')
    await wrapper.find('input[aria-label="令牌名称"]').setValue('fast-bot')
    await wrapper.findAll('button').find(b => b.text().includes('确认签发'))!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('stc_fast1234_CLOSE_WHILE_REFRESHING_TOKEN_123456')

    await wrapper.findAll('button').find(b => b.text().includes('我已妥善保存'))!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).not.toContain('stc_fast1234_CLOSE_WHILE_REFRESHING_TOKEN_123456')
  })
})
