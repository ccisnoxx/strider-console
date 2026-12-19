import { request, roles } from './index'
import type { Scope } from './jobs'

export type RoleKey = keyof typeof roles
export const roleList: RoleKey[] = ['viewer', 'developer', 'operator', 'admin']

export type MemberItem = {
  account_id: string
  username: string
  role: RoleKey
  is_self: boolean
}

export type MembersPage = {
  project_id: string
  environment: string
  role: RoleKey
  can_manage: boolean
  members: MemberItem[]
}

export type AccountCandidate = {
  account_id: string
  username: string
  current_role: RoleKey | null
}

export type MemberAuditItem = {
  id: number
  action: 'member.grant' | 'member.revoke' | 'member.bootstrap' | string
  actor_id: string | null
  actor_username: string | null
  target_id: string | null
  target_username: string | null
  previous_role: RoleKey | null
  new_role: RoleKey | null
  decision: string
  reason: string
  result: string
  created_at: string | null
}

export type MemberAuditsPage = {
  items: MemberAuditItem[]
  next_cursor: string | null
  has_more: boolean
}

export type ServiceTokenProfileKey = 'readonly_ci' | 'release_publisher'

export type ServiceTokenProfileMeta = {
  profile: ServiceTokenProfileKey
  label: string
  description: string
}

export type ServiceTokenItem = {
  token_id: string
  name: string
  profile: ServiceTokenProfileKey
  token_prefix: string
  status: 'active' | 'expired' | 'revoked'
  created_by: string | null
  created_by_username: string | null
  created_at: string | null
  expires_at: string | null
  last_used_at: string | null
  revoked_at: string | null
  revoked_by: string | null
  revoked_by_username: string | null
}

export type ServiceTokensPage = {
  project_id: string
  environment: string
  can_manage: boolean
  active_count: number
  max_active_tokens: number
  profiles: ServiceTokenProfileMeta[]
  items: ServiceTokenItem[]
}

export type CreatedServiceToken = {
  token_id: string
  project_id: string
  environment: string
  name: string
  profile: ServiceTokenProfileKey
  token_prefix: string
  token: string
  created_at: string | null
  expires_at: string | null
}

const basePath = (scope: Scope) =>
  `projects/${encodeURIComponent(scope.projectId)}/environments/${encodeURIComponent(scope.environment)}`

export const listMembers = (scope: Scope) => request<MembersPage>(`${basePath(scope)}/members`)

export function searchAccounts(scope: Scope, query: string, limit = 20) {
  const args = new URLSearchParams({ q: query, limit: String(limit) })
  return request<{ items: AccountCandidate[] }>(`${basePath(scope)}/accounts?${args}`)
}

export function listMemberAudits(scope: Scope, cursor?: string, limit = 50) {
  const args = new URLSearchParams({ limit: String(limit) })
  if (cursor) args.set('cursor', cursor)
  return request<MemberAuditsPage>(`${basePath(scope)}/member-audits?${args}`)
}

export const grantMember = (scope: Scope, accountId: string, role: RoleKey) =>
  request<void>(`${basePath(scope)}/members/${encodeURIComponent(accountId)}`, { role }, { method: 'PUT' })

export const revokeMember = (scope: Scope, accountId: string) =>
  request<void>(`${basePath(scope)}/members/${encodeURIComponent(accountId)}`, undefined, { method: 'DELETE' })

export const listServiceTokens = (scope: Scope) =>
  request<ServiceTokensPage>(`${basePath(scope)}/service-tokens`)

export const createServiceToken = (
  scope: Scope,
  payload: { name: string; profile: ServiceTokenProfileKey; expires_in_days: number },
) => request<CreatedServiceToken>(`${basePath(scope)}/service-tokens`, payload)

export const revokeServiceToken = (scope: Scope, tokenId: string) =>
  request<void>(`${basePath(scope)}/service-tokens/${encodeURIComponent(tokenId)}`, undefined, {
    method: 'DELETE',
  })

export function roleCapabilities(role: RoleKey, environment: string): { allowed: string[]; restricted: string[] } {
  if (role === 'admin') {
    return {
      allowed: [
        '查看项目、版本、作业、运行详情与日志',
        '授予/变更/撤销环境成员角色',
        '签发与吊销当前环境的 CI/CD 服务令牌',
        '查看权限变更审计',
      ],
      restricted: ['出于职责分离，不直接发布版本、启停运行或操作节点池（由运维者负责）'],
    }
  }
  if (role === 'operator') {
    return {
      allowed: [
        '登记 CI 制品、部署检查与切换默认版本',
        '创建/编辑作业、配置定时计划、手动启停运行',
        '执行恢复/重跑、人工核对结案与节点池管理',
      ],
      restricted: ['不能增删或修改环境成员角色（由管理员负责）'],
    }
  }
  if (role === 'developer') {
    if (environment === 'test') {
      return {
        allowed: ['在 test 环境创建/编辑作业、配置计划与启停运行', '查看版本、运行证据与实例日志'],
        restricted: ['不能登记发布、操作节点池、恢复/人工结案或管理成员'],
      }
    }
    return {
      allowed: ['查看当前环境的版本、作业、运行证据与实例日志'],
      restricted: [`在 ${environment} 环境为只读，创建作业/启停运行需运维者权限`],
    }
  }
  return {
    allowed: ['只读查看当前环境的版本、作业、运行证据、日志与成员列表'],
    restricted: ['不能执行任何写入、启停、发布或成员管理操作'],
  }
}
