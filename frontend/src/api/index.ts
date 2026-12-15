import { session, expired } from '../stores/session'

export type Project = { project_id: string; environments: string[] }
type Build = { git_sha: string; image_digest: string; framework_version: string }
export type Artifact = Build & { artifact_id: string; git_ref: string; targets: string[] }
type Pointer = { default_revision: number; default_deployment_id: string | null }
export type Deployment = Build & {
  release_id: string
  deployment_id: string
  ready: boolean
  reason: string | null
  capacity: number | null
  observed_at: number | null
}
export const roles = { admin: '管理员', operator: '运维者', viewer: '只读者', developer: '开发者' }
export type Detail = Pointer & {
  project_id: string
  repository: string | null
  environment: string
  role: keyof typeof roles
  can_publish: boolean
  deployments: Deployment[]
}
export type Check = Omit<Deployment, 'framework_version'> & Pointer & {
  environment: string
  git_ref: string | null
  checks: {
    python?: string
    strider?: string
    strict?: boolean
    entries?: Record<string, string>
    pipeline?: string
    delivery?: string[]
  }
}

const errors: Record<string, string> = {
  unauthorized: '用户名或密码不正确。',
  entry_not_ready: '当前部署没有可用的爬虫入口，请检查版本就绪状态。',
  no_default: '请先在版本页设置默认部署。',
  invalid_parameters: '作业参数不符合当前版本的要求。',
  invalid_delivery_rule: '请检查交付目标和最低新增量。',
  unsupported_settlement: '当前入口缺少匹配的结算能力，不能受理执行。',
  invalid_time: '请检查受理时间，结束时刻须晚于起始时刻。',
  invalid_cursor: '读取位置已无效，请重新打开列表或实例日志。',
  logs_unconfigured: '服务端尚未配置实例日志目录。',
  execution_not_observed: '尚未观测到该实例代次。',
  invalid_cron: '请填写有效的五段 Cron 表达式。',
  invalid_timezone: '请填写有效的 IANA 时区，例如 Asia/Shanghai。',
  invalid_window: '补跑窗口必须是正整数分钟。',
  schedule_changed: '计划已被修改，请重新打开计划核对。',
  idempotency_conflict: '请求与原触发内容不一致，请核对最近触发。',
  already_submitted: '该对象已提交处置，请核对原操作。',
  forbidden: '当前角色没有操作权限，请刷新项目。',
  not_found: '对象不存在或已无权访问，请刷新项目。',
  publication_unavailable: '无法读取发布目录或现场报告，请检查部署服务。',
  invalid_catalog: '发布目录格式不正确，请核对构建记录。',
  immutable_revision: '此编号已登记其他内容，请使用新的编号。',
  build_unverified: '制品未通过构建校验。',
  build_identity: '制品版本信息不完整。',
  registry_mismatch: '入口注册表与制品不一致。',
  runtime_mismatch: '实际运行环境与制品不一致。',
  binding_mismatch: '连接绑定与部署计划不一致。',
  image_mismatch: '运行镜像与制品不一致。',
  target_mismatch: '部署目标与发布版不匹配。',
  preflight_failed: '执行环境预检未通过。',
  unverified_deployment: '此部署缺少就绪证明。',
  deployment_not_ready: '部署心跳已过期或没有可用容量，请重新检查。',
  cold_cutover_required: '此部署与旧版本共用持久化数据。请先隔离存储并完成冷切换，默认版本未更改。',
  incompatible_job: '新版本不兼容现有作业，请核对入口、参数和交付目标。',
  default_changed: '默认版本已被其他人更改，请关闭后重新核对。',
  not_remote_deployment: '当前部署为本地执行模式，未启用远程执行节点池。',
  node_not_ready: '节点尚未通过就绪心跳与能力核验，暂不能登记或恢复接收。',
  node_not_registered: '该节点尚未在当前节点池登记。',
  inventory_unverified: '业务队列或 Outbox 库存无法核验，拒绝释放业务占用。',
  in_flight_work_remaining: '业务队列或 Outbox 仍有在途处理中的租约，拒绝释放。',
}

export function reason(code: string) {
  return errors[code] ?? '请求未完成，请刷新后核对当前状态。'
}

export class RequestError extends Error {
  readonly code?: string
  constructor(message: string, code?: string) {
    super(message)
    this.code = code
  }
}

export async function request<T>(
  path: string, body?: object, options: { method?: 'PUT'; key?: string } = {},
): Promise<T> {
  const actor = session.value
  const response = await fetch('/api/v1/' + path, {
    method: options.method ?? (body ? 'POST' : 'GET'),
    headers: {
      ...(options.key && { 'Idempotency-Key': options.key }),
      ...(actor && { Authorization: 'Bearer ' + actor.token }),
      ...(body && { 'Content-Type': 'application/json' }),
    },
    body: body ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(15000),
  })
  if (response.status === 401 && actor && actor === session.value) {
    session.value = undefined
    expired.value = true
  }
  if (response.status === 204) return undefined as T
  if (!response.headers.get('content-type')?.includes('application/json')) {
    throw new RequestError(reason(''))
  }
  const data = await response.json()
  if (!response.ok) throw new RequestError(reason(data.error), data.error)
  return data
}

export function message(error: unknown) {
  return error instanceof RequestError
    ? error.message
    : '无法确认请求结果，请检查网络并刷新。'
}

export async function login(username: string, password: string) {
  const result = await request<{ access_token: string }>('auth/login', { username, password })
  expired.value = false
  session.value = { name: username, token: result.access_token, starts: new Map() }
}

export async function logout() {
  await request<void>('auth/logout', {})
  session.value = undefined
}

const projectPath = (id: string) => 'projects/' + encodeURIComponent(id)
const deploymentPath = (id: string) => 'deployments/' + encodeURIComponent(id)

export const list = () => request<{ projects: Project[] }>('projects')
export const detail = (id: string, env: string) =>
  request<Detail>(projectPath(id) + '?environment=' + encodeURIComponent(env))
export const choices = (scope: Detail) =>
  request<{ artifacts: Artifact[] }>(
    projectPath(scope.project_id) + '/artifacts?environment=' + encodeURIComponent(scope.environment),
  )
export const check = (id: string) => request<Check>(deploymentPath(id))

export async function register(scope: Detail, build: Artifact, target: string) {
  const environment = scope.environment
  const release = await request<Build & { release_id: string }>(
    projectPath(scope.project_id) + '/releases',
    { environment, artifact_id: build.artifact_id },
  )
  if (release.image_digest !== build.image_digest || release.git_sha !== build.git_sha) {
    throw new RequestError('制品内容已更改，请关闭后重新选择。')
  }
  return request<{ deployment_id: string }>('deployments', {
    environment, release_id: release.release_id, target_id: target,
  })
}

export const activate = (target: Check) =>
  request<{ deployment_id: string; revision: number; updated_jobs: number }>(
    deploymentPath(target.deployment_id) + '/activate',
    { expected_revision: target.default_revision },
  )
