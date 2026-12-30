import { session, expired } from '../stores/session'

export type Project = { project_id: string; environments: string[] }
type Build = { git_sha: string; image_digest: string; framework_version: string }
export type TargetLiveStatus = {
  ready: boolean
  reason: string | null
  observed_at: number | null
  capacity: number | null
}
export type ArtifactDiagnostic = {
  stage: 'artifact' | 'target' | 'readiness'
  artifact_id: string | null
  target_id: string | null
  reason: string
}
export type Artifact = Build & {
  artifact_id: string
  git_ref: string
  targets: string[]
  target_statuses?: Record<string, TargetLiveStatus>
}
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
export type RollbackCandidate = {
  deployment_id: string
  release_id: string
  git_sha: string
  ready: boolean
  reason: string | null
  source: 'previous_active' | 'latest_ready'
}
export type Detail = Pointer & {
  project_id: string
  repository: string | null
  environment: string
  role: keyof typeof roles
  can_publish: boolean
  rollback_candidate?: RollbackCandidate | null
  deployments: Deployment[]
}
export type JobImpactIssue = {
  code:
    | 'entry_missing'
    | 'invalid_manifest'
    | 'invalid_parameters'
    | 'unsupported_recovery_mode'
    | 'incompatible_resource_profile'
    | 'unsupported_settlement'
  message: string
}
export type JobParameterDiff = {
  added_defaults: Array<{ key: string; default: unknown }>
  removed_keys: string[]
  default_changed: Array<{ key: string; before: unknown; after: unknown }>
  constraint_changed: Array<{ key: string; before: Record<string, unknown>; after: Record<string, unknown> }>
}
export type JobEntryChange = {
  field: string
  before: string | null
  after: string | null
}
export type JobImpactItem = {
  job_id: string
  display_name: string | null
  entry: string
  compatible: boolean
  has_diff: boolean
  issues: JobImpactIssue[]
  parameter_diff: JobParameterDiff
  entry_changes: JobEntryChange[]
}
export type SessionBindingDiff = {
  added: Array<{ ref: string; after: Record<string, unknown> }>
  removed: Array<{ ref: string; before: Record<string, unknown> }>
  changed: Array<{ ref: string; before: Record<string, unknown>; after: Record<string, unknown> }>
}
export type ActivationBlocker = {
  code: 'deployment_not_ready' | 'cold_cutover_required' | 'incompatible_job'
  reason?: string
  causes?: string[]
  count?: number
}
export type ActivationImpact = Pointer & {
  deployment_id: string
  release_id: string
  environment: string
  git_sha: string
  git_ref: string | null
  image_digest: string
  framework_version: string
  default_release_id: string | null
  is_already_default: boolean
  is_rollback: boolean
  can_activate: boolean
  can_publish: boolean
  ready: boolean
  reason: string | null
  observed_at: number | null
  capacity: number | null
  route_conflict: { blocked: boolean; causes: string[] }
  blockers: ActivationBlocker[]
  summary: {
    following_jobs_count: number
    compatible_jobs_count: number
    incompatible_jobs_count: number
    jobs_with_diffs_count: number
    unchanged_compatible_jobs_count?: number
    pinned_other_jobs_count: number
    already_on_target_jobs_count: number
  }
  session_binding_diff: SessionBindingDiff
  jobs: JobImpactItem[]
  jobs_truncated: boolean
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
  script_diagnostics_unsupported: '普通 Python 脚本不包含框架队列或事件诊断能力。',
  invalid_time: '请检查受理时间，结束时刻须晚于起始时刻。',
  invalid_cursor: '读取位置已无效，请重新打开列表或实例日志。',
  logs_unconfigured: '服务端尚未配置实例日志目录。',
  execution_not_observed: '尚未观测到该实例代次。',
  invalid_cron: '请填写有效的五段 Cron 表达式。',
  invalid_timezone: '请填写有效的 IANA 时区，例如 Asia/Shanghai。',
  invalid_window: '补跑窗口必须是有效整数分钟（单次计划填 0 仍有 60 秒轮询宽限）。',
  invalid_monitoring_window: '统计时间窗口无效（仅支持 24h、7d、30d）。',
  invalid_schedule_kind: '不支持的计划类型（仅支持 cron、interval、date）。',
  invalid_interval: '固定间隔须在 60 秒至 365 天之间。',
  invalid_run_at: '请填写有效的执行时间（ISO-8601）。',
  schedule_in_past: '指定执行时间已早于当前时刻，请调整为未来时间后再保存或启用。',
  schedule_changed: '计划已被修改，请重新打开计划核对。',
  job_changed: '作业执行修订已变化，请刷新后重试。',
  invalid_mutex_rules: '重叠策略配置无效，请检查策略类型与超时秒数范围。',
  invalid_resource_profile: '所选资源规格模板无效，请从平台内置模板列表中选择。',
  invalid_auto_recovery_policy: '自动恢复策略配置无效或与当前中断恢复模式冲突，请检查策略与阈值范围。',
  no_registered_nodes: '节点池中暂无已登记的执行节点，请先在执行节点页完成登记。',
  all_nodes_draining: '所有远程执行节点均处于停收排空状态，请先恢复节点接收。',
  all_nodes_stale: '所有远程执行节点心跳均已过期或能力核验失败，请检查节点 Agent 状态。',
  no_matching_node_label: '缺少具备该资源规格所需标签（如 browser / high-mem）的可用执行节点。',
  insufficient_slots: '当前没有单个健康节点具备足够的空闲槽位以容纳本次资源规格。',
  project_quota_exceeded: '当前项目/环境的活跃并发槽位已达到配额上限。',
  remote_drain_unsupported: '远程 Docker 容器暂不支持运行中热排空重投，请待运行退出后再恢复或使用命令回放/写入核对。',
  holder_requires_manual_review: '当前运行处于未核验退出、证据冲突或人工核对状态，不能自动停旧启新，请先核查旧运行。',
  old_run_unverified: '旧运行退出状态未核验，已保守中止自动替换，未强抢资源。',
  old_run_conflict: '旧运行存在证据冲突，已保守中止自动替换，未强抢资源。',
  old_run_manual_review: '旧运行已进入人工核对，已保守中止自动替换。',
  replace_timeout: '等待旧运行完成可信退出已超时，已中止本次替换。',
  misfire_expired: '已超过原计划的受理截止时间。',
  pending_origin_unknown: '无法确认排队请求的来源，请核对触发记录。',
  wait_timeout: '合并等待已超时，排队触发已过期。',
  queued_waiting: '已有运行中实例，已进入单槽合并等待。',
  coalesced_into_pending: '已合并到当前等待槽（仅保留最新参数）。',
  replacing_active_run: '已向旧运行发出停止请求，将在可信退出后自动启动新运行。',
  idempotency_conflict: '请求与原触发内容不一致，请核对最近触发。',
  already_submitted: '该对象已提交处置，请核对原操作。',
  forbidden: '当前角色没有操作权限，请刷新项目。',
  not_found: '对象不存在或已无权访问，请刷新项目。',
  publication_unavailable: '无法读取发布目录或现场报告，请检查部署服务。',
  invalid_catalog: '发布目录格式不正确，请核对构建记录。',
  immutable_revision: '此编号已登记其他内容，请使用新的编号。',
  build_unverified: '制品未通过构建校验（passed 不为 true 或仓库/项目不匹配）。',
  build_identity: '制品版本信息不完整（git_ref、git_sha、摘要或版本格式不合法）。',
  invalid_manifest: '制品内的 strider.console/v1 清单 YAML 格式或字段声明无效。',
  registry_mismatch: '入口注册表与清单声明的工厂不一致。',
  runtime_mismatch: '实际运行环境与制品不一致。',
  binding_mismatch: '连接绑定与部署计划不一致。',
  invalid_binding: '部署目标的连接别名与清单声明不匹配，或库类型/参数格式无效。',
  invalid_cooperation: '协作执行配置与清单 cooperative_consumers 或 Docker 后端要求不匹配。',
  invalid_target: '部署目标字段、后端类型或命名空间格式无效。',
  invalid_node_route: '远程节点路由命名空间或后端上报与部署计划不一致。',
  isolation_unverified: '目标表共享写入未通过预检。请核对唯一索引、幂等策略及分区表的 BEFORE 触发器和元数据可见性。无法核实时请申请核准整表独占（exclusive_table）后重新预检。',
  artifact_missing: '部署目标引用的制品编号不在 artifacts.json 中。',
  artifact_invalid: '部署目标引用的制品未通过构建校验，请先排查对应制品诊断项。',
  image_mismatch: '运行镜像与制品不一致。',
  target_mismatch: '部署目标与发布版或环境不匹配。',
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
  last_admin_protected: '当前环境至少需保留一位管理员，不能撤销或降级最后一位管理员。',
  token_limit_reached: '当前项目环境的有效 CI 服务令牌数量已达上限（最多 20 个），请先吊销闲置令牌。',
  metadata_changed: '作业业务信息已被其他人修改，请刷新后重试。',
  invalid_owner: '所选负责人不是当前项目环境的有效成员。',
  invalid_metadata: '业务元数据格式或长度不符合要求（最多 10 个标签，单标签不超过 32 字符）。',
  artifact_not_found: '产物文件已清理或不存在。',
  artifact_not_passed: '仅已通过独立验收的产物允许下载。',
  artifact_not_declared: '当前运行快照未声明该产物。',
  artifact_proxy_unavailable: '节点产物代理暂不可达，无法读取产物。',
  artifact_too_large_for_download: '产物超出控制台单次 16 MiB 下载上限，请通过节点持久化存储获取。',
  artifact_digest_mismatch: '磁盘产物 SHA-256 摘要与验收归档不一致，已阻止下载。',
  execution_not_verified: '仅退出已核实的运行允许预览或下载产物。',
}

export function reason(code: string) {
  return errors[code] ?? '请求未完成，请刷新后核对当前状态。'
}

export class RequestError extends Error {
  readonly code?: string
  readonly status?: number
  constructor(message: string, code?: string, status?: number) {
    super(message)
    this.code = code
    this.status = status
  }
}

// 作用域不可用时，页面不能继续显示上一次授权读到的数据。
export function scopeUnavailable(e: unknown) {
  return e instanceof RequestError && (e.status === 401 || e.status === 403 || e.status === 404)
}

export async function request<T>(
  path: string,
  body?: object,
  options: { method?: 'PUT' | 'PATCH' | 'DELETE'; key?: string } = {},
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
  if (!response.ok) throw new RequestError(reason(data.error), data.error, response.status)
  return data
}

export async function requestBlob(
  path: string,
): Promise<{ blob: Blob; filename: string; sha256: string | null }> {
  const actor = session.value
  const response = await fetch('/api/v1/' + path, {
    method: 'GET',
    headers: {
      ...(actor && { Authorization: 'Bearer ' + actor.token }),
    },
    signal: AbortSignal.timeout(30000),
  })
  if (response.status === 401 && actor && actor === session.value) {
    session.value = undefined
    expired.value = true
  }
  if (!response.ok) {
    let code = ''
    try {
      const errData = await response.json()
      if (errData && typeof errData.error === 'string') code = errData.error
    } catch {
      // ignore non-json error body
    }
    throw new RequestError(reason(code), code || undefined, response.status)
  }
  const cd = response.headers.get('content-disposition') ?? ''
  const m = /filename="([^"]+)"/.exec(cd)
  const filename = m?.[1] || 'artifact.bin'
  return {
    blob: await response.blob(),
    filename,
    sha256: response.headers.get('x-artifact-sha256'),
  }
}

export function message(error: unknown) {
  return error instanceof RequestError
    ? error.message
    : '无法确认请求结果，请检查网络并刷新。'
}

export async function login(username: string, password: string) {
  const result = await request<{ access_token: string; account_id?: string }>('auth/login', { username, password })
  expired.value = false
  session.value = { name: username, accountId: result.account_id, token: result.access_token, starts: new Map(), dryRuns: new Map() }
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
  request<{ artifacts: Artifact[]; diagnostics?: ArtifactDiagnostic[] }>(
    projectPath(scope.project_id) + '/artifacts?environment=' + encodeURIComponent(scope.environment),
  )
export const check = (id: string) => request<Check>(deploymentPath(id))
export const deploymentImpact = (id: string) =>
  request<ActivationImpact>(deploymentPath(id) + '/impact')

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
