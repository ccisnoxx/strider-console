<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { Copy, KeyRound, Plus, RefreshCw, Search, Shield, Trash2, UserCog, Users } from 'lucide-vue-next'
import { message, roles, type Detail } from '../api'
import {
  createServiceToken,
  grantMember,
  listMemberAudits,
  listMembers,
  listServiceTokens,
  revokeMember,
  revokeServiceToken,
  roleCapabilities,
  roleList,
  searchAccounts,
  type AccountCandidate,
  type CreatedServiceToken,
  type MemberAuditItem,
  type MemberItem,
  type MembersPage,
  type RoleKey,
  type ServiceTokenItem,
  type ServiceTokenProfileKey,
  type ServiceTokensPage,
} from '../api/members'
import { utc } from '../api/runs'
import ActionDialog from '../components/shared/ActionDialog.vue'

const props = defineProps<{ scope: Detail }>()
const emit = defineEmits<{ refresh: [] }>()

const scopeTarget = computed(() => ({
  projectId: props.scope.project_id,
  environment: props.scope.environment,
}))
const caps = computed(() => roleCapabilities(props.scope.role, props.scope.environment))

const page = ref<MembersPage>()
const loading = ref(false)
const error = ref('')
const notice = ref('')

const audits = ref<MemberAuditItem[]>([])
const auditCursor = ref<string | null>(null)
const auditHasMore = ref(false)
const auditsLoading = ref(false)
const auditsError = ref('')

const tokensPage = ref<ServiceTokensPage>()
const tokensLoading = ref(false)
const tokensError = ref('')

type ModalState =
  | { kind: 'add' }
  | { kind: 'edit'; member: MemberItem }
  | { kind: 'revoke'; member: MemberItem }
  | { kind: 'create_token' }
  | { kind: 'reveal_token'; created: CreatedServiceToken }
  | { kind: 'revoke_token'; token: ServiceTokenItem }

const modal = ref<ModalState>()
const busy = ref(false)
const modalError = ref('')

const searchQuery = ref('')
const searching = ref(false)
const candidates = ref<AccountCandidate[]>([])
const selectedAccountId = ref('')
const selectedRole = ref<RoleKey>('viewer')

const tokenName = ref('')
const tokenProfile = ref<ServiceTokenProfileKey>('release_publisher')
const tokenExpiresDays = ref(30)
const tokenCopied = ref(false)

let disposed = false
let seq = 0
let auditSeq = 0
let tokenSeq = 0
let searchSeq = 0
let submitSeq = 0

const adminCount = computed(() => (page.value?.members ?? []).filter(m => m.role === 'admin').length)
const actionLabels: Record<string, string> = {
  'member.grant': '授权 / 变更',
  'member.revoke': '撤销权限',
  'member.bootstrap': 'CLI 初始化',
}
const tokenProfileLabels: Record<ServiceTokenProfileKey, string> = {
  readonly_ci: '只读观测（readonly_ci）',
  release_publisher: 'CI 制品发布（release_publisher）',
}
const tokenStatusLabels: Record<ServiceTokenItem['status'], string> = {
  active: '生效中',
  expired: '已过期',
  revoked: '已吊销',
}
const selectedProfileDesc = computed(
  () => tokensPage.value?.profiles.find(p => p.profile === tokenProfile.value)?.description ?? '',
)

async function loadMembers() {
  if (disposed) return
  const current = ++seq
  loading.value = true
  error.value = ''
  try {
    const res = await listMembers(scopeTarget.value)
    if (disposed || current !== seq) return
    page.value = res
    if (res.can_manage) {
      await Promise.all([loadTokens(), loadAudits(true)])
    } else {
      tokenSeq++
      auditSeq++
      searchSeq++
      submitSeq++
      busy.value = false
      modal.value = undefined
      tokensPage.value = undefined
      tokensError.value = ''
      audits.value = []
      auditCursor.value = null
      auditHasMore.value = false
    }
  } catch (e) {
    if (disposed || current !== seq) return
    error.value = message(e)
  } finally {
    if (!disposed && current === seq) loading.value = false
  }
}

async function loadTokens() {
  if (disposed) return
  const current = ++tokenSeq
  tokensLoading.value = true
  tokensError.value = ''
  try {
    const res = await listServiceTokens(scopeTarget.value)
    if (disposed || current !== tokenSeq) return
    tokensPage.value = res
  } catch (e) {
    if (disposed || current !== tokenSeq) return
    tokensError.value = message(e)
  } finally {
    if (!disposed && current === tokenSeq) tokensLoading.value = false
  }
}

async function loadAudits(reset = false) {
  if (disposed || (!reset && auditsLoading.value)) return
  const current = ++auditSeq
  auditsLoading.value = true
  auditsError.value = ''
  try {
    const res = await listMemberAudits(scopeTarget.value, reset ? undefined : (auditCursor.value ?? undefined), 30)
    if (disposed || current !== auditSeq) return
    audits.value = reset ? res.items : [...audits.value, ...res.items]
    auditCursor.value = res.next_cursor
    auditHasMore.value = res.has_more
  } catch (e) {
    if (disposed || current !== auditSeq) return
    auditsError.value = message(e)
  } finally {
    if (!disposed && current === auditSeq) auditsLoading.value = false
  }
}

function openAdd() {
  searchSeq++
  searching.value = false
  notice.value = ''
  modalError.value = ''
  searchQuery.value = ''
  candidates.value = []
  selectedAccountId.value = ''
  selectedRole.value = 'viewer'
  modal.value = { kind: 'add' }
}

function openEdit(member: MemberItem) {
  notice.value = ''
  modalError.value = ''
  selectedRole.value = member.role
  modal.value = { kind: 'edit', member }
}

function openRevoke(member: MemberItem) {
  notice.value = ''
  modalError.value = ''
  modal.value = { kind: 'revoke', member }
}

function openCreateToken() {
  notice.value = ''
  modalError.value = ''
  tokenName.value = ''
  tokenProfile.value = 'release_publisher'
  tokenExpiresDays.value = 30
  tokenCopied.value = false
  modal.value = { kind: 'create_token' }
}

function openRevokeToken(token: ServiceTokenItem) {
  notice.value = ''
  modalError.value = ''
  modal.value = { kind: 'revoke_token', token }
}

async function copyCreatedToken(value: string) {
  try {
    await navigator.clipboard.writeText(value)
    tokenCopied.value = true
  } catch {
    modalError.value = '浏览器剪贴板受限，请手动选中复制。'
  }
}

function closeModal() {
  if (busy.value && modal.value?.kind !== 'reveal_token') return
  searchSeq++
  submitSeq++
  searching.value = false
  tokenCopied.value = false
  modal.value = undefined
  modalError.value = ''
}

async function runSearch() {
  const q = searchQuery.value.trim()
  if (q.length < 2) {
    modalError.value = '请输入至少 2 位用户名前缀进行检索。'
    return
  }
  const current = ++searchSeq
  searching.value = true
  modalError.value = ''
  try {
    const res = await searchAccounts(scopeTarget.value, q, 20)
    if (disposed || current !== searchSeq || modal.value?.kind !== 'add') return
    candidates.value = res.items
    if (!res.items.length) {
      selectedAccountId.value = ''
      modalError.value = '未找到匹配前缀的账号；新账号需由平台维护者通过 flask create-account 开户。'
    } else if (!res.items.some(c => c.account_id === selectedAccountId.value)) {
      selectedAccountId.value = res.items[0].account_id
      selectedRole.value = res.items[0].current_role ?? 'viewer'
    }
  } catch (e) {
    if (disposed || current !== searchSeq || modal.value?.kind !== 'add') return
    modalError.value = message(e)
  } finally {
    if (!disposed && current === searchSeq) searching.value = false
  }
}

async function submitModal() {
  if (!modal.value || busy.value) return
  const reqSeq = ++submitSeq
  const reqScope = { ...scopeTarget.value }
  const isStale = () =>
    disposed ||
    reqSeq !== submitSeq ||
    reqScope.projectId !== props.scope.project_id ||
    reqScope.environment !== props.scope.environment
  busy.value = true
  modalError.value = ''
  try {
    if (modal.value.kind === 'add') {
      if (!selectedAccountId.value) {
        modalError.value = '请先检索并选择目标账号。'
        return
      }
      const selfMember = page.value?.members.find(m => m.account_id === selectedAccountId.value && m.is_self)
      const changedSelf = Boolean(selfMember && selfMember.role !== selectedRole.value)
      await grantMember(reqScope, selectedAccountId.value, selectedRole.value)
      if (isStale()) return
      const picked = candidates.value.find(c => c.account_id === selectedAccountId.value)
      notice.value = `已将 ${picked?.username ?? selectedAccountId.value} 授权为「${roles[selectedRole.value]}」。`
      modal.value = undefined
      await loadMembers()
      if (!isStale() && changedSelf) emit('refresh')
    } else if (modal.value.kind === 'edit') {
      const target = modal.value.member
      await grantMember(reqScope, target.account_id, selectedRole.value)
      if (isStale()) return
      notice.value = `已将 ${target.username} 的角色调整为「${roles[selectedRole.value]}」。`
      const changedSelf = target.is_self && selectedRole.value !== target.role
      modal.value = undefined
      await loadMembers()
      if (!isStale() && changedSelf) emit('refresh')
    } else if (modal.value.kind === 'revoke') {
      const target = modal.value.member
      await revokeMember(reqScope, target.account_id)
      if (isStale()) return
      notice.value = `已撤销 ${target.username} 在当前环境的访问权限。`
      const revokedSelf = target.is_self
      modal.value = undefined
      if (revokedSelf) {
        emit('refresh')
      } else {
        await loadMembers()
      }
    } else if (modal.value.kind === 'create_token') {
      const name = tokenName.value.trim()
      if (!name) {
        modalError.value = '请填写服务令牌名称。'
        return
      }
      const days = Math.trunc(Number(tokenExpiresDays.value))
      if (!Number.isFinite(days) || days < 1 || days > 365) {
        modalError.value = '有效期须为 1～365 天之间的整数。'
        return
      }
      const created = await createServiceToken(reqScope, {
        name,
        profile: tokenProfile.value,
        expires_in_days: days,
      })
      // 若请求在途期间组件卸载或作用域切换，立即丢弃明文响应，防止跨作用域泄露或卸载后滞留
      if (isStale()) return
      tokenCopied.value = false
      modal.value = { kind: 'reveal_token', created }
      notice.value = `已签发 CI 服务令牌「${created.name}」（前缀 ${created.token_prefix}…）。`
      // 先释放 busy 再异步刷新令牌表，保证用户可随时关闭一次性明文弹窗
      busy.value = false
      void loadTokens()
      return
    } else if (modal.value.kind === 'revoke_token') {
      const target = modal.value.token
      await revokeServiceToken(reqScope, target.token_id)
      if (isStale()) return
      notice.value = `已立即吊销 CI 服务令牌「${target.name}」（${target.token_prefix}…）。`
      modal.value = undefined
      await loadTokens()
    }
  } catch (e) {
    if (!isStale()) modalError.value = message(e)
  } finally {
    if (!isStale()) busy.value = false
  }
}

watch(
  () => [props.scope.project_id, props.scope.environment] as const,
  () => {
    tokenSeq++
    auditSeq++
    searchSeq++
    submitSeq++
    busy.value = false
    modal.value = undefined
    modalError.value = ''
    notice.value = ''
    tokensPage.value = undefined
    tokensError.value = ''
    audits.value = []
    auditCursor.value = null
    auditHasMore.value = false
    tokenCopied.value = false
    loadMembers()
  },
)

onMounted(loadMembers)
onUnmounted(() => {
  disposed = true
  seq++
  auditSeq++
  tokenSeq++
  searchSeq++
  submitSeq++
  modal.value = undefined
})
</script>

<template>
  <div class="members-root">
    <section class="panel members-cap-card" aria-label="当前角色权限说明">
      <header class="members-head">
        <div class="members-title">
          <Shield :size="17" />
          <h2>当前权限边界</h2>
          <span class="role-pill">{{ roles[scope.role] }}</span>
          <span class="badge info">{{ scope.environment }}</span>
        </div>
      </header>
      <div class="cap-grid">
        <div>
          <span class="cap-label">当前可执行</span>
          <ul>
            <li v-for="item in caps.allowed" :key="item">{{ item }}</li>
          </ul>
        </div>
        <div>
          <span class="cap-label">角色限制</span>
          <ul>
            <li v-for="item in caps.restricted" :key="item" class="muted">{{ item }}</li>
          </ul>
        </div>
      </div>
    </section>

    <p v-if="error" role="alert">{{ error }}</p>
    <p v-if="notice" class="notice" role="status">{{ notice }}</p>

    <section class="panel versions" aria-label="项目环境成员">
      <header>
        <h2>
          <Users :size="17" />
          环境成员
          <span v-if="page" class="count">{{ page.members.length }}</span>
        </h2>
        <div class="members-toolbar">
          <ElButton size="small" :loading="loading" @click="loadMembers">
            <RefreshCw :size="14" />刷新
          </ElButton>
          <ElButton v-if="page?.can_manage" type="primary" @click="openAdd">
            <Plus :size="16" />添加 / 授权成员
          </ElButton>
        </div>
      </header>

      <p v-if="!page && loading" class="empty" role="status">正在读取成员列表…</p>
      <table v-else-if="page?.members.length" aria-label="成员列表">
        <thead>
          <tr>
            <th>成员</th>
            <th>账号 ID</th>
            <th>角色</th>
            <th v-if="page.can_manage">操作</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="m in page.members" :key="m.account_id">
            <td>
              <strong>{{ m.username }}</strong>
              <span v-if="m.is_self" class="badge info" style="margin-left: 8px">当前账号</span>
            </td>
            <td><code class="mono">{{ m.account_id }}</code></td>
            <td><span class="role-pill">{{ roles[m.role] }}</span></td>
            <td v-if="page.can_manage">
              <div class="actions">
                <button type="button" @click="openEdit(m)">
                  <UserCog :size="14" />变更角色
                </button>
                <button
                  type="button"
                  class="danger-btn"
                  :disabled="m.role === 'admin' && adminCount <= 1"
                  :title="m.role === 'admin' && adminCount <= 1 ? '不能撤销最后一位管理员' : '撤销当前环境访问权限'"
                  @click="openRevoke(m)"
                >
                  <Trash2 :size="14" />撤权
                </button>
              </div>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">当前环境暂无成员</p>
    </section>

    <section v-if="page?.can_manage" class="panel versions" aria-label="CI/CD 服务令牌">
      <header>
        <h2>
          <KeyRound :size="17" />
          CI/CD 服务令牌
          <span v-if="tokensPage" class="count">
            {{ tokensPage.active_count }} / {{ tokensPage.max_active_tokens }}
          </span>
        </h2>
        <div class="members-toolbar">
          <ElButton size="small" :loading="tokensLoading" @click="loadTokens">
            <RefreshCw :size="14" />刷新令牌
          </ElButton>
          <ElButton
            type="primary"
            :disabled="Boolean(tokensPage && tokensPage.active_count >= tokensPage.max_active_tokens)"
            @click="openCreateToken"
          >
            <Plus :size="16" />签发令牌
          </ElButton>
        </div>
      </header>
      <p class="token-hint muted">
        服务令牌严格绑定当前项目与环境（<code>{{ scope.project_id }} / {{ scope.environment }}</code>），仅用于 CI 制品发布或只读观测，默认不授予默认版本激活（<code>deployment.activate</code>）权限。
      </p>
      <p v-if="tokensError" role="alert">{{ tokensError }}</p>
      <div v-if="tokensPage?.items.length" class="table-scroll">
        <table class="token-table" aria-label="服务令牌列表">
          <thead>
            <tr>
              <th>名称与前缀</th>
              <th>权限档案</th>
              <th>状态</th>
              <th>过期时间（UTC）</th>
              <th>最近使用（UTC）</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="tok in tokensPage.items" :key="tok.token_id">
              <td>
                <strong>{{ tok.name }}</strong>
                <div class="sub"><code class="mono">{{ tok.token_prefix }}…</code> · {{ tok.created_by_username ?? tok.created_by ?? '—' }}</div>
              </td>
              <td><span class="badge info">{{ tokenProfileLabels[tok.profile] ?? tok.profile }}</span></td>
              <td>
                <span class="status" :class="{ ready: tok.status === 'active' }">
                  {{ tokenStatusLabels[tok.status] }}
                </span>
              </td>
              <td><span class="mono">{{ utc(tok.expires_at) }}</span></td>
              <td><span class="mono">{{ tok.last_used_at ? utc(tok.last_used_at) : '未使用' }}</span></td>
              <td>
                <div class="actions">
                  <button
                    type="button"
                    class="danger-btn"
                    :disabled="tok.status !== 'active'"
                    @click="openRevokeToken(tok)"
                  >
                    <Trash2 :size="14" />吊销
                  </button>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
      <p v-else class="empty">{{ tokensLoading ? '正在读取服务令牌…' : '当前环境尚未签发 CI 服务令牌' }}</p>
    </section>

    <section v-if="page?.can_manage" class="panel versions" style="margin-top: 18px" aria-label="权限变更记录">
      <header>
        <h2>权限变更审计</h2>
        <ElButton size="small" :loading="auditsLoading" @click="loadAudits(true)">
          <RefreshCw :size="14" />刷新审计
        </ElButton>
      </header>
      <p v-if="auditsError" role="alert">{{ auditsError }}</p>
      <table v-if="audits.length" aria-label="权限变更审计">
        <thead>
          <tr>
            <th>时间（UTC）</th>
            <th>操作</th>
            <th>操作人</th>
            <th>目标成员</th>
            <th>角色变更</th>
            <th>结果</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="item in audits" :key="item.id">
            <td><span class="mono">{{ utc(item.created_at) }}</span></td>
            <td>{{ actionLabels[item.action] ?? item.action }}</td>
            <td>{{ item.actor_username ?? item.actor_id ?? '系统 / CLI' }}</td>
            <td>{{ item.target_username ?? item.target_id ?? '—' }}</td>
            <td>
              {{ item.previous_role ? roles[item.previous_role] : '无' }}
              →
              {{ item.new_role ? roles[item.new_role] : '无' }}
            </td>
            <td>
              <span class="status" :class="{ ready: item.decision === 'ALLOW' }">
                {{ item.decision === 'ALLOW' ? item.result : `拒绝 (${item.reason})` }}
              </span>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">{{ auditsLoading ? '正在读取权限审计…' : '暂无权限变更记录' }}</p>
      <div v-if="auditHasMore" style="margin-top: 12px; display: flex; justify-content: flex-end">
        <ElButton size="small" :loading="auditsLoading" @click="loadAudits(false)">加载更多</ElButton>
      </div>
    </section>

    <ActionDialog
      v-if="modal?.kind === 'add'"
      title="添加或更新环境成员"
      :scope="`${scope.project_id} / ${scope.environment}`"
      consequence="授权立即生效；若目标账号已在当前环境拥有角色，本次操作将覆盖为所选新角色。平台开户请使用运维 CLI：flask create-account。"
      width="540px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <form class="member-search-row" @submit.prevent="runSearch">
        <ElInput
          v-model="searchQuery"
          aria-label="按用户名前缀检索"
          placeholder="输入至少 2 位用户名前缀，如 dev_"
          :prefix-icon="Search"
          :disabled="busy || searching"
        />
        <ElButton :loading="searching" :disabled="busy" native-type="submit">检索账号</ElButton>
      </form>

      <label v-if="candidates.length" style="margin-top: 14px">
        匹配账号
        <select v-model="selectedAccountId" :disabled="busy">
          <option v-for="c in candidates" :key="c.account_id" :value="c.account_id">
            {{ c.username }}（{{ c.account_id.slice(0, 12) }}）{{ c.current_role ? ` · 当前：${roles[c.current_role]}` : '' }}
          </option>
        </select>
      </label>

      <label style="margin-top: 14px">
        授予角色
        <select v-model="selectedRole" :disabled="busy">
          <option v-for="r in roleList" :key="r" :value="r">{{ roles[r] }}（{{ r }}）</option>
        </select>
      </label>

      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton type="primary" :disabled="!selectedAccountId" :loading="busy" @click="submitModal">
          确认授权
        </ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal?.kind === 'edit'"
      title="变更成员角色"
      :scope="`${scope.project_id} / ${scope.environment}`"
      :identifier="`${modal.member.username} · ${modal.member.account_id}`"
      :consequence="
        modal.member.is_self && selectedRole !== 'admin'
          ? '注意：你正在降级自己的管理员角色，变更后将立即失去当前环境的成员管理权限。'
          : '角色变更提交后对后续所有 API 请求立即生效。'
      "
      :tone="modal.member.is_self && selectedRole !== 'admin' ? 'warning' : 'info'"
      width="480px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <label style="margin-top: 0">
        新角色（当前：{{ roles[modal.member.role] }}）
        <select v-model="selectedRole" :disabled="busy">
          <option v-for="r in roleList" :key="r" :value="r">{{ roles[r] }}（{{ r }}）</option>
        </select>
      </label>
      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton
          type="primary"
          :disabled="selectedRole === modal.member.role"
          :loading="busy"
          @click="submitModal"
        >
          保存变更
        </ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal?.kind === 'revoke'"
      title="撤销环境访问权限"
      :scope="`${scope.project_id} / ${scope.environment}`"
      :identifier="`${modal.member.username} · 当前角色：${roles[modal.member.role]}`"
      :consequence="
        modal.member.is_self
          ? '你正在撤销自己的访问权限，确认后将立即退出当前项目环境视图。系统禁止撤销最后一位管理员。'
          : '撤销后该成员将立即失去当前项目环境的访问权（已受理的历史运行与审计记录不受影响）。'
      "
      tone="danger"
      width="480px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton type="danger" :loading="busy" @click="submitModal">确认撤权</ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal?.kind === 'create_token'"
      title="签发 CI/CD 服务令牌"
      :scope="`${scope.project_id} / ${scope.environment}`"
      consequence="明文令牌仅在签发成功后展示一次，服务端仅保存 SHA-256 哈希；任何 CI 令牌均不允许执行默认版本激活（deployment.activate）。"
      width="520px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <label style="margin-top: 0">
        令牌名称
        <ElInput
          v-model="tokenName"
          aria-label="令牌名称"
          placeholder="如 github-actions-prod-publish"
          maxlength="64"
          :disabled="busy"
        />
      </label>
      <label style="margin-top: 14px">
        权限档案
        <select v-model="tokenProfile" :disabled="busy">
          <option value="release_publisher">CI 制品发布（release_publisher）</option>
          <option value="readonly_ci">只读观测（readonly_ci）</option>
        </select>
      </label>
      <p v-if="selectedProfileDesc" class="muted token-profile-desc">{{ selectedProfileDesc }}</p>
      <label style="margin-top: 14px">
        有效期（1～365 天）
        <input
          v-model.number="tokenExpiresDays"
          type="number"
          min="1"
          max="365"
          step="1"
          :disabled="busy"
        />
      </label>
      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton type="primary" :loading="busy" @click="submitModal">确认签发</ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal?.kind === 'reveal_token'"
      title="请立即保存新签发的服务令牌"
      :scope="`${modal.created.project_id} / ${modal.created.environment}`"
      :identifier="`${modal.created.name} · ${tokenProfileLabels[modal.created.profile]}`"
      consequence="此明文令牌仅在此弹窗展示一次，关闭后无法再次查看；若不慎泄露请立即吊销并重新签发。"
      tone="warning"
      width="560px"
      :error="modalError"
      @close="closeModal"
    >
      <div class="token-reveal-box">
        <code class="token-secret">{{ modal.created.token }}</code>
        <ElButton size="small" @click="copyCreatedToken(modal.created.token)">
          <Copy :size="14" />{{ tokenCopied ? '已复制' : '复制令牌' }}
        </ElButton>
      </div>
      <p class="muted token-profile-desc">
        在 CI 请求头中以 <code>Authorization: Bearer &lt;token&gt;</code> 使用，过期时间（UTC）：
        <code>{{ utc(modal.created.expires_at) }}</code>
      </p>
      <template #footer>
        <ElButton type="primary" @click="closeModal">我已妥善保存，关闭</ElButton>
      </template>
    </ActionDialog>

    <ActionDialog
      v-if="modal?.kind === 'revoke_token'"
      title="吊销 CI/CD 服务令牌"
      :scope="`${scope.project_id} / ${scope.environment}`"
      :identifier="`${modal.token.name} · ${modal.token.token_prefix}…`"
      consequence="吊销后该令牌将立即失效，所有后续使用该令牌的 CI 请求将返回 401；历史审计记录保留可追溯。"
      tone="danger"
      width="480px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton type="danger" :loading="busy" @click="submitModal">确认吊销</ElButton>
      </template>
    </ActionDialog>
  </div>
</template>

<style scoped>
.members-root { display: grid; gap: 18px; }
.members-cap-card { padding: 18px 20px; }
.members-head { margin-bottom: 12px; }
.members-title { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.members-title h2 { margin: 0; font-size: 16px; }
.cap-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
  padding: 12px 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}
.cap-label { display: block; font-size: 12px; font-weight: 600; color: var(--text-muted); margin-bottom: 6px; }
.cap-grid ul { margin: 0; padding-left: 18px; display: grid; gap: 5px; font-size: 13px; color: var(--text-primary); }
.cap-grid li.muted { color: var(--text-muted); }
.members-toolbar { display: flex; align-items: center; gap: 8px; }
.member-search-row { display: flex; gap: 8px; align-items: center; }
.actions button { display: inline-flex; align-items: center; gap: 5px; }
.danger-btn:not(:disabled) { color: var(--status-danger); }
.token-hint { margin: 0 0 12px; font-size: 12.5px; line-height: 1.5; }
.token-profile-desc { margin: 8px 0 0; font-size: 12.5px; line-height: 1.5; }
.table-scroll { overflow-x: auto; max-width: 100%; }
.token-table {
  width: 100%;
  min-width: 780px;
  table-layout: auto;
}
.token-table th:first-child,
.token-table th:last-child {
  width: auto;
}
.token-table th,
.token-table td {
  white-space: nowrap;
}
.token-table td:first-child {
  white-space: normal;
  min-width: 190px;
}
.token-reveal-box {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 10px 12px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}
.token-secret {
  word-break: break-all;
  font-size: 12.5px;
  user-select: all;
}
@media (max-width: 760px) {
  .cap-grid { grid-template-columns: 1fr; }
  .token-reveal-box { flex-direction: column; align-items: stretch; }
}
@media (max-width: 660px) {
  table.token-table { display: table; }
  table.token-table thead { display: table-header-group; }
  table.token-table tbody { display: table-row-group; }
  table.token-table tr { display: table-row; }
  table.token-table th,
  table.token-table td {
    display: table-cell;
    padding: 9px 10px;
    border-bottom: 1px solid var(--border-subtle);
  }
}
</style>
