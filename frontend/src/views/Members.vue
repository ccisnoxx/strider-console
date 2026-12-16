<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { Plus, RefreshCw, Search, Shield, Trash2, UserCog, Users } from 'lucide-vue-next'
import { message, roles, type Detail } from '../api'
import {
  grantMember,
  listMemberAudits,
  listMembers,
  revokeMember,
  roleCapabilities,
  roleList,
  searchAccounts,
  type AccountCandidate,
  type MemberAuditItem,
  type MemberItem,
  type MembersPage,
  type RoleKey,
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

type ModalState =
  | { kind: 'add' }
  | { kind: 'edit'; member: MemberItem }
  | { kind: 'revoke'; member: MemberItem }

const modal = ref<ModalState>()
const busy = ref(false)
const modalError = ref('')

const searchQuery = ref('')
const searching = ref(false)
const candidates = ref<AccountCandidate[]>([])
const selectedAccountId = ref('')
const selectedRole = ref<RoleKey>('viewer')

let disposed = false
let seq = 0
let auditSeq = 0
let searchSeq = 0

const adminCount = computed(() => (page.value?.members ?? []).filter(m => m.role === 'admin').length)
const actionLabels: Record<string, string> = {
  'member.grant': '授权 / 变更',
  'member.revoke': '撤销权限',
  'member.bootstrap': 'CLI 初始化',
}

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
      await loadAudits(true)
    } else {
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

function closeModal() {
  if (busy.value) return
  searchSeq++
  searching.value = false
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
      await grantMember(scopeTarget.value, selectedAccountId.value, selectedRole.value)
      const picked = candidates.value.find(c => c.account_id === selectedAccountId.value)
      notice.value = `已将 ${picked?.username ?? selectedAccountId.value} 授权为「${roles[selectedRole.value]}」。`
      modal.value = undefined
      await loadMembers()
      if (changedSelf) emit('refresh')
    } else if (modal.value.kind === 'edit') {
      const target = modal.value.member
      await grantMember(scopeTarget.value, target.account_id, selectedRole.value)
      notice.value = `已将 ${target.username} 的角色调整为「${roles[selectedRole.value]}」。`
      const changedSelf = target.is_self && selectedRole.value !== target.role
      modal.value = undefined
      await loadMembers()
      if (changedSelf) emit('refresh')
    } else {
      const target = modal.value.member
      await revokeMember(scopeTarget.value, target.account_id)
      notice.value = `已撤销 ${target.username} 在当前环境的访问权限。`
      const revokedSelf = target.is_self
      modal.value = undefined
      if (revokedSelf) {
        emit('refresh')
      } else {
        await loadMembers()
      }
    }
  } catch (e) {
    modalError.value = message(e)
  } finally {
    busy.value = false
  }
}

onMounted(loadMembers)
onUnmounted(() => {
  disposed = true
  seq++
  auditSeq++
  searchSeq++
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
@media (max-width: 760px) {
  .cap-grid { grid-template-columns: 1fr; }
}
</style>
