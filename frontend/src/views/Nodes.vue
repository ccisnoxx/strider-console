<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { Pause, Play, Plus, RefreshCw, Server } from 'lucide-vue-next'
import { message, RequestError, roles, type Detail } from '../api'
import {
  listNodes,
  nodeStateLabels,
  operateNode,
  type ExecutionNode,
  type NodeListResponse,
  type NodeOperation,
} from '../api/nodes'
import ActionDialog from '../components/shared/ActionDialog.vue'

const props = defineProps<{ scope: Detail; initialDeploymentId?: string }>()
const emit = defineEmits<{ 'open-run': [id: string] }>()

const selectedDeploymentId = ref(
  props.initialDeploymentId ??
    props.scope.default_deployment_id ??
    props.scope.deployments[0]?.deployment_id ??
    '',
)

const data = ref<NodeListResponse>()
const localOnly = ref(false)
const loading = ref(false)
const busy = ref(false)
const error = ref('')
const notice = ref('')

const modal = ref<{ op: NodeOperation; node?: ExecutionNode }>()
const registerNodeId = ref('')
const modalError = ref('')

let sequence = 0
let timer: number
let disposed = false

const isOperator = computed(() => props.scope.role === 'operator')

const totals = computed(() => {
  const list = data.value?.nodes ?? []
  return {
    totalNodes: list.length,
    acceptingNodes: list.filter(n => n.state === 'ACCEPTING').length,
    capacity: list.reduce((sum, n) => sum + n.capacity, 0),
    used: list.reduce((sum, n) => sum + n.used, 0),
    available: list.reduce((sum, n) => sum + n.available, 0),
  }
})

function invalidate() {
  sequence++
  window.clearTimeout(timer)
}

function formatObserved(ts: number | null) {
  if (!ts) return '无有效心跳'
  return new Date(ts * 1000).toISOString().slice(0, 19).replace('T', ' ') + ' UTC'
}

function stateTone(state: ExecutionNode['state']) {
  if (state === 'ACCEPTING') return 'ok'
  if (state === 'STALE' || state === 'DRAINING') return 'warn'
  return 'neutral'
}

function groupOccupied(occupied: ExecutionNode['occupied']) {
  const byRun = new Map<string, { crawl_run_id: string; slots: number[]; generation: number }>()
  for (const occ of occupied) {
    const existing = byRun.get(occ.crawl_run_id)
    if (existing) {
      existing.slots.push(occ.slot)
      existing.generation = Math.max(existing.generation, occ.generation)
    } else {
      byRun.set(occ.crawl_run_id, {
        crawl_run_id: occ.crawl_run_id,
        slots: [occ.slot],
        generation: occ.generation,
      })
    }
  }
  return Array.from(byRun.values()).map(g => ({
    ...g,
    slots: g.slots.sort((a, b) => a - b),
  }))
}

async function load() {
  if (disposed || !isOperator.value || !selectedDeploymentId.value) return
  invalidate()
  const current = sequence
  loading.value = true
  error.value = ''
  localOnly.value = false
  try {
    const res = await listNodes(selectedDeploymentId.value)
    if (disposed || current !== sequence) return
    data.value = res
    if (!modal.value) {
      timer = window.setTimeout(load, 10000)
    }
  } catch (e) {
    if (disposed || current !== sequence) return
    data.value = undefined
    if (e instanceof RequestError && e.code === 'not_remote_deployment') {
      localOnly.value = true
    } else {
      error.value = message(e)
    }
  } finally {
    if (!disposed && current === sequence) loading.value = false
  }
}

function openModal(op: NodeOperation, node?: ExecutionNode) {
  invalidate()
  notice.value = ''
  modalError.value = ''
  registerNodeId.value = node?.node_id ?? ''
  modal.value = { op, node }
}

function closeModal() {
  if (busy.value) return
  modal.value = undefined
  modalError.value = ''
  load()
}

async function confirmAction() {
  if (!modal.value || busy.value || !selectedDeploymentId.value) return
  const targetId = modal.value.op === 'register' ? registerNodeId.value.trim() : modal.value.node?.node_id
  if (!targetId) {
    modalError.value = '请填写节点标识（node_id）。'
    return
  }
  busy.value = true
  modalError.value = ''
  try {
    const updated = await operateNode(selectedDeploymentId.value, targetId, modal.value.op)
    const opLabel =
      modal.value.op === 'register' ? '已登记' : modal.value.op === 'drain' ? '已设为停收排空' : '已恢复接收'
    notice.value = `节点 ${updated.node_id} ${opLabel}，当前状态：${nodeStateLabels[updated.state]}。`
    modal.value = undefined
    await load()
  } catch (e) {
    modalError.value = message(e)
  } finally {
    busy.value = false
  }
}

watch(
  () => props.initialDeploymentId,
  next => {
    if (next) selectedDeploymentId.value = next
  },
)
watch(selectedDeploymentId, () => {
  invalidate()
  data.value = undefined
  localOnly.value = false
  error.value = ''
  notice.value = ''
  load()
})

onMounted(load)
onUnmounted(() => {
  disposed = true
  invalidate()
})
</script>

<template>
  <section class="panel versions nodes-page" aria-label="执行节点管理">
    <header class="nodes-header">
      <div class="nodes-title-row">
        <h2>执行节点 <span v-if="data" class="count">{{ data.nodes.length }}</span></h2>
        <span v-if="data" class="badge info mono">池 {{ data.pool }}</span>
      </div>
      <div class="nodes-controls" v-if="scope.deployments.length">
        <label class="environment">
          部署
          <select v-model="selectedDeploymentId" aria-label="选择部署">
            <option v-for="dep in scope.deployments" :key="dep.deployment_id" :value="dep.deployment_id">
              {{ dep.deployment_id }}（{{ dep.release_id }}）
            </option>
          </select>
        </label>
        <ElButton v-if="isOperator" :loading="loading" @click="load"><RefreshCw :size="14" />刷新</ElButton>
        <ElButton v-if="isOperator && data" type="primary" @click="openModal('register')">
          <Plus :size="15" />登记节点
        </ElButton>
      </div>
    </header>

    <div v-if="!scope.deployments.length" class="empty">
      <Server :size="26" />
      <p>当前环境尚未登记任何部署版本。</p>
    </div>

    <p v-else-if="!isOperator" class="info-banner">
      执行节点池查询与登记/停收/恢复操作仅对项目运维者（operator）开放。当前角色：{{ roles[scope.role] }}。
    </p>

    <div v-else-if="localOnly" class="info-banner">
      部署 <code>{{ selectedDeploymentId }}</code> 当前为本地执行模式，未启用远程执行节点池。如需在远程 Docker 节点上运行，请部署并接入远程目标后在此管理节点。
    </div>

    <p v-else-if="error" role="alert">{{ error }}</p>

    <template v-else-if="data">
      <p v-if="notice" class="notice" role="status" style="margin-bottom: 14px">{{ notice }}</p>

      <div class="nodes-summary">
        <div class="nodes-stat">
          <span>节点总数 / 接收中</span>
          <strong class="mono">{{ totals.totalNodes }} / {{ totals.acceptingNodes }}</strong>
        </div>
        <div class="nodes-stat">
          <span>总槽位容量</span>
          <strong class="mono">{{ totals.capacity }}</strong>
        </div>
        <div class="nodes-stat">
          <span>平台账面已占</span>
          <strong class="mono">{{ totals.used }}</strong>
        </div>
        <div class="nodes-stat">
          <span>当前可派发槽位</span>
          <strong class="mono">{{ totals.available }}</strong>
        </div>
      </div>

      <table v-if="data.nodes.length" aria-label="执行节点列表" class="nodes-table">
        <thead>
          <tr>
            <th>节点</th>
            <th>状态与心跳</th>
            <th>槽位（已占 / 容量）</th>
            <th>占用运行</th>
            <th>操作</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="node in data.nodes" :key="node.node_id">
            <td>
              <div class="build">
                <Server :size="17" />
                <div>
                  <b class="mono">{{ node.node_id }}</b>
                  <span class="sub">{{ node.heartbeat_valid ? '心跳与能力核验一致' : '心跳过期或容量不一致' }}</span>
                  <div v-if="node.labels?.length || node.supported_profiles?.length" class="node-tags">
                    <span v-for="lbl in node.labels ?? []" :key="lbl" class="badge info mono">{{ lbl }}</span>
                    <span v-if="node.supported_profiles?.length" class="sub">
                      可承载：{{ node.supported_profiles.join(' / ') }}
                    </span>
                  </div>
                </div>
              </div>
            </td>
            <td>
              <span class="status" :data-tone="stateTone(node.state)">{{ nodeStateLabels[node.state] }}</span>
              <code class="sub">{{ formatObserved(node.observed_at) }}</code>
            </td>
            <td>
              <span class="mono">{{ node.used }} / {{ node.capacity }}</span>
              <span class="sub">可派发 {{ node.available }}</span>
            </td>
            <td>
              <div v-if="node.occupied.length" class="occupied-list">
                <button
                  v-for="grp in groupOccupied(node.occupied)"
                  :key="grp.crawl_run_id"
                  type="button"
                  class="run-link mono"
                  :title="grp.crawl_run_id"
                  @click="emit('open-run', grp.crawl_run_id)"
                >
                  槽位 {{ grp.slots.join(',') }} · {{ grp.crawl_run_id.slice(0, 10) }} (#{{ grp.generation }})
                </button>
              </div>
              <span v-else class="muted">空闲</span>
            </td>
            <td>
              <div class="actions">
                <button
                  v-if="node.state === 'ACCEPTING' || node.state === 'STALE'"
                  type="button"
                  @click="openModal('drain', node)"
                >
                  <Pause :size="13" style="margin-right: 4px; vertical-align: -2px" />停收排空
                </button>
                <button
                  v-else
                  type="button"
                  @click="openModal('resume', node)"
                >
                  <Play :size="13" style="margin-right: 4px; vertical-align: -2px" />恢复接收
                </button>
              </div>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">当前节点池尚无已登记节点。请先启动节点 Agent 并通过上方「登记节点」接入。</p>
    </template>

    <p v-else class="empty" role="status">正在读取执行节点池…</p>

    <ActionDialog
      v-if="modal"
      :title="modal.op === 'register' ? '登记执行节点' : modal.op === 'drain' ? '停收排空节点' : '恢复节点接收'"
      :scope="`${scope.project_id} / ${scope.environment} · 部署 ${selectedDeploymentId}`"
      :identifier="modal.node ? `节点 ${modal.node.node_id} · 当前占用 ${modal.node.used}/${modal.node.capacity}` : data ? `节点池 ${data.pool}` : undefined"
      :consequence="
        modal.op === 'register'
          ? '平台将校验该节点最近上报的就绪心跳与能力检查；只有与当前部署要求完全一致的节点才允许加入节点池。'
          : modal.op === 'drain'
            ? '停收后新运行将不再派发到该节点；已在途的槽位占用继续保留，直到运行完成并完成结算释放。'
            : '恢复接收前平台会重新核验节点心跳与容量是否匹配原登记值，只有通过校验后才会重新参与派发。'
      "
      :tone="modal.op === 'drain' ? 'warning' : 'info'"
      width="520px"
      :busy="busy"
      :error="modalError"
      @close="closeModal"
    >
      <label v-if="modal.op === 'register'" style="margin-top: 0">
        节点标识（node_id）
        <ElInput
          v-model="registerNodeId"
          placeholder="例如 worker-node-01"
          maxlength="128"
          :disabled="busy"
          @keyup.enter="confirmAction"
        />
      </label>

      <template #footer>
        <ElButton :disabled="busy" @click="closeModal">取消</ElButton>
        <ElButton
          :type="modal.op === 'drain' ? 'warning' : 'primary'"
          :loading="busy"
          @click="confirmAction"
        >
          {{ modal.op === 'register' ? '校验并登记' : modal.op === 'drain' ? '确认停收' : '确认恢复' }}
        </ElButton>
      </template>
    </ActionDialog>
  </section>
</template>

<style scoped>
.nodes-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}
.nodes-title-row {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}
.nodes-title-row h2 {
  display: flex;
  align-items: center;
  gap: 8px;
}
.nodes-controls {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.nodes-controls .el-button + .el-button { margin-left: 0; }

.nodes-summary {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 16px;
}
.nodes-stat {
  display: grid;
  gap: 4px;
  padding: 12px 14px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}
.nodes-stat span { font-size: 12px; color: var(--text-muted); }
.nodes-stat strong { font-size: 19px; color: var(--text-primary); }

.nodes-table th:first-child { width: 22%; }
.nodes-table th:nth-child(2) { width: 23%; }
.nodes-table th:nth-child(3) { width: 16%; }
.nodes-table th:nth-child(4) { width: 25%; }
.nodes-table th:last-child { width: 14%; }

.occupied-list {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font-size: 12.5px;
}
.node-tags {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px 6px;
  margin-top: 4px;
}

@media (max-width: 960px) {
  .nodes-summary { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}

@media (max-width: 660px) {
  .nodes-summary { grid-template-columns: 1fr 1fr; }
  .nodes-controls { width: 100%; }
  .nodes-controls .environment { flex: 1; }
  .nodes-controls .environment select { width: 100%; max-width: none; }
}
</style>
