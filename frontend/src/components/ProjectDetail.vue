<script setup lang="ts">
import { computed, defineAsyncComponent, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import {
  BookMarked, Box, ChevronDown, GitBranch, Layers, Plus, RefreshCw, RotateCcw, Server,
} from 'lucide-vue-next'
import { detail, message, reason, roles, type Detail, type Project } from '../api'
import type { WorkspaceSection } from './shared/AppShell.vue'
import Overview from '../views/Overview.vue'

const VersionDialog = defineAsyncComponent(() => import('./VersionDialog.vue'))
const Jobs = defineAsyncComponent(() => import('../views/Jobs.vue'))
const Runs = defineAsyncComponent(() => import('../views/Runs.vue'))
const Monitoring = defineAsyncComponent(() => import('../views/Monitoring.vue'))
const Sessions = defineAsyncComponent(() => import('../views/Sessions.vue'))
const Governance = defineAsyncComponent(() => import('../views/Governance.vue'))
const Nodes = defineAsyncComponent(() => import('../views/Nodes.vue'))
const Members = defineAsyncComponent(() => import('../views/Members.vue'))

const props = defineProps<{ project: Project; environment: string; initialRun?: string }>()
const emit = defineEmits<{
  refresh: []
  'update:environment': [value: string]
  'clear-initial-run': []
}>()
const section = defineModel<WorkspaceSection>('section', { required: true })
const linkedRun = ref<string | undefined>(props.initialRun)
const linkedDeploymentId = ref<string>()
const linkedJobId = ref<string>()

function showRun(id: string) {
  linkedRun.value = id
  section.value = 'runs'
}

function openNodesFor(deploymentId?: string) {
  linkedDeploymentId.value = deploymentId
  section.value = 'nodes'
}

function openJob(jobId: string) {
  linkedJobId.value = jobId
  section.value = 'jobs'
}

const scope = ref<Detail>()
const current = computed(() => scope.value?.deployments.find(
  row => row.deployment_id === scope.value?.default_deployment_id,
))
const dialog = ref<{ id?: string; confirm?: boolean; rollback?: boolean }>()
const errorText = ref('')
const notice = ref('')
const scopeLoading = ref(false)
let pollTimer: number
let scopeSequence = 0

function clearPollTimer() {
  window.clearTimeout(pollTimer)
}

function scheduleVersionsPoll() {
  clearPollTimer()
  if (section.value === 'versions' && scope.value?.deployments.length && !dialog.value) {
    pollTimer = window.setTimeout(() => {
      loadScope()
    }, 10000)
  }
}

// 公共项目作用域加载与页面专属轮询分离：项目/环境未变时切页不会取消在途 scope 请求，
// 弹窗期间暂停 versions 轮询，防止迟到响应重置弹窗或覆盖切换结果。
async function loadScope() {
  clearPollTimer()
  const request = ++scopeSequence
  const targetProject = props.project.project_id
  const targetEnv = props.environment
  scopeLoading.value = true
  errorText.value = ''
  try {
    const result = await detail(targetProject, targetEnv)
    if (request !== scopeSequence) return
    scope.value = result
    scheduleVersionsPoll()
  } catch (error) {
    if (request !== scopeSequence) return
    scope.value = undefined
    errorText.value = message(error)
  } finally {
    if (request === scopeSequence) scopeLoading.value = false
  }
}

function open(id?: string, confirm = false, rollback = false) {
  clearPollTimer()
  notice.value = ''
  dialog.value = { id, confirm, rollback }
}

function close(result = '') {
  dialog.value = undefined
  notice.value = result
  loadScope()
}

function onMembersRefresh() {
  loadScope()
  emit('refresh')
}

watch(
  () => [props.project.project_id, props.environment] as const,
  () => {
    scope.value = undefined
    loadScope()
  },
)

watch(
  () => props.initialRun,
  value => {
    if (value) {
      linkedRun.value = value
      section.value = 'runs'
    }
  },
)

watch(section, active => {
  clearPollTimer()
  notice.value = ''
  if (active !== 'runs') {
    linkedRun.value = undefined
    emit('clear-initial-run')
    if (window.location.pathname.startsWith('/runs/')) {
      window.history.replaceState(null, '', '/')
    }
  }
  if (active !== 'jobs') {
    linkedJobId.value = undefined
  }
  if (!scope.value) {
    if (!scopeLoading.value) loadScope()
    return
  }
  if (active === 'versions' || active === 'overview') {
    if (!scopeLoading.value) loadScope()
  }
})

onMounted(() => {
  if (props.initialRun) emit('clear-initial-run')
  loadScope()
})
onUnmounted(() => {
  scopeSequence++
  clearPollTimer()
})
</script>

<template>
  <section class="detail">
    <header class="project-heading">
      <div class="project-heading-main">
        <h1>{{ project.project_id }}</h1>
        <span v-if="scope?.repository" class="repository">
          <BookMarked :size="15" />{{ scope.repository }}
        </span>
      </div>
      <div class="toolbar">
        <label class="environment">
          环境
          <select
            aria-label="环境"
            :value="environment"
            @change="emit('update:environment', ($event.target as HTMLSelectElement).value)"
          >
            <option v-for="env in project.environments" :key="env">{{ env }}</option>
          </select>
          <ChevronDown :size="14" />
        </label>
        <span v-if="scope" class="role-pill">{{ roles[scope.role] }}</span>
        <ElButton aria-label="刷新项目" title="刷新项目" @click="emit('refresh')">
          <RefreshCw :size="15" />
        </ElButton>
      </div>
    </header>

    <p v-if="errorText" role="alert">{{ errorText }}</p>
    <p v-else-if="!scope" class="panel empty" role="status">正在读取项目环境…</p>

    <Overview
      v-else-if="section === 'overview'"
      :scope="scope"
      @navigate="section = $event"
      @open-run="showRun"
    />

    <Runs
      v-else-if="section === 'runs'"
      :project-id="project.project_id"
      :environment="environment"
      :initial="linkedRun"
      :role="scope.role"
    />

    <Monitoring
      v-else-if="section === 'monitoring'"
      :scope="scope"
      @open-run="showRun"
      @open-jobs="section = 'jobs'"
    />

    <Sessions
      v-else-if="section === 'sessions'"
      :scope="scope"
      @open-run="showRun"
      @open-job="openJob"
    />

    <Governance
      v-else-if="section === 'governance'"
      :scope="scope"
      @open-run="showRun"
      @open-job="openJob"
      @open-sessions="section = 'sessions'"
    />

    <Jobs
      v-else-if="section === 'jobs'"
      :project-id="project.project_id"
      :environment="environment"
      :initial-job-id="linkedJobId"
      @role="scope.role = $event"
      @run="showRun"
    />

    <Nodes
      v-else-if="section === 'nodes'"
      :scope="scope"
      :initial-deployment-id="linkedDeploymentId"
      @open-run="showRun"
    />

    <Members
      v-else-if="section === 'members'"
      :scope="scope"
      @refresh="onMembersRefresh"
    />

    <template v-else>
      <section class="version" aria-label="当前默认版本">
        <div class="version-title">
          <Layers :size="16" />当前默认版本<span>修订 #{{ scope.default_revision }}</span>
        </div>
        <div class="release">
          <strong>{{ current?.release_id ?? '尚未设置' }}</strong>
          <span v-if="current" class="status" :class="{ ready: current.ready }">
            {{ current.ready ? '已就绪' : '未就绪' }}
          </span>
          <ElButton
            v-if="scope.can_publish && current && scope.rollback_candidate"
            size="small"
            plain
            type="warning"
            :disabled="!scope.rollback_candidate.ready"
            :title="
              scope.rollback_candidate.ready
                ? `预检并${scope.rollback_candidate.source === 'previous_active' ? '回滚' : '切换'}至 ${scope.rollback_candidate.release_id}（${scope.rollback_candidate.deployment_id}）`
                : `候选版本 ${scope.rollback_candidate.deployment_id} 未就绪：${reason(scope.rollback_candidate.reason ?? 'deployment_not_ready')}`
            "
            @click="
              open(
                scope.rollback_candidate.deployment_id,
                true,
                scope.rollback_candidate.source === 'previous_active',
              )
            "
          >
            <RotateCcw :size="14" />
            <template v-if="scope.rollback_candidate.ready">
              {{ scope.rollback_candidate.source === 'previous_active' ? '回滚至上一就绪版本' : '切换至候选就绪版本' }}（{{ scope.rollback_candidate.release_id }}）
            </template>
            <template v-else>
              上一版本未就绪（{{ scope.rollback_candidate.release_id }}）
            </template>
          </ElButton>
          <span
            v-if="scope.can_publish && current && scope.rollback_candidate && !scope.rollback_candidate.ready"
            class="sub"
            style="color: var(--status-warn)"
          >
            {{ reason(scope.rollback_candidate.reason ?? 'deployment_not_ready') }}
          </span>
        </div>
        <div v-if="current" class="facts">
          <span><GitBranch />Git <code :title="current.git_sha">{{ current.git_sha.slice(0, 7) }}</code></span>
          <span><Box />Strider <code>{{ current.framework_version }}</code></span>
          <span><Server />部署 <code>{{ current.deployment_id }}</code></span>
        </div>
      </section>

      <p v-if="notice" class="notice" role="status">{{ notice }}</p>

      <section class="panel versions">
        <header>
          <h2>部署版本 <span class="count">{{ scope.deployments.length }}</span></h2>
          <ElButton v-if="scope.can_publish" type="primary" @click="open()">
            <Plus :size="16" />登记制品
          </ElButton>
        </header>
        <table v-if="scope.deployments.length" aria-label="部署版本">
          <thead>
            <tr>
              <th>发布版</th>
              <th>部署</th>
              <th>就绪状态</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in scope.deployments" :key="row.deployment_id">
              <td>
                <div class="build">
                  <Box :size="18" />
                  <div>
                    <b>{{ row.release_id }}</b>
                    <span v-if="row === current" class="tag">默认</span>
                    <code :title="row.git_sha"><GitBranch :size="13" />{{ row.git_sha.slice(0, 7) }}</code>
                    <code :title="row.image_digest">{{ row.image_digest.slice(0, 17) }}</code>
                  </div>
                </div>
              </td>
              <td><span class="mobile">部署 </span><code class="mono">{{ row.deployment_id }}</code></td>
              <td>
                <span class="status" :class="{ ready: row.ready }">
                  {{ row.ready ? '已就绪' : '未就绪' }}
                </span>
                <span v-if="!row.ready && row.reason" class="sub" style="color: var(--status-warn)">
                  {{ reason(row.reason) }}
                </span>
              </td>
              <td>
                <div class="actions">
                  <button type="button" @click="open(row.deployment_id)">检查</button>
                  <button
                    v-if="scope.can_publish && row !== current"
                    type="button"
                    :disabled="!row.ready"
                    :title="row.ready ? undefined : '请先检查部署就绪状态'"
                    @click="open(row.deployment_id, true)"
                  >
                    设为默认
                  </button>
                  <button
                    v-if="scope.role === 'operator'"
                    type="button"
                    @click="openNodesFor(row.deployment_id)"
                  >
                    节点
                  </button>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
        <div v-else class="empty">
          <Box :size="26" />
          <p>此环境暂无部署版本</p>
        </div>
      </section>

      <VersionDialog v-if="dialog" :scope="scope" :initial="dialog" @close="close" />
    </template>
  </section>
</template>
