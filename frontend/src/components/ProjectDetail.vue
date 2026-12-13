<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import {
  Activity, BookMarked, Box, CalendarDays, ChevronDown, GitBranch, Layers, Plus, RefreshCw, Server,
} from 'lucide-vue-next'
import { detail, message, roles, type Detail, type Project } from '../api'
import VersionDialog from './VersionDialog.vue'
import Jobs from '../views/Jobs.vue'
import Runs from '../views/Runs.vue'

const props = defineProps<{ project: Project; environment: string }>()
const emit = defineEmits<{ refresh: []; 'update:environment': [value: string] }>()
const section = defineModel<'versions' | 'jobs' | 'runs'>('section', { required: true })
const linkedRun = ref<string>()

function showRun(id: string) {
  linkedRun.value = id
  section.value = 'runs'
}
const scope = ref<Detail>()
const current = computed(() => scope.value?.deployments.find(
  row => row.deployment_id === scope.value?.default_deployment_id,
))
const dialog = ref<{ id?: string; confirm?: boolean }>()
const errorText = ref('')
const notice = ref('')
let timer: number
let sequence = 0

// 弹窗保留操作者核对过的修订；迟到的轮询不能重置弹窗或覆盖切换结果。
async function load() {
  window.clearTimeout(timer)
  const request = ++sequence
  try {
    const result = await detail(props.project.project_id, props.environment)
    if (request !== sequence) return
    scope.value = result
    if (section.value === 'versions' && result.deployments.length) timer = window.setTimeout(load, 10000)
  } catch (error) {
    if (request !== sequence) return
    scope.value = undefined
    errorText.value = message(error)
  }
}

function open(id?: string, confirm = false) {
  window.clearTimeout(timer)
  sequence++
  notice.value = ''
  dialog.value = { id, confirm }
}

function close(result = '') {
  dialog.value = undefined
  notice.value = result
  load()
}

watch(section, active => {
  sequence++
  window.clearTimeout(timer)
  notice.value = ''
  if (active !== 'runs') linkedRun.value = undefined
  if (active === 'versions') load()
})
onMounted(load)
onUnmounted(() => {
  sequence++
  window.clearTimeout(timer)
})
</script>

<template>
  <section class="detail">
    <header class="project-heading">
      <div>
        <h1>{{ project.project_id }}</h1>
        <span v-if="scope?.repository" class="repository"><BookMarked :size="19" />{{ scope.repository }}</span>
      </div>
      <div class="toolbar">
        <label class="environment">
          环境
          <select aria-label="环境" :value="environment"
            @change="emit('update:environment', ($event.target as HTMLSelectElement).value)">
            <option v-for="env in project.environments" :key="env">{{ env }}</option>
          </select>
          <ChevronDown :size="16" />
        </label>
        <span v-if="scope">{{ roles[scope.role] }}</span>
        <ElButton aria-label="刷新项目" title="刷新项目" @click="emit('refresh')"><RefreshCw :size="19" /></ElButton>
      </div>
    </header>
    <p v-if="errorText" role="alert">{{ errorText }}</p>
    <p v-else-if="!scope" role="status">正在读取部署…</p>
    <nav v-if="scope" class="project-tabs" aria-label="项目功能">
      <button :aria-pressed="section === 'versions'" @click="section = 'versions'"><Layers :size="20" />版本</button>
      <button :aria-pressed="section === 'jobs'" @click="section = 'jobs'"><CalendarDays :size="20" />作业</button>
      <button :aria-pressed="section === 'runs'" @click="section = 'runs'"><Activity :size="20" />运行</button>
    </nav>
    <Runs v-if="scope && section === 'runs'" :project-id="project.project_id" :environment="environment"
      :initial="linkedRun" :role="scope.role" />
    <Jobs v-else-if="scope && section === 'jobs'" :project-id="project.project_id" :environment="environment"
      @role="scope.role = $event" @run="showRun" />
    <template v-else-if="scope">
      <section class="version" aria-label="当前默认版本">
        <div class="version-title">
          <Layers :size="21" />当前默认版本<span>修订 {{ scope.default_revision }}</span>
        </div>
        <div class="release">
          <strong>{{ current?.release_id ?? '尚未设置' }}</strong>
          <span v-if="current" class="status" :class="{ ready: current.ready }">
            {{ current.ready ? '已就绪' : '未就绪' }}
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
          <h2>部署版本</h2>
          <ElButton v-if="scope.can_publish" type="primary" @click="open()">
            <Plus :size="18" />登记制品
          </ElButton>
        </header>
        <table v-if="scope.deployments.length" aria-label="部署版本">
          <thead>
            <tr><th>发布版</th><th>部署</th><th>就绪状态</th><th>操作</th></tr>
          </thead>
          <tbody>
            <tr v-for="row in scope.deployments" :key="row.deployment_id">
              <td>
                <div class="build">
                  <Box :size="21" />
                  <div>
                    <b>{{ row.release_id }}</b>
                    <span v-if="row === current" class="tag">默认</span>
                    <code :title="row.git_sha"><GitBranch :size="15" />{{ row.git_sha.slice(0, 7) }}</code>
                    <code :title="row.image_digest">{{ row.image_digest.slice(0, 17) }}</code>
                  </div>
                </div>
              </td>
              <td><span class="mobile">部署 </span>{{ row.deployment_id }}</td>
              <td>
                <span class="status" :class="{ ready: row.ready }">{{ row.ready ? '已就绪' : '未就绪' }}</span>
              </td>
              <td>
                <div class="actions">
                  <button @click="open(row.deployment_id)">检查</button>
                  <button v-if="scope.can_publish && row !== current" :disabled="!row.ready"
                    :title="row.ready ? undefined : '请先检查部署就绪状态'"
                    @click="open(row.deployment_id, true)">设为默认</button>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
        <div v-else class="empty"><Box :size="30" /><p>此环境暂无部署版本</p></div>
      </section>
      <VersionDialog v-if="dialog" :scope="scope" :initial="dialog" @close="close" />
    </template>
  </section>
</template>
