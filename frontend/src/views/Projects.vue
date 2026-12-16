<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { list, message, type Project } from '../api'
import { runDetail } from '../api/runs'
import AppShell, { type WorkspaceSection } from '../components/shared/AppShell.vue'
import ProjectDetail from '../components/ProjectDetail.vue'

defineProps<{ userName: string; logoutError?: string }>()
defineEmits<{ logout: [] }>()

function parseRunPath(): string | undefined {
  const match = window.location.pathname.match(/^\/runs\/([A-Za-z0-9_.-]{1,128})\/?$/)
  return match ? decodeURIComponent(match[1]) : undefined
}

const projects = ref<Project[]>([])
const selected = ref<Project>()
const environment = ref('')
const section = ref<WorkspaceSection>('overview')
const deepLinkRunId = ref<string | undefined>(parseRunPath())
const deepLinkError = ref('')
const loading = ref(false)
const errorText = ref('')

function onEnvironmentChange(env: string) {
  environment.value = env
  deepLinkRunId.value = undefined
  if (window.location.pathname.startsWith('/runs/')) {
    window.history.replaceState(null, '', '/')
  }
}

function choose(project: Project, force = false) {
  if (!force && selected.value?.project_id === project.project_id) return
  deepLinkRunId.value = undefined
  deepLinkError.value = ''
  selected.value = project
  environment.value = project.environments[0] ?? ''
  if (window.location.pathname.startsWith('/runs/')) {
    window.history.replaceState(null, '', '/')
  }
}

async function resolveDeepLink(runId: string) {
  deepLinkError.value = ''
  try {
    const detail = await runDetail(runId)
    const targetProject = projects.value.find(
      p => p.project_id === detail.project_id && p.environments.includes(detail.environment),
    )
    if (!targetProject) {
      deepLinkError.value = `无法在当前授权项目中定位运行 ${runId}。`
      deepLinkRunId.value = undefined
      window.history.replaceState(null, '', '/')
      return false
    }
    selected.value = targetProject
    environment.value = detail.environment
    section.value = 'runs'
    deepLinkRunId.value = detail.crawl_run_id
    return true
  } catch (error) {
    deepLinkError.value = `无法直达运行 ${runId}：${message(error)}`
    deepLinkRunId.value = undefined
    window.history.replaceState(null, '', '/')
    return false
  }
}

async function refresh() {
  if (loading.value) return
  loading.value = true
  errorText.value = ''
  try {
    projects.value = (await list()).projects
    const pendingRun = deepLinkRunId.value
    if (pendingRun && projects.value.length) {
      const matched = await resolveDeepLink(pendingRun)
      if (matched) return
    }
    const active = projects.value.find(p => p.project_id === selected.value?.project_id)
    if (active?.environments.includes(environment.value)) selected.value = active
    else if (projects.value.length) choose(active ?? projects.value[0], true)
    else selected.value = undefined
  } catch (error) {
    errorText.value = message(error)
    projects.value = []
    selected.value = undefined
  } finally {
    loading.value = false
  }
}

onMounted(refresh)
</script>

<template>
  <AppShell
    :projects="projects"
    :selected-project-id="selected?.project_id"
    :environment="environment"
    :section="section"
    :loading="loading"
    :user-name="userName"
    :logout-error="logoutError"
    @select-project="choose"
    @update:section="section = $event"
    @logout="$emit('logout')"
  >
    <p v-if="deepLinkError" role="alert" style="margin-bottom: 14px">{{ deepLinkError }}</p>
    <p v-if="loading && !selected" class="panel empty" role="status">正在读取项目…</p>
    <ProjectDetail
      v-else-if="selected"
      :environment="environment"
      v-model:section="section"
      :key="selected.project_id + ':' + environment"
      :project="selected"
      :initial-run="deepLinkRunId"
      @update:environment="onEnvironmentChange"
      @clear-initial-run="deepLinkRunId = undefined"
      @refresh="refresh"
    />
    <section v-else class="panel empty">
      <p v-if="errorText" role="alert">{{ errorText }}</p>
      <p v-else>暂无可访问的项目，请联系项目管理员授权。</p>
      <ElButton type="primary" style="margin-top: 12px" @click="refresh">刷新项目</ElButton>
    </section>
  </AppShell>
</template>
