<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { ChevronRight, Folder, Search } from 'lucide-vue-next'
import { list, message, type Project } from '../api'
import ProjectDetail from '../components/ProjectDetail.vue'

const projects = ref<Project[]>([])
const selected = ref<Project>()
const environment = ref('')
const search = ref('')
const section = ref<'versions' | 'jobs' | 'runs'>('versions')
const loading = ref(false)
const errorText = ref('')
const filtered = computed(() => projects.value.filter(p =>
  p.project_id.toLowerCase().includes(search.value.trim().toLowerCase()),
))

function choose(project: Project) {
  if (selected.value === project) return
  selected.value = project
  environment.value = project.environments[0]
}

async function refresh() {
  if (loading.value) return
  loading.value = true
  errorText.value = ''
  try {
    projects.value = (await list()).projects
    const active = projects.value.find(p => p.project_id === selected.value?.project_id)
    if (active?.environments.includes(environment.value)) selected.value = active
    else if (projects.value.length) choose(active ?? projects.value[0])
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
  <main class="workspace">
    <nav class="panel sidebar" aria-label="项目列表">
      <h2>项目列表 <span class="count">{{ projects.length }}</span></h2>
      <ElInput v-model="search" aria-label="搜索项目" placeholder="搜索项目"
        :prefix-icon="Search" clearable size="large" />
      <div class="project-list">
        <button v-for="p in filtered" :key="p.project_id" :disabled="loading"
          :aria-current="p.project_id === selected?.project_id" @click="choose(p)">
          <Folder :size="21" />{{ p.project_id }}
          <ChevronRight v-if="p.project_id === selected?.project_id" :size="18" />
        </button>
        <p v-if="projects.length && !filtered.length" class="empty">没有匹配的项目</p>
      </div>
    </nav>
    <p v-if="loading" class="empty" role="status">正在读取项目…</p>
    <ProjectDetail v-else-if="selected" v-model:environment="environment" v-model:section="section"
      :key="selected.project_id + ':' + environment" :project="selected" @refresh="refresh" />
    <section v-else class="panel empty">
      <p v-if="errorText" role="alert">{{ errorText }}</p>
      <p v-else>暂无可访问的项目，请联系项目管理员授权。</p>
      <ElButton @click="refresh">刷新项目</ElButton>
    </section>
  </main>
</template>
