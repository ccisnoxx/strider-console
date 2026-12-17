<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElDropdown, ElDropdownItem, ElDropdownMenu, ElInput } from 'element-plus'
import {
  Activity,
  BarChart3,
  CalendarDays,
  ChevronDown,
  ChevronRight,
  FastForward,
  Folder,
  KeyRound,
  Layers,
  LayoutDashboard,
  LogOut,
  Menu,
  Search,
  Server,
  ShieldAlert,
  Users,
  X,
} from 'lucide-vue-next'
import type { Project } from '../../api'

export type WorkspaceSection =
  | 'overview'
  | 'versions'
  | 'jobs'
  | 'runs'
  | 'monitoring'
  | 'sessions'
  | 'governance'
  | 'nodes'
  | 'members'

const props = defineProps<{
  projects: Project[]
  selectedProjectId?: string
  environment?: string
  section: WorkspaceSection
  loading?: boolean
  userName?: string
  logoutError?: string
}>()

const emit = defineEmits<{
  'select-project': [project: Project]
  'update:section': [section: WorkspaceSection]
  logout: []
}>()

const navItems: { key: WorkspaceSection; label: string; icon: typeof Layers }[] = [
  { key: 'overview', label: '工作概览', icon: LayoutDashboard },
  { key: 'versions', label: '版本与部署', icon: Layers },
  { key: 'jobs', label: '作业与计划', icon: CalendarDays },
  { key: 'runs', label: '运行中心', icon: Activity },
  { key: 'monitoring', label: '业务监控', icon: BarChart3 },
  { key: 'sessions', label: '共享会话', icon: KeyRound },
  { key: 'governance', label: '告警与审计', icon: ShieldAlert },
  { key: 'nodes', label: '执行节点', icon: Server },
  { key: 'members', label: '成员与权限', icon: Users },
]

const search = ref('')
const drawerOpen = ref(false)

const filtered = computed(() => {
  const q = search.value.trim().toLowerCase()
  return q
    ? props.projects.filter(p => p.project_id.toLowerCase().includes(q))
    : props.projects
})

function chooseProject(project: Project) {
  emit('select-project', project)
  drawerOpen.value = false
}

function chooseSection(key: WorkspaceSection) {
  emit('update:section', key)
  drawerOpen.value = false
}

function onKeydown(event: KeyboardEvent) {
  if (event.key === 'Escape' && drawerOpen.value) drawerOpen.value = false
}

watch(() => props.selectedProjectId, () => {
  drawerOpen.value = false
})

onMounted(() => window.addEventListener('keydown', onKeydown))
onUnmounted(() => window.removeEventListener('keydown', onKeydown))
</script>

<template>
  <div class="app-shell">
    <header class="shell-topbar glass-surface">
      <div class="shell-topbar-left">
        <button
          class="shell-menu-btn"
          type="button"
          aria-label="打开导航菜单"
          :aria-expanded="drawerOpen"
          @click="drawerOpen = !drawerOpen"
        >
          <X v-if="drawerOpen" :size="20" />
          <Menu v-else :size="20" />
        </button>
        <div class="shell-brand">
          <span class="shell-brand-mark"><FastForward :size="18" fill="currentColor" :stroke-width="0.8" /></span>
          <span>Strider Console</span>
        </div>
        <div v-if="selectedProjectId" class="shell-crumb">
          <span class="shell-crumb-sep">/</span>
          <span class="shell-crumb-proj">{{ selectedProjectId }}</span>
          <span v-if="environment" class="badge info">{{ environment }}</span>
        </div>
      </div>

      <ElDropdown v-if="userName" trigger="click" @command="emit('logout')">
        <button class="shell-account" type="button" aria-label="账号菜单">
          <b>{{ userName[0]?.toUpperCase() ?? '?' }}</b>
          <span>{{ userName }}</span>
          <ChevronDown :size="15" />
        </button>
        <template #dropdown>
          <ElDropdownMenu>
            <ElDropdownItem command="logout"><LogOut :size="15" />退出登录</ElDropdownItem>
          </ElDropdownMenu>
        </template>
      </ElDropdown>
    </header>

    <div v-if="logoutError" class="shell-alert-wrap">
      <p role="alert">{{ logoutError }}</p>
    </div>

    <div class="shell-body">
      <div
        v-if="drawerOpen"
        class="shell-backdrop"
        aria-hidden="true"
        @click="drawerOpen = false"
      />

      <aside class="shell-sidebar glass-surface" :class="{ open: drawerOpen }" aria-label="控制台导航">
        <div class="shell-sidebar-section" v-if="selectedProjectId">
          <div class="shell-sidebar-title">工作区</div>
          <nav class="shell-nav" aria-label="功能导航">
            <button
              v-for="item in navItems"
              :key="item.key"
              type="button"
              :aria-current="section === item.key ? 'page' : undefined"
              @click="chooseSection(item.key)"
            >
              <component :is="item.icon" :size="17" />
              <span>{{ item.label }}</span>
            </button>
          </nav>
        </div>

        <div class="shell-sidebar-section shell-projects-section">
          <div class="shell-sidebar-title">
            <span>项目列表</span>
            <span class="count">{{ projects.length }}</span>
          </div>
          <ElInput
            v-model="search"
            aria-label="搜索项目"
            placeholder="搜索项目"
            :prefix-icon="Search"
            clearable
          />
          <div class="shell-project-list" role="navigation" aria-label="项目切换">
            <button
              v-for="p in filtered"
              :key="p.project_id"
              type="button"
              :disabled="loading"
              :aria-current="p.project_id === selectedProjectId ? 'true' : undefined"
              @click="chooseProject(p)"
            >
              <Folder :size="16" />
              <span class="shell-project-name">{{ p.project_id }}</span>
              <ChevronRight v-if="p.project_id === selectedProjectId" :size="15" />
            </button>
            <p v-if="projects.length && !filtered.length" class="shell-empty-note">没有匹配的项目</p>
          </div>
        </div>
      </aside>

      <main class="shell-main">
        <slot />
      </main>
    </div>
  </div>
</template>

<style scoped>
.app-shell {
  min-height: 100vh;
  display: flex;
  flex-direction: column;
}

.shell-topbar {
  position: sticky;
  top: 0;
  z-index: 40;
  height: 60px;
  padding: 0 clamp(14px, 2.2vw, 28px);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  border-radius: 0;
  border-left: 0;
  border-right: 0;
  border-top: 0;
}

.shell-topbar-left {
  display: flex;
  align-items: center;
  gap: 10px;
  min-width: 0;
}

.shell-menu-btn {
  display: none;
  align-items: center;
  justify-content: center;
  width: 36px;
  height: 36px;
  border-radius: var(--radius-control);
  border: 1px solid var(--border-subtle);
  background: rgba(255, 255, 255, 0.04);
  color: var(--text-primary);
  transition: background-color 140ms ease, border-color 140ms ease;
}
.shell-menu-btn:hover {
  background: var(--surface-glass-active);
  border-color: var(--border-strong);
}

.shell-brand {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  font-size: 16px;
  font-weight: 700;
  letter-spacing: -0.02em;
  color: #ffffff;
  white-space: nowrap;
}

.shell-brand-mark {
  display: grid;
  place-items: center;
  width: 30px;
  height: 30px;
  border-radius: 8px;
  background: var(--btn-primary-bg);
  color: var(--btn-primary-text);
}

.shell-crumb {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  font-size: 13.5px;
  color: var(--text-secondary);
}
.shell-crumb-sep { color: var(--text-muted); }
.shell-crumb-proj {
  font-weight: 600;
  color: var(--text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  max-width: 240px;
}

.shell-account {
  display: inline-flex;
  align-items: center;
  gap: 9px;
  padding: 4px 10px 4px 5px;
  border-radius: 999px;
  border: 1px solid var(--border-subtle);
  background: rgba(255, 255, 255, 0.04);
  color: var(--text-primary);
  font-size: 13.5px;
  transition: background-color 140ms ease, border-color 140ms ease;
}
.shell-account:hover {
  background: var(--surface-glass-active);
  border-color: var(--border-strong);
}
.shell-account b {
  display: grid;
  place-items: center;
  width: 28px;
  height: 28px;
  border-radius: 50%;
  background: rgba(255, 255, 255, 0.14);
  color: #ffffff;
  font-size: 13px;
}
.shell-account span {
  max-width: 160px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.shell-alert-wrap {
  width: min(1440px, 100%);
  margin: 12px auto 0;
  padding: 0 clamp(14px, 2.2vw, 28px);
}

.shell-body {
  flex: 1;
  width: min(1460px, 100%);
  margin: 0 auto;
  padding: 20px clamp(14px, 2.2vw, 28px) 48px;
  display: grid;
  grid-template-columns: 248px minmax(0, 1fr);
  gap: 22px;
  align-items: start;
}

.shell-backdrop { display: none; }

.shell-sidebar {
  position: sticky;
  top: 80px;
  border-radius: var(--radius-shell);
  padding: 16px 12px;
  display: flex;
  flex-direction: column;
  gap: 18px;
  max-height: calc(100vh - 100px);
  overflow: hidden;
}

.shell-sidebar-section {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-height: 0;
}

.shell-projects-section {
  flex: 1;
  padding-top: 14px;
  border-top: 1px solid var(--border-subtle);
}

.shell-sidebar-title {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 8px;
  font-size: 12px;
  font-weight: 620;
  color: var(--text-muted);
  letter-spacing: 0.02em;
}

.shell-nav {
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.shell-nav button,
.shell-project-list button {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
  padding: 9px 10px;
  border-radius: var(--radius-control);
  font-size: 13.5px;
  font-weight: 540;
  color: var(--text-secondary);
  text-align: left;
  transition: background-color 130ms ease, color 130ms ease;
}

.shell-nav button:hover,
.shell-project-list button:hover {
  background: var(--surface-glass-hover);
  color: #ffffff;
}

.shell-nav button[aria-current="page"],
.shell-project-list button[aria-current="true"] {
  background: var(--surface-glass-active);
  color: #ffffff;
  font-weight: 600;
  box-shadow: inset 0 0 0 1px var(--border-strong);
}

.shell-project-list {
  display: flex;
  flex-direction: column;
  gap: 3px;
  overflow-y: auto;
  min-height: 0;
  padding-right: 2px;
}

.shell-project-name {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.shell-empty-note {
  padding: 12px 8px;
  font-size: 12.5px;
  color: var(--text-muted);
  text-align: center;
}

.shell-main {
  min-width: 0;
  overflow-wrap: anywhere;
}

@media (max-width: 960px) {
  .shell-menu-btn { display: inline-flex; }
  .shell-body {
    grid-template-columns: minmax(0, 1fr);
    padding-top: 14px;
    gap: 14px;
  }
  .shell-backdrop {
    display: block;
    position: fixed;
    inset: 60px 0 0 0;
    z-index: 44;
    background: rgba(3, 6, 12, 0.68);
    backdrop-filter: blur(4px);
    -webkit-backdrop-filter: blur(4px);
  }
  .shell-sidebar {
    position: fixed;
    top: 60px;
    left: 0;
    bottom: 0;
    width: min(296px, 84vw);
    max-height: none;
    z-index: 45;
    border-radius: 0 var(--radius-shell) var(--radius-shell) 0;
    border-top: 0;
    border-bottom: 0;
    border-left: 0;
    background: rgba(13, 19, 32, 0.96);
    transform: translateX(-105%);
    transition: transform 180ms ease;
  }
  .shell-sidebar.open { transform: translateX(0); }
}

@media (max-width: 660px) {
  .shell-topbar { height: 56px; padding: 0 12px; }
  .shell-brand { font-size: 15px; gap: 8px; }
  .shell-brand-mark { width: 26px; height: 26px; }
  .shell-crumb { display: none; }
  .shell-account span { display: none; }
  .shell-account { padding: 3px 6px 3px 4px; gap: 5px; }
  .shell-backdrop, .shell-sidebar { top: 56px; }
  .shell-body { padding: 12px 12px 36px; }
}
</style>
