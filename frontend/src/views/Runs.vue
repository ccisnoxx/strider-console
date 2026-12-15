<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { ChevronLeft, ChevronRight, Search } from 'lucide-vue-next'
import { message, type Detail } from '../api'
import type { Scope } from '../api/jobs'
import { control, evidence, exits, listRuns, states, utc, verdicts, type Filters, type Run } from '../api/runs'
import RunDetail from './RunDetail.vue'
import './runs.css'

const props = defineProps<Scope & { initial?: string; role: Detail['role'] }>()
const selected = ref(props.initial)
const empty: Filters = { status: '', acceptance_status: '', from: '', to: '', limit: 20 }
const filters = ref({ ...empty })
const applied = ref({ ...empty })
const keyword = ref('')
const dirty = computed(() =>
  (Object.keys(empty) as (keyof Filters)[]).some(k => filters.value[k] !== applied.value[k]),
)
const items = ref<Run[]>([])
const visibleItems = computed(() => {
  const q = keyword.value.trim().toLowerCase()
  if (!q) return items.value
  return items.value.filter(
    item =>
      item.crawl_run_id.toLowerCase().includes(q) ||
      item.entry.toLowerCase().includes(q) ||
      item.deployment_id.toLowerCase().includes(q),
  )
})
const cursors = ref<string[]>([])
const next = ref<string | null>(null)
const busy = ref(false)
const error = ref('')
let sequence = 0
let timer: number

function invalidate() {
  sequence++
  clearTimeout(timer)
}

async function load(stack = cursors.value) {
  invalidate()
  const request = sequence
  busy.value = true
  error.value = ''
  try {
    const response = await listRuns(props, applied.value, stack.at(-1))
    if (request !== sequence) return
    items.value = response.items
    next.value = response.next_cursor
    cursors.value = stack
    timer = window.setTimeout(() => load(), 10000)
  } catch (e) {
    if (request === sequence) {
      items.value = []
      next.value = null
      error.value = message(e)
    }
  } finally {
    if (request === sequence) busy.value = false
  }
}

function search(reset = false) {
  if (reset) {
    filters.value = { ...empty }
    keyword.value = ''
  }
  applied.value = { ...filters.value }
  items.value = []
  cursors.value = []
  next.value = null
  load()
}

function syncUrl(id?: string) {
  const nextPath = id ? `/runs/${encodeURIComponent(id)}` : '/'
  if (window.location.pathname !== nextPath) {
    window.history.replaceState(null, '', nextPath)
  }
}

function show(id?: string) {
  invalidate()
  selected.value = id
  syncUrl(id)
  if (!id) {
    items.value = []
    next.value = null
    load()
  }
}

onMounted(() => {
  if (selected.value) syncUrl(selected.value)
  else load()
})
onUnmounted(invalidate)
</script>

<template>
  <RunDetail v-if="selected" :key="selected" :id="selected" :role="role" @open="show" @back="show()" />
  <section v-else class="panel run-panel run-list">
    <header class="run-row">
      <h2>运行中心 <span class="count">{{ visibleItems.length }}</span></h2>
      <span class="sub">按受理时间倒序 · UTC</span>
    </header>
    <form @submit.prevent="search()">
      <label class="full-span">
        快速过滤（本页）
        <input
          v-model="keyword"
          class="run-search-input"
          type="search"
          placeholder="运行 ID / 入口 / 部署"
        />
      </label>
      <label>
        控制状态
        <select v-model="filters.status">
          <option value="">全部状态</option>
          <option v-for="(name, value) in states" :key="value" :value="value">{{ name }}</option>
        </select>
      </label>
      <label>
        业务验收
        <select v-model="filters.acceptance_status">
          <option value="">全部结果</option>
          <option v-for="(name, value) in verdicts" :key="value" :value="value">{{ name }}</option>
        </select>
      </label>
      <label>起始时间<input type="datetime-local" step="1" v-model="filters.from" /></label>
      <label>结束时间（不含）<input type="datetime-local" step="1" v-model="filters.to" /></label>
      <label>每页<input type="number" min="1" max="100" required v-model="filters.limit" /></label>
      <ElButton type="primary" native-type="submit"><Search :size="15" />查询</ElButton>
      <ElButton @click="search(true)">重置</ElButton>
    </form>

    <p v-if="error" role="alert">{{ error }}</p>
    <table v-else-if="visibleItems.length" aria-label="运行列表">
      <thead>
        <tr>
          <th>作业 / 运行</th>
          <th>受理时间（UTC）</th>
          <th>控制状态</th>
          <th>退出与证据</th>
          <th>业务验收</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in visibleItems" :key="item.crawl_run_id" @click="show(item.crawl_run_id)">
          <td>
            <button type="button" class="run-link" :title="item.crawl_run_id">
              <b>{{ item.entry }}</b>
              <code class="sub">{{ item.crawl_run_id.slice(0, 12) }}</code>
            </button>
          </td>
          <td>
            <time :datetime="item.created_at">{{ utc(item.created_at) }}<span class="mobile"> UTC</span></time>
            <span class="sub">
              {{ item.trigger.source === 'rerun' ? '重跑' : item.trigger.source === 'manual' ? '手动' : '计划' }}
              · {{ item.deployment_id }}
            </span>
          </td>
          <td>
            <span class="status" :data-state="item.control_status">{{ control(item) }}</span>
            <span v-if="item.freshness === 'stale'" class="sub stale">观测已陈旧</span>
          </td>
          <td>
            {{ exits[item.exit_status] }}
            <span class="sub" :data-state="item.evidence_status">{{ evidence[item.evidence_status] }}</span>
          </td>
          <td>
            <span class="status" :data-state="item.acceptance_status">{{ verdicts[item.acceptance_status] }}</span>
          </td>
        </tr>
      </tbody>
    </table>
    <p class="empty" v-else role="status">
      {{ busy ? '正在读取运行…' : keyword.trim() ? '当前页没有匹配的运行' : '没有符合条件的运行' }}
    </p>

    <footer class="run-row">
      <span class="sub">
        {{ dirty ? '筛选已修改，点击查询生效' : `第 ${cursors.length + 1} 页 · 本页 ${items.length} 条` }}
      </span>
      <div>
        <ElButton :disabled="dirty || busy || !cursors.length" @click="load(cursors.slice(0, -1))">
          <ChevronLeft :size="15" />上一页
        </ElButton>
        <ElButton :disabled="dirty || busy || !next" @click="next && load([...cursors, next])">
          下一页<ChevronRight :size="15" />
        </ElButton>
      </div>
    </footer>
  </section>
</template>
