<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { AlertTriangle, KeyRound, Lock, RefreshCw, ShieldCheck } from 'lucide-vue-next'
import { message, RequestError, type Detail as ProjectDetail } from '../api'
import { listSessions, type SessionPoolItem, type SessionStatusPage } from '../api/sessions'
import { states, utc, verdicts } from '../api/runs'

const props = defineProps<{ scope: ProjectDetail }>()
const emit = defineEmits<{ 'open-run': [id: string]; 'open-job': [jobId: string] }>()

const page = ref<SessionStatusPage>()
const loading = ref(false)
const errorText = ref('')
const filter = ref<'all' | 'manual' | 'locked' | 'degraded'>('all')
let seq = 0
let pollTimer: number
let disposed = false

const statusMeta: Record<SessionPoolItem['status'], { label: string; cls: string }> = {
  manual_intervention_required: { label: '待人工介入', cls: 'danger' },
  locked_exclusive: { label: '独占锁定中', cls: 'warn' },
  degraded: { label: '近 7 天异常', cls: 'warn' },
  healthy: { label: '运行正常', cls: 'ok' },
  idle: { label: '空闲', cls: 'neutral' },
}

const scopeLabels: Record<string, string> = {
  project_env: '项目 / 环境共享',
  deployment: '按部署隔离',
  job: '按作业独占',
}

const filtered = computed(() => {
  const items = page.value?.sessions ?? []
  if (filter.value === 'manual') return items.filter(i => i.manual_intervention_active)
  if (filter.value === 'locked') return items.filter(i => i.active_lock !== null)
  if (filter.value === 'degraded') {
    return items.filter(i => i.refresh_failed_runs_7d > 0 || i.manual_intervention_runs_7d > 0)
  }
  return items
})

function formatDuration(sec: number): string {
  if (sec < 60) return `${sec}s`
  if (sec < 3600) return `${Math.floor(sec / 60)}m ${sec % 60}s`
  return `${Math.floor(sec / 3600)}h ${Math.floor((sec % 3600) / 60)}m`
}

async function load() {
  if (disposed) return
  window.clearTimeout(pollTimer)
  const cur = ++seq
  loading.value = true
  errorText.value = ''
  try {
    const res = await listSessions({
      projectId: props.scope.project_id,
      environment: props.scope.environment,
    })
    if (cur !== seq) return
    page.value = res
    pollTimer = window.setTimeout(load, 15000)
  } catch (e) {
    if (cur !== seq) return
    errorText.value = message(e)
    if (e instanceof RequestError && (e.status === 401 || e.status === 403 || e.status === 404)) {
      page.value = undefined
    } else if (page.value) {
      pollTimer = window.setTimeout(load, 30000)
    }
  } finally {
    if (cur === seq) loading.value = false
  }
}

watch(
  () => [props.scope.project_id, props.scope.environment] as const,
  () => {
    page.value = undefined
    load()
  },
)

onMounted(load)
onUnmounted(() => {
  disposed = true
  seq++
  window.clearTimeout(pollTimer)
})
</script>

<template>
  <section class="sessions-page">
    <div class="panel sessions-head">
      <div class="sessions-title">
        <h2><KeyRound :size="20" />受控共享会话池</h2>
        <p class="muted" style="margin-top: 4px; font-size: 13px">
          只读聚合本环境 <code>shared_ref</code> 绑定、独占 <code>session_slot</code> 锁与人工介入告警。控制台绝不存储或透出任何明文 Cookie / Token。
        </p>
      </div>
      <div class="sessions-tools">
        <ElButton :loading="loading" @click="load"><RefreshCw :size="15" />刷新状态</ElButton>
      </div>
    </div>

    <p v-if="errorText" role="alert" style="margin: 0">{{ errorText }}</p>
    <p v-if="!page && !errorText" class="panel empty" role="status">正在读取共享会话池状态…</p>

    <template v-if="page">
      <div class="sessions-kpis">
        <div class="panel kpi-card">
          <span class="kpi-label">共享会话池</span>
          <strong class="kpi-value">{{ page.summary.total_pools }}</strong>
        </div>
        <div class="panel kpi-card" :class="{ alert: page.summary.manual_intervention_count > 0 }">
          <span class="kpi-label">待人工介入</span>
          <strong class="kpi-value">{{ page.summary.manual_intervention_count }}</strong>
        </div>
        <div class="panel kpi-card">
          <span class="kpi-label">独占锁定中</span>
          <strong class="kpi-value">{{ page.summary.locked_exclusive_count }}</strong>
        </div>
        <div class="panel kpi-card">
          <span class="kpi-label">关联作业数</span>
          <strong class="kpi-value">{{ page.summary.bound_jobs_count }}</strong>
        </div>
      </div>

      <div class="panel sessions-body">
        <div v-if="page.sessions.length" class="session-filters" role="group" aria-label="会话状态筛选">
          <button
            v-for="item in [
              { key: 'all', label: `全部 (${page.sessions.length})` },
              { key: 'manual', label: `待人工介入 (${page.summary.manual_intervention_count})` },
              { key: 'locked', label: `独占锁定 (${page.summary.locked_exclusive_count})` },
              { key: 'degraded', label: `近 7 天异常 (${page.summary.degraded_count})` },
            ] as const"
            :key="item.key"
            type="button"
            class="preset-chip"
            :aria-pressed="filter === item.key"
            @click="filter = item.key"
          >
            {{ item.label }}
          </button>
        </div>

        <div v-if="!filtered.length" class="empty">
          <ShieldCheck :size="26" />
          <p v-if="!page.sessions.length">
            当前环境暂无声明 <code>shared_ref</code> 的受控共享会话作业。
          </p>
          <p v-else>当前筛选条件下无匹配会话池。</p>
        </div>

        <div v-else class="session-list">
          <article
            v-for="item in filtered"
            :key="`${item.ref}:${item.scope}:${item.scope_target_id ?? ''}`"
            class="session-card"
            :class="{ 'is-manual': item.manual_intervention_active }"
          >
            <header class="session-card-head">
              <div class="session-card-id">
                <strong class="mono">{{ item.ref }}</strong>
                <span class="badge" :class="statusMeta[item.status].cls">
                  {{ statusMeta[item.status].label }}
                </span>
                <span class="badge neutral">{{ scopeLabels[item.scope] ?? item.scope }}</span>
                <span v-if="item.config_conflict" class="badge warn">跨部署配置冲突</span>
                <code v-if="item.scope_target_id" class="muted">{{ item.scope_target_id }}</code>
              </div>
              <div class="session-card-meta muted">
                <span>并发：{{ item.allow_concurrent ? '允许并发' : '独占互斥' }}</span>
                <span v-if="item.provider"> · 存储：<code>{{ item.provider }}</code></span>
                <span v-if="item.restore_strategy"> · 恢复：<code>{{ item.restore_strategy }}</code></span>
                <span v-if="item.version_cas"> · CAS 版本锁</span>
              </div>
            </header>

            <div class="session-grid">
              <div class="session-block">
                <div class="block-label"><Lock :size="13" />独占会话锁（session_slot）</div>
                <template v-if="item.active_lock">
                  <div class="lock-row">
                    <button
                      type="button"
                      class="run-link mono"
                      @click="emit('open-run', item.active_lock.crawl_run_id)"
                    >
                      {{ item.active_lock.crawl_run_id }}
                    </button>
                    <span class="muted">
                      {{ states[item.active_lock.control_status ?? 'unobserved'] }} · 验收
                      {{ verdicts[item.active_lock.acceptance_status as keyof typeof verdicts] ?? item.active_lock.acceptance_status }}
                    </span>
                  </div>
                  <div class="muted mono" style="font-size: 12px; margin-top: 4px">
                    已持有 {{ formatDuration(item.active_lock.held_seconds) }} · 代次 #{{ item.active_lock.generation }}
                    <template v-if="item.active_lock.held_since"> · 始于 {{ utc(item.active_lock.held_since) }} UTC</template>
                  </div>
                </template>
                <p v-else class="muted" style="margin: 0; font-size: 12.5px">
                  {{ item.allow_concurrent ? '该会话允许并发复用（不申请独占 session_slot）。' : '当前空闲，无持锁运行。' }}
                </p>
              </div>

              <div class="session-block">
                <div class="block-label">近 {{ page.window_days }} 天正式运行观测</div>
                <div class="stats-inline">
                  <span>正式运行 <strong>{{ item.recent_runs_7d }}</strong></span>
                  <span>刷新失败 <strong :class="{ stale: item.refresh_failed_runs_7d > 0 }">{{ item.refresh_failed_runs_7d }}</strong></span>
                  <span>人工介入 <strong :class="{ stale: item.manual_intervention_runs_7d > 0 }">{{ item.manual_intervention_runs_7d }}</strong></span>
                </div>
                <div v-if="item.latest_run" class="muted" style="font-size: 12px; margin-top: 4px">
                  最近：
                  <button
                    type="button"
                    class="run-link mono"
                    @click="emit('open-run', item.latest_run.crawl_run_id)"
                  >
                    {{ item.latest_run.crawl_run_id.slice(0, 14) }}
                  </button>
                  （{{ verdicts[item.latest_run.acceptance_status as keyof typeof verdicts] ?? item.latest_run.acceptance_status }} · {{ utc(item.latest_run.started_at) }} UTC）
                </div>
              </div>
            </div>

            <div v-if="item.bound_jobs.length" class="bound-jobs">
              <span class="muted" style="font-size: 12px">绑定作业：</span>
              <button
                v-for="j in item.bound_jobs"
                :key="j.job_id"
                type="button"
                class="meta-chip job-link-chip"
                :title="`${j.job_id} (${j.deployment_id})`"
                @click="emit('open-job', j.job_id)"
              >
                {{ j.display_name || j.entry }}
              </button>
            </div>

            <div v-if="item.manual_alerts.length" class="manual-alert-box">
              <div class="manual-alert-title">
                <AlertTriangle :size="15" />
                <strong>活跃人工介入告警（session_manual_intervention_required）</strong>
              </div>
              <div v-for="(al, idx) in item.manual_alerts" :key="idx" class="manual-alert-row">
                <span class="mono">{{ al.job_id }}</span>
                <button
                  v-if="al.crawl_run_id"
                  type="button"
                  class="run-link mono"
                  @click="emit('open-run', al.crawl_run_id)"
                >
                  {{ al.crawl_run_id }}
                </button>
                <span v-if="al.starts_at" class="muted mono">始于 {{ utc(al.starts_at) }} UTC</span>
                <span v-if="al.confirmed_facts" class="muted">· {{ al.confirmed_facts }}</span>
              </div>
            </div>

            <div v-if="item.disposal_guidance.length" class="guidance-box">
              <div class="guidance-title">受控处置指引</div>
              <ol>
                <li v-for="(step, idx) in item.disposal_guidance" :key="idx">{{ step }}</li>
              </ol>
            </div>
          </article>
        </div>
      </div>
    </template>
  </section>
</template>

<style scoped>
.sessions-page {
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.sessions-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
  padding: 16px 20px;
}
.sessions-title h2 {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  margin: 0;
  font-size: 17px;
}
.sessions-kpis {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 12px;
}
.kpi-card {
  padding: 14px 16px;
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.kpi-card.alert {
  border-color: var(--status-danger);
}
.kpi-label {
  font-size: 12px;
  color: var(--text-muted);
}
.kpi-value {
  font-size: 24px;
  font-weight: 700;
}
.sessions-body {
  padding: 18px 20px;
}
.session-filters {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 14px;
}
.session-list {
  display: flex;
  flex-direction: column;
  gap: 14px;
}
.session-card {
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  padding: 14px 16px;
  background: var(--surface-inset);
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.session-card.is-manual {
  border-color: var(--status-danger);
}
.session-card-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
}
.session-card-id {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  font-size: 14px;
}
.session-card-meta {
  font-size: 12.5px;
}
.session-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}
.session-block {
  padding: 10px 12px;
  border-radius: var(--radius-control);
  border: 1px solid var(--border-subtle);
  background: rgba(255, 255, 255, 0.02);
}
.block-label {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  font-weight: 600;
  color: var(--text-muted);
  margin-bottom: 6px;
}
.lock-row,
.stats-inline {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  align-items: center;
  font-size: 13px;
}
.bound-jobs {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.job-link-chip {
  cursor: pointer;
}
.manual-alert-box {
  padding: 10px 12px;
  border-radius: var(--radius-control);
  border: 1px solid var(--status-danger);
  background: rgba(239, 68, 68, 0.08);
  font-size: 12.5px;
}
.manual-alert-title {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--status-danger);
  margin-bottom: 6px;
}
.manual-alert-row {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  align-items: center;
  margin-top: 4px;
}
.guidance-box {
  padding: 10px 12px;
  border-radius: var(--radius-control);
  border: 1px dashed var(--border-strong);
  font-size: 12.5px;
}
.guidance-title {
  font-weight: 600;
  margin-bottom: 4px;
}
.guidance-box ol {
  margin: 0;
  padding-left: 18px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}
@media (max-width: 900px) {
  .sessions-kpis,
  .session-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 600px) {
  .sessions-kpis,
  .session-grid {
    grid-template-columns: 1fr;
  }
}
</style>
