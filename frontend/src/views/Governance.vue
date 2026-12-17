<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { AlertTriangle, Bell, FileText, KeyRound, RefreshCw, ShieldAlert } from 'lucide-vue-next'
import { message, RequestError, roles, type Detail as ProjectDetail } from '../api'
import {
  listAlerts,
  listAudits,
  type AlertsPage,
  type AuditItem,
} from '../api/governance'
import { utc } from '../api/runs'

const props = defineProps<{ scope: ProjectDetail }>()
const emit = defineEmits<{
  'open-run': [id: string]
  'open-job': [jobId: string]
  'open-sessions': []
}>()

const activeTab = ref<'alerts' | 'audits'>('alerts')

// --- Alerts state ---
const alertsPage = ref<AlertsPage>()
const alertsLoading = ref(false)
const alertsError = ref('')
const alertStateFilter = ref<'all' | 'active' | 'resolved'>('all')
const alertReasonFilter = ref('')

// --- Audits state ---
const auditItems = ref<AuditItem[]>([])
const auditHasMore = ref(false)
const auditNextCursor = ref<number | null>(null)
const auditsLoading = ref(false)
const auditsError = ref('')
const auditActionFilter = ref('')
const auditDecisionFilter = ref<'' | 'ALLOW' | 'DENY'>('')
const auditActorFilter = ref('')
const auditObjectFilter = ref('')
const auditIncludeReads = ref(false)
type AppliedAuditFilters = {
  action?: string
  decision?: 'ALLOW' | 'DENY'
  actor?: string
  objectId?: string
  includeReads: boolean
}
const appliedAuditFilters = ref<AppliedAuditFilters | null>(null)

let alertSeq = 0
let auditSeq = 0
let pollTimer: number
let disposed = false

const canReadAudits = computed(
  () => props.scope.role === 'operator' || props.scope.role === 'admin',
)

const reasonLabels: Record<string, string> = {
  start_overdue: '启动超期未激活',
  run_failed: '运行失败',
  exit_unverified: '退出未核验',
  delivery_abnormal: '交付异常',
  auto_recovery_exhausted: '自动恢复耗尽',
  auto_recovery_blocked: '自动恢复阻断',
  replace_aborted: '停旧启新中止',
  session_manual_intervention_required: '共享会话待人工介入',
  node_helper_errors: 'Node Helper 异常',
  silent_zero_write: '静默零写入',
}

const commonAuditActions = [
  'run.start',
  'run.dry_run',
  'run.stop',
  'run.recover',
  'run.rerun',
  'run.manual_review',
  'schedule.write',
  'job.create',
  'job.update',
  'deployment.activate',
  'deployment.create',
  'release.create',
  'node.drain',
  'node.resume',
  'member.grant',
  'member.revoke',
]

const deliveryBadge: Record<string, { label: string; cls: string }> = {
  sent: { label: '已送达', cls: 'ok' },
  retrying: { label: '重试中', cls: 'warn' },
  pending: { label: '待投递', cls: 'info' },
}

async function loadAlerts() {
  if (disposed) return
  window.clearTimeout(pollTimer)
  const cur = ++alertSeq
  alertsLoading.value = true
  alertsError.value = ''
  try {
    const res = await listAlerts(
      { projectId: props.scope.project_id, environment: props.scope.environment },
      {
        state: alertStateFilter.value,
        reason: alertReasonFilter.value || undefined,
      },
    )
    if (cur !== alertSeq) return
    alertsPage.value = res
    if (activeTab.value === 'alerts') {
      pollTimer = window.setTimeout(loadAlerts, 15000)
    }
  } catch (e) {
    if (cur !== alertSeq) return
    alertsError.value = message(e)
    if (e instanceof RequestError && (e.status === 401 || e.status === 403 || e.status === 404)) {
      alertsPage.value = undefined
    } else if (alertsPage.value && activeTab.value === 'alerts') {
      pollTimer = window.setTimeout(loadAlerts, 30000)
    }
  } finally {
    if (cur === alertSeq) alertsLoading.value = false
  }
}

async function loadAudits(append = false) {
  if (disposed || !canReadAudits.value) return
  if (append && (auditsLoading.value || auditNextCursor.value === null)) return
  const cur = ++auditSeq
  auditsLoading.value = true
  auditsError.value = ''
  const filters: AppliedAuditFilters =
    append && appliedAuditFilters.value
      ? appliedAuditFilters.value
      : {
          action: auditActionFilter.value || undefined,
          decision: auditDecisionFilter.value || undefined,
          actor: auditActorFilter.value.trim() || undefined,
          objectId: auditObjectFilter.value.trim() || undefined,
          includeReads: auditIncludeReads.value,
        }
  if (!append) {
    appliedAuditFilters.value = filters
  }
  try {
    const res = await listAudits(
      { projectId: props.scope.project_id, environment: props.scope.environment },
      {
        ...filters,
        cursor: append ? auditNextCursor.value : null,
      },
    )
    if (cur !== auditSeq) return
    auditItems.value = append ? [...auditItems.value, ...res.items] : res.items
    auditHasMore.value = res.has_more
    auditNextCursor.value = res.next_cursor
  } catch (e) {
    if (cur !== auditSeq) return
    auditsError.value = message(e)
    if (e instanceof RequestError && (e.status === 401 || e.status === 403 || e.status === 404)) {
      auditItems.value = []
      auditHasMore.value = false
      auditNextCursor.value = null
    }
  } finally {
    if (cur === auditSeq) auditsLoading.value = false
  }
}

function switchTab(tab: 'alerts' | 'audits') {
  activeTab.value = tab
  window.clearTimeout(pollTimer)
  if (tab === 'alerts') {
    auditSeq++
    auditsLoading.value = false
    loadAlerts()
  } else {
    alertSeq++
    alertsLoading.value = false
    if (canReadAudits.value) {
      loadAudits(false)
    }
  }
}

watch(
  () => [props.scope.project_id, props.scope.environment, props.scope.role] as const,
  () => {
    window.clearTimeout(pollTimer)
    alertSeq++
    auditSeq++
    alertsLoading.value = false
    auditsLoading.value = false
    alertsError.value = ''
    auditsError.value = ''
    alertsPage.value = undefined
    auditItems.value = []
    auditNextCursor.value = null
    auditHasMore.value = false
    appliedAuditFilters.value = null
    if (activeTab.value === 'audits' && !canReadAudits.value) {
      activeTab.value = 'alerts'
    }
    if (activeTab.value === 'alerts') loadAlerts()
    else loadAudits(false)
  },
)

onMounted(() => loadAlerts())
onUnmounted(() => {
  disposed = true
  alertSeq++
  auditSeq++
  window.clearTimeout(pollTimer)
})
</script>

<template>
  <section class="gov-page">
    <div class="panel gov-head">
      <div class="gov-title">
        <h2><ShieldAlert :size="20" />告警与操作审计</h2>
        <p class="muted" style="margin-top: 4px; font-size: 13px">
          只读聚合本环境告警状态、Webhook 投递记录与受控操作审计，严格按项目/环境隔离。
        </p>
      </div>
      <div class="gov-head-actions">
        <div class="gov-tabs" role="tablist" aria-label="治理视图切换">
          <button
            type="button"
            role="tab"
            class="preset-chip"
            :aria-selected="activeTab === 'alerts'"
            :aria-pressed="activeTab === 'alerts'"
            @click="switchTab('alerts')"
          >
            <Bell :size="14" />告警与通知中心
          </button>
          <button
            type="button"
            role="tab"
            class="preset-chip"
            :aria-selected="activeTab === 'audits'"
            :aria-pressed="activeTab === 'audits'"
            @click="switchTab('audits')"
          >
            <FileText :size="14" />操作审计日志
          </button>
        </div>
        <ElButton
          :loading="activeTab === 'alerts' ? alertsLoading : auditsLoading"
          @click="activeTab === 'alerts' ? loadAlerts() : loadAudits(false)"
        >
          <RefreshCw :size="15" />刷新
        </ElButton>
      </div>
    </div>

    <!-- Tab 1: Alerts & Notification Center -->
    <template v-if="activeTab === 'alerts'">
      <p v-if="alertsError" role="alert" style="margin: 0">{{ alertsError }}</p>
      <p v-if="!alertsPage && !alertsError" class="panel empty" role="status">正在读取告警与通知记录…</p>

      <template v-if="alertsPage">
        <div class="gov-kpis">
          <div class="panel kpi-card" :class="{ alert: alertsPage.summary.active_alerts_count > 0 }">
            <span class="kpi-label">活跃告警</span>
            <strong class="kpi-value">{{ alertsPage.summary.active_alerts_count }}</strong>
          </div>
          <div class="panel kpi-card" :class="{ alert: alertsPage.summary.critical_active_count > 0 }">
            <span class="kpi-label">严重级别（Critical）</span>
            <strong class="kpi-value">{{ alertsPage.summary.critical_active_count }}</strong>
          </div>
          <div class="panel kpi-card">
            <span class="kpi-label">待投递 / 重试中</span>
            <strong class="kpi-value">
              {{ alertsPage.summary.pending_notifications_count + alertsPage.summary.retrying_notifications_count }}
            </strong>
          </div>
          <div class="panel kpi-card">
            <span class="kpi-label">近 24h 已送达通知</span>
            <strong class="kpi-value">{{ alertsPage.summary.sent_notifications_24h }}</strong>
          </div>
        </div>

        <div class="panel gov-section">
          <div class="gov-bar">
            <div class="gov-chips" role="group" aria-label="告警状态筛选">
              <button
                v-for="item in [
                  { key: 'all', label: '全部状态' },
                  { key: 'active', label: `活跃中 (${alertsPage.summary.active_alerts_count})` },
                  { key: 'resolved', label: '已恢复' },
                ] as const"
                :key="item.key"
                type="button"
                class="preset-chip"
                :aria-pressed="alertStateFilter === item.key"
                @click="alertStateFilter = item.key; loadAlerts()"
              >
                {{ item.label }}
              </button>
            </div>
            <select
              v-model="alertReasonFilter"
              aria-label="按告警原因筛选"
              class="gov-select"
              @change="loadAlerts()"
            >
              <option value="">全部告警类型</option>
              <option v-for="(label, code) in reasonLabels" :key="code" :value="code">{{ label }}</option>
            </select>
          </div>

          <h3>告警状态清单 <span class="count">{{ alertsPage.alerts.length }}</span></h3>
          <div v-if="!alertsPage.alerts.length" class="empty">当前筛选条件下暂无告警状态记录。</div>
          <div v-else class="alert-list">
            <article
              v-for="al in alertsPage.alerts"
              :key="`${al.job_id}:${al.reason}`"
              class="alert-card"
              :class="{ 'is-active': al.active, 'is-critical': al.active && al.severity === 'critical' }"
            >
              <header class="alert-card-head">
                <div class="alert-card-title">
                  <AlertTriangle v-if="al.active" :size="15" />
                  <span
                    class="badge"
                    :class="al.active ? (al.severity === 'critical' ? 'danger' : 'warn') : 'ok'"
                  >
                    {{ al.active ? (al.severity === 'critical' ? '严重活跃' : '告警活跃') : '已恢复' }}
                  </span>
                  <strong>{{ reasonLabels[al.reason] ?? al.reason }}</strong>
                  <span class="badge neutral">{{ al.stage_label }}</span>
                </div>
                <div class="alert-card-links">
                  <button type="button" class="meta-chip job-link-chip" @click="emit('open-job', al.job_id)">
                    {{ al.job_display_name }}
                  </button>
                  <button
                    v-if="al.crawl_run_id"
                    type="button"
                    class="run-link mono"
                    @click="emit('open-run', al.crawl_run_id)"
                  >
                    {{ al.crawl_run_id.slice(0, 16) }}
                  </button>
                  <button
                    v-if="al.reason === 'session_manual_intervention_required'"
                    type="button"
                    class="meta-chip job-link-chip"
                    @click="emit('open-sessions')"
                  >
                    <KeyRound :size="12" />查看共享会话池
                  </button>
                </div>
              </header>
              <p v-if="al.confirmed_facts" class="muted" style="margin: 6px 0 0; font-size: 12.5px">
                事实：{{ al.confirmed_facts }}
              </p>
              <p class="alert-next">处置建议：{{ al.next_step }}</p>
              <div class="muted mono" style="font-size: 12px; margin-top: 6px">
                <span v-if="al.starts_at">触发：{{ utc(al.starts_at) }} UTC</span>
                <span v-if="al.resolved_at"> · 恢复：{{ utc(al.resolved_at) }} UTC</span>
              </div>
            </article>
          </div>
        </div>

        <div class="panel gov-section">
          <h3>最近通知投递记录 <span class="count">{{ alertsPage.notifications.length }}</span></h3>
          <div v-if="!alertsPage.notifications.length" class="empty">暂无告警通知投递记录。</div>
          <div v-else class="gov-table-wrap">
            <table class="gov-table" aria-label="告警通知投递记录">
              <thead>
                <tr>
                  <th>作业 / 原因</th>
                  <th>转换</th>
                  <th>投递状态</th>
                  <th>关联运行</th>
                  <th>时间（UTC）</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="n in alertsPage.notifications" :key="n.id">
                  <td>
                    <button type="button" class="run-link" @click="emit('open-job', n.job_id)">
                      {{ n.job_display_name }}
                    </button>
                    <div class="muted" style="font-size: 12px">{{ reasonLabels[n.reason] ?? n.reason }}</div>
                  </td>
                  <td>
                    <span class="badge" :class="n.transition === 'resolved' ? 'ok' : 'warn'">
                      {{ n.transition === 'resolved' ? '恢复' : '触发' }}
                    </span>
                  </td>
                  <td>
                    <span class="badge" :class="deliveryBadge[n.delivery_state]?.cls ?? 'neutral'">
                      {{ deliveryBadge[n.delivery_state]?.label ?? n.delivery_state }}<template v-if="n.delivery_state === 'retrying'">（{{ n.attempts }} 次）</template>
                    </span>
                  </td>
                  <td class="mono">
                    <button
                      v-if="n.crawl_run_id"
                      type="button"
                      class="run-link mono"
                      @click="emit('open-run', n.crawl_run_id)"
                    >
                      {{ n.crawl_run_id.slice(0, 14) }}
                    </button>
                    <span v-else class="muted">—</span>
                  </td>
                  <td class="mono">
                    <template v-if="n.sent_at">送达 {{ utc(n.sent_at) }}</template>
                    <template v-else-if="n.retry_at">重试 {{ utc(n.retry_at) }}</template>
                    <span v-else>—</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      </template>
    </template>

    <!-- Tab 2: Project Operation Audit Log -->
    <template v-else>
      <div v-if="!canReadAudits" class="panel empty">
        <FileText :size="24" />
        <p>操作审计日志仅对本环境 <strong>运维者（operator）</strong> 与 <strong>管理员（admin）</strong> 开放。</p>
      </div>
      <div v-else class="panel gov-section">
        <form class="audit-filter-form" @submit.prevent="loadAudits(false)">
          <select v-model="auditActionFilter" aria-label="按动作筛选" class="gov-select">
            <option value="">全部变更动作</option>
            <option v-for="act in commonAuditActions" :key="act" :value="act">{{ act }}</option>
          </select>
          <select v-model="auditDecisionFilter" aria-label="按决策筛选" class="gov-select">
            <option value="">全部决策</option>
            <option value="ALLOW">允许（ALLOW）</option>
            <option value="DENY">拒绝（DENY）</option>
          </select>
          <ElInput
            v-model="auditActorFilter"
            aria-label="操作人用户名"
            placeholder="操作人用户名"
            clearable
            style="width: 160px"
          />
          <ElInput
            v-model="auditObjectFilter"
            aria-label="对象 ID"
            placeholder="目标对象 ID"
            clearable
            style="width: 180px"
          />
          <label class="inline-check">
            <input v-model="auditIncludeReads" type="checkbox" />
            <span>包含只读查询</span>
          </label>
          <ElButton type="primary" native-type="submit" :loading="auditsLoading">查询</ElButton>
        </form>

        <p v-if="auditsError" role="alert" style="margin: 10px 0">{{ auditsError }}</p>
        <div v-if="!auditItems.length && !auditsLoading && !auditsError" class="empty">
          当前筛选条件下暂无操作审计记录。
        </div>
        <div v-else-if="auditItems.length" class="gov-table-wrap">
          <table class="gov-table" aria-label="项目操作审计日志">
            <thead>
              <tr>
                <th>时间（UTC）</th>
                <th>动作</th>
                <th>决策</th>
                <th>操作人 / 角色</th>
                <th>目标对象</th>
                <th>结果 / 原因</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in auditItems" :key="row.id">
                <td class="mono">{{ row.created_at ? utc(row.created_at) : '—' }}</td>
                <td class="mono">{{ row.action }}</td>
                <td>
                  <span class="badge" :class="row.decision === 'ALLOW' ? 'ok' : 'danger'">
                    {{ row.decision === 'ALLOW' ? '允许' : '拒绝' }}
                  </span>
                </td>
                <td>
                  <span>{{ row.actor_username ?? row.actor_id ?? '系统' }}</span>
                  <span v-if="row.role" class="muted" style="margin-left: 6px; font-size: 12px">
                    {{ roles[row.role as keyof typeof roles] ?? row.role }}
                  </span>
                </td>
                <td class="mono">
                  <template v-if="row.object_username">{{ row.object_username }} ({{ row.object_id?.slice(0, 10) }})</template>
                  <template v-else>{{ row.object_id ?? '—' }}</template>
                </td>
                <td class="mono">
                  <span>{{ row.result }}</span>
                  <span v-if="row.reason && row.reason !== 'role_permits'" class="muted"> · {{ row.reason }}</span>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-if="auditHasMore" class="audit-more">
          <ElButton :loading="auditsLoading" @click="loadAudits(true)">加载更早记录</ElButton>
        </div>
      </div>
    </template>
  </section>
</template>

<style scoped>
.gov-page {
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.gov-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
  padding: 16px 20px;
}
.gov-title h2 {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  margin: 0;
  font-size: 17px;
}
.gov-head-actions,
.gov-tabs,
.gov-chips {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}
.gov-tabs button {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.gov-kpis {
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
.gov-section {
  padding: 18px 20px;
  min-width: 0;
}
.gov-section h3 {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 0 0 12px;
  font-size: 15px;
}
.gov-bar {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 10px;
  margin-bottom: 14px;
}
.gov-select {
  height: 32px;
  padding: 0 10px;
  border-radius: var(--radius-control);
  background: var(--surface-solid);
  border: 1px solid var(--border-strong);
  color: var(--text-primary);
  font-size: 12.5px;
}
.alert-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.alert-card {
  padding: 12px 14px;
  border-radius: var(--radius-control);
  border: 1px solid var(--border-subtle);
  background: var(--surface-inset);
}
.alert-card.is-active {
  border-color: var(--status-warn);
}
.alert-card.is-critical {
  border-color: var(--status-danger);
}
.alert-card-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
}
.alert-card-title,
.alert-card-links {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}
.alert-next {
  margin: 6px 0 0;
  font-size: 13px;
  color: var(--text-primary);
}
.job-link-chip {
  cursor: pointer;
}
.audit-filter-form {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  margin-bottom: 14px;
}
.inline-check {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  color: var(--text-secondary);
  cursor: pointer;
}
.gov-table-wrap {
  width: 100%;
  max-width: 100%;
  overflow-x: auto;
}
.gov-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
}
.gov-table th,
.gov-table td {
  padding: 8px 10px;
  text-align: left;
  border-bottom: 1px solid var(--border-subtle);
  vertical-align: top;
}
.gov-table th {
  color: var(--text-muted);
  font-weight: 600;
  white-space: nowrap;
}
.audit-more {
  display: flex;
  justify-content: center;
  margin-top: 14px;
}
@media (max-width: 900px) {
  .gov-kpis {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 660px) {
  .gov-table {
    display: table;
    width: max-content;
    min-width: 100%;
  }
  .gov-table thead {
    display: table-header-group;
  }
  .gov-table tbody {
    display: table-row-group;
  }
  .gov-table tr {
    display: table-row;
    border: 0;
    padding: 0;
  }
  .gov-table th,
  .gov-table td {
    display: table-cell;
    white-space: nowrap;
  }
}
</style>
