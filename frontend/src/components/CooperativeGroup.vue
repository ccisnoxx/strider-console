<script setup lang="ts">
import { computed } from 'vue'
import { ElButton } from 'element-plus'
import { ScrollText, Server, SquareTerminal, Users } from 'lucide-vue-next'
import { exits, states, utc, type Attempt, type Detail } from '../api/runs'

const props = defineProps<{
  run: Detail
  selectedExecutionId?: string
}>()

const emit = defineEmits<{
  'inspect-logs': [executionId: string]
  'inspect-events': [executionId: string]
}>()

const coop = computed(() => props.run.cooperation)
const members = computed(() => props.run.attempts)
const showNodeColumn = computed(() => members.value.some(m => Boolean(m.node)))

const outcomeMeta: Record<string, { label: string; state: string }> = {
  running: { label: '协作运行中', state: 'running' },
  partial_pending: { label: '部分成员待启动', state: 'queued' },
  aborting: { label: '单成员异常 · 整组中止中', state: 'failed' },
  member_failed: { label: '单成员失败 · 整组中止', state: 'failed' },
  aborted: { label: '整组已中止', state: 'stopped' },
  not_started: { label: '整组未启动', state: 'NOT_APPLICABLE' },
  unverified: { label: '存在退出未核实成员', state: 'INCOMPLETE' },
  settled_succeeded: { label: '整组已成功结算', state: 'succeeded' },
  settled_failed: { label: '整组已结算 · 业务验收失败', state: 'failed' },
  awaiting_settlement: { label: '全员已退出 · 等待整组结算', state: 'queued' },
  unknown: { label: '状态待核对', state: 'unobserved' },
}

const currentOutcome = computed(
  () => outcomeMeta[coop.value?.outcome ?? 'unknown'] ?? outcomeMeta.unknown,
)

function roleLabel(member: Attempt) {
  if (member.role === 'seeder') return '投种者 (seeder)'
  if (member.role === 'consumer') return `消费者 #${member.slot ?? 0}`
  return member.role ?? '实例'
}

function controlText(member: Attempt) {
  if (member.exit_status === 'NOT_STARTED') return exits.NOT_STARTED
  return states[member.control_status ?? 'unobserved'] ?? member.control_status ?? '未观测'
}
</script>

<template>
  <section v-if="coop" class="panel run-panel coop-group" aria-label="协作实例组">
    <header class="run-row coop-header">
      <div class="coop-title">
        <Users :size="17" />
        <h3>协作实例组</h3>
        <span class="badge info">1 投种者 + {{ coop.consumer_count }} 消费者（共 {{ coop.expected_size }}）</span>
        <b class="status" :data-state="currentOutcome.state">{{ currentOutcome.label }}</b>
      </div>
      <div class="coop-stats mono">
        <span>活跃 <b>{{ coop.active_count }}</b></span>
        <span>成功 <b>{{ coop.succeeded_count }}</b></span>
        <span v-if="coop.failed_count">失败 <b class="danger-num">{{ coop.failed_count }}</b></span>
        <span v-if="coop.stopped_count">停止 <b>{{ coop.stopped_count }}</b></span>
        <span v-if="coop.not_started_count">未启动 <b>{{ coop.not_started_count }}</b></span>
        <span v-if="coop.unverified_count">未核实 <b class="warn-num">{{ coop.unverified_count }}</b></span>
      </div>
    </header>

    <table class="coop-table" aria-label="协作组成员状态">
      <thead>
        <tr>
          <th>角色与实例</th>
          <th v-if="showNodeColumn">节点与槽位</th>
          <th>控制状态</th>
          <th>退出与 Owner</th>
          <th>最近观测（UTC）</th>
          <th>排障入口</th>
        </tr>
      </thead>
      <tbody>
        <tr
          v-for="member in members"
          :key="member.execution_id"
          :class="{ selected: member.execution_id === (selectedExecutionId ?? run.execution_id) }"
        >
          <td>
            <div class="coop-role-cell">
              <strong>{{ roleLabel(member) }}</strong>
              <span v-if="member.execution_id === run.execution_id" class="badge">代表实例</span>
            </div>
            <code class="sub" :title="member.execution_id">{{ member.execution_id.slice(0, 14) }} · {{ member.control_run_id.slice(0, 14) }}</code>
          </td>
          <td v-if="showNodeColumn">
            <span v-if="member.node" class="coop-node">
              <Server :size="13" />
              <code>{{ member.node.id }}</code>
              <span v-if="member.node.slots?.length || member.node.slot != null" class="muted">
                槽位 {{ member.node.slots?.length ? member.node.slots.join(',') : member.node.slot }}
              </span>
            </span>
            <span v-else class="muted">—</span>
          </td>
          <td>
            <span class="status" :data-state="member.exit_status === 'NOT_STARTED' ? 'NOT_APPLICABLE' : (member.control_status ?? 'unobserved')">
              {{ controlText(member) }}
            </span>
            <span v-if="member.activation_stage" class="sub mono">{{ member.activation_stage }}</span>
          </td>
          <td>
            <span>{{ exits[member.exit_status] }}</span>
            <span v-if="member.exit_code !== null" class="mono"> · 退出码 {{ member.exit_code }}</span>
            <span class="sub mono">Owner {{ member.owner_epoch ?? '—' }}</span>
          </td>
          <td>
            <span class="mono">{{ utc(member.observed_at ?? null) }}</span>
            <span v-if="member.observation_failed_at" class="sub stale">核对失败 {{ utc(member.observation_failed_at) }}</span>
          </td>
          <td>
            <div class="coop-actions">
              <ElButton
                size="small"
                :disabled="!member.owner_epoch"
                :title="member.owner_epoch ? '查看该成员实时日志与指标' : '尚未观测到 Owner 代次'"
                @click="emit('inspect-logs', member.execution_id)"
              >
                <SquareTerminal :size="13" />日志
              </ElButton>
              <ElButton size="small" @click="emit('inspect-events', member.execution_id)">
                <ScrollText :size="13" />事件
              </ElButton>
            </div>
          </td>
        </tr>
      </tbody>
    </table>
  </section>
</template>

<style scoped>
.coop-group { margin-bottom: 18px; }
.coop-header { margin-bottom: 14px; gap: 10px 16px; }
.coop-title { display: flex; align-items: center; flex-wrap: wrap; gap: 10px; }
.coop-title h3 { margin: 0; }
.coop-stats { display: flex; flex-wrap: wrap; gap: 8px 14px; font-size: 12.5px; color: var(--text-muted); }
.coop-stats b { color: var(--text-primary); }
.coop-stats .danger-num { color: var(--status-danger); }
.coop-stats .warn-num { color: var(--status-warn); }
.coop-role-cell { display: flex; align-items: center; gap: 7px; flex-wrap: wrap; }
.coop-node { display: inline-flex; align-items: center; gap: 6px; font-size: 12.5px; }
.coop-actions { display: flex; gap: 6px; flex-wrap: wrap; }
.coop-actions .el-button + .el-button { margin-left: 0; }
.coop-table tbody tr.selected td { background: var(--surface-row-selected); }
.coop-table tbody tr.selected td:first-child { box-shadow: inset 3px 0 var(--accent-link); }
</style>
