<script setup lang="ts">
import { computed } from 'vue'
import LogViewport from './shared/LogViewport.vue'
import { exits, states, type Attempt, type Detail } from '../api/runs'

const props = defineProps<{ run: Detail; selectedExecutionId?: string }>()
const emit = defineEmits<{ 'select-execution': [executionId: string] }>()

const activeMember = computed<Attempt | undefined>(() => {
  if (!props.run.cooperation) return undefined
  const targetId = props.selectedExecutionId ?? props.run.execution_id
  return props.run.attempts.find(m => m.execution_id === targetId) ?? props.run.attempts[0]
})

const effectiveExecutionId = computed(() => activeMember.value?.execution_id ?? props.run.execution_id)
const effectiveOwnerEpoch = computed(() =>
  activeMember.value ? (activeMember.value.owner_epoch ?? null) : props.run.owner_epoch,
)
const effectiveLogCap = computed(() => activeMember.value?.log_capabilities ?? props.run.capabilities?.logs)

function memberLabel(m: Attempt) {
  const base = m.role === 'seeder' ? '投种者' : m.role === 'consumer' ? `消费者 #${m.slot ?? 0}` : (m.role ?? '实例')
  const state = m.exit_status === 'NOT_STARTED' ? exits.NOT_STARTED : (states[m.control_status ?? 'unobserved'] ?? '')
  return m.node ? `${base} · ${m.node.id} · ${state}` : `${base} · ${state}`
}
</script>

<template>
  <div v-if="run.cooperation && run.attempts.length > 1" class="member-switcher" role="tablist" aria-label="切换协作实例日志">
    <span class="muted">实例成员：</span>
    <button
      v-for="m in run.attempts"
      :key="m.execution_id"
      type="button"
      role="tab"
      class="member-pill"
      :aria-selected="m.execution_id === effectiveExecutionId"
      @click="emit('select-execution', m.execution_id)"
    >
      <span
        class="dot"
        :data-state="m.exit_status === 'NOT_STARTED' ? 'NOT_APPLICABLE' : (m.control_status ?? 'unobserved')"
      />
      <span>{{ memberLabel(m) }}</span>
    </button>
  </div>
  <LogViewport
    :key="effectiveExecutionId + ':' + effectiveOwnerEpoch"
    :run="run"
    :execution-id="effectiveExecutionId"
    :owner-epoch="effectiveOwnerEpoch"
    :log-capabilities="effectiveLogCap"
  />
</template>

<style scoped>
.member-switcher {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-bottom: 14px;
  padding: 10px 12px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
  font-size: 12.5px;
}
.member-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 5px 11px;
  border-radius: 999px;
  border: 1px solid var(--border-subtle);
  background: var(--surface-solid);
  color: var(--text-secondary);
  font-size: 12.5px;
  transition: border-color 140ms ease, color 140ms ease, background-color 140ms ease;
}
.member-pill:hover {
  border-color: var(--border-strong);
  color: var(--text-primary);
}
.member-pill[aria-selected='true'] {
  border-color: var(--accent-link);
  background: var(--surface-row-selected);
  color: var(--text-primary);
  font-weight: 580;
}
.member-pill .dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--status-neutral);
}
.member-pill .dot[data-state='succeeded'] { background: var(--status-ok); }
.member-pill .dot[data-state='failed'] { background: var(--status-danger); }
.member-pill .dot[data-state='running'],
.member-pill .dot[data-state='queued'] { background: var(--status-info); }
</style>
