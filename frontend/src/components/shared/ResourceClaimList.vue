<script setup lang="ts">
export type ClaimItem = {
  kind: string
  generation: number
  reason: string | null
  resource_key?: string
}

defineProps<{
  claims: ClaimItem[]
  ownerEpoch?: number | null
  executionId?: string
  inventoryState?: 'IDLE' | 'BUSY' | 'UNKNOWN'
}>()

const kindLabels: Record<string, string> = {
  compute: '计算槽',
  coordinator: '批次协调器',
  task_source: '任务源',
  sink: '目标表',
  sink_partition: '目标表分区',
  sink_concurrent: '并发目标表',
  queue: '队列',
  outbox: '事件 Outbox',
  session: '共享会话',
}

const inventoryMeta: Record<'IDLE' | 'BUSY' | 'UNKNOWN', { label: string; cls: string }> = {
  IDLE: { label: '库存已核验（无在途租约）', cls: 'ok' },
  BUSY: { label: '存在在途租约（禁止核销）', cls: 'danger' },
  UNKNOWN: { label: '库存 UNKNOWN（禁止核销）', cls: 'warn' },
}
</script>

<template>
  <section class="claim-list" aria-label="资源占用">
    <div class="claim-header">
      <h3>资源占用 <span class="count">{{ claims.length }}</span></h3>
      <span v-if="inventoryState" class="badge" :class="inventoryMeta[inventoryState].cls">
        {{ inventoryMeta[inventoryState].label }}
      </span>
    </div>

    <div v-if="executionId || ownerEpoch != null" class="claim-holder">
      <span v-if="executionId">持有实例 <code>{{ executionId }}</code></span>
      <span v-if="ownerEpoch != null">Owner <code>#{{ ownerEpoch }}</code></span>
    </div>

    <p v-if="!claims.length" class="muted">当前无残留资源占用</p>
    <div v-else class="claim-items">
      <div v-for="(item, idx) in claims" :key="item.resource_key ?? `${item.kind}:${item.generation}:${idx}`" class="claim-card">
        <div class="claim-card-top">
          <strong>{{ kindLabels[item.kind] ?? item.kind }}</strong>
          <span class="badge info mono">代次 #{{ item.generation }}</span>
          <code v-if="item.reason" class="claim-reason">{{ item.reason }}</code>
        </div>
        <code v-if="item.resource_key" class="claim-key">{{ item.resource_key }}</code>
      </div>
    </div>
  </section>
</template>

<style scoped>
.claim-list {
  display: grid;
  gap: 10px;
}
.claim-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.claim-header h3 {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 0;
}
.claim-holder {
  display: flex;
  flex-wrap: wrap;
  gap: 6px 16px;
  font-size: 12.5px;
  color: var(--text-muted);
}
.claim-items {
  display: grid;
  gap: 8px;
}
.claim-card {
  display: grid;
  gap: 5px;
  padding: 10px 12px;
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  border: 1px solid var(--border-subtle);
}
.claim-card-top {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}
.claim-reason {
  font-size: 12px;
  color: var(--text-secondary);
}
.claim-key {
  font-size: 11.5px;
  color: var(--text-muted);
  word-break: break-all;
}
</style>
