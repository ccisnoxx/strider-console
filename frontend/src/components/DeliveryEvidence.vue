<script setup lang="ts">
import { computed, ref } from 'vue'
import BatchMonitor from './BatchMonitor.vue'
import TaskMonitor from './TaskMonitor.vue'
import { states, verdicts, type Detail } from '../api/runs'

const props = defineProps<{ run: Detail }>()
const opened = ref<string>()
const selected = computed(() => props.run.delivery_summaries?.find(t => t.sink_id === opened.value))
const differences = computed(() => {
  const b = props.run.business
  if (!b) return []
  const { missing, extra, duplicates, mismatch } = b.diff
  return [
    missing.length && '缺少 ' + missing.join('、'),
    extra.length && '多出 ' + extra.join('、'),
    duplicates.length && '重复 ' + duplicates.join('、'),
    ...mismatch.map(m => `${m.key} 应为 ${m.expected_cents} 分，实为 ${m.actual_cents} 分`),
  ].filter(Boolean)
})
const gaps: Record<string, string> = {
  unavailable: '读取失败', invalid_evidence: '证据无效', receipt_mismatch: '提交与收据不匹配',
  request_mismatch: '请求键不齐或多出', no_evidence: '没有提交证据', commit_missing: '提交记录缺失',
  commit_conflict: '同一提交编号存在冲突', binding_mismatch: '连接与快照不符',
}
</script>

<template>
  <TaskMonitor v-if="run.spider_kind === 'TaskSpider'" :run="run" />
  <BatchMonitor v-if="run.spider_kind === 'BatchSpider'" :run="run" />
  <template v-if="run.acceptance_status !== 'NOT_APPLICABLE' || run.batch_monitor?.origin !== 'not_due'">
  <h3>目标端写入</h3>
  <template v-if="run.delivery_summaries?.length">
    <table class="sinks" aria-label="目标端写入">
      <thead><tr><th>目标端</th><th>提交量</th><th>精确新增</th><th>收据覆盖</th><th>详情</th></tr></thead>
      <tbody>
        <tr v-for="item in run.delivery_summaries" :key="item.sink_id">
          <td>{{ item.sink_id }}</td>
          <td><span class="mobile">提交量 </span>{{ item.committed_count ?? '未知' }}{{ item.coverage.complete ? '' : '（小计）' }}</td>
          <td><span class="mobile">精确新增 </span>{{ item.breakdown_ambiguous ? '不可区分' : item.inserted_count ?? '未知' }}</td>
          <td>
            <span class="mobile">收据覆盖 </span>{{ item.coverage.covered ?? '—' }}/{{ item.coverage.receipts ?? '—' }}
            <span v-if="!item.coverage.complete" class="stale">
              {{ item.coverage.gaps.includes('request_mismatch') ? '请求键不匹配' : '有缺口' }}
            </span>
          </td>
          <td>
            <button class="run-link" :aria-label="'查看 ' + item.sink_id" :aria-expanded="opened === item.sink_id"
              @click="opened = opened === item.sink_id ? undefined : item.sink_id">
              {{ opened === item.sink_id ? '收起' : '查看' }}
            </button>
          </td>
        </tr>
      </tbody>
    </table>
    <section v-if="selected" class="run-note" aria-label="提交证据">
      <b>{{ selected.sink_id }} · 修订 {{ selected.revision }}</b>
      <p>{{ selected.evidence_source }} · {{ selected.target_table }} · 影响行数 {{ selected.affected_rows ?? '未知' }} · 更新 {{ selected.updated_count ?? '未知' }}</p>
      <p v-if="selected.breakdown_ambiguous">无法区分新增与更新，不用影响行数推算新增量。</p>
      <p v-for="gap in selected.coverage.gaps" :key="gap" class="stale">{{ gaps[gap] ?? gap }}</p>
      <p v-for="id in selected.coverage.conflicting_ids" :key="id">冲突编号：<code>{{ id }}</code></p>
      <p>提交编号（{{ selected.commit_ids.length }}）</p>
      <div class="commit-ids"><code v-for="id in selected.commit_ids" :key="id">{{ id }}</code></div>
    </section>
  </template>
  <p v-else class="muted">{{ run.delivery_summaries ? '暂无目标端结算证据' : '此版本未提供目标端摘要' }}</p>
  <h3>业务核对</h3>
  <table class="checks" aria-label="业务核对">
    <thead><tr><th>核对对象</th><th>核对结果</th><th>核对要点</th></tr></thead>
    <tbody>
      <tr v-if="run.business">
        <td>商品键与价格</td>
        <td><span class="status" :class="{ ready: !differences.length }">{{ differences.length ? '不一致' : '一致' }}</span></td>
        <td>主表实查 {{ run.business.committed_count }} 件 · 目录规则 {{ run.business.catalog_revision }}
          <div v-for="item in differences" :key="String(item)">{{ item }}</div>
        </td>
      </tr>
      <tr v-else><td>商品键与价格</td><td>未知</td><td>尚无业务读数</td></tr>
      <tr v-if="run.business?.receipt_diff">
        <td>主表收据</td>
        <td>{{ run.business.receipt_diff.missing.length || run.business.receipt_diff.extra.length ? '不一致' : '一致' }}</td>
        <td>缺少 {{ run.business.receipt_diff.missing.join('、') || '0' }} · 多出 {{ run.business.receipt_diff.extra.join('、') || '0' }}</td>
      </tr>
      <template v-for="target in run.delivery_summaries" :key="target.sink_id">
        <tr v-if="target.min_inserted">
          <td>最低新增量</td>
          <td>{{ verdicts[target.min_inserted.verdict] }}</td>
          <td>{{ target.sink_id }} · 要求 {{ Number.isSafeInteger(target.min_inserted.minimum) ? target.min_inserted.minimum : '超过浏览器安全整数范围' }}</td>
        </tr>
      </template>
    </tbody>
  </table>
  </template>
  <h3>Worker 回执</h3>
  <template v-if="run.run_result">
    <p>{{ ['TaskSpider', 'BatchSpider'].includes(run.spider_kind ?? '') ? '请求执行' : '执行' }}：{{ run.run_result.execution_status ? states[run.run_result.execution_status] : '未知' }}
      · 请求成功 {{ run.run_result.succeeded ?? '未知' }} · 死信 {{ run.run_result.dead ?? '未知' }}
      · 不确定写入 {{ run.run_result.uncertain ?? '未知' }}</p>
    <p>待投事件 {{ run.run_result.pending_events ?? '未知' }} · 失败事件 {{ run.run_result.failed_events ?? '未知' }}</p>
    <p v-if="run.run_result.missing_evidence?.length">缺失：{{ run.run_result.missing_evidence.join('、') }}</p>
  </template>
  <p v-else-if="run.exit_status === 'NOT_STARTED'" class="muted">未启动，无 Worker 回执。</p>
  <p v-else-if="run.evidence_status === 'PENDING'" class="muted">正在等待本次执行的回执。</p>
  <p v-else class="muted">未取得同代 RunResult，不能从退出码推断交付结果。</p>
</template>
