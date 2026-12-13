<script setup lang="ts">
import { ElButton } from 'element-plus'
import { RefreshCw } from 'lucide-vue-next'
import RunDiagnostics from './RunDiagnostics.vue'
import type { Detail } from '../api/runs'

defineProps<{ run: Detail }>()
defineEmits<{ locate: [target: 'delivery' | 'execution' | 'logs']; refresh: [] }>()
const risks: Record<string, string> = {
  different_batch: '与此前归档的开批身份冲突',
  'batch.output_conflict': '未到期记录与目标端证据不一致，需核对写入',
  'missing.batch_settlement': '执行回执缺少本批结算',
  'batch.no_opening': '未取得本次运行的开批决定',
  'batch.invalid_opening': '开批凭据不完整或有冲突',
  'batch.closer_missing': '缺少执行者的关批确认',
  'batch.no_matching_close': '未取得同批同代的关批回执',
  'batch.missing_schema': '缺少批次证据表或字段',
  'batch.invalid_outcome': '关批计数不一致',
  'batch.unavailable': '批次证据读取失败',
  'batch.binding_mismatch': '协调器或任务源与原部署不符',
  'batch.runner_missing': '缺少同代执行回执或结算有缺口',
  'batch.receipt_mismatch': '本次批次记录与执行回执不符',
  'task.no_run_receipts': '本轮没有留存结算凭据，不能按零条结算',
  'task.receipt_mismatch': '本轮任务凭据与同代回执不一致',
  'task.runner_missing': '缺少同代 Runner 的完整任务结算回执',
  'task.missing_schema': '任务结算表或必要字段缺失',
  'task.binding_mismatch': '任务源与原运行部署不一致', 'task.unavailable': '任务源暂不可读',
  'task.invalid_outcome': '留存的任务结算状态异常',
  'missing.source_settlement': '执行回执报告任务结算有缺口',
  'task.stock_missing': '任务源库存未知', 'task.dispatch_missing': '派发库存未知',
  'task.dispatch_pending': '任务派发尚未排空', source_failed: '本轮有失败任务',
  missing_run_result: '缺少同代 Worker 回执，核对实例日志和退出证明',
  evidence_not_confirmed: '证据尚未确认', exit_unverified: '原实例退出尚未核实',
  'delivery.partial_failure': '部分交付，核对未写入的商品与死信',
  'delivery.incomplete': '交付未完成，核对已提交范围和剩余库存',
  'products.missing': '缺少商品，查看业务键差集', 'products.mismatch': '商品价格不符',
  'products.extra': '出现额外商品', 'products.duplicates': '存在重复商品',
  succeeded_count_conflict: 'Worker 成功数与主表商品数不同，请逐端核对提交',
  'queue.delayed': '队列仍有延迟请求', 'queue.ready': '队列仍有就绪请求',
  'queue.dead': '队列有死信', dead: '存在失败请求', uncertain: '写入结果待核对',
  'execution.stopped': 'Worker 已停止', 'execution.failed': 'Worker 执行失败',
  'control.failed': '控制端报告失败', 'control.stopped': '控制端已停止', nonzero_exit: '进程非零退出',
  pending_events: '仍有待投事件', failed_events: '存在失败事件', receipt_conflict: '回执与控制证据冲突',
}
const kinds: Record<string, string> = { compute: '计算槽', coordinator: '批次协调器', task_source: '任务源', sink: '目标表', queue: '队列', outbox: '事件' }
function explain(reason: string) {
  if (reason.endsWith('.coverage')) return '核对目标端收据覆盖缺口'
  if (reason.endsWith('.inserted_unknown')) return '缺少精确新增证据'
  if (reason.endsWith('.min_inserted')) return '未达最低新增量'
  return risks[reason] ?? '核对原始记录'
}
</script>

<template>
  <div class="run-row">
    <h3>{{ run.manual_review ? '需人工核对' : run.exit_status === 'NOT_STARTED' ? '未启动' : run.settled ? '已结算' : '尚未结算' }}</h3>
    <ElButton @click="$emit('refresh')"><RefreshCw :size="16" />刷新证据</ElButton>
  </div>
  <p v-if="run.freshness === 'stale'" class="warning">现场观测已陈旧，请先核对最后观测时间。</p>
  <p v-if="run.manual_review" class="warning">已转人工，后台不再自动核对。请保留运行与执行编号交由值班人员核查。</p>
  <p v-if="run.spider_kind === 'AirSpider'">AirSpider 现场在进程内，进程退出后不能恢复内存队列。</p>
  <p v-if="run.held.length">占用未释放。先核对原实例退出、队列和写入证据，不要重复启动。</p>
  <div class="run-tools">
    <button class="run-link" @click="$emit('locate', 'execution')">核对执行与退出</button>
    <button class="run-link" @click="$emit('locate', 'delivery')">核对交付与收据</button>
    <button class="run-link" @click="$emit('locate', 'logs')">查看实例日志</button>
  </div>
  <RunDiagnostics v-if="['1.0.0a2+st301.1', '1.0.0a2+st302.1'].includes(run.release.framework_version) && run.project_id === 'catalog'" :key="run.execution_id" :run="run" />
  <h3>{{ run.acceptance_status === 'PENDING' ? '待核对项' : '风险与冲突' }}</h3>
  <p v-if="!run.risks.length && !run.conflicts.length" class="muted">未记录风险或冲突</p>
  <p v-for="reason in new Set([...run.risks, ...run.conflicts])" :key="reason" class="risk">
    {{ explain(reason) }} <code>{{ reason }}</code>
  </p>
  <h3>资源占用</h3>
  <p v-if="!run.held.length">当前无占用</p>
  <p v-for="(item, index) in run.held" :key="index">
    {{ kinds[item.kind] ?? item.kind }} · 代次 {{ item.generation }} · <code>{{ item.reason }}</code>
  </p>
  <h3>库存核对</h3>
  <template v-if="run.inventory">
    <p>队列 · 就绪 {{ run.inventory.queue.ready }} · 处理中 {{ run.inventory.queue.processing }} · 延迟 {{ run.inventory.queue.delayed }}
      · 死信 {{ run.inventory.queue.dead }} · 不确定 {{ run.inventory.queue.uncertain }} · 暂存 {{ run.inventory.queue.staged }}</p>
    <p v-if="run.inventory.task_dispatch && run.inventory.task_dispatch !== 'NOT_APPLICABLE'">
      任务派发 · 活跃 {{ run.inventory.task_dispatch.active }} · 待结算 {{ run.inventory.task_dispatch.unsettled }} · 待处理节点 {{ run.inventory.task_dispatch.pending_nodes }}
    </p>
    <p>事件 · 待投 {{ run.inventory.outbox.pending }} · 已领取 {{ run.inventory.outbox.leased }} · 死信 {{ run.inventory.outbox.dead }}</p>
  </template>
  <p v-else class="muted">{{ run.queue_backend === 'memory' ? '内存队列无外部库存读数' : '无可用库存读数' }}</p>
</template>
