<script setup lang="ts">
import { nextTick, onMounted, onUnmounted, ref } from 'vue'
import { ElButton } from 'element-plus'
import { message } from '../api'
import { readLogs, type Detail, type LogEvent } from '../api/runs'

// 父视图按执行和代次重建此组件。仅在整页读取成功后推进游标。
const props = defineProps<{ run: Detail }>()
const records = ref<LogEvent[]>([])
const metric = ref<Extract<LogEvent, { type: 'metric' }>>()
const closed = ref(false)
const paused = ref(false)
const error = ref('')
const trimmed = ref(false)
const output = ref<HTMLElement>()
let cursor: string | undefined
let timer: number
let sequence = 0

const gaps: Record<string, string> = {
  unavailable: '日志目录不可读', collector_interrupted: '采集器中断', expired: '早期日志已轮转',
  write_failed: '日志写入失败', backpressure: '缓冲区积压', line_too_long: '日志行过长',
  metrics_missing: '指标缺样', metrics_interrupted: '指标中断', metrics_unavailable: '指标不可读',
  remote_logs_unconfigured: 'Docker 远程节点尚未接入日志存储或节点代理',
  remote_logs_unavailable: '远程节点尚未落盘或暂未同步到中央日志目录',
  remote_proxy_unavailable: '受控节点日志代理暂不可达',
  logs_unconfigured: '平台未配置日志目录',
}
const modeLabels: Record<string, string> = {
  local_journal: '本地日志卷', central_journal: '中央共享日志', node_proxy: '受控节点代理', unconfigured: '未接入',
}
function formatFields(fields?: Record<string, string | number | boolean>) {
  if (!fields) return ''
  return Object.entries(fields).map(([k, v]) => `${k}=${v}`).join(' ')
}

function pause() {
  sequence++
  clearTimeout(timer)
  paused.value = true
}

async function follow() {
  if (!props.run.owner_epoch) return
  if (props.run.capabilities && !props.run.capabilities.logs.available) {
    paused.value = true
    return
  }
  paused.value = false
  error.value = ''
  const current = ++sequence
  try {
    const page = await readLogs(props.run, cursor)
    if (current !== sequence) return
    const box = output.value
    const atBottom = box && box.scrollHeight - box.scrollTop - box.clientHeight < 16
    for (const event of page.events) {
      records.value.push(event)
      if (event.type === 'metric') metric.value = event
    }
    if (records.value.length > 500) {
      records.value = records.value.slice(-500)
      trimmed.value = true
    }
    cursor = page.next_cursor ?? undefined
    closed.value = page.closed
    if (page.gap) {
      error.value = gaps[page.gap] ?? page.gap
      pause()
    } else if (!page.closed) {
      timer = window.setTimeout(follow, page.events.length ? 250 : 1500)
    }
    if (atBottom) {
      await nextTick()
      box.scrollTop = box.scrollHeight
    }
  } catch (e) {
    if (current !== sequence) return
    error.value = message(e)
    pause()
  }
}

onMounted(follow)
onUnmounted(pause)
</script>

<template>
  <p v-if="run.capabilities" class="muted">
    执行后端：{{ run.capabilities.execution_backend }} · 日志采集：{{ modeLabels[run.capabilities.logs.mode] ?? run.capabilities.logs.mode }}
  </p>
  <p v-if="run.capabilities && !run.capabilities.logs.available" class="warning">
    {{ (run.capabilities.logs.reason && gaps[run.capabilities.logs.reason]) ?? '当前后端未接入日志与即时指标采集。' }}
  </p>
  <p v-else-if="!run.owner_epoch" class="muted">尚无已观测的 Owner 代次，不能读取实例日志。</p>
  <template v-else>
    <div class="run-row log-header">
      <code>{{ run.execution_id }} · Owner {{ run.owner_epoch }}</code>
      <span v-if="closed">日志已封口</span>
      <ElButton v-else-if="paused" @click="follow">继续读取</ElButton>
      <ElButton v-else @click="pause">暂停读取</ElButton>
    </div>
    <p v-if="error" role="alert">{{ error }}</p>
    <p v-if="metric" class="run-note">
      最近采样 #{{ metric.sample }} · 成功 {{ metric.succeeded }} · 失败 {{ metric.failed }}
      · 成功率 {{ metric.success_ratio === null ? '—' : (100 * metric.success_ratio).toFixed(1) + '%' }}
      · 就绪 {{ metric.ready }} · 处理中 {{ metric.processing ?? '—' }}
      · 待写 {{ metric.sink_pending ?? '—' }} · 待投事件 {{ metric.events_pending ?? '—' }}
      <template v-if="metric.custom && Object.keys(metric.custom).length">
        · 扩展 {{ Object.entries(metric.custom).map(([k, v]) => `${k}=${v}`).join(' ') }}
      </template>
    </p>
    <p v-if="trimmed" class="muted">此窗口仅保留最近 500 条。重新打开此页签可从最早保留段读取。</p>
    <div ref="output" class="log-lines" role="log" aria-label="实例日志（UTC）" tabindex="0">
      <div v-if="!records.length">暂无日志记录</div>
      <div v-for="item in records" :key="item.cursor" :data-type="item.type">
        <time v-if="item.at">{{ new Date(item.at * 1000).toISOString().slice(11, 23) }} UTC</time>
        <span v-if="item.type === 'log'">
          {{ item.stream }} <template v-if="item.level">[{{ item.level }}] </template><template v-if="item.component">{{ item.component }} </template>{{ item.message }}<template v-if="item.fields"> {{ formatFields(item.fields) }}</template>
        </span>
        <span v-else-if="item.type === 'metric'">采样 #{{ item.sample }} · 成功 {{ item.succeeded }} · 失败 {{ item.failed }} · 就绪 {{ item.ready }}</span>
        <span v-else-if="item.type === 'gap'">缺口 · {{ gaps[item.reason] ?? item.reason }}
          {{ item.count ?? '' }}{{ item.metrics_lost ? '（含指标）' : '' }}</span>
        <span v-else>日志结束</span>
      </div>
    </div>
  </template>
</template>
