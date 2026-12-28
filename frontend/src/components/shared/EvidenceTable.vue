<script setup lang="ts">
import { computed, onUnmounted, reactive, ref, watch } from 'vue'
import { ElButton } from 'element-plus'
import { message } from '../../api'
import { readRunCommits, verdicts, type Detail } from '../../api/runs'

const props = defineProps<{ run: Detail }>()

const opened = ref<string>()
const selected = computed(() => props.run.delivery_summaries?.find(t => t.sink_id === opened.value))
const minInsertedTargets = computed(() => (props.run.delivery_summaries ?? []).filter(t => t.min_inserted))

type SinkCommitState = {
  rows: string[]
  cursor: string | null
  hasMore: boolean
  loading: boolean
  error: string
  seq: number
}

const sinkStates = reactive<Record<string, SinkCommitState>>({})
let disposed = false

function contextKey(runId: string, sinkId: string, revision: number) {
  return `${runId}\0${sinkId}\0${revision}`
}

const activeKey = computed(() =>
  selected.value
    ? contextKey(props.run.crawl_run_id, selected.value.sink_id, selected.value.revision)
    : undefined,
)

const activeState = computed<SinkCommitState | undefined>(() =>
  activeKey.value ? sinkStates[activeKey.value] : undefined,
)

function ensureState(key: string): SinkCommitState {
  if (!sinkStates[key]) {
    sinkStates[key] = { rows: [], cursor: null, hasMore: false, loading: false, error: '', seq: 0 }
  }
  return sinkStates[key]
}

function invalidateKey(key: string | undefined) {
  if (!key) return
  const state = sinkStates[key]
  if (!state) return
  state.seq++
  state.loading = false
}

watch(activeKey, (_next, prev) => {
  invalidateKey(prev)
})

watch(() => props.run.crawl_run_id, () => {
  for (const key of Object.keys(sinkStates)) {
    sinkStates[key].seq++
    delete sinkStates[key]
  }
  opened.value = undefined
})

onUnmounted(() => {
  disposed = true
  for (const key of Object.keys(sinkStates)) {
    sinkStates[key].seq++
  }
})

async function loadMoreCommits(reset = false) {
  const target = selected.value
  const key = activeKey.value
  if (!target || !key) return
  const runId = props.run.crawl_run_id
  const sink = target.sink_id
  const state = ensureState(key)
  if (state.loading) return
  const seq = ++state.seq
  state.loading = true
  state.error = ''
  const cursor = reset ? undefined : state.cursor ?? undefined
  try {
    const res = await readRunCommits(runId, {
      sinkId: sink,
      cursor,
      limit: 50,
    })
    if (disposed || activeKey.value !== key || sinkStates[key] !== state || state.seq !== seq) return
    const ids = res.items.map(i => i.commit_id)
    state.rows = reset ? ids : [...state.rows, ...ids]
    state.cursor = res.next_cursor
    state.hasMore = res.has_more
  } catch (e) {
    if (disposed || activeKey.value !== key || sinkStates[key] !== state || state.seq !== seq) return
    state.error = message(e)
  } finally {
    if (!disposed && sinkStates[key] === state && state.seq === seq) {
      state.loading = false
    }
  }
}

const gaps: Record<string, string> = {
  unavailable: '读取失败',
  invalid_evidence: '证据无效',
  receipt_mismatch: '提交与收据不匹配',
  unexpected_sink: '发现冻结范围外的写入目标，需核对收据与提交',
  no_evidence: '没有提交证据',
  commit_missing: '提交记录缺失',
  commit_conflict: '同一提交编号存在冲突',
  binding_mismatch: '连接与快照不符',
  evidence_scan_incomplete: '提交证据尚未增量扫描封口',
  write_policy_mismatch: '实际写入策略与冻结并发策略不符',
}
</script>

<template>
  <h3>目标端写入</h3>
  <template v-if="run.delivery_summaries?.length">
    <table class="sinks" aria-label="目标端写入">
      <thead>
        <tr>
          <th>目标端</th>
          <th>提交量</th>
          <th>精确新增</th>
          <th>收据覆盖</th>
          <th>详情</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in run.delivery_summaries" :key="item.sink_id" :class="{ activeRow: opened === item.sink_id }">
          <td>
            <div class="sink-name">
              <b>{{ item.sink_id }}</b>
              <span v-if="item.watermark" class="badge" :class="item.watermark.sealed ? 'ok' : 'warn'">
                {{ item.watermark.sealed ? '已封口' : '未封口' }}
              </span>
            </div>
            <code class="sub">{{ item.target_table }} · 修订 {{ item.revision }}</code>
          </td>
          <td>
            <span class="mobile">提交量 </span>
            <span class="mono">{{ item.committed_count ?? '未知' }}</span>
            <span v-if="!item.coverage.complete" class="muted">（小计）</span>
          </td>
          <td>
            <span class="mobile">精确新增 </span>
            <span class="mono">{{ item.breakdown_ambiguous ? '不可区分' : item.inserted_count ?? '未知' }}</span>
          </td>
          <td>
            <span class="mobile">收据覆盖 </span>
            <span class="mono">{{ item.coverage.covered ?? '—' }}/{{ item.coverage.receipts ?? '—' }}</span>
            <span v-if="!item.coverage.complete" class="badge warn" style="margin-left: 6px">有缺口</span>
            <span v-if="item.coverage.conflict_count" class="badge danger" style="margin-left: 6px">
              冲突 {{ item.coverage.conflict_count }}
            </span>
          </td>
          <td>
            <button
              type="button"
              class="run-link"
              :aria-label="'查看 ' + item.sink_id"
              :aria-expanded="opened === item.sink_id"
              @click="opened = opened === item.sink_id ? undefined : item.sink_id"
            >
              {{ opened === item.sink_id ? '收起' : '查看' }}
            </button>
          </td>
        </tr>
      </tbody>
    </table>

    <section v-if="selected" class="run-note evidence-drawer" aria-label="提交证据">
      <div class="run-row">
        <b>{{ selected.sink_id }} · 修订 {{ selected.revision }}</b>
        <span class="muted mono">{{ selected.evidence_source }} · {{ selected.target_table }}</span>
      </div>
      <p>
        影响行数 <span class="mono">{{ selected.affected_rows ?? '未知' }}</span>
        · 更新 <span class="mono">{{ selected.updated_count ?? '未知' }}</span>
        <template v-if="selected.watermark">
          · 水位 {{ selected.watermark.sealed ? '已封口' : '未封口' }}
          <template v-if="selected.watermark.source_total != null">（源总数 {{ selected.watermark.source_total }}）</template>
        </template>
      </p>
      <p v-if="selected.breakdown_ambiguous" class="warning">
        无法区分新增与更新，不用影响行数推算新增量。
      </p>
      <p v-for="gap in selected.coverage.gaps" :key="gap" class="stale">
        缺口：{{ gaps[gap] ?? gap }}
      </p>
      <p v-for="id in selected.coverage.conflicting_ids" :key="id" class="stale">
        冲突编号：<code>{{ id }}</code>
      </p>
      <p>
        提交编号（共 {{ selected.commit_count ?? selected.commit_ids.length }} 条<template v-if="selected.commit_ids_truncated">，摘要仅预览前 {{ selected.commit_ids.length }} 条</template>）
        <template v-if="selected.commit_range">
          · 范围 <code>{{ selected.commit_range.first.slice(0, 8) }}..{{ selected.commit_range.last.slice(0, 8) }}</code>
        </template>
      </p>
      <div class="commit-ids">
        <code v-for="id in (activeState?.rows.length ? activeState.rows : selected.commit_ids)" :key="id">{{ id }}</code>
        <span v-if="!(activeState?.rows.length ? activeState.rows : selected.commit_ids).length" class="muted">暂无提交编号</span>
      </div>
      <p v-if="selected.commit_ids_truncated && !activeState?.rows.length">
        <ElButton size="small" :loading="activeState?.loading ?? false" @click="loadMoreCommits(true)">
          分页查看全部提交编号
        </ElButton>
      </p>
      <p v-else-if="activeState?.hasMore">
        <ElButton size="small" :loading="activeState?.loading ?? false" @click="loadMoreCommits(false)">
          加载更多提交编号
        </ElButton>
      </p>
      <p v-if="activeState?.error" role="alert">{{ activeState.error }}</p>
    </section>
  </template>
  <p v-else class="muted">{{ run.delivery_summaries ? '暂无目标端结算证据' : '此版本未提供目标端摘要' }}</p>

  <template v-if="minInsertedTargets.length">
    <h3>交付门槛</h3>
    <table class="checks" aria-label="交付门槛">
      <thead>
        <tr>
          <th>核对对象</th>
          <th>核对结果</th>
          <th>核对要点</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="target in minInsertedTargets" :key="target.sink_id">
          <td>最低新增量</td>
          <td>
            <span class="status" :data-state="target.min_inserted!.verdict">
              {{ verdicts[target.min_inserted!.verdict] }}
            </span>
          </td>
          <td>
            {{ target.sink_id }} · 要求
            <span class="mono">
              {{ Number.isSafeInteger(target.min_inserted!.minimum) ? target.min_inserted!.minimum : '超过浏览器安全整数范围' }}
            </span>
          </td>
        </tr>
      </tbody>
    </table>
  </template>
</template>

<style scoped>
.sink-name {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 7px;
}
.activeRow td {
  background: var(--surface-row-selected);
}
.evidence-drawer {
  margin-top: 12px;
}
</style>
