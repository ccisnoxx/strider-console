<script setup lang="ts">
import { computed, ref } from 'vue'

export type ChartSeries = {
  key: string
  label: string
  color: string
  values: (number | null)[]
}

export type ChartMarker = {
  index: number
  label: string
}

const props = withDefaults(
  defineProps<{
    title: string
    subtitle?: string
    labels: string[]
    series: ChartSeries[]
    mode?: 'line' | 'bar'
    unit?: string
    yMin?: number
    yMax?: number
    threshold?: number | null
    markers?: ChartMarker[]
    highlightIndex?: number | null
    height?: number
  }>(),
  {
    mode: 'line',
    unit: '',
    threshold: null,
    markers: () => [],
    highlightIndex: null,
    height: 196,
  },
)

const emit = defineEmits<{ select: [index: number] }>()

const W = 680
const PAD_L = 46
const PAD_R = 16
const PAD_T = 16
const PAD_B = 28
const hovered = ref<number | null>(null)

const plotW = W - PAD_L - PAD_R
const plotH = computed(() => props.height - PAD_T - PAD_B)

const bounds = computed(() => {
  const nums: number[] = []
  for (const s of props.series) {
    for (const v of s.values) {
      if (v !== null && Number.isFinite(v)) nums.push(v)
    }
  }
  if (props.threshold !== null && Number.isFinite(props.threshold)) nums.push(props.threshold)
  const rawMin = props.yMin !== undefined ? props.yMin : Math.min(0, ...(nums.length ? nums : [0]))
  const rawMax = props.yMax !== undefined ? props.yMax : Math.max(1, ...(nums.length ? nums : [1]))
  const span = rawMax - rawMin || 1
  return { min: rawMin, max: rawMax, span }
})

function xAt(idx: number): number {
  const n = props.labels.length
  if (n <= 1) return PAD_L + plotW / 2
  return PAD_L + (idx / (n - 1)) * plotW
}

function yAt(val: number): number {
  const ratio = (val - bounds.value.min) / bounds.value.span
  return PAD_T + plotH.value * (1 - Math.max(0, Math.min(1, ratio)))
}

function lineSegments(values: (number | null)[]): string[] {
  const paths: string[] = []
  let current: string[] = []
  values.forEach((v, idx) => {
    if (v === null || !Number.isFinite(v)) {
      if (current.length) {
        paths.push(current.join(' '))
        current = []
      }
      return
    }
    const cmd = current.length === 0 ? 'M' : 'L'
    current.push(`${cmd}${xAt(idx).toFixed(1)},${yAt(v).toFixed(1)}`)
  })
  if (current.length) paths.push(current.join(' '))
  return paths
}

const yTicks = computed(() => {
  const { min, max } = bounds.value
  const mid = min + (max - min) / 2
  return [max, mid, min].map(v => ({
    val: v,
    y: yAt(v),
    text: props.unit === '%' ? `${Math.round(v * 100)}%` : formatCompact(v),
  }))
})

function formatCompact(v: number): string {
  if (Math.abs(v) >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`
  if (Math.abs(v) >= 1000) return `${(v / 1000).toFixed(1)}k`
  return Number.isInteger(v) ? String(v) : v.toFixed(1)
}

function formatVal(v: number | null): string {
  if (v === null || !Number.isFinite(v)) return '未采集'
  if (props.unit === '%') return `${(v * 100).toFixed(1)}%`
  const formatted = Number.isInteger(v) ? String(v) : v.toFixed(2)
  return props.unit ? `${formatted} ${props.unit}` : formatted
}

function isFiniteNum(v: number | null | undefined): v is number {
  return v !== null && v !== undefined && Number.isFinite(v)
}

function hitRange(idx: number): { x: number; width: number } {
  const n = props.labels.length
  if (n <= 1) return { x: PAD_L, width: plotW }
  const step = plotW / (n - 1)
  const left = idx === 0 ? PAD_L : xAt(idx) - step / 2
  const right = idx === n - 1 ? W - PAD_R : xAt(idx) + step / 2
  return { x: left, width: Math.max(1, right - left) }
}

function barRect(v: number): { y: number; height: number } {
  const baseline = props.height - PAD_B
  const rawY = yAt(v)
  const rawH = Math.max(0, baseline - rawY)
  if (v <= 0 || rawH <= 0) return { y: baseline, height: 0 }
  const h = Math.max(2, rawH)
  return { y: baseline - h, height: h }
}

const activeIdx = computed(() => hovered.value ?? props.highlightIndex ?? null)
const barWidth = computed(() => {
  const n = Math.max(1, props.labels.length)
  const sc = Math.max(1, props.series.length)
  return Math.max(4, Math.min(20, ((plotW / n) * 0.65) / sc))
})
</script>

<template>
  <section class="chart-card">
    <header class="chart-head">
      <div>
        <h4>{{ title }}</h4>
        <span v-if="subtitle" class="muted">{{ subtitle }}</span>
      </div>
      <div class="chart-legend">
        <span v-for="s in series" :key="s.key" class="legend-item">
          <i :style="{ background: s.color }" />{{ s.label }}
        </span>
      </div>
    </header>

    <p v-if="!labels.length" class="empty chart-empty">当前时间窗口暂无可绘制数据</p>
    <div v-else class="chart-wrap">
      <svg :viewBox="`0 0 ${W} ${height}`" class="chart-svg" role="img" :aria-label="title">
        <g v-for="tick in yTicks" :key="tick.text + tick.y">
          <line
            :x1="PAD_L"
            :x2="W - PAD_R"
            :y1="tick.y"
            :y2="tick.y"
            stroke="var(--border-subtle)"
            stroke-dasharray="3 3"
          />
          <text :x="PAD_L - 8" :y="tick.y + 4" text-anchor="end" class="axis-text">{{ tick.text }}</text>
        </g>

        <g v-if="isFiniteNum(threshold)">
          <line
            :x1="PAD_L"
            :x2="W - PAD_R"
            :y1="yAt(threshold)"
            :y2="yAt(threshold)"
            stroke="var(--status-warn)"
            stroke-dasharray="5 4"
            stroke-width="1.2"
          />
        </g>

        <g v-for="m in markers" :key="`m-${m.index}`">
          <line
            :x1="xAt(m.index)"
            :x2="xAt(m.index)"
            :y1="PAD_T"
            :y2="height - PAD_B"
            stroke="var(--accent-link)"
            stroke-dasharray="2 3"
            stroke-opacity="0.7"
          />
          <text :x="xAt(m.index) + 3" :y="PAD_T + 10" class="marker-text">{{ m.label }}</text>
        </g>

        <template v-if="mode === 'bar'">
          <g v-for="(s, sIdx) in series" :key="s.key">
            <template v-for="(v, idx) in s.values" :key="`${s.key}-${idx}`">
              <rect
                v-if="isFiniteNum(v) && barRect(v).height > 0"
                :x="xAt(idx) - (series.length * barWidth) / 2 + sIdx * barWidth"
                :y="barRect(v).y"
                :width="Math.max(2, barWidth - 1)"
                :height="barRect(v).height"
                :fill="s.color"
                :opacity="activeIdx === null || activeIdx === idx ? 0.9 : 0.45"
                rx="2"
                class="clickable"
                @mouseenter="hovered = idx"
                @mouseleave="hovered = null"
                @click="emit('select', idx)"
              />
            </template>
          </g>
        </template>

        <template v-else>
          <g v-for="s in series" :key="s.key">
            <path
              v-for="(d, pIdx) in lineSegments(s.values)"
              :key="`${s.key}-p-${pIdx}`"
              :d="d"
              fill="none"
              :stroke="s.color"
              stroke-width="2"
              stroke-linecap="round"
              stroke-linejoin="round"
            />
            <template v-for="(v, idx) in s.values" :key="`${s.key}-dot-${idx}`">
              <circle
                v-if="isFiniteNum(v)"
                :cx="xAt(idx)"
                :cy="yAt(v)"
                :r="activeIdx === idx ? 5 : 3.2"
                :fill="s.color"
                stroke="var(--surface-solid)"
                stroke-width="1.5"
                class="clickable"
                @mouseenter="hovered = idx"
                @mouseleave="hovered = null"
                @click="emit('select', idx)"
              />
            </template>
          </g>
        </template>

        <rect
          v-for="(_, idx) in labels"
          :key="`hit-${idx}`"
          :x="hitRange(idx).x"
          :y="PAD_T"
          :width="hitRange(idx).width"
          :height="plotH"
          fill="transparent"
          class="clickable"
          @mouseenter="hovered = idx"
          @mouseleave="hovered = null"
          @click="emit('select', idx)"
        />
        <text :x="PAD_L" :y="height - 8" text-anchor="start" class="axis-text">{{ labels[0] }}</text>
        <text v-if="labels.length > 1" :x="W - PAD_R" :y="height - 8" text-anchor="end" class="axis-text">
          {{ labels[labels.length - 1] }}
        </text>
      </svg>

      <div v-if="activeIdx !== null && labels[activeIdx]" class="chart-tooltip">
        <strong class="mono">{{ labels[activeIdx] }}</strong>
        <span v-for="s in series" :key="s.key">
          <i :style="{ background: s.color }" />{{ s.label }}：<b>{{ formatVal(s.values[activeIdx] ?? null) }}</b>
        </span>
        <span class="muted">（点击点位可下钻该次运行）</span>
      </div>
    </div>
  </section>
</template>

<style scoped>
.chart-card {
  border: 1px solid var(--border-subtle);
  border-radius: var(--radius-control);
  background: var(--surface-inset);
  padding: 12px 14px;
}
.chart-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 8px;
  margin-bottom: 8px;
}
.chart-head h4 { margin: 0; font-size: 14px; color: var(--text-primary); }
.chart-head .muted { font-size: 12px; margin-left: 6px; }
.chart-legend { display: flex; flex-wrap: wrap; gap: 10px; font-size: 12px; color: var(--text-secondary); }
.legend-item { display: inline-flex; align-items: center; gap: 5px; }
.legend-item i, .chart-tooltip i {
  display: inline-block; width: 8px; height: 8px; border-radius: 50%;
}
.chart-svg { width: 100%; height: auto; display: block; overflow: visible; }
.axis-text { fill: var(--text-muted); font-size: 11px; font-family: var(--font-mono); }
.marker-text { fill: var(--accent-link); font-size: 10px; font-family: var(--font-mono); }
.clickable { cursor: pointer; }
.chart-tooltip {
  margin-top: 6px;
  padding: 6px 10px;
  border-radius: var(--radius-control);
  background: var(--surface-solid);
  border: 1px solid var(--border-subtle);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 14px;
  font-size: 12px;
  color: var(--text-secondary);
}
.chart-tooltip b { color: var(--text-primary); font-family: var(--font-mono); }
.chart-empty { margin: 18px 0; text-align: center; }
</style>
