import { RequestError } from '../api'
import type { ParamRule, ParamValue } from '../api/jobs'
import type { RawParamMap } from '../components/shared/ParameterFields.vue'

export function initialRawParams(
  schema: Record<string, ParamRule>,
  current?: Record<string, ParamValue> | null,
): RawParamMap {
  const out: RawParamMap = {}
  for (const [key, rule] of Object.entries(schema)) {
    const val = current && key in current ? current[key] : rule.default
    const t = rule.type ?? 'integer'
    out[key] = t === 'boolean' ? Boolean(val) : String(val)
  }
  return out
}

export function validateRawParams(
  schema: Record<string, ParamRule>,
  rawValues: RawParamMap,
): Record<string, ParamValue> {
  const parsed: Record<string, ParamValue> = {}
  for (const [key, rule] of Object.entries(schema)) {
    const t = rule.type ?? 'integer'
    const raw = rawValues[key]
    if (t === 'boolean') {
      parsed[key] = Boolean(raw)
      continue
    }
    if (t === 'enum' && 'values' in rule) {
      const text = String(raw ?? '')
      if (!rule.values.includes(text)) {
        throw new RequestError(`${key} 必须是已声明的枚举值之一。`)
      }
      parsed[key] = text
      continue
    }
    if (t === 'string' && 'maxLength' in rule) {
      const text = String(raw ?? '')
      const min = rule.minLength ?? 0
      if (text.length < min || text.length > rule.maxLength) {
        throw new RequestError(`${key} 长度必须在 ${min}～${rule.maxLength} 字符之间。`)
      }
      if (rule.pattern) {
        try {
          if (!new RegExp(`^(?:${rule.pattern})$`).test(text)) {
            throw new RequestError(`${key} 不符合声明的格式要求（${rule.pattern}）。`)
          }
        } catch (err) {
          if (err instanceof RequestError) throw err
        }
      }
      if (rule.format === 'date') {
        if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) {
          throw new RequestError(`${key} 必须是有效的 YYYY-MM-DD 日期。`)
        }
        const [y, m, d] = text.split('-').map(Number)
        const dt = new Date(Date.UTC(y, m - 1, d))
        if (dt.getUTCFullYear() !== y || dt.getUTCMonth() + 1 !== m || dt.getUTCDate() !== d) {
          throw new RequestError(`${key} 必须是有效的 YYYY-MM-DD 日期。`)
        }
      }
      parsed[key] = text
      continue
    }
    if ('minimum' in rule) {
      const text = String(raw ?? '').trim()
      const value = Number(text)
      if (
        !/^-?\d+$/.test(text) ||
        !Number.isSafeInteger(value) ||
        value < rule.minimum ||
        value > rule.maximum
      ) {
        throw new RequestError(`${key} 必须是 ${rule.minimum}～${rule.maximum} 的整数。`)
      }
      parsed[key] = value
    }
  }
  return parsed
}

export type DryRunParamDiff = {
  key: string
  value: string
  baseline: string | null
}

export function dryRunParamDiffs(
  dryParams: Record<string, ParamValue>,
  jobParams: Record<string, ParamValue> | null,
): DryRunParamDiff[] {
  const keys = new Set<string>([
    ...Object.keys(dryParams ?? {}),
    ...Object.keys(jobParams ?? {}),
  ])
  const diffs: DryRunParamDiff[] = []
  for (const key of Array.from(keys).sort()) {
    const hasDry = key in (dryParams ?? {})
    const hasBase = jobParams !== null && key in jobParams
    const dryVal = hasDry ? dryParams[key] : undefined
    const baseVal = hasBase ? jobParams[key] : undefined
    if (hasDry && hasBase && dryVal === baseVal) continue
    diffs.push({
      key,
      value: hasDry ? String(dryVal) : '（未传入）',
      baseline: hasBase ? String(baseVal) : null,
    })
  }
  return diffs
}

export function isCompatibleParamValue(rule: ParamRule, val: unknown): boolean {
  const t = rule.type ?? 'integer'
  if (t === 'boolean') return typeof val === 'boolean'
  if (t === 'enum' && 'values' in rule) {
    return typeof val === 'string' && rule.values.includes(val)
  }
  if (t === 'string') return typeof val === 'string'
  if ('minimum' in rule) {
    return (
      typeof val === 'number' &&
      Number.isSafeInteger(val) &&
      val >= rule.minimum &&
      val <= rule.maximum
    )
  }
  return false
}

export function prefillFromDryRun(
  schema: Record<string, ParamRule>,
  dryParams: Record<string, ParamValue>,
  jobParams: Record<string, ParamValue> | null,
): { fields: RawParamMap; notes: string[] } {
  const fields: RawParamMap = {}
  const notes: string[] = []
  const safeDry = dryParams ?? {}
  for (const [key, rule] of Object.entries(schema)) {
    const t = rule.type ?? 'integer'
    const fallback = jobParams && key in jobParams ? jobParams[key] : rule.default
    if (key in safeDry) {
      const val = safeDry[key]
      if (isCompatibleParamValue(rule, val)) {
        fields[key] = t === 'boolean' ? (val as boolean) : String(val)
      } else {
        fields[key] = t === 'boolean' ? Boolean(fallback) : String(fallback)
        notes.push(
          `参数 ${key}（原试运行值 ${String(val)}）与当前版本 Schema 不兼容，已回退为作业当前配置（${String(fallback)}）。`,
        )
      }
    } else {
      fields[key] = t === 'boolean' ? Boolean(fallback) : String(fallback)
      notes.push(`当前版本新增参数 ${key}，试运行未包含，已沿用作业当前配置（${String(fallback)}）。`)
    }
  }
  const extraKeys = Object.keys(safeDry).filter(k => !(k in schema)).sort()
  if (extraKeys.length) {
    notes.push(`历史试运行包含已从当前版本移除的参数（${extraKeys.join('、')}），已自动忽略。`)
  }
  return { fields, notes }
}
