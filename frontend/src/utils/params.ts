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
