import { describe, expect, it } from 'vitest'
import type { ParamRule } from '../api/jobs'
import {
  dryRunParamDiffs,
  initialRawParams,
  isCompatibleParamValue,
  prefillFromDryRun,
  validateRawParams,
} from '../utils/params'

describe('params utils & dry-run schema drift prefill', () => {
  const schema: Record<string, ParamRule> = {
    limit: { type: 'integer', minimum: 1, maximum: 500, default: 50 },
    region: { type: 'enum', values: ['east', 'west'], default: 'east' },
    dry_flag: { type: 'boolean', default: false },
    biz_date: { type: 'string', maxLength: 10, format: 'date', default: '2026-12-17' },
    keyword: { type: 'string', minLength: 1, maxLength: 20, pattern: '[a-z0-9_-]+', default: 'sku' },
  }

  it('validates all typed rules and rejects invalid dates / out-of-range integers', () => {
    const valid = validateRawParams(schema, {
      limit: '120',
      region: 'west',
      dry_flag: true,
      biz_date: '2024-02-29',
      keyword: 'item_01',
    })
    expect(valid).toEqual({
      limit: 120,
      region: 'west',
      dry_flag: true,
      biz_date: '2024-02-29',
      keyword: 'item_01',
    })

    expect(() =>
      validateRawParams(schema, { ...initialRawParams(schema), biz_date: '2026-02-30' }),
    ).toThrow(/YYYY-MM-DD/)
    expect(() =>
      validateRawParams(schema, { ...initialRawParams(schema), limit: '501' }),
    ).toThrow(/1～500/)
    expect(() =>
      validateRawParams(schema, { ...initialRawParams(schema), region: 'north' }),
    ).toThrow(/枚举值/)
    expect(() =>
      validateRawParams(schema, { ...initialRawParams(schema), keyword: 'BAD!' }),
    ).toThrow(/格式要求/)
  })

  it('never coerces string "false"/"0" to boolean true during schema drift prefill', () => {
    const jobDefaults = {
      limit: 80,
      region: 'west',
      dry_flag: false,
      biz_date: '2026-12-10',
      keyword: 'prod_sku',
    }
    const driftedDryRun = {
      limit: 10,
      region: 'removed_north',
      dry_flag: 'false',
      deprecated_key: 'legacy',
    } as Record<string, string | number | boolean>

    const { fields, notes } = prefillFromDryRun(schema, driftedDryRun, jobDefaults)

    // 布尔字段不得被 Boolean("false") 静默反转为 true，应回退到作业配置 false
    expect(fields.dry_flag).toBe(false)
    // 移除的枚举值回退到作业配置 'west' 而非清单默认 'east'
    expect(fields.region).toBe('west')
    // 缺失的新增键回退到作业配置而非清单默认
    expect(fields.biz_date).toBe('2026-12-10')
    expect(fields.keyword).toBe('prod_sku')
    // 兼容键保留试运行值
    expect(fields.limit).toBe('10')

    expect(notes.some(n => n.includes('dry_flag') && n.includes('不兼容'))).toBe(true)
    expect(notes.some(n => n.includes('region') && n.includes('不兼容'))).toBe(true)
    expect(notes.some(n => n.includes('biz_date') && n.includes('新增参数'))).toBe(true)
    expect(notes.some(n => n.includes('deprecated_key') && n.includes('已自动忽略'))).toBe(true)
  })

  it('checks strict type compatibility for booleans and integers', () => {
    expect(isCompatibleParamValue(schema.dry_flag, false)).toBe(true)
    expect(isCompatibleParamValue(schema.dry_flag, 'false')).toBe(false)
    expect(isCompatibleParamValue(schema.dry_flag, '0')).toBe(false)
    expect(isCompatibleParamValue(schema.limit, 10)).toBe(true)
    expect(isCompatibleParamValue(schema.limit, true)).toBe(false)
    expect(isCompatibleParamValue(schema.limit, 10.5)).toBe(false)
    expect(isCompatibleParamValue(schema.limit, 999)).toBe(false)
  })

  it('computes parameter diffs accurately against job baseline', () => {
    expect(dryRunParamDiffs({ a: 1, b: 'x' }, { a: 1, b: 'x' })).toEqual([])
    expect(dryRunParamDiffs({ a: 2, c: true }, { a: 1, b: 'x' })).toEqual([
      { key: 'a', value: '2', baseline: '1' },
      { key: 'b', value: '（未传入）', baseline: 'x' },
      { key: 'c', value: 'true', baseline: null },
    ])
  })
})
