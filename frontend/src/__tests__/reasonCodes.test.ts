import { describe, expect, it } from 'vitest'
import { reasonCodes, reasonLabel } from '../utils/reasonCodes'

describe('reason code registry', () => {
  it('keeps readiness diagnostics machine-stable and user-readable', () => {
    expect(reasonCodes.deployment_not_ready.stage).toBe('预检')
    expect(reasonLabel('deployment_not_ready')).toBe('部署尚未就绪')
    expect(reasonLabel('manual_verification_required')).toBe('会话需要人工核验')
    expect(reasonLabel('node_helper_restart_budget_exhausted')).toBe('Node Helper 重启预算耗尽')
    expect(reasonLabel('new_unknown_code')).toBe('new_unknown_code')
  })

  it('contains the generated Secret Provider translations', () => {
    expect(reasonCodes.secret_provider_probe_missing).toEqual({
      stage: 'Secret',
      label: '缺少 Secret Provider 探针',
      nextAction: '提供不含 secret 正文的 metadata',
    })
    expect(reasonCodes.secret_provider_capability_missing.nextAction).toContain('Secret binding')
    expect(reasonLabel('secret_provider_unavailable')).toBe('Secret Provider 不可用')
    expect(Object.keys(reasonCodes).length).toBeGreaterThan(0)
  })
})
