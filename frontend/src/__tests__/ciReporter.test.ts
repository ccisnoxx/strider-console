import { expect, test } from 'vitest'
import type { TestModule } from 'vitest/node'
import AcceptanceReporter from '../../ci-reporter'

test.each([
  ['预期失败', 'passed', true, 0],
  ['重试通过', 'passed', false, 1],
  ['跳过', 'skipped', false, 0],
  ['待实现', 'pending', false, 0],
])('CI 拒绝%s的用例', (fullName, state, fails, retryCount) => {
  const result = {
    fullName,
    options: { fails },
    result: () => ({ state }),
    diagnostic: () => ({ retryCount }),
  }
  const module = { children: { allTests: () => [result] } } as unknown as TestModule
  expect(() => new AcceptanceReporter().onTestRunEnd([module])).toThrow(String(fullName))
})
