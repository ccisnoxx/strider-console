import type { Reporter, TestModule } from 'vitest/node'

// Vitest 的标准 JSON 只保留最终状态，无法区分预期失败和重试通过。
export default class AcceptanceReporter implements Reporter {
  onTestRunEnd(modules: readonly TestModule[]) {
    const tests = modules.flatMap(module => [...module.children.allTests()])
    const invalid = tests.filter(test =>
      test.result().state !== 'passed' || test.options.fails || test.diagnostic()?.retryCount !== 0,
    )
    if (!tests.length || invalid.length) {
      throw new Error(`Vitest 必须有测试且全部直接通过。未满足要求的用例 ${invalid.map(test => test.fullName).join(', ')}`)
    }
    console.log('PASS vitest', tests.length)
  }
}
