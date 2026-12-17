import { expect, test, type Page } from '@playwright/test'

async function loginAsOperator(page: Page) {
  await page.goto('/')
  await expect(page.getByRole('heading', { name: '登录控制台' })).toBeVisible()
  await page.locator('input[autocomplete="username"]').fill('e2e_op')
  await page.locator('input[autocomplete="current-password"]').fill('E2eOperPass_123456!')
  await page.getByRole('button', { name: '登录' }).click()
  await expect(page.getByRole('heading', { name: 'proj_e2e' })).toBeVisible()
}

test('desktop E2E: sessions -> job deep link -> dry-run schema drift prefill -> checkpoint timeline', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 800 })
  await loginAsOperator(page)

  // 1. 进入共享会话池视图，验证告警、锁与零明文边界
  await page.getByRole('button', { name: '共享会话' }).click()
  await expect(page.getByRole('heading', { name: '受控共享会话池' })).toBeVisible()
  await expect(page.locator('.session-card')).toHaveCount(2)
  await expect(page.locator('.session-card').first()).toContainText('mall_cookie')
  await expect(page.locator('.session-card').first()).toContainText('待人工介入')
  await expect(page.locator('.session-card').first()).toContainText('受控处置指引')

  // 2. 点击绑定作业筹码，通过 WP41 深链直达非首条作业「华东商品同步」
  await page.locator('.job-link-chip', { hasText: '华东商品同步' }).click()
  await expect(page.locator('.job-detail h2')).toContainText('华东商品同步')

  // 3. 核验近期样本试运行对比表及 Schema 漂移安全预填（"false" 绝不反转成 true）
  const dryTable = page.locator('.dry-run-compare-table')
  await expect(dryTable).toBeVisible()
  await expect(dryTable).toContainText('limit=12')
  await dryTable.getByRole('button', { name: '用此参数正式执行' }).click()

  const dialog = page.getByRole('dialog')
  await expect(dialog).toContainText('参数 Schema 漂移提示')
  await expect(dialog).toContainText('dry_flag')
  const boolCheckbox = dialog.locator('input[type="checkbox"]')
  await expect(boolCheckbox).not.toBeChecked()
  await dialog.getByRole('button', { name: '取消' }).click()

  // 4. 从共享会话跳转至检查点运行详情，验证时间线、续跑锚点、按钮文案及零敏感字段泄漏
  await page.getByRole('button', { name: '共享会话' }).click()
  await page.locator('.session-card').first().getByRole('button', { name: 'run_cp_e2e_1' }).first().click()

  await expect(page.getByRole('button', { name: '按检查点续跑' })).toBeVisible()
  await expect(page.getByRole('button', { name: '忽略检查点重跑' })).toBeVisible()
  const cpTable = page.locator('.cp-table')
  await expect(cpTable).toBeVisible()
  await expect(cpTable).toContainText('续跑锚点')
  await expect(cpTable).toContainText('page=42')
  await expect(cpTable).toContainText('首次执行')
  await expect(page.locator('body')).not.toContainText('DO_NOT_LEAK_E2E')

  // 5. 进入「告警与审计」中心，验证活跃告警与操作审计日志 Tab
  await page.getByRole('button', { name: '告警与审计' }).click()
  await expect(page.getByRole('heading', { name: '告警与操作审计' })).toBeVisible()
  await expect(page.locator('.alert-card').first()).toContainText('共享会话待人工介入')
  await page.getByRole('tab', { name: '操作审计日志' }).click()
  await expect(page.getByRole('button', { name: '查询' })).toBeVisible()
})

test('mobile 390px layout guard: dry-run compare table & checkpoint timeline stay readable without overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await loginAsOperator(page)

  // 打开移动端抽屉进入共享会话 -> 点击深链进入作业详情
  await page.getByRole('button', { name: '打开导航菜单' }).click()
  await page.getByRole('button', { name: '共享会话' }).click()
  await expect(page.locator('.session-card')).toHaveCount(2)
  await page.locator('.job-link-chip', { hasText: '华东商品同步' }).click()

  const dryTable = page.locator('.dry-run-compare-table')
  await expect(dryTable).toBeVisible()
  // 断言页面整体无水平溢出，且第 3/4 列全宽堆叠不碰撞
  const dryLayout = await page.evaluate(() => {
    const row = document.querySelector('.dry-run-compare-table tbody tr')
    const tds = row ? Array.from(row.querySelectorAll('td')).map(el => el.getBoundingClientRect()) : []
    return {
      overflow: document.documentElement.scrollWidth - window.innerWidth,
      tdCount: tds.length,
      td3Top: tds[2]?.top ?? 0,
      td4Top: tds[3]?.top ?? 0,
      td3Bottom: tds[2]?.bottom ?? 0,
    }
  })
  expect(dryLayout.overflow).toBeLessThanOrEqual(2)
  expect(dryLayout.tdCount).toBe(5)
  // 第 4 列应位于第 3 列下方（堆叠而非挤在同一行）
  expect(dryLayout.td4Top).toBeGreaterThanOrEqual(dryLayout.td3Bottom - 1)

  // 切到检查点运行详情，断言 cp-table 保持表头可见且通过外层容器横向滚动而不撑破页面
  await page.getByRole('button', { name: '打开导航菜单' }).click()
  await page.getByRole('button', { name: '共享会话' }).click()
  await page.locator('.session-card').first().getByRole('button', { name: 'run_cp_e2e_1' }).first().click()

  const cpTable = page.locator('.cp-table')
  await expect(cpTable).toBeVisible()
  const cpLayout = await page.evaluate(() => {
    const thead = document.querySelector('.cp-table thead')
    const theadDisplay = thead ? getComputedStyle(thead).display : ''
    return {
      overflow: document.documentElement.scrollWidth - window.innerWidth,
      theadDisplay,
    }
  })
  expect(cpLayout.theadDisplay).toBe('table-header-group')
  expect(cpLayout.overflow).toBeLessThanOrEqual(2)

  // 切到告警与审计视图，确认 390px 下无水平溢出
  await page.getByRole('button', { name: '打开导航菜单' }).click()
  await page.getByRole('button', { name: '告警与审计' }).click()
  await expect(page.locator('.alert-card').first()).toBeVisible()
  const govOverflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
  expect(govOverflow).toBeLessThanOrEqual(2)
})
