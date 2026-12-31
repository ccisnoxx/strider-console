import { expect, test, type Page } from '@playwright/test'

async function loginAs(page: Page, username: string, password: string) {
  await page.goto('/')
  await expect(page.getByRole('heading', { name: '登录控制台' })).toBeVisible()
  await page.locator('input[autocomplete="username"]').fill(username)
  await page.locator('input[autocomplete="current-password"]').fill(password)
  await page.getByRole('button', { name: '登录' }).click()
  await expect(page.getByRole('heading', { name: 'proj_e2e' })).toBeVisible()
}

async function loginAsOperator(page: Page) {
  await loginAs(page, 'e2e_op', 'E2eOperPass_123456!')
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

  // 6. WP45：进入「版本与部署」视图，验证受控回滚入口与影响预检弹窗
  await page.getByRole('button', { name: '版本与部署' }).click()
  const rollbackBtn = page.getByRole('button', { name: /回滚至上一就绪版本/ })
  await expect(rollbackBtn).toBeVisible()
  await rollbackBtn.click()
  const rbDialog = page.getByRole('dialog')
  await expect(rbDialog).toContainText('回滚影响预检')
  await expect(rbDialog).toContainText('预检通过，可安全切换')
  await expect(rbDialog.getByRole('button', { name: '确认回滚' })).toBeVisible()
  await rbDialog.getByRole('button', { name: '关闭', exact: true }).click()
})

test('desktop & mobile E2E (WP46): admin issues CI service token with one-time reveal, wipes on close, and revokes', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 800 })
  await loginAs(page, 'e2e_adm', 'E2eAdminPass_123456!')

  await page.getByRole('button', { name: '成员与权限' }).click()
  await expect(page.getByRole('heading', { name: /CI\/CD 服务令牌/ })).toBeVisible()

  // 签发令牌
  await page.getByRole('button', { name: '签发令牌' }).click()
  const issueDialog = page.getByRole('dialog')
  await issueDialog.getByLabel('令牌名称').fill('e2e-release-bot')
  await issueDialog.getByRole('button', { name: '确认签发' }).click()

  // 一次性展示完整明文令牌
  const revealDialog = page.getByRole('dialog')
  const secretEl = revealDialog.locator('.token-secret')
  await expect(secretEl).toBeVisible()
  const rawToken = (await secretEl.textContent())?.trim() ?? ''
  expect(rawToken.startsWith('stc_')).toBe(true)
  expect(rawToken.length).toBe(47)
  await revealDialog.getByRole('button', { name: /我已妥善保存/ }).click()

  // 关闭后页面任何区域不得残留完整明文
  await expect(page.locator('body')).not.toContainText(rawToken)
  await expect(page.getByLabel('服务令牌列表')).toContainText('e2e-release-bot')

  // 390px 移动端检查成员与令牌页无水平溢出
  await page.setViewportSize({ width: 390, height: 844 })
  const membersOverflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
  expect(membersOverflow).toBeLessThanOrEqual(2)

  // 切回桌面视口并立即吊销令牌
  await page.setViewportSize({ width: 1280, height: 800 })
  await page.getByLabel('服务令牌列表').getByRole('button', { name: '吊销' }).first().click()
  await page.getByRole('dialog').getByRole('button', { name: '确认吊销' }).click()
  await expect(page.getByLabel('服务令牌列表')).toContainText('已吊销')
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

const recoveryPath = '/api/v1/runs/run_recovery'

async function setRecovery(page: Page, state: string) {
  const response = await page.request.post('/__e2e__/recovery/' + state)
  expect(response.status()).toBe(204)
}

async function openRecovery(page: Page, state: string) {
  await setRecovery(page, state)
  await loginAsOperator(page)
  await page.getByRole('button', { name: '运行中心' }).click()
  await page.getByTitle('run_recovery', { exact: true }).click()
}

test('C12 已结算失败后自动跟进恢复，退避降频，终态停止并打开正确后继', async ({ page }) => {
  await page.clock.install()
  const reads: Promise<string>[] = []
  page.on('response', response => {
    if (new URL(response.url()).pathname === recoveryPath) {
      reads.push(response.json().then(body => body.auto_recovery_status.state))
    }
  })
  await openRecovery(page, 'PENDING')
  const overview = page.getByLabel('运行详情', { exact: true })
  await expect(overview).toContainText('等待首次恢复评估')
  await expect(overview).toContainText('已结算')
  await expect(overview.locator('[data-state="FAILED"]')).toHaveText('未通过')
  await setRecovery(page, 'SCHEDULED')
  await page.clock.fastForward(3100)
  await expect(overview).toContainText('退避等待')
  await setRecovery(page, 'EXECUTING')
  await page.clock.fastForward(10000)
  expect(await Promise.all(reads)).toEqual(['PENDING', 'SCHEDULED'])
  await page.clock.fastForward(21000)
  await expect(overview).toContainText('核验执行中')
  await setRecovery(page, 'ACCEPTED')
  await page.clock.fastForward(3100)
  const link = overview.getByRole('button', { name: /后继运行/ })
  await expect(link).toHaveCount(1)
  await expect(overview.locator('[data-state="FAILED"]')).toHaveText('未通过')
  await page.clock.fastForward(90000)
  await link.click()
  await expect(page).toHaveURL(/\/runs\/run_successor$/)
  await expect(overview.locator('[data-state="PASSED"]')).toHaveText('已通过')
  expect(await Promise.all(reads)).toEqual(['PENDING', 'SCHEDULED', 'EXECUTING', 'ACCEPTED'])
})

test('C12 无需恢复、人工介入、取消、耗尽和阻断只在手动刷新后改变', async ({ page }) => {
  await page.clock.install()
  let reads = 0
  page.on('request', request => { if (new URL(request.url()).pathname === recoveryPath) reads++ })
  await openRecovery(page, 'NOT_REQUIRED')
  const overview = page.getByLabel('运行详情', { exact: true })
  await expect(overview).toContainText('无需自动恢复')
  for (const [state, label] of [
    ['CANCELLED', '已取消'], ['EXHAUSTED', '预算耗尽'], ['BLOCKED', '安全阻断'], ['MANUAL', '需人工核对'],
  ]) {
    await setRecovery(page, state)
    await page.clock.fastForward(60000)
    await overview.getByRole('button', { name: '刷新运行详情' }).click()
    await expect(overview).toContainText(label)
  }
  await page.clock.fastForward(60000)
  await overview.getByRole('button', { name: /查看异常处置/ }).click()
  await expect(page.getByRole('button', { name: '刷新证据' })).toBeVisible()
  expect(reads).toBe(5)
})

test('C12 旧接口允许手动刷新，恢复链截断不会隐藏当前后继', async ({ page }) => {
  await page.clock.install()
  let reads = 0
  // 用真实详情响应构造旧版本字段缺失与仅有旧历史的两种响应。
  await page.route('**' + recoveryPath, async route => {
    const response = await route.fetch()
    const json = await response.json()
    if (++reads === 1) {
      delete json.auto_recovery_status
      json.auto_recovery_attempts = []
    } else {
      json.auto_recovery_attempts = Array.from({ length: 20 }, (_, i) => ({
        ...json.auto_recovery_status.attempt,
        id: 'prior' + i, source_execution_id: 'exec_prior' + i, state: 'CANCELLED',
        target_crawl_run_id: null, target_execution_id: null,
      }))
    }
    await route.fulfill({ response, json })
  })
  await openRecovery(page, 'ACCEPTED')
  const overview = page.getByLabel('运行详情', { exact: true })
  await expect(overview).toContainText('接口未提供本次恢复状态')
  await expect(overview).not.toContainText('无需自动恢复')
  await page.clock.fastForward(90000)
  expect(reads).toBe(1)
  await overview.getByRole('button', { name: '刷新运行详情' }).click()
  await expect(overview.getByText('恢复链记录', { exact: true })).toHaveCount(20)
  await expect(overview.getByRole('button', { name: /后继运行/ })).toHaveCount(1)
  await page.clock.fastForward(90000)
  expect(reads).toBe(2)
})

test('C12 切换运行和卸载后忽略迟到的待评估响应', async ({ page }) => {
  await page.clock.install()
  let release!: () => void
  const wait = new Promise<void>(done => { release = done })
  let reads = 0
  await page.route('**' + recoveryPath, async route => {
    reads++
    const response = await route.fetch()
    await wait
    await route.fulfill({ response })
  })
  await openRecovery(page, 'PENDING')
  await expect.poll(() => reads).toBe(1)
  await page.getByRole('button', { name: '返回运行列表' }).click()
  await page.getByTitle('run_successor', { exact: true }).click()
  const overview = page.getByLabel('运行详情', { exact: true })
  await expect(overview.locator('[data-state="PASSED"]')).toHaveText('已通过')
  const lateResponse = page.waitForResponse(response => new URL(response.url()).pathname === recoveryPath)
  release()
  await lateResponse
  await page.clock.fastForward(90000)
  await expect(overview.locator('[data-state="PASSED"]')).toHaveText('已通过')
  await expect(page).toHaveURL(/\/runs\/run_successor$/)
  expect(reads).toBe(1)
})
