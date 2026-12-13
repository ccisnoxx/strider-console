import assert from 'node:assert/strict'
import { once } from 'node:events'
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import {
  api, batch, browser, button, credentials, desktop, dialog, evidence, observe, page,
  probe, result, shot, signIn, signOut,
} from './browser.mjs'

const list = 'projects/catalog/jobs?environment=test'
const minimum = 'default:catalog.products'
const modal = dialog(page)
const selected = page.locator('.job-list .selected')
const schedule = id => 'jobs/' + id + '/schedule'
const runs = id => 'jobs/' + id + '/runs'
const account = async username => (await api('auth/login', {
  body: { username, password: credentials[username] },
})).access_token

async function clickFor(tab, name, path, status = 200) {
  const pending = tab.waitForResponse(r => r.url().endsWith('/api/v1/' + path))
  await button(tab, name).click()
  const response = await pending
  assert.equal(response.status(), status, path + ' HTTP ' + response.status())
  return response.json()
}

async function setup() {
  await signIn(page, 'operator')
  await button(page, '作业').click()
  await page.getByText('请先在版本页设置默认部署。').waitFor()
  assert.ok(await button(page, '创建作业').isDisabled())
  await button(page, '版本').click()
  await button(page, '登记制品').click()
  await modal.getByLabel('CI 制品').selectOption(batch + '-local')
  await modal.getByLabel('部署目标').selectOption('local')
  await button(modal, '登记并检查').click()
  await modal.getByText('已就绪', { exact: true }).waitFor()
  await button(modal, '设为默认').click()
  result.activations.push(await clickFor(page, '确认切换', 'deployments/local/activate'))
  await page.locator('.version').getByText(batch + '-local').waitFor()
  await button(page, '作业').click()
  await page.getByText('此环境暂无作业').waitFor()
}

async function createJobs(token) {
  let writes = 0
  page.on('request', r => {
    if (r.method() === 'POST' && r.url().endsWith('/api/v1/jobs')) writes++
  })
  await button(page, '创建作业').click()
  await modal.getByLabel('爬虫入口').selectOption('catalog_air')
  assert.equal(await modal.getByLabel('threads').inputValue(), '4')
  await clickFor(page, '创建', 'jobs', 201)
  await selected.getByText('threads = 4').waitFor()
  await button(page, '创建作业').click()
  await modal.getByLabel('爬虫入口').selectOption('catalog_list')
  const threads = modal.getByLabel('threads')
  const invalid = ['0', '1.5', '17']
  for (const value of invalid) {
    await threads.fill(value)
    await button(modal, '创建').click()
    await modal.getByText('threads 必须是 1～16 的整数。').waitFor()
  }
  assert.equal(writes, 1)
  await shot('invalid')
  await threads.fill('1')
  await modal.locator('summary').click()
  await modal.getByLabel(minimum).fill('9223372036854775808')
  await button(modal, '创建').click()
  await modal.getByRole('alert').waitFor()
  assert.equal(writes, 1)
  await modal.getByLabel(minimum).fill('10')
  await shot('create')
  const { job_id: id } = await clickFor(page, '创建', 'jobs', 201)
  await selected.getByText('threads = 1').waitFor()
  await page.getByText(minimum + ' · 最低新增 10').waitFor()
  assert.equal(writes, 2)
  const query = await api(list, { token })
  assert.equal(query.selected_job_id, id)
  assert.deepEqual(query.jobs.map(j => j.entry), ['catalog_list', 'catalog_air'])
  assert.deepEqual(query.jobs[0].min_inserted, { [minimum]: '10' })
  const body = {
    project_id: 'catalog', environment: 'test', expected_default_revision: 1,
    entry: 'catalog_list', parameters: { threads: 17 },
  }
  const refused = await api('jobs', { token, body, expected: 400 })
  assert.equal(refused.error, 'invalid_parameters')
  result.validation = { invalid, invalid_submissions: 0, server: refused.error, threads: 1, minimum: 10 }
  result.job_id = id
  for (const path of ['projects/private/jobs?environment=test', 'projects/catalog/jobs?environment=prod',
    'projects/catalog/jobs?environment=uat&job_id=' + id]) {
    await api(path, { token, expected: 404 })
  }
  await page.getByLabel('环境', { exact: true }).selectOption('uat')
  await page.getByText('此环境暂无作业').waitFor()
  assert.equal(await button(page, '创建作业').count(), 0)
  await page.getByLabel('环境', { exact: true }).selectOption('test')
  await selected.getByText('catalog_list').waitFor()
  return id
}

async function finish(token, trigger, stage) {
  const until = Date.now() + 60000
  while (Date.now() < until) {
    const view = await api('runs/' + trigger.crawl_run_id, { token })
    if (view.settled && view.exit_status === 'VERIFIED') {
      assert.equal(view.trigger_id, trigger.trigger_id)
      assert.deepEqual(view.parameters, { threads: 1 })
      assert.equal(view.acceptance_status, 'PASSED')
      if (stage === 'scheduled') assert.deepEqual(view.schedule, trigger.schedule)
      probe(stage, view)
      return
    }
    await delay(500)
  }
  throw new Error('未取得退出及交付证明：' + trigger.crawl_run_id)
}

async function manual(token, id) {
  // 只延迟已从真实服务返回的 202，不合成响应。切回作业后以同键读回原决定。
  const cdp = await page.context().newCDPSession(page)
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: '*/' + runs(id), requestStage: 'Response' }] })
  const pending = once(cdp, 'Fetch.requestPaused', { signal: AbortSignal.timeout(10000) })
  const requests = []
  page.on('request', r => {
    if (r.url().endsWith('/' + runs(id))) requests.push(r.headers()['idempotency-key'])
  })
  const original = page.waitForResponse(r => r.url().endsWith('/' + runs(id)))
  await button(page, '手动启动').click()
  const [{ requestId, responseStatusCode }] = await pending
  assert.equal(responseStatusCode, 202)
  await button(page, '版本').click()
  await page.locator('.version').waitFor()
  await cdp.send('Fetch.continueRequest', { requestId })
  const trigger = await (await original).json()
  await cdp.detach()
  await button(page, '作业').click()
  await button(page, '核对上次启动').waitFor()
  await finish(token, trigger, 'manual')
  const replay = await clickFor(page, '核对上次启动', runs(id), 202)
  assert.deepEqual(replay, trigger)
  assert.ok(requests[0] && requests.length === 2 && requests[0] === requests[1])
  result.replay = { same_key: true, trigger_id: trigger.trigger_id, after_exit: true }
  await page.getByText('手动触发已受理', { exact: false }).waitFor()
  await page.locator('.job-list').getByText('catalog_air').click()
  await page.getByText('暂无触发记录').waitFor()
  await page.locator('.job-list').getByText('catalog_list').click()
  await page.locator('.job-detail tbody').getByText(trigger.crawl_run_id).waitFor()
}

async function configure(id) {
  await button(page, '配置计划').click()
  const cron = modal.getByLabel('Cron')
  const zone = modal.getByLabel('时区')
  const preview = () => clickFor(page, '预览五次', schedule(id) + '/preview')
  await cron.fill('* *')
  assert.equal((await clickFor(page, '预览五次', schedule(id) + '/preview', 400)).error, 'invalid_cron')
  await modal.getByText('请填写有效的五段 Cron 表达式。').waitFor()
  await cron.fill('* * * * *')
  await zone.fill('UTC')
  await preview()
  await modal.locator('.preview').waitFor()
  await zone.fill('Asia/Shanghai')
  assert.ok(await button(modal, '保存计划').isDisabled())
  assert.equal(await modal.locator('.preview').count(), 0)
  await modal.getByLabel('补跑窗口').fill('5')
  let snapshot = await preview()
  // 不让截图与保存跨过预览的第一分钟。
  const left = Date.parse(snapshot.times[0].utc) - Date.parse(snapshot.as_of)
  if (left < 9000) {
    await delay(left + 100)
    snapshot = await preview()
  }
  const times = snapshot.times
  assert.equal(times.length, 5)
  for (const pair of times) {
    assert.equal(Date.parse(pair.utc), Date.parse(pair.local))
    assert.ok(pair.local.endsWith('+08:00'))
  }
  await modal.locator('time').nth(9).waitFor()
  assert.deepEqual(await modal.locator('time').evaluateAll(nodes => nodes.map(n => n.dateTime)),
    times.flatMap(t => [t.local, t.utc]))
  result.preview = snapshot
  await shot('preview')
  const plan = await clickFor(page, '保存计划', schedule(id))
  assert.equal(plan.next_at, times[0].utc)
  assert.equal(plan.revision, 1)
  assert.equal(plan.catch_up_minutes, 5)
  await selected.getByText('已启用').waitFor()
  assert.equal(await selected.locator('time').getAttribute('datetime'), plan.next_at)
  await shot('jobs')
}

async function pause(token, id) {
  const other = await browser.newPage({ viewport: desktop, locale: 'zh-CN' })
  observe(other)
  await signIn(other, 'operator')
  await button(other, '作业').click()
  await button(other, '编辑计划').click()
  await button(other, '预览五次').click()
  await dialog(other).locator('.preview').waitFor()

  probe('barrier', result.preview.times.map(t => t.utc))
  const paused = await clickFor(page, '暂停计划', schedule(id))
  assert.equal(paused.enabled, false)
  assert.equal(paused.next_at, null)
  probe('paused')
  await selected.getByText('已暂停').waitFor()
  const { decisions } = JSON.parse(readFileSync(join(evidence, 'barrier.json'), 'utf8'))
  for (const record of decisions) {
    const row = page.locator(`.job-detail tr[title="${record.trigger_id}"]`)
    assert.equal(await row.locator('time').getAttribute('datetime'), record.schedule.scheduled_at)
    await row.getByText('计划', { exact: true }).waitFor()
    if (record.decision === 'SKIPPED') {
      await row.getByText('上次运行尚未结束').waitFor()
      await row.getByText(decisions[0].crawl_run_id).waitFor()
    } else {
      await row.getByText('已受理').waitFor()
    }
  }
  assert.equal(await page.locator('.job-detail tbody tr').count(), 6)
  await shot('paused')
  const stale = await clickFor(other, '保存计划', schedule(id), 409)
  assert.equal(stale.error, 'schedule_changed')
  await dialog(other).getByText('计划已被修改，请重新打开计划核对。').waitFor()
  assert.ok(await button(other, '保存计划').isDisabled())
  await shot('conflict', other)
  await other.close()
  await finish(token, decisions[0], 'scheduled')
  await page.setViewportSize({ width: 390, height: 844 })
  assert.equal(await page.locator('.job-detail td .mobile:visible').count(), 6)
  await shot('mobile')
  await button(page, '编辑计划').click()
  await modal.getByLabel('Cron').fill('0 9 * * 1')
  const weekly = await clickFor(page, '预览五次', schedule(id) + '/preview')
  await modal.locator('.preview').waitFor()
  assert.deepEqual(await modal.locator('.preview time').allInnerTexts(),
    weekly.times.flatMap(t => [t.local, t.utc.slice(0, 19)]).map(value => value.replace('T', '\n')))
  const action = await button(modal, '保存计划').boundingBox()
  assert.ok(action.y >= 0 && action.y + action.height <= page.viewportSize().height)
  await shot('mobile-preview')
  const edited = await clickFor(page, '保存计划', schedule(id))
  assert.equal(edited.enabled, false)
  await selected.getByText('0 9 * * 1').waitFor()
  const resumed = await clickFor(page, '恢复计划', schedule(id))
  assert.equal(resumed.next_at, weekly.times[0].utc)
  assert.equal(resumed.revision, 4)
  await selected.getByText('已启用').waitFor()
  result.schedule = { paused, stale, edited, resumed }
  await signOut(page)
}

async function verify() {
  const token = await account('operator')
  await setup()
  const id = await createJobs(token)
  await manual(token, id)
  await configure(id)
  await pause(token, id)
  await page.setViewportSize({ width: 1280, height: 800 })
  await signIn(page, 'reader')
  await button(page, '作业').click()
  await selected.getByText('已启用').waitFor()
  for (const name of ['手动启动', '创建作业', '编辑计划', '暂停计划']) {
    assert.equal(await button(page, name).count(), 0)
  }
  await shot('viewer')
  await button(page, '计划预览').click()
  await button(page, '预览五次').click()
  await modal.locator('.preview').waitFor()
  assert.equal(await button(page, '保存计划').count(), 0)
  await button(modal, '关闭').click()
  await signOut(page)
  const reader = await account('reader')
  assert.equal((await api(list, { token: reader })).creation, null)
  await api(runs(id), { token: reader, key: batch, body: {}, expected: 403 })
  await api(schedule(id), { token: reader, method: 'PUT', body: { expected_revision: 4, enabled: false }, expected: 403 })
  await api('jobs', { token: reader, body: {
    project_id: 'catalog', environment: 'test', expected_default_revision: 1, entry: 'catalog_air',
  }, expected: 403 })
  for (const actor of [token, reader]) await api('auth/logout', { token: actor, body: {}, expected: 204 })
  assert.deepEqual(result.errors, [])
  writeFileSync(join(evidence, 'browser.json'), JSON.stringify(result, null, 2))
}

try {
  await verify()
} catch (error) {
  console.error('作业页检查失败：', result.screenshots.map(s => s.name), result.errors)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally {
  await browser.close()
}
