import assert from 'node:assert/strict'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import {
  api, batch, browser, button, credentials, dc, desktop, dialog, evidence, observe, page,
  probe, result, shot, signIn, signOut,
} from './browser.mjs'
import { confirm, register } from './publication.mjs'

const hero = page.locator('.version')
const row = (tab, id) => tab.getByRole('row').filter({ hasText: batch + '-' + id })

async function run(token, id, job) {
  const trigger = await api(`jobs/${job}/runs`, { token, body: {}, key: batch + '-' + id, expected: 202 })
  const until = Date.now() + 60000
  while (Date.now() < until) {
    const view = await api('runs/' + trigger.crawl_run_id, { token })
    if (view.exit_status === 'VERIFIED') {
      assert.equal(view.deployment_id, id)
      assert.equal(view.release.id, await hero.locator('strong').innerText())
      assert.equal(view.release.image_digest, await row(page, id).locator('code').last().getAttribute('title'))
      assert.equal(view.job_id, job)
      probe('run', view)
      return view
    }
    await delay(500)
  }
  throw new Error('未取得本次运行的退出证明：' + trigger.crawl_run_id)
}

async function verify() {
  const auth = async username => (await api('auth/login', {
    body: { username, password: credentials[username] },
  })).access_token
  const token = await auth('operator')
  const scope = () => api('projects/catalog?environment=test', { token })
  const scopes = await api('projects', { token })
  assert.deepEqual(scopes.projects, [
    { project_id: 'catalog', environments: ['test', 'uat'] },
    { project_id: 'news', environments: ['test'] },
    { project_id: 'reviews', environments: ['test'] },
  ])
  for (const path of ['projects/private?environment=test', 'projects/catalog?environment=prod',
    'projects/catalog/artifacts?environment=prod']) {
    await api(path, { token, expected: 404 })
  }

  await signIn(page, 'operator')
  const search = page.getByLabel('搜索项目')
  await search.fill('new')
  assert.equal(await page.locator('.project-list button').count(), 1)
  await button(page, 'news').click()
  await page.getByText('news-local').waitFor()
  await search.fill('')
  await button(page, 'catalog').click()
  await page.getByLabel('环境', { exact: true }).selectOption('uat')
  await page.getByText('只读者').waitFor()
  assert.equal(await button(page, '登记制品').count(), 0)
  await page.getByLabel('环境', { exact: true }).selectOption('test')
  await register('local')
  await confirm(page, 200, { deployment_id: 'local', revision: 1, updated_jobs: 0 })
  const job = (await api('jobs', {
    token, expected: 201, body: {
      project_id: 'catalog', environment: 'test', expected_default_revision: 1,
      entry: 'catalog_list', parameters: { threads: 1 },
    },
  })).job_id

  await register('next')
  // 已打开确认窗口后真实停止候选 Supervisor，检验最终写入仍会重新核对心跳。
  dc(['stop', 'next'])
  await confirm(page, 409, { error: 'deployment_not_ready' })
  await dialog(page).getByText('需重新检查').waitFor()
  assert.equal(await dialog(page).getByText('已就绪', { exact: true }).count(), 0)
  await shot('rejected')
  await button(dialog(page), '关闭').click()
  await row(page, 'next').getByText('未就绪').waitFor()
  assert.ok(await button(row(page, 'next'), '设为默认').isDisabled())
  const previous = await scope()
  assert.equal(previous.default_revision, 1)
  assert.equal(previous.default_deployment_id, 'local')
  await shot('retained')
  const before = await run(token, 'local', job)
  dc(['start', '--wait', '--wait-timeout', '60', 'next'])
  await button(page, '刷新项目').click()
  await row(page, 'next').getByText('已就绪').waitFor()
  const positions = await page.locator('.project-list button svg:first-child')
    .evaluateAll(icons => icons.map(icon => icon.getBoundingClientRect().x))
  assert.equal(new Set(positions).size, 1)
  await shot('ready')
  await button(row(page, 'next'), '检查').click()
  await button(dialog(page), '重新检查').click()
  await button(dialog(page), '设为默认').click()
  const other = await browser.newPage({ viewport: desktop })
  observe(other)
  await signIn(other, 'operator')
  await button(row(other, 'next'), '设为默认').click()
  await button(dialog(other), '确认切换').waitFor()
  await confirm(page, 200, { deployment_id: 'next', revision: 2, updated_jobs: 1 })
  await confirm(other, 409, { error: 'default_changed' })
  await button(dialog(other), '关闭').click()
  await other.locator('.version').getByText(batch + '-next').waitFor()
  await signOut(other)
  await other.close()
  await shot('switched')
  await run(token, 'next', job)
  const history = await api('runs/' + before.crawl_run_id, { token })
  assert.deepEqual(history.release, before.release)
  assert.equal(history.deployment_id, 'local')
  const current = await scope()
  assert.equal(current.default_deployment_id, 'next')
  assert.equal(current.default_revision, 2)
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  await button(row(page, 'local'), '检查').click()
  await dialog(page).getByText('已就绪', { exact: true }).waitFor()
  await shot('mobile-check')
  await button(dialog(page), '关闭').click()
  await signOut(page)
  await page.setViewportSize({ width: 1280, height: 800 })
  await signIn(page, 'reader')
  assert.equal(await button(page, '登记制品').count(), 0)
  assert.equal(await button(page, '设为默认').count(), 0)
  assert.equal(await page.locator('.project-list button').count(), 1)
  await shot('viewer')
  const reader = await auth('reader')
  await api('projects/catalog/artifacts?environment=test', { token: reader, expected: 403 })
  await api('deployments/local/activate', { token: reader, body: { expected_revision: 2 }, expected: 403 })
  await signOut(page)
  for (const actor of [token, reader]) await api('auth/logout', { token: actor, body: {}, expected: 204 })
  assert.deepEqual(result.errors, [])
  writeFileSync(join(evidence, 'browser.json'), JSON.stringify(result, null, 2))
}

try {
  await verify()
} catch (error) {
  console.error('页面检查失败：', result.screenshots.map(s => s.name), result.errors)
  if (await page.locator('.workspace').count()) await shot('diagnostic')
  throw error
} finally {
  await browser.close()
}
