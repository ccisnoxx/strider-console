// 从仓库根由 scripts/sc208～sc211 和 sc301～sc304 启动。只操作本批隔离 Compose，浏览器不接触数据库或 Docker。
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { join } from 'node:path'
import { chromium } from 'playwright'

const [batch, url, evidence, screens] = process.argv.slice(2)
assert.match(batch, /^sc(?:20[89]|21[01]|30[1234])-[a-f0-9]{12}$/)
assert.match(url, /^http:\/\/127\.0\.0\.1:\d+\/$/)
const task = batch.split('-')[0]
assert.equal(task, process.env.DISPATCH_CASE)
const compose = ['compose', '--env-file', '/dev/null', '--project-directory', process.cwd(),
  '-f', 'deploy/compose/sc207.yaml', '-f', 'deploy/compose/sc208.yaml',
  ...(task === 'sc211' ? ['-f', 'deploy/compose/sc211.yaml'] : []), '-p', batch]
function dc(args, input) {
  execFileSync('docker', [...compose, ...args], {
    input: JSON.stringify(input), stdio: ['pipe', 'inherit', 'inherit'],
  })
}
function probe(command, input) {
  dc(['run', '--rm', '-T', '--no-deps', 'verify', 'python', '-m', task, command], input)
}

const credentials = {
  operator: randomBytes(24).toString('hex'),
  reader: randomBytes(24).toString('hex'),
}
if (task === 'sc303') credentials.owner = randomBytes(24).toString('hex')
if (task === 'sc211') {
  credentials.owner = randomBytes(24).toString('hex')
  credentials.outside = randomBytes(24).toString('hex')
}
probe('seed', credentials)
const desktop = { width: 1536, height: 1024 }
const result = { url, errors: [], activations: [], screenshots: [], denials: [] }
const browser = await chromium.launch({
  channel: process.env[task.toUpperCase() + '_BROWSER'] || 'chrome',
  env: Object.fromEntries(Object.entries(process.env).filter(([key]) =>
    ['HOME', 'PATH', 'LANG', 'TMPDIR', 'DISPLAY', 'XDG_RUNTIME_DIR'].includes(key))),
})
result.version = browser.version()
const page = await browser.newPage({ viewport: desktop, locale: 'zh-CN' })
page.setDefaultTimeout(7000)

function observe(tab) {
  tab.on('response', response => {
    if (response.status() >= 500) result.errors.push([new URL(response.url()).pathname, response.status()])
  })
  tab.on('pageerror', error => result.errors.push(error.name))
  tab.on('console', msg => {
    // 预期的拒绝由下方逐一核对响应体；Chrome 也会为它们打印网络错误。
    if (['error', 'warning'].includes(msg.type()) &&
      !/Failed to load resource.*(400|409|422)/.test(msg.text())) {
      result.errors.push(msg.text().slice(0, 160))
    }
  })
}
observe(page)

const button = (root, name) => root.getByRole('button', { name, exact: true })
const dialog = tab => tab.getByRole('dialog')
async function shot(name, tab = page) {
  await tab.evaluate(() => document.fonts.ready)
  await tab.evaluate(() => Promise.all(document.getAnimations()
    .filter(a => a.effect.getTiming().iterations !== Infinity).map(a => a.finished.catch(() => {}))))
  assert.ok(await tab.locator('#app').innerText())
  assert.equal(await tab.locator('vite-error-overlay').count(), 0)
  assert.ok(await tab.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
  await tab.screenshot({
    path: join(screens, name + '.png'), fullPage: !['mobile-check', 'mobile-preview'].includes(name), animations: 'disabled',
  })
  result.screenshots.push({ name, ...tab.viewportSize() })
}

async function api(path, { token, body, expected = 200, key, method } = {}) {
  const response = await fetch(url + 'api/v1/' + path, {
    method: method ?? (body ? 'POST' : 'GET'),
    headers: {
      'Content-Type': 'application/json',
      ...(token && { Authorization: 'Bearer ' + token }),
      ...(key && { 'Idempotency-Key': key }),
    },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(8000),
  })
  assert.equal(response.status, expected, path + ' HTTP ' + response.status)
  if ([401, 403, 404].includes(expected)) {
    assert.ok(response.headers.get('X-Audit-ID'))
    result.denials.push({ path, expected, audit: response.headers.get('X-Audit-ID') })
  }
  if (expected === 204) return
  const data = await response.json()
  if (path !== 'auth/login') {
    assert.doesNotMatch(JSON.stringify(data), /"(bindings|control_ref|namespace|registry|manifest|password|access_token)":/)
  }
  return data
}

async function signIn(tab, name) {
  await tab.goto(url)
  assert.equal(tab.url(), url)
  assert.equal(await tab.title(), '项目 | Strider Console')
  if (!result.title) {
    result.title = await tab.title()
    await shot('login', tab)
  }
  await tab.getByLabel('用户名').fill(name)
  await tab.getByLabel('密码').fill(credentials[name])
  await button(tab, '登录').click()
  await tab.getByRole('heading', { name: 'catalog' }).waitFor()
  await tab.locator('.version').waitFor()
}

async function signOut(tab) {
  await button(tab, '账号菜单').click()
  await tab.getByRole('menuitem', { name: '退出登录' }).click()
  await tab.getByLabel('用户名').waitFor()
}

export {
  api, batch, browser, button, credentials, dc, desktop, dialog, evidence, observe, page,
  probe, result, shot, signIn, signOut,
}
