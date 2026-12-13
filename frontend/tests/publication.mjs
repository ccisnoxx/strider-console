import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { batch, button, dc, dialog, page, result, shot } from './browser.mjs'

export async function register(id) {
  await button(page, '登记制品').click()
  const modal = dialog(page)
  const builds = modal.getByLabel('CI 制品')
  await builds.selectOption(batch + '-' + id)
  assert.deepEqual(await builds.locator('option').allTextContents(),
    ['请选择制品', batch + '-local', batch + '-next'])
  await modal.getByLabel('部署目标').selectOption(id)
  if (id === 'next') {
    await shot('select')
    // 选择后、提交前替换本批 CI 记录。服务端须复读目录，不能信任选项的旧校验。
    const file = join('.' + process.env.DISPATCH_CASE, 'build', batch, 'catalog', 'artifacts.json')
    const original = readFileSync(file, 'utf8')
    const malformed = JSON.parse(original)
    malformed[batch + '-next'].registry.catalog_list = 'catalog.workers:wrong_factory'
    // 由有写权限的引导容器原子交接，避免宿主跨虚拟机覆盖后立即读取旧挂载。
    const replace = contents => dc(['run', '--rm', '-T', '--no-deps', 'bootstrap', 'python', '-c',
      `import json, sys
from pathlib import Path
path = Path('/publications/artifacts.json')
temp = path.with_suffix('.tmp')
temp.write_text(json.dumps(json.load(sys.stdin)))
temp.replace(path)`,
    ], contents)
    replace(malformed)
    try {
      const refused = page.waitForResponse(r => r.url().endsWith('/catalog/releases'))
      await button(modal, '登记并检查').click()
      const response = await refused
      assert.equal(response.status(), 422)
      assert.deepEqual(await response.json(), { error: 'registry_mismatch' })
      await modal.getByText('入口注册表与制品不一致。').waitFor()
      await shot('bad-registry')
      result.registration = { status: 422, error: 'registry_mismatch' }
    } finally {
      replace(JSON.parse(original))
    }
    await button(modal, '关闭').click()
    await button(page, '登记制品').click()
    // 确认 Web 已重新列出这个制品，再提交，不能凭文件替换成功就认定恢复。
    await builds.selectOption(batch + '-next')
    await modal.getByLabel('部署目标').selectOption('next')
  }
  await button(modal, '登记并检查').click()
  await modal.getByText('已就绪', { exact: true }).waitFor()
  await modal.getByText('catalog_list · Spider').waitFor()
  await modal.getByText('catalog_air · AirSpider').waitFor()
  if (id === 'next') await shot('readiness')
  await button(modal, '设为默认').click()
}

export async function confirm(tab, status, expected) {
  const response = tab.waitForResponse(r => r.url().endsWith('/activate'))
  await button(dialog(tab), '确认切换').click()
  const reply = await response
  assert.equal(reply.status(), status)
  const data = await reply.json()
  assert.deepEqual(data, expected)
  result.activations.push({ status, ...data })
  if (status === 200) {
    await tab.locator('.version').getByText(batch + '-' + data.deployment_id).waitFor()
  } else {
    await dialog(tab).getByRole('alert').waitFor()
  }
}
