const assert = require('node:assert/strict')
const { readFileSync, writeFileSync } = require('node:fs')
const { join } = require('node:path')

const config = JSON.parse(readFileSync(0, 'utf8').replace(/^\uFEFF/, ''))
const { chromium } = require(config.playwright)

async function verify() {
  const browser = await chromium.launch({ executablePath: config.chrome || undefined })
  const proof = []
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ baseURL: config.origin, viewport: { width, height: 860 } })
      await page.goto('/login')
      await page.getByLabel('登录凭据').fill(config.operator)
      await page.getByRole('button', { name: '登录', exact: true }).press('Enter')
      await page.waitForURL(config.origin + '/')
      const run = '/runs/' + config.run
      await page.goto(run)
      await page.getByRole('link', { name: '查看取消影响' }).press('Enter')
      await page.waitForURL(config.origin + run + '#cancel-run')
      const preview = page.locator('#cancel-run')
      assert.ok(await preview.evaluate(region => document.activeElement === region))
      for (const [kind, label, node, state] of [
        ['completed', '已完成', 'prepare', 'succeeded'],
        ['running', '正在运行', 'ship', 'running'],
        ['unstarted', '尚未启动', 'notify', 'waiting'],
      ]) {
        const group = preview.locator('[data-cancel-group="' + kind + '"]')
        assert.equal(await group.locator('summary').innerText(), label + ' 1')
        await group.locator('summary').press('Enter')
        assert.equal(await group.getByRole('link', { name: node }).getAttribute('href'), '#node-' + node)
        await group.locator('.status.' + state).waitFor()
      }
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth === innerWidth))
      if (config.evidenceDirectory) await preview.screenshot({ path: join(config.evidenceDirectory, `cancel-preview-${width}.png`) })
      if (width === 390) {
        await preview.getByLabel('请求键').fill('shipping-incident')
        await preview.getByLabel('取消原因').fill('Wrong destination')
        const [response] = await Promise.all([
          page.waitForResponse(res => res.request().method() === 'POST' && new URL(res.url()).pathname === run + '/cancel'),
          preview.getByRole('button', { name: '提交取消请求' }).press('Enter'),
        ])
        assert.equal(response.status(), 303)
        await page.waitForURL(config.origin + run + '?result=canceled')
        await page.getByText('取消请求已记录。', { exact: true }).waitFor()
      }
      proof.push({ width, run: config.run, completed: 'prepare', running: 'ship', unstarted: 'notify', submitted: width === 390 })
      await page.close()
    }
    console.log(JSON.stringify(proof))
    if (config.evidenceDirectory) writeFileSync(join(config.evidenceDirectory, 'cancel-preview.json'), JSON.stringify(proof, null, 2) + '\n')
  } finally {
    await browser.close()
  }
}

verify().catch(error => { console.error(error); process.exitCode = 1 })
