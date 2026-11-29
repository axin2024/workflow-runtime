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
      const page = await browser.newPage({ baseURL: config.origin, viewport: { width, height: 800 } })
      await page.goto('/login')
      await page.getByLabel('登录凭据').fill(config.operator)
      await page.getByRole('button', { name: '登录', exact: true }).press('Enter')
      await page.waitForURL(config.origin + '/')
      await page.goto('/backfills/' + config.batch)
      const summary = page.locator('.backfill-summary')
      assert.match(await summary.innerText(), /Asia\/Shanghai/)
      assert.match(await summary.innerText(), /已有运行 3 · 已复用 0/)
      assert.match(await summary.innerText(), /可补跑时刻\s+21/)

      const duplicate = page.locator('[data-state="already_registered"]')
      assert.equal(await duplicate.count(), 3)
      assert.equal(await duplicate.getByRole('checkbox').count(), 0)
      const existingRuns = await duplicate.getByRole('link').evaluateAll(links => links.map(link => Number(link.pathname.split('/').at(-1))))
      assert.deepEqual(existingRuns, config.expectedRuns)
      assert.match(await duplicate.first().innerText(), /2025-11-01T01:00:00\+08:00/)
      assert.equal(await page.locator('[data-state="available"]').getByRole('checkbox').count(), 21)

      const selected = page.locator('[data-ordinal="20"]').getByRole('checkbox')
      await selected.focus()
      await page.keyboard.press('Space')
      assert.ok(await selected.isChecked())
      assert.ok(await page.evaluate(() => scrollY > 300 && document.documentElement.scrollWidth === innerWidth))
      const { top, bottom } = await summary.evaluate(element => element.getBoundingClientRect().toJSON())
      assert.ok(top >= -1 && top <= 1 && bottom < 160, 'zone and deduplication remain visible while selecting a candidate')
      if (config.evidenceDirectory) await page.screenshot({ path: join(config.evidenceDirectory, `backfill-preview-${width}.png`) })
      proof.push({ width, batch: Number(config.batch), existingRuns, available: 21, reused: 0, selected: 20, stickyTop: top })
      await page.close()
    }
    console.log(JSON.stringify(proof))
    if (config.evidenceDirectory) writeFileSync(join(config.evidenceDirectory, 'backfill-browser.json'), JSON.stringify(proof, null, 2) + '\n')
  } finally {
    await browser.close()
  }
}

verify().catch(error => { console.error(error); process.exitCode = 1 })
