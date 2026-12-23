import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { expect, test, type Page } from '@playwright/test'

const secret = 'never-export'
const attack = '</summary><img src="https://example.invalid/"><script>alert(1)</script>'
const kafka = [
  '# HELP protomolt_serde_records_total ' + secret,
  'protomolt_serde_records_total{direction="read",topic="注文",type="shop.Order"} 47.0',
  'protomolt_serde_records_total{direction="write",topic="注文",type="shop.Order"} 82.0',
  'protomolt_serde_rejections_total{direction="write",topic="注文",type="shop.Order"} 3.0',
  'protomolt_serde_violations_total{topic="注文",type="shop.Order",rule="required"} 3.0',
  `protomolt_serde_violations_total{topic="注文",type="shop.Order",rule="é ${attack.split('"').join('\\"')}",instance="${secret}"} 3.0`,
  `unrelated_total{token="${secret}"} 40.0`,
].join('\n')
const grpc = [
  'protomolt_grpc_validation_requests_total{side="client",method="private.Service/Get",type="a.Query"} 36.0',
  'protomolt_grpc_validation_rejections_total{side="client",method="private.Service/Get",type="a.Query"} 2.0',
  'protomolt_grpc_validation_violations_total{side="client",method="private.Service/Get",type="a.Query",rule="required"} 2.0',
].join('\n')
const exportButton = (page: Page) => page.getByRole('button', { name: 'Export offline report (ZIP)' })
async function choose(page: Page, contents: string | Buffer) {
  const chooser = page.waitForEvent('filechooser')
  await page.getByRole('button', { name: /^(Choose|Replace) snapshot$/ }).click()
  await (await chooser).setFiles({
    name: `../日本語/${secret}.prom`, mimeType: 'text/plain', buffer: Buffer.from(contents),
  })
}

async function capture(page: Page) {
  const report = page.locator('article.validation-report')
  return {
    text: await report.textContent(),
    counts: await report.locator('dd').allTextContents(),
    bars: await report.locator('.track span').evaluateAll(bars => bars.map(bar => (bar as HTMLElement).style.width)),
    open: await report.locator('details').evaluateAll(rows => rows.map(row => row.hasAttribute('open'))),
  }
}

for (const empty of [false, true]) {
  test(`offline validation ZIP preserves ${empty ? 'empty scope' : 'selected counters and disclosures'}`, async ({ page, browser }, info) => {
    const requests: string[] = []
    page.on('request', request => {
      if (request.url().includes('/api/')) requests.push(request.url())
    })
    await page.addInitScript(secret => sessionStorage.setItem('session', secret), secret)
    await page.goto(`/console/validation-report?session=${secret}`)
    await expect(page.getByText('Get a snapshot')).toBeVisible()
    await choose(page, empty ? grpc : kafka + '\n' + grpc)
    await expect(page.locator('dd')).toHaveText(empty ? ['36', '2', '2'] : ['165', '5', '8'])
    await page.getByRole('button', { name: 'Kafka', exact: true }).click()
    if (empty) {
      await expect(page.getByText('No validation counters in this scope.')).toBeVisible()
    } else {
      await expect(page.locator('dd')).toHaveText(['129', '3', '6'])
      await page.locator('summary').first().press('Enter')
      await page.locator('summary').last().click()
      await expect(page.getByRole('cell', { name: '82' })).toBeVisible()
      await expect(page.getByText('é ' + attack).first()).toBeVisible()
    }
    const live = await capture(page)
    expect(live.open).toEqual(empty ? [] : [true, false, true])
    expect(live.bars).toEqual(empty ? [] : ['100%', '50%', '50%'])
    const download = page.waitForEvent('download')
    await exportButton(page).click()
    const zip = await download
    expect(requests).toEqual([])
    expect(zip.suggestedFilename()).toBe('protomolt-validation.zip')
    const archive = await zip.path()
    expect(execFileSync('unzip', ['-Z1', archive], { encoding: 'utf8' })).toBe('index.html\n')
    const directory = info.outputPath('validation report 日本語')
    execFileSync('unzip', ['-q', archive, '-d', directory])
    const file = join(directory, 'index.html')
    const html = readFileSync(file, 'utf8')
    for (const hidden of [secret, 'private.Service', 'a.Query', 'unrelated_total', 'protomolt_serde_']) {
      expect(html).not.toContain(hidden)
    }
    const context = await browser.newContext({ offline: true, viewport: { width: 360, height: 820 } })
    try {
      const failures: string[] = []
      context.on('request', request => requests.push(request.url()))
      context.on('requestfailed', request => failures.push(request.url()))
      const offline = await context.newPage()
      offline.on('pageerror', error => failures.push(error.message))
      offline.on('console', message => {
        if (message.type() === 'error') failures.push(message.text())
      })
      const url = pathToFileURL(file).href
      await offline.goto(url)
      expect(await capture(offline)).toEqual(live)
      await expect(offline.locator('script, img, iframe, link, a, form, input, button')).toHaveCount(0)
      if (!empty) {
        await expect(offline.locator('.track span').first()).toBeVisible()
        await offline.locator('summary').first().press('Enter')
        await expect(offline.locator('table')).toBeHidden()
        await offline.locator('summary').nth(1).click()
        await expect(offline.locator('details').nth(1).locator('.item')).toContainText('注文')
      }
      expect(await offline.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true)
      expect(requests).toEqual([url])
      expect(failures).toEqual([])
    } finally {
      await context.close()
    }
  })
}

test('an invalid replacement clears stale data and permits recovery', async ({ page }) => {
  await page.goto('/console/validation-report')
  await choose(page, kafka)
  await expect(exportButton(page)).toBeVisible()
  for (const bad of [kafka + '\nprotomolt_serde_records_total 1', '', Buffer.from([0xff]), Buffer.alloc(4194305)]) {
    await choose(page, bad)
    await expect(page.getByRole('alert')).toContainText('Could not read snapshot')
    await expect(exportButton(page)).toHaveCount(0)
    await expect(page.locator('.validation-report')).toHaveCount(0)
  }
  await choose(page, grpc)
  await expect(exportButton(page)).toBeVisible()
  await page.evaluate(() => {
    const create = URL.createObjectURL
    URL.createObjectURL = () => {
      URL.createObjectURL = create
      throw new Error('Download unavailable')
    }
  })
  await exportButton(page).click()
  await expect(page.getByRole('alert')).toContainText('Could not export the validation report')
  const retry = page.waitForEvent('download')
  await exportButton(page).click()
  expect((await retry).suggestedFilename()).toBe('protomolt-validation.zip')
})

test('captures the latest disclosure state even before toggle events arrive', async ({ page }) => {
  await page.goto('/console/validation-report')
  await choose(page, kafka)
  await expect(exportButton(page)).toBeVisible()
  const download = page.waitForEvent('download')
  await exportButton(page).evaluate(element => {
    const summary = document.querySelector('summary')!
    summary.dataset.privateNote = 'live-only-marker'
    summary.click()
    if (!(element instanceof HTMLButtonElement)) throw new Error('Expected an export button')
    element.click()
  })
  const file = await (await download).path()
  const html = execFileSync('unzip', ['-p', file, 'index.html'], { encoding: 'utf8' })
  expect(html).toContain('<details open')
  expect(html).not.toContain('live-only-marker')
})

test('refuses an incomplete report when the displayed breakdowns differ', async ({ page }) => {
  await page.goto('/console/validation-report')
  await choose(page, kafka)
  await page.locator('article.validation-report details').first().evaluate(section => section.remove())
  const downloads: string[] = []
  page.on('download', item => downloads.push(item.suggestedFilename()))
  await exportButton(page).click()
  await expect(page.getByRole('alert')).toContainText('could not be rendered completely')
  expect(downloads).toEqual([])
})
