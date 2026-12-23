import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { expect, test, type Page } from '@playwright/test'
import { METRIC_SERVICE } from '../src/services/metrics'

const subject = '../売上/équipe "2026"'
const attack = '</pre><img src="https://example.invalid/escape" onerror="alert(1)"><script>alert(2)</script>'
const plan = `\r\nSELECT "région"\r\n-- ${attack}`
const profile = 'Entrepôt 北'
const exportLabel = 'Export offline report (ZIP)'
const secret = 'not-for-the-archive'
const data = {
  mappingSubject: subject,
  rowCount: 2,
  rows: [
    { dimensions: { région: '東京', hidden: secret }, measures: { orders: 1200, salary: 488271 } },
    { dimensions: { région: attack }, measures: { orders: -300 } },
  ],
  physicalPlan: plan,
  extra: secret,
}

async function openMetrics(page: Page, query: () => Promise<unknown>) {
  await page.addInitScript(secret => {
    localStorage.setItem('credential', secret)
    sessionStorage.setItem('session', secret)
    document.cookie = `session=${secret}`
  }, secret)
  await page.route('**/api/protomolt/**', route => route.fulfill({ json: [] }))
  await page.route('**/api/serve/grpc-json/ProtoMoltService/*', async route => {
    const url = route.request().url()
    if (url.endsWith('/ServiceList')) {
      return route.fulfill({ json: { services: [{ name: profile, endpoints: [secret] }] } })
    }
    if (url.endsWith('/ServiceInspect')) {
      return route.fulfill({ json: { services: [{ name: METRIC_SERVICE }] } })
    }
    const { method } = route.request().postDataJSON()
    if (method === `${METRIC_SERVICE}/DescribeMapping`) {
      const members = [
        { name: 'région', role: 'MEMBER_ROLE_DIMENSION' },
        { name: 'orders', role: 'MEMBER_ROLE_MEASURE' },
        { name: 'salary', role: 'MEMBER_ROLE_MEASURE' },
      ]
      return route.fulfill({ json: { ok: true, responses: [{ members }] } })
    }
    expect(method).toBe(`${METRIC_SERVICE}/QueryMetrics`)
    return route.fulfill({ json: await query() })
  })
  await page.goto(`/console/metrics?session=${secret}`)
  await page.getByLabel('Mapping subject').fill(subject)
  await page.getByRole('button', { name: 'Describe' }).click()
  await page.getByLabel('Row limit').fill('25')
  await page.locator('.v-select', { has: page.getByRole('combobox', { name: 'Group by' }) }).click()
  await page.getByRole('option', { name: 'région' }).click()
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Query' }).click()
}

async function readReport(page: Page) {
  const report = page.locator('article.metric-report')
  return {
    provenance: await report.locator('dd').allTextContents(),
    columns: await report.locator('th').allTextContents(),
    values: await report.getByRole('cell').allInnerTexts(),
    bars: await report.locator('.bar').evaluateAll(bars => bars.map(bar => (bar as HTMLElement).style.width)),
  }
}

for (const empty of [false, true]) {
  test(`exports ${empty ? 'empty' : 'grouped'} results for an offline reader`, async ({ page, browser }, testInfo) => {
    let release!: () => void
    const pending = new Promise<void>(resolve => { release = resolve })
    await openMetrics(page, async () => {
      await pending
      return { ok: true, responses: [empty ? { mappingSubject: subject } : data] }
    })
    const exportButton = page.getByRole('button', { name: exportLabel })
    await expect(exportButton).toHaveCount(0)
    await page.getByLabel('Mapping subject').fill('unsubmitted-subject')
    await page.locator('.v-select', { has: page.getByRole('combobox', { name: 'Measures' }) }).click()
    await page.getByRole('option', { name: 'salary' }).click()
    await page.keyboard.press('Escape')
    release()
    await expect(exportButton).toBeVisible()
    await expect(page.getByText('Extract the ZIP and open index.html at its root.')).toBeVisible()
    await page.getByLabel('Row limit').fill('999')
    const live = await readReport(page)
    expect(live.provenance.slice(0, 5)).toEqual([profile, subject, 'orders', 'région', '25'])
    if (!empty) {
      expect(live.values).toEqual(['東京', '1,200', attack, '-300'])
      expect(live.bars).toEqual(['100%', '25%'])
      await page.locator('summary').click()
      await expect(page.locator('pre')).toHaveText(plan)
    }

    const exportRequests: string[] = []
    page.on('request', request => exportRequests.push(request.url()))
    const downloaded = page.waitForEvent('download')
    await exportButton.click()
    const zip = await downloaded
    expect(zip.suggestedFilename()).toBe('protomolt-metrics.zip')
    expect(exportRequests).toEqual([])
    const archive = await zip.path()
    expect(execFileSync('unzip', ['-Z1', archive], { encoding: 'utf8' })).toBe('index.html\n')
    const directory = testInfo.outputPath('extracted report 日本語')
    execFileSync('unzip', ['-q', archive, '-d', directory])
    const file = join(directory, 'index.html')
    const html = readFileSync(file, 'utf8')
    for (const hidden of [secret, 'salary', '488271', 'unsubmitted-subject']) {
      expect(html).not.toContain(hidden)
    }

    const context = await browser.newContext({ offline: true })
    try {
      const requests: string[] = []
      const errors: string[] = []
      context.on('request', request => requests.push(request.url()))
      context.on('requestfailed', request => errors.push(request.url()))
      const offline = await context.newPage()
      offline.on('pageerror', error => errors.push(error.message))
      offline.on('console', message => {
        if (message.type() === 'error') errors.push(message.text())
      })
      const url = pathToFileURL(file).href
      await offline.goto(url)
      await expect(offline.getByText('Recorded results.', { exact: false })).toBeVisible()
      await expect(offline.getByRole('button', { name: 'Query' })).toBeDisabled()
      await expect(offline.getByRole('button', { name: 'Describe' })).toBeDisabled()
      expect(await readReport(offline)).toEqual(live)
      await expect(offline.locator('img, script, iframe, link, a, form')).toHaveCount(0)
      if (empty) {
        await expect(offline.getByText('No rows matched', { exact: false })).toBeVisible()
        await expect(offline.locator('table, details')).toHaveCount(0)
      } else {
        await expect(offline.locator('.bar').first()).toBeVisible()
        await expect(offline.locator('pre')).toBeVisible()
        expect(await offline.locator('pre').textContent()).toBe(await page.locator('pre').textContent())
        await offline.locator('summary').click()
        await expect(offline.locator('pre')).toBeHidden()
        await offline.locator('summary').click()
        await expect(offline.locator('pre')).toBeVisible()
      }
      expect(requests).toEqual([url])
      expect(errors).toEqual([])
    } finally {
      await context.close()
    }
  })
}

test('refuses incomplete and unauthorized results after a successful query', async ({ page }) => {
  const responses = [
    { ok: true, responses: [data] },
    { ok: true, responses: [{ ...data, rowCount: 3 }] },
    { ok: true, responses: [{ ...data, rowCount: 1, rows: [{ dimensions: { région: 'Paris' } }] }] },
    { ok: false, status: 'PERMISSION_DENIED' },
    { ok: true, responses: [data] },
  ]
  await openMetrics(page, async () => responses.shift())
  const button = page.getByRole('button', { name: exportLabel })
  await expect(button).toBeVisible()
  for (const message of ['Incomplete metrics result', 'no finite measure', 'PERMISSION_DENIED']) {
    await page.getByRole('button', { name: 'Query' }).click()
    await expect(page.getByText(message, { exact: false })).toBeVisible()
    await expect(button).toHaveCount(0)
    await expect(page.locator('article.metric-report')).toHaveCount(0)
  }
  await page.getByRole('button', { name: 'Query' }).click()
  await expect(button).toBeVisible()
})

test('explains a download failure and preserves the result for retry', async ({ page }) => {
  await openMetrics(page, async () => ({ ok: true, responses: [data] }))
  const button = page.getByRole('button', { name: exportLabel })
  await expect(button).toBeVisible()
  await page.evaluate(() => {
    const create = URL.createObjectURL
    URL.createObjectURL = () => {
      URL.createObjectURL = create
      throw new Error('Download unavailable')
    }
  })
  await button.click()
  await expect(page.getByText('Could not export the metrics report. Download unavailable')).toBeVisible()
  const retry = page.waitForEvent('download')
  await button.click()
  expect((await retry).suggestedFilename()).toBe('protomolt-metrics.zip')
  await expect(page.getByText('Download unavailable', { exact: false })).toHaveCount(0)
})

test('keeps the plan open when exported before the toggle event is delivered', async ({ page }) => {
  await openMetrics(page, async () => ({ ok: true, responses: [data] }))
  const button = page.getByRole('button', { name: exportLabel })
  await expect(button).toBeVisible()
  const download = page.waitForEvent('download')
  await button.evaluate(element => {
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

for (const [name, physicalPlan] of [['NUL', 'first\0second'], ['unpaired surrogate', 'first\ud800second']]) {
  test('refuses a lossy report containing ' + name, async ({ page }) => {
    await openMetrics(page, async () => ({ ok: true, responses: [{ ...data, physicalPlan }] }))
    const downloads: string[] = []
    page.on('download', item => downloads.push(item.suggestedFilename()))
    await page.getByRole('button', { name: exportLabel }).click()
    await expect(page.getByText('cannot be saved exactly in HTML', { exact: false })).toBeVisible()
    expect(downloads).toEqual([])
  })
}
