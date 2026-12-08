import { test, expect } from '@playwright/test'

test.beforeEach(async ({ page }) => {
  await page.route('**/console/source-span-test', (route) =>
    route.fulfill({
      contentType: 'text/html',
      body: '<!doctype html><html><head><meta charset="utf-8"></head><body><div id="app"></div></body></html>',
    }),
  )
})

test('refuses stale UTF-8 byte offsets on a newer revision and highlights the verified multi-byte span after jumping to the bound revision', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 960 })
  await page.goto('/console/source-span-test')
  await page.evaluate(async () => {
    const path = '/console/browser/sourceSpanHarness.ts'
    const { mountSourceSpanBrowserEntry } = await import(/* @vite-ignore */ path)
    await mountSourceSpanBrowserEntry({ startOnRevision: '3', includeHighlightQuery: true })
  })

  await expect(page.getByTestId('revision-chip')).toContainText('revision 3')
  await expect(page.getByTestId('highlight-revision-mismatch')).toBeVisible()
  await expect(page.getByTestId('highlight-mark')).toHaveCount(0)

  await page.getByTestId('jump-bound-revision').click()

  await expect(page.getByTestId('revision-chip')).toContainText('revision 2')
  await expect(page.getByTestId('highlight-verified')).toBeVisible()
  const mark = page.getByTestId('highlight-mark')
  await expect(mark).toHaveText('👨‍👩‍👧‍👦 retrieval evidence!')
})

test('highlights CHUNKS/<subKey> segments over CORE field_path and inline DerivedText in Chromium', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 960 })
  await page.goto('/console/source-span-test')
  await page.evaluate(async () => {
    const path = '/console/browser/sourceSpanHarness.ts'
    const { mountSourceSpanBrowserEntry } = await import(/* @vite-ignore */ path)
    await mountSourceSpanBrowserEntry({ startOnRevision: '2', includeHighlightQuery: false })
  })

  await page.getByTestId('read-part-2').click()
  await expect(page.getByTestId('highlight-mark')).toHaveText('Intro Cafe\u0301 🧪實驗')

  await page.getByTestId('select-segment-1').click()
  await expect(page.getByTestId('select-segment-1')).toHaveAttribute('aria-pressed', 'true')
  await expect(page.getByTestId('highlight-mark')).toHaveText('👨‍👩‍👧‍👦 retrieval evidence!')

  await page.getByTestId('read-part-3').click()
  await expect(page.getByTestId('highlight-source-label')).toHaveText('derived:norm-v1')
  await expect(page.getByTestId('highlight-mark')).toHaveText('🧪 derived match')
})
