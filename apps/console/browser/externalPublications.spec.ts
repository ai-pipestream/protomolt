import { test, expect } from '@playwright/test'

test.beforeEach(async ({ page }) => {
  await page.route('**/console/external-publications-browser-test', (route) =>
    route.fulfill({
      contentType: 'text/html',
      body: '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>External Publications</title></head><body><div id="app"></div></body></html>',
    }),
  )
})

test('renders binding-grouped external publications at 1440x900 with guarded provider links and source-vs-current revision navigation', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/console/external-publications-browser-test')
  await page.evaluate(async () => {
    const path = '/console/browser/externalPublicationsHarness.ts'
    const { mountExternalPublicationsHarness } = await import(/* @vite-ignore */ path)
    await mountExternalPublicationsHarness()
  })

  await expect(page.getByTestId('doc-id')).toHaveText('10k-2026-acme')
  await expect(page.getByTestId('revision-chip')).toHaveText('revision 5 (current)')
  await expect(page.getByTestId('external-projection-counts')).toContainText('2 active · 3 total across 2 bindings')

  await expect(page.getByTestId('binding-group-entity-graph-prod')).toBeVisible()
  await expect(page.getByTestId('binding-group-managed-search-sec')).toBeVisible()
  await expect(page.getByTestId('revision-status-entity-graph-prod-rev-5')).toHaveText('Matches current (rev 5)')
  await expect(page.getByTestId('revision-status-managed-search-sec-rev-3')).toHaveText(
    'Locked to rev 3 (2 behind current rev 5)',
  )

  const searchProviderLink = page.getByTestId('provider-link-managed-search-sec-rev-3')
  await expect(searchProviderLink).toHaveAttribute(
    'href',
    'https://search.rokkon.example/indexes/sec-filings-corpus/docs/10k-2026-acme',
  )
  await expect(searchProviderLink).toHaveAttribute('rel', 'noopener noreferrer')
  await expect(searchProviderLink).toHaveAttribute('target', '_blank')

  const overflow = await page.evaluate(() => {
    const regions = Array.from(document.querySelectorAll('.ext-table-wrapper')).map((el) => ({
      scrollWidth: el.scrollWidth,
      clientWidth: el.clientWidth,
    }))
    return {
      scrollWidth: document.documentElement.scrollWidth,
      clientWidth: document.documentElement.clientWidth,
      overflowingRegions: regions.filter((r) => r.scrollWidth > r.clientWidth).length,
    }
  })
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.clientWidth)
  expect(overflow.overflowingRegions).toBe(0)

  const screenshotTarget =
    process.env.EXTERNAL_PUB_SCREENSHOT_PATH ?? 'test-results/external-publications-view.png'
  await page.screenshot({ path: screenshotTarget, fullPage: true })

  // Exercise one-click source-vs-current revision navigation in Chromium
  await page.getByTestId('open-source-rev-managed-search-sec-rev-3').click()
  await expect(page.getByTestId('revision-chip')).toHaveText('revision 3')
  await expect(page.getByTestId('revision-status-managed-search-sec-rev-3')).toHaveText(
    'Viewing locked rev 3 (current is rev 5)',
  )

  await page.getByTestId('open-current-rev-managed-search-sec-rev-3').click()
  await expect(page.getByTestId('revision-chip')).toHaveText('revision 5 (current)')
})
