import { test, expect } from '@playwright/test'

test.beforeEach(async ({ page }) => {
  await page.route('**/console/repo-admin-browser-test', (route) =>
    route.fulfill({
      contentType: 'text/html',
      body: '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Repository Admin</title></head><body><div id="app"></div></body></html>',
    }),
  )
})

test('renders populated RepositoryAdminView at 1440x900 with zero overflow and drills into OperationOutcomeInspector', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 })
  await page.goto('/console/repo-admin-browser-test')
  await page.evaluate(async () => {
    const path = '/console/browser/repoAdminHarness.ts'
    const { mountRepositoryAdminHarness } = await import(/* @vite-ignore */ path)
    await mountRepositoryAdminHarness()
  })

  await expect(page.getByTestId('repository-admin-view')).toBeVisible()
  await expect(page.getByTestId('admin-session-principal')).toContainText('ops-lead@rokkon.com')
  await expect(page.getByTestId('outbox-pending-count')).toHaveText('7')
  await expect(page.getByTestId('outbox-relay-lag')).toHaveText('42s')

  await expect(page.getByTestId('grant-row-grant-edgar-filings')).toBeVisible()
  await expect(page.getByTestId('grant-row-grant-legacy-chunker')).toContainText('Revoked')

  await expect(page.getByTestId('credential-generation-018f4063-7d4b-7000-8000-000000000401')).toHaveText('gen 2')
  await page.getByTestId('rotate-credential-018f4063-7d4b-7000-8000-000000000401').click()
  await expect(page.getByTestId('credential-action-dialog')).toBeVisible()
  await page.getByTestId('credential-action-confirm').click()
  await expect(page.getByTestId('credential-generation-018f4063-7d4b-7000-8000-000000000401')).toHaveText('gen 3')

  await page.getByTestId('outcomes-filter-REJECTED').click()
  await expect(page.getByTestId('outcome-reason-018f4063-9100-7000-8000-000000000901')).toHaveText('VALIDATION_FAILED')
  await expect(page.getByTestId('outcome-reason-018f4063-9100-7000-8000-000000000902')).toHaveText('WRITE_DENIED')

  await page.getByTestId('inspect-outcome-018f4063-9100-7000-8000-000000000901').click()
  const inspector = page.getByTestId('outcome-inspector')
  await expect(inspector.getByTestId('outcome-rejected')).toContainText('filing.cik.format')

  const overflow = await page.evaluate(() => {
    const regions = Array.from(document.querySelectorAll('.admin-table-region')).map((el) => ({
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

  const screenshotTarget = process.env.REPO_ADMIN_SCREENSHOT_PATH ?? 'test-results/repo-admin-view.png'
  await page.screenshot({ path: screenshotTarget, fullPage: true })
})
