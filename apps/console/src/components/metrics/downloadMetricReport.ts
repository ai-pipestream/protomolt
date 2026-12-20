import { zipSync } from 'fflate'
import { h, render } from 'vue'
import { saveBlob } from '../../repository/downloadCore'
import MetricReportView from './MetricReport.vue'
import type { MetricReport } from './metricReport'
import styles from './metricReport.css?inline'

/** Render only the report in a detached element. Vue escapes all query and result text. */
export function downloadMetricReport(report: MetricReport, planOpen: boolean) {
  const container = document.createElement('main')
  try {
    render(h(MetricReportView, { report, planOpen, offline: true }), container)
    if (!container.firstElementChild || container.querySelectorAll('tbody tr').length !== report.rows.length) {
      throw new Error('The metrics report could not be rendered completely.')
    }
    const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ProtoMolt metrics</title>
<style>body { max-width: 88rem; margin: 2rem auto; padding: 0 1rem; } ${styles}</style>
</head>
<body>${container.outerHTML}</body>
</html>`
    const bytes = zipSync({ 'index.html': new TextEncoder().encode(html) })
    saveBlob(new Blob([bytes], { type: 'application/zip' }), 'protomolt-metrics.zip')
  } finally {
    render(null, container)
  }
}
