import { h } from 'vue'
import { downloadOfflineReport } from '../downloadOfflineReport'
import MetricReportView from './MetricReport.vue'
import type { MetricReport } from './metricReport'
import styles from './metricReport.css?inline'

export function downloadMetricReport(report: MetricReport, displayed: HTMLElement | undefined) {
  downloadOfflineReport(
    'metrics', h(MetricReportView, { report, offline: true }), styles, displayed,
    container => container.querySelectorAll('tbody tr').length === report.rows.length,
  )
}
