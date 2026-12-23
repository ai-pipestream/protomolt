import { h } from 'vue'
import { downloadOfflineReport } from '../downloadOfflineReport'
import MetricReportView from './MetricReport.vue'
import type { MetricReport } from './metricReport'
import styles from './metricReport.css?inline'

export function downloadMetricReport(report: MetricReport, planOpen: boolean) {
  downloadOfflineReport(
    'metrics', h(MetricReportView, { report, planOpen, offline: true }), styles,
    container => container.querySelectorAll('tbody tr').length === report.rows.length,
  )
}
