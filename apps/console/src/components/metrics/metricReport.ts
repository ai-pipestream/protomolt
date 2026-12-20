import { renderMeasure, type MetricsQuery, type MetricsResult } from '../../services/metrics'

/** Select only the cells rendered by this query. Unselected response fields never enter the report. */
export function metricReport(profile: string, query: Required<MetricsQuery>, result: MetricsResult) {
  const maxima = query.measures.map(() => 0)
  const rows = result.rows.map((row, index) => {
    const dimensions = query.dimensions.map(name => {
      const values = row.dimensions
      if (!values || !Object.hasOwn(values, name) || typeof values[name] !== 'string') {
        throw new Error(`Incomplete metrics result. Row ${index + 1} is missing dimension “${name}”.`)
      }
      return values[name]
    })
    const measures = query.measures.map((name, column) => {
      const values = row.measures
      if (!values || !Object.hasOwn(values, name) || !Number.isFinite(values[name])) {
        throw new Error(`Incomplete metrics result. Row ${index + 1} has no finite measure “${name}”.`)
      }
      maxima[column] = Math.max(maxima[column], Math.abs(values[name]))
      return values[name]
    })
    return { dimensions, measures }
  })
  return {
    profile,
    query,
    recordedAt: new Date().toISOString(),
    physicalPlan: result.physicalPlan,
    rows: rows.map(row => ({
      dimensions: row.dimensions,
      measures: row.measures.map((value, column) => ({
        text: renderMeasure(value),
        width: maxima[column] ? `${(Math.abs(value) / maxima[column] * 100).toFixed(1)}%` : '0%',
      })),
    })),
  }
}

export type MetricReport = ReturnType<typeof metricReport>
