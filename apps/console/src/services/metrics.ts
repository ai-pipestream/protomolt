/**
 * The metrics page's client. Metrics are served by a document-platform metrics
 * node, reached like search: through a registered service profile and the
 * ServiceInvoke verb, found by its contract rather than its name.
 */
import { findProfileByContract, invokeUnary } from './services'

export const METRIC_SERVICE = 'ai.protomolt.proto.metric.v1.MetricService'

export interface MappingMember {
  name: string
  /** 'MEMBER_ROLE_DIMENSION' or 'MEMBER_ROLE_MEASURE'. */
  role?: string
  aggregate?: string
  fieldPath?: string
  description?: string
}

export interface MetricMapping {
  mappingSubject?: string
  messageType?: string
  members?: MappingMember[]
  backends?: string[]
}

export function measures(mapping: MetricMapping): MappingMember[] {
  return (mapping.members ?? []).filter((m) => m.role === 'MEMBER_ROLE_MEASURE')
}

export function dimensions(mapping: MetricMapping): MappingMember[] {
  return (mapping.members ?? []).filter((m) => m.role === 'MEMBER_ROLE_DIMENSION')
}

export interface MetricsQuery {
  mappingSubject: string
  measures: string[]
  dimensions?: string[]
  limit: number
}

export interface MetricRow {
  dimensions?: Record<string, string>
  measures?: Record<string, number>
}

export interface MetricsResult {
  rows: MetricRow[]
  physicalPlan?: string
}

/** The registered profile exposing the metric contract, or null when none does. */
export async function findMetricsProfile(
  fetchFn: typeof fetch = fetch,
): Promise<string | null> {
  return findProfileByContract(METRIC_SERVICE, fetchFn)
}

export async function describeMapping(
  profile: string,
  mappingSubject: string,
  fetchFn: typeof fetch = fetch,
): Promise<MetricMapping> {
  return invokeUnary(profile, `${METRIC_SERVICE}/DescribeMapping`,
      { mappingSubject }, fetchFn)
}

export async function queryMetrics(
  profile: string,
  query: MetricsQuery,
  fetchFn: typeof fetch = fetch,
): Promise<MetricsResult> {
  const request: Record<string, unknown> = {
    mappingSubject: query.mappingSubject,
    measures: query.measures,
    limit: query.limit,
  }
  if (query.dimensions?.length) {
    request.dimensions = query.dimensions.map((name) => ({ name }))
  }
  const response = await invokeUnary<{
    mappingSubject?: string
    rows?: MetricRow[]
    rowCount?: number
    physicalPlan?: string
  }>(profile, `${METRIC_SERVICE}/QueryMetrics`, request, fetchFn)
  // Proto3 omits an empty repeated field. An echoed subject distinguishes an
  // empty answer from a bridge that returned no unary response at all.
  const { rows = [], rowCount = 0, mappingSubject, physicalPlan } = response
  if (mappingSubject !== query.mappingSubject || !Array.isArray(rows)
      || rowCount !== rows.length || rowCount > query.limit
      || (physicalPlan !== undefined && typeof physicalPlan !== 'string')) {
    throw new Error('Incomplete metrics result. Check the subject and run the query again.')
  }
  return { rows, physicalPlan }
}

/** A readable measure value: counts stay integers, ratios keep their precision. */
export function renderMeasure(value: number): string {
  if (Number.isInteger(value)) return value.toLocaleString('en-US')
  return value.toLocaleString('en-US', { maximumFractionDigits: 4 })
}
