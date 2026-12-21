import type { Metric, Sample, Transport } from './snapshot'

type Counts = Partial<Record<Metric, number>>
interface Source extends Counts {
  transport: Transport
  name: string
  type: string
  lanes: Map<string, Counts>
  rules: Map<string, number>
}
interface Rule {
  name: string
  count: number
  hits: { source: Source; lane: string; count: number }[]
}

function increment(counts: Counts, { metric, count }: Sample) {
  counts[metric] = (counts[metric] ?? 0) + count
}

export function summarize(samples: Sample[], scope: Transport | 'All', imported: string) {
  const totals: Counts = {}
  const sources = new Map<string, Source>()
  const rules = new Map<string, Rule>()
  const hits = new Map<string, Rule['hits'][number]>()
  let size = 0
  for (const sample of samples) {
    const { transport, source: name, type, lane, rule, count } = sample
    if (scope !== 'All' && scope !== transport) continue
    size++
    const key = [transport, name, type].join('\0')
    let source = sources.get(key)
    if (!source) {
      source = { transport, name, type, lanes: new Map(), rules: new Map() }
      sources.set(key, source)
    }
    increment(totals, sample)
    increment(source, sample)
    if (!rule) {
      const counts = source.lanes.get(lane) ?? {}
      increment(counts, sample)
      source.lanes.set(lane, counts)
    } else {
      source.rules.set(rule, (source.rules.get(rule) ?? 0) + count)
      let item = rules.get(rule)
      if (!item) {
        item = { name: rule, count: 0, hits: [] }
        rules.set(rule, item)
      }
      item.count += count
      const hitKey = [key, rule, lane].join('\0')
      const existing = hits.get(hitKey)
      if (existing) {
        existing.count += count
      } else {
        const hit = { source, lane, count }
        item.hits.push(hit)
        hits.set(hitKey, hit)
      }
    }
  }
  for (const rule of rules.values()) rule.hits.sort((a, b) => b.count - a.count)
  return {
    totals, scope, imported, size,
    sources: [...sources.values()].sort((a, b) =>
      (b.rejected ?? 0) - (a.rejected ?? 0) || (b.passed ?? 0) - (a.passed ?? 0)),
    rules: [...rules.values()].sort((a, b) => b.count - a.count),
  }
}

export type ValidationReport = ReturnType<typeof summarize>
