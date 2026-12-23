import { describe, expect, it } from 'vitest'
import { summarize } from './report'
import { parseSnapshot } from './snapshot'

const read = 'protomolt_serde_records_total{direction="read",topic="orders",type="shop.Order"}'
const kafka = 'protomolt_serde_violations_total{rule="required",topic="orders",type="shop.Order"'
const grpc = 'protomolt_grpc_validation_violations_total{method="shop.Orders/Create",rule="required",side="server",type="shop.Order"}'

describe('validation counters', () => {
  it('reads Micrometer text and aggregates only the selected families and labels', () => {
    const text = [
      '# TYPE protomolt_serde_records_total counter',
      read + ' 47.0',
      'protomolt_serde_records_total{direction="write",topic="orders",type="shop.Order"} 8.2E1',
      'protomolt_serde_rejections_total{direction="write",topic="orders",type="shop.Order"} 3.0',
      kafka + ',instance="private"} 1',
      kafka + ',instance="other",} 2',
      kafka.replace('required', 'string.min_len') + '} 3.0',
      'protomolt_grpc_validation_requests_total{method="shop.Orders/Create",side="server",type="shop.Order"} 36.0',
      'protomolt_grpc_validation_rejections_total{method="shop.Orders/Create",side="server",type="shop.Order"} 2.0',
      grpc + ' 2.0 1234',
      'protomolt_serde_quality_rejections_total{topic="orders",type="shop.Order"} 1.0',
      'protomolt_serde_refusals_total{topic="orders",reason="wrong-type"} 3.0',
      'protomolt_grpc_validation_requests_total_created 1.0',
      'unrelated_total{token="private"} 1',
    ].join('\r\n')
    const samples = parseSnapshot(text)
    expect(samples).toHaveLength(9)
    expect(samples).not.toContainEqual(expect.objectContaining({ instance: expect.anything() }))
    const all = summarize(samples, 'All', 'now')
    expect(all.totals).toEqual({ passed: 165, rejected: 5, violations: 8 })
    expect(all.sources.map(source => source.name)).toEqual(['orders', 'shop.Orders/Create'])
    expect(all.sources[0]?.lanes.get('read')).toEqual({ passed: 47 })
    expect(all.sources[0]?.lanes.get('write')).toEqual({ passed: 82, rejected: 3 })
    expect(all.rules.map(rule => [rule.name, rule.count])).toEqual([['required', 5], ['string.min_len', 3]])
    expect(all.rules[0]?.hits.map(hit => [hit.lane, hit.count])).toEqual([['', 3], ['server', 2]])
    expect(summarize(samples, 'Kafka', 'now').totals).toEqual({ passed: 129, rejected: 3, violations: 6 })
    expect(summarize(samples, 'gRPC', 'now').totals).toEqual({ passed: 36, rejected: 2, violations: 2 })
  })

  it('distinguishes zero, missing families and empty scope', () => {
    const samples = parseSnapshot(read + ' 0')
    expect(summarize(samples, 'Kafka', 'now').totals).toEqual({ passed: 0 })
    expect(summarize(samples, 'gRPC', 'now').size).toBe(0)
    const violations = summarize(parseSnapshot(grpc + ' 10'), 'All', 'now')
    expect(violations.sources[0]?.lanes.size).toBe(0)
    expect(violations.rules[0]?.hits[0]?.lane).toBe('server')
    expect(() => parseSnapshot('')).toThrow('No ProtoMolt')
    expect(() => parseSnapshot('jvm_threads 1')).toThrow('No ProtoMolt')
  })

  it('keeps escaped multilingual text, separates message types and handles object keys as names', () => {
    const label = 'résumé,東京}\\n\\"\\\\'
    const first = kafka.replace('required', '__proto__').replace('orders', label)
    const report = summarize(parseSnapshot(first + '} 1\n' + first.replace('Order', 'Item') + '} 2'), 'All', '')
    expect(report.sources).toHaveLength(2)
    expect(report.sources[0]?.name).toBe('résumé,東京}\n"\\')
    expect(report.rules[0]?.count).toBe(3)
  })

  it.each(['', 'NaN', '-2', '+Inf', '1.1', '1.00000000000000001', '1e-500', '9007199254740993',
    '1.0 extra', '42 20 21', '0x20', '2e500'])('refuses malformed or unsafe counts (%s)', value => {
    expect(() => parseSnapshot(read + ' ' + value)).toThrow('Line 1')
  })

  it.each([
    grpc.replace('server', 'unknown'), grpc.replace('required', ''), grpc.replace('server', 'server\\x'),
    grpc.replace('type=', 'type="a",type='), grpc.replace('type=', 'other='), grpc.replace('"}', '"'),
    read.replace('read', 'server'), read.replace('orders', 'x'.repeat(257)), read.replace('orders', '\0'),
    read.replace('orders', 'x'.repeat(4096)), 'protomolt_serde_rejections_total',
  ])('fails the whole report on a malformed recognized sample', line => {
    expect(() => parseSnapshot(read + ' 1\n' + line + ' 2')).toThrow('Line 2')
  })

  it('refuses repeated series in a different label order and unsafe sums', () => {
    const duplicate = read.replace('direction="read",topic="orders"', 'topic="orders", direction="read"')
    expect(() => parseSnapshot(read + ' 1\n' + duplicate + ' 2')).toThrow('duplicate series')
    expect(() => parseSnapshot(read + ' 9007199254740991\n' + grpc + ' 1')).toThrow('sum')
  })

  it('bounds cardinality without truncating a report', () => {
    const lines = Array.from({ length: 2000 }, (_, i) => read.replace('orders', String(i)) + ' 1')
    expect(summarize(parseSnapshot(lines.join('\n')), 'All', '').sources).toHaveLength(2000)
    expect(() => parseSnapshot([...lines, read + ' 0'].join('\n'))).toThrow('2,000')
  })
})
