// One Prometheus text scrape from MicrometerSerdeMetrics and MicrometerGrpcValidationMetrics.
export const maxBytes = 4 * 1024 * 1024
const maxSamples = 2000

const families = new Map<string, readonly [Transport, Metric]>([
  ['protomolt_serde_records_total', ['Kafka', 'passed']],
  ['protomolt_serde_rejections_total', ['Kafka', 'rejected']],
  ['protomolt_serde_violations_total', ['Kafka', 'violations']],
  ['protomolt_grpc_validation_requests_total', ['gRPC', 'passed']],
  ['protomolt_grpc_validation_rejections_total', ['gRPC', 'rejected']],
  ['protomolt_grpc_validation_violations_total', ['gRPC', 'violations']],
])

export type Transport = 'Kafka' | 'gRPC'
export type Metric = 'passed' | 'rejected' | 'violations'
export interface Sample {
  transport: Transport
  source: string
  type: string
  lane: string
  rule: string
  metric: Metric
  count: number
}

const digit = (c: string) => c >= '0' && c <= '9'
const letter = (c: string) => c === '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')

class Line {
  private i = 0
  constructor(private text: string, private lineNumber: number) {}

  fail(reason: string): never {
    throw new Error(`Line ${this.lineNumber} — ${reason}.`)
  }

  private peek() { return this.text.charAt(this.i) }
  private take(c: string) {
    if (this.peek() !== c) return false
    this.i++
    return true
  }
  private spaces() {
    while (this.peek() === ' ' || this.peek() === '\t') this.i++
  }
  name() {
    this.spaces()
    const start = this.i
    while (letter(this.peek()) || digit(this.peek()) || this.peek() === ':') this.i++
    return this.text.slice(start, this.i)
  }

  labels() {
    this.spaces()
    if (!this.take('{')) this.fail('expected counter labels')
    const labels = new Map<string, string>()
    this.spaces()
    while (!this.take('}')) {
      const start = this.i
      if (!letter(this.peek())) this.fail('invalid label name')
      while (letter(this.peek()) || digit(this.peek())) this.i++
      const name = this.text.slice(start, this.i)
      if (labels.has(name)) this.fail('duplicate label')
      this.spaces()
      if (!this.take('=')) this.fail('expected =')
      this.spaces()
      if (!this.take('"')) this.fail('expected quoted label')
      let value = ''
      while (!this.take('"')) {
        if (this.take('\\')) {
          if (this.take('n')) { value += '\n'; continue }
          if (this.peek() !== '"' && this.peek() !== '\\') this.fail('invalid label escape')
        }
        if (this.peek() < ' ') this.fail('invalid or unfinished label')
        value += this.text.charAt(this.i++)
      }
      labels.set(name, value)
      this.spaces()
      if (!this.take(',')) {
        if (!this.take('}')) this.fail('expected comma or closing brace')
        break
      }
      this.spaces()
    }
    return labels
  }

  private digits() {
    const start = this.i
    while (digit(this.peek())) this.i++
    if (start === this.i) this.fail('expected decimal digits')
    return this.text.slice(start, this.i)
  }

  // Check integrality before conversion so rounding cannot hide a fractional counter.
  count() {
    if (!this.take(' ') && !this.take('\t')) this.fail('expected a space before the counter')
    this.spaces()
    const whole = this.digits()
    const fraction = this.take('.') ? this.digits() : ''
    let exponent = 0
    if (this.take('e') || this.take('E')) {
      const sign = this.take('-') ? -1 : 1
      if (sign === 1) this.take('+')
      exponent = sign * Number(this.digits())
    }
    if (this.peek() === ' ' || this.peek() === '\t') {
      this.spaces()
      if (this.peek()) this.digits() // Optional Prometheus millisecond timestamp.
      this.spaces()
    }
    if (this.peek()) this.fail('unexpected text after counter')
    const digits = whole + fraction
    const point = whole.length + exponent
    for (let i = Math.max(0, point); i < digits.length; i++) {
      if (digits[i] !== '0') this.fail('expected a whole counter')
    }
    const count = Number(whole + '.' + fraction + 'e' + exponent)
    if (!Number.isSafeInteger(count)) this.fail('counter exceeds the safe integer range')
    return count
  }
}

export function parseSnapshot(text: string): Sample[] {
  const samples: Sample[] = []
  const series = new Set<string>()
  let total = 0
  let lineNumber = 0
  let start = 0
  while (start < text.length) {
    const end = text.indexOf('\n', start)
    const raw = text.slice(start, end < 0 ? text.length : end)
    start += raw.length + 1
    const line = new Line(raw.endsWith('\r') ? raw.slice(0, -1) : raw, ++lineNumber)
    const name = line.name()
    const family = families.get(name)
    if (!family) continue
    if (samples.length === maxSamples) line.fail('more than 2,000 validation samples')
    if (raw.length > 4096) line.fail('validation sample exceeds 4,096 characters')
    const [transport, metric] = family
    const labels = line.labels()
    const required = (tag: string) => {
      const value = labels.get(tag)
      if (!value?.trim() || value.length > 256) return line.fail(`expected ${tag} (1–256 characters)`)
      return value
    }
    // NUL cannot occur inside labels. Include common tags only for duplicate detection.
    const key = [name, ...[...labels.keys()].sort().flatMap(k => [k, labels.get(k)])].join('\0')
    if (series.has(key)) line.fail('duplicate series, supply a single scrape')
    series.add(key)
    const kafka = transport === 'Kafka'
    const rule = metric === 'violations' ? required('rule') : ''
    const lane = kafka && rule ? '' : required(kafka ? 'direction' : 'side')
    if (lane && !(kafka ? ['read', 'write'] : ['client', 'server']).includes(lane)) {
      line.fail(kafka ? 'expected read or write' : 'expected client or server')
    }
    const count = line.count()
    total += count
    if (!Number.isSafeInteger(total)) line.fail('counter sum exceeds the safe integer range')
    samples.push({ transport, source: required(kafka ? 'topic' : 'method'), type: required('type'),
      metric, lane, rule, count })
  }
  if (!samples.length) throw new Error('No ProtoMolt validation counters found. Choose a Prometheus text scrape.')
  return samples
}
