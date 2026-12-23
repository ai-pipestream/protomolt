<template>
  <article class="validation-report">
    <header>
      <h2>ProtoMolt validation · {{ report.scope === 'All' ? 'All transports' : report.scope }}</h2>
      <span>Recorded snapshot · Prometheus · {{ report.size }} series</span>
      <span>Imported <time :datetime="report.imported">{{ report.imported }}</time></span>
    </header>

    <p v-if="!report.size">No validation counters in this scope.</p>
    <template v-else>
      <dl>
        <div><dt>Successful operations</dt><dd>{{ count(report.totals.passed) }}</dd></div>
        <div><dt>Validation rejections</dt><dd>{{ count(report.totals.rejected) }}</dd></div>
        <div><dt>Rule violations</dt><dd>{{ count(report.totals.violations) }}</dd></div>
      </dl>
      <p>
        Counts are cumulative. A message can appear at several stages, from Kafka reads and writes to gRPC checks.
        One rejected message can violate several rules. A dash means no counter was reported.
      </p>

      <div class="rankings">
        <section>
          <h3>Rejections by source</h3>
          <p>Open a topic or method for activity by direction or side.</p>
          <details v-for="(source, i) in report.sources" :key="i" :open="expanded.has('source' + i)"
                   @toggle="toggle('source' + i, $event)">
            <summary>
              <span class="label">
                <span><strong>{{ source.transport }}</strong> <bdi>{{ source.name }}</bdi></span>
                <bdi>{{ source.type }}</bdi>
              </span>
              <span class="value">{{ count(source.rejected) }}</span>
              <span class="track" aria-hidden="true">
                <span :style="{ width: share(source.rejected, report.totals.rejected) }" />
              </span>
            </summary>
            <div class="breakdown">
              <table v-if="source.lanes.size" aria-label="Activity">
                <thead>
                  <tr>
                    <th scope="col">{{ source.transport === 'Kafka' ? 'Direction' : 'Side' }}</th>
                    <th scope="col">Succeeded</th><th scope="col">Rejected</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="[lane, counts] in source.lanes" :key="lane">
                    <th scope="row">{{ lane }}</th><td>{{ count(counts.passed) }}</td><td>{{ count(counts.rejected) }}</td>
                  </tr>
                </tbody>
              </table>
              <p v-else>No outcome counters reported.</p>
              <h4>Violations · {{ source.transport === 'Kafka' ? 'all directions' : 'all sides' }}</h4>
              <p v-if="!source.rules.size">No rule counters reported.</p>
              <div v-for="[rule, hits] in source.rules" :key="rule" class="item">
                <bdi>{{ rule }}</bdi><strong>{{ count(hits) }}</strong>
              </div>
            </div>
          </details>
        </section>
        <section>
          <h3>Violations by rule</h3>
          <p>Open a rule to see where it failed, most frequent first.</p>
          <p v-if="!report.rules.length">No rule counters reported.</p>
          <details v-for="(rule, i) in report.rules" :key="i" :open="expanded.has('rule' + i)"
                   @toggle="toggle('rule' + i, $event)">
            <summary>
              <span class="label">
                <bdi>{{ rule.name }}</bdi>
                <span v-if="report.totals.violations">{{ percentage(rule.count, report.totals.violations) }} of rule violations</span>
                <span v-else>No violations recorded</span>
              </span>
              <span class="value">{{ count(rule.count) }}</span>
              <span class="track" aria-hidden="true">
                <span :style="{ width: share(rule.count, report.totals.violations) }" />
              </span>
            </summary>
            <div class="breakdown">
              <div v-for="({ source, lane, count: hits }, j) in rule.hits" :key="j" class="item">
                <span>
                  {{ source.transport }} {{ lane }} · <bdi>{{ source.name }}</bdi>
                  <br /><bdi>{{ source.type }}</bdi>
                </span>
                <strong>{{ count(hits) }}</strong>
              </div>
            </div>
          </details>
        </section>
      </div>
      <footer>
        Bars show each source’s share of reported rejections and each rule’s share of violations.
        Kafka reports violations without a read or write direction. Counts exclude quality thresholds and type refusals.
      </footer>
    </template>
  </article>
</template>

<script setup lang="ts">
import type { ValidationReport } from './report'
import './report.css'

defineProps<{ report: ValidationReport; expanded: ReadonlySet<string> }>()
const emit = defineEmits<{ disclose: [id: string, open: boolean] }>()
function toggle(id: string, event: Event) {
  emit('disclose', id, (event.currentTarget as HTMLDetailsElement).open)
}
function count(value?: number) {
  return value === undefined ? '—' : value.toLocaleString('en-US')
}
function share(value?: number, total?: number) {
  return (total && value ? 100 * value / total : 0) + '%'
}
function percentage(value: number, total: number) {
  if (value > 0 && value < total / 1000) return '<0.1%'
  if (value < total && total - value < total / 1000) return '>99.9%'
  return Math.round(1000 * value / total) / 10 + '%'
}
</script>
