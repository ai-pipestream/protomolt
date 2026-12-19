<template>
  <article class="metric-report">
    <header v-if="offline">
      <div>
        <h1>ProtoMolt metrics</h1>
        <p>Recorded results. Describing a mapping or running a query requires a live console.</p>
      </div>
      <div>
        <button disabled>Describe</button>
        <button disabled>Query</button>
      </div>
    </header>
    <dl>
      <div><dt>Service profile</dt><dd>{{ report.profile }}</dd></div>
      <div><dt>Mapping subject</dt><dd>{{ report.query.mappingSubject }}</dd></div>
      <div><dt>Measures</dt><dd>{{ report.query.measures.join(', ') }}</dd></div>
      <div><dt>Group by</dt><dd>{{ report.query.dimensions.join(', ') || 'All rows' }}</dd></div>
      <div><dt>Row limit</dt><dd>{{ report.query.limit }}</dd></div>
      <div><dt>Recorded at</dt><dd>{{ report.recordedAt }}</dd></div>
    </dl>
    <p v-if="count">
      {{ count }} {{ count === 1 ? 'row' : 'rows' }}. Bars compare absolute values within each measure.
    </p>
    <p v-else>No rows matched — the subject may be empty or entirely filtered.</p>
    <div v-if="count" class="metric-table">
      <table aria-label="Metric results">
        <thead>
          <tr>
            <th v-for="name in report.query.dimensions" :key="name" scope="col">{{ name }}</th>
            <th v-for="name in report.query.measures" :key="name" scope="col" class="measure">{{ name }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="(row, i) in report.rows" :key="i">
            <td v-for="(dimension, j) in row.dimensions" :key="j">{{ dimension }}</td>
            <td v-for="(measure, j) in row.measures" :key="j" class="measure">
              {{ measure.text }}
              <span class="bar" :style="{ width: measure.width }" aria-hidden="true" />
            </td>
          </tr>
        </tbody>
      </table>
    </div>
    <details v-if="report.physicalPlan" :open="planOpen"
             @toggle="planOpen = ($event.currentTarget as HTMLDetailsElement).open">
      <summary>How the engine ran it</summary>
      <pre><code>{{ report.physicalPlan }}</code></pre>
    </details>
  </article>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import type { MetricReport } from './metricReport'
import './metricReport.css'

const props = defineProps<{ report: MetricReport; offline?: boolean }>()
const planOpen = defineModel<boolean>('planOpen')
const count = computed(() => props.report.rows.length)
</script>
