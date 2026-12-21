<template>
  <v-card class="pa-4 mb-4" style="overflow-wrap: anywhere">
    <div class="d-flex align-center flex-wrap ga-3">
      <h1 style="font-size: 1.2rem; margin: 0"><v-icon size="small" class="mr-2">mdi-chart-bar-stacked</v-icon>Validation report</h1>
      <v-spacer />
      <input ref="picker" type="file" hidden @change="load" />
      <v-btn :color="samples.length ? undefined : 'primary'" prepend-icon="mdi-file-upload-outline"
             :loading="loading" @click="picker?.click()">
        {{ samples.length ? 'Replace snapshot' : 'Choose snapshot' }}
      </v-btn>
    </div>
    <p v-if="!samples.length" class="text-body-2 mt-2">
      Inspect Kafka and gRPC validation counters from one Prometheus text file. The file stays in this browser.
    </p>
    <div v-if="!samples.length" class="text-body-2 mt-4">
      <h2 style="font-size: 1rem; margin: 0">Get a snapshot</h2>
      <ol class="ml-2">
        <li>Use an application with ProtoMolt’s Kafka or gRPC Micrometer listener and a Prometheus registry.</li>
        <li>Save the text from its metrics endpoint or <code>PrometheusMeterRegistry.scrape()</code> as a UTF-8 file.</li>
        <li>Choose that file here to explore rejections by topic, method, message type and rule.</li>
      </ol>
      <p class="text-medium-emphasis mt-3">
        Up to 4 MiB and 2,000 validation samples. Look for <code>protomolt_serde_</code> or
        <code>protomolt_grpc_validation_</code> counters ending in <code>_total</code>.
      </p>
    </div>
    <div v-else>
      <div class="d-flex align-center flex-wrap ga-3 my-3">
        <v-btn-toggle v-model="scope" mandatory divided variant="outlined" color="primary"
                      density="comfortable" aria-label="Report scope" @update:model-value="expanded.clear()">
          <v-btn size="small" v-for="name in scopes" :key="name" :value="name" :aria-pressed="scope === name">{{ name }}</v-btn>
        </v-btn-toggle>
        <v-spacer />
        <v-btn size="small" color="primary" prepend-icon="mdi-download" @click="download">Export offline report (ZIP)</v-btn>
      </div>
      <p class="text-body-2 mb-0">
        The ZIP includes all breakdowns in the selected scope. Review names before sharing.
        Extract the ZIP and open <code>index.html</code> at its root.
      </p>
    </div>
    <v-alert v-if="error" role="alert" type="error" variant="tonal" class="mt-3">{{ error }}</v-alert>
  </v-card>
  <ValidationReport v-if="samples.length" :key="scope" :report="report" :expanded="expanded"
                    @disclose="(id, open) => open ? expanded.add(id) : expanded.delete(id)" />
</template>

<script setup lang="ts">
import { computed, h, ref, shallowRef } from 'vue'
import { downloadOfflineReport } from '../components/downloadOfflineReport'
import ValidationReport from '../components/validation/ValidationReport.vue'
import { maxBytes, parseSnapshot, type Sample } from '../components/validation/snapshot'
import { summarize } from '../components/validation/report'
import styles from '../components/validation/report.css?inline'
import { errorMessage } from '../services/api'

const picker = ref<HTMLInputElement>()
const error = ref('')
const loading = ref(false)
const samples = shallowRef<Sample[]>([])
const imported = ref('')
const scopes = ['All', 'Kafka', 'gRPC'] as const
const scope = ref<typeof scopes[number]>('All')
const expanded = new Set<string>()
const report = computed(() => summarize(samples.value, scope.value, imported.value))

async function load() {
  const input = picker.value
  const file = input?.files?.[0]
  if (!input || !file || loading.value) return
  input.value = ''
  loading.value = true
  error.value = ''
  samples.value = []
  scope.value = 'All'
  expanded.clear()
  try {
    if (file.size > maxBytes) throw new Error('Choose a scrape of 4 MiB or less.')
    const text = new TextDecoder('utf-8', { fatal: true }).decode(await file.arrayBuffer())
    samples.value = parseSnapshot(text)
    imported.value = new Date().toISOString()
  } catch (e) {
    error.value = `Could not read snapshot. ${errorMessage(e)}`
  } finally {
    loading.value = false
  }
}

function download() {
  error.value = ''
  try {
    const data = report.value
    downloadOfflineReport('validation', h(ValidationReport, { report: data, expanded }), styles,
      container => container.querySelectorAll('details').length === data.sources.length + data.rules.length)
  } catch (e) {
    error.value = `Could not export the validation report. ${errorMessage(e)}`
  }
}
</script>
