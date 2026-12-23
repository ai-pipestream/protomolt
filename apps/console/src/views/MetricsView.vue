<template>
  <div>
    <v-card variant="flat" border class="mb-4">
      <v-card-title class="text-subtitle-1 d-flex align-center">
        <v-icon size="small" class="mr-2">mdi-chart-box-outline</v-icon>
        Metrics
        <v-spacer />
        <v-chip v-if="profile" size="small" variant="tonal" class="text-mono">
          via {{ profile }}
        </v-chip>
      </v-card-title>
      <v-card-text class="text-body-2 text-medium-emphasis pt-0">
        Measures over a subject's indexed rows, grouped by its dimensions. The mapping
        declares what is queryable; describing a subject fills the pickers from it.
      </v-card-text>
    </v-card>

    <v-alert v-if="probed && !profile" type="info" variant="tonal" class="mb-4">
      <p class="mb-2">
        No registered service exposes the metric contract
        (<code>{{ METRIC_SERVICE }}</code>) yet.
      </p>
      <p class="mb-0">
        Register the platform's metrics node — its gRPC target is enough — and this
        page finds it by contract, whatever the profile is named.
      </p>
      <template #append>
        <v-btn size="small" variant="tonal" :to="{ name: 'services' }">
          Register a service
        </v-btn>
      </template>
    </v-alert>

    <template v-if="profile">
      <v-card variant="flat" border class="mb-4">
        <v-card-text>
          <v-row density="compact">
            <v-col cols="12" md="4">
              <v-text-field v-model="subject" label="Mapping subject" density="compact"
                            hide-details placeholder="orders-value"
                            @keydown.enter="describe" />
            </v-col>
            <v-col cols="12" md="2" class="d-flex align-center">
              <v-btn variant="tonal" block :loading="describing" :disabled="!subject || querying"
                     @click="describe">
                Describe
              </v-btn>
            </v-col>
          </v-row>
          <v-row v-if="mapping" density="compact" class="mt-1">
            <v-col cols="12" md="4">
              <v-select v-model="chosenMeasures" :items="measureNames" label="Measures"
                        multiple chips closable-chips density="compact" hide-details />
            </v-col>
            <v-col cols="12" md="4">
              <v-select v-model="chosenDimensions" :items="dimensionNames" label="Group by"
                        multiple chips closable-chips density="compact" hide-details />
            </v-col>
            <v-col cols="6" md="2">
              <v-text-field v-model.number="limit" label="Row limit" type="number"
                            density="compact" hide-details />
            </v-col>
            <v-col cols="6" md="2" class="d-flex align-center">
              <v-btn color="primary" block :loading="querying" :disabled="!chosenMeasures.length || describing"
                     @click="run">
                Query
              </v-btn>
            </v-col>
          </v-row>
        </v-card-text>
      </v-card>

      <v-alert v-if="error" type="error" variant="tonal" density="compact" class="mb-4">
        {{ error }}
      </v-alert>

      <template v-if="result">
        <div class="d-flex align-center flex-wrap ga-3">
          <v-btn variant="tonal" prepend-icon="mdi-download" @click="exportReport">
            Export offline report (ZIP)
          </v-btn>
          <span class="text-body-2">Extract the ZIP and open <code>index.html</code> at its root.</span>
        </div>
        <MetricReportView ref="displayed" :report="result" />
      </template>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, shallowRef } from 'vue'
import MetricReportView from '../components/metrics/MetricReport.vue'
import { metricReport, type MetricReport } from '../components/metrics/metricReport'
import { downloadMetricReport } from '../components/metrics/downloadMetricReport'
import { errorMessage } from '../services/api'
import {
  METRIC_SERVICE,
  describeMapping,
  dimensions,
  findMetricsProfile,
  measures,
  queryMetrics,
  type MetricMapping,
} from '../services/metrics'

const profile = ref<string | null>(null)
const probed = ref(false)
const subject = ref('')
const mapping = shallowRef<MetricMapping | null>(null)
const chosenMeasures = ref<string[]>([])
const chosenDimensions = ref<string[]>([])
const limit = ref(100)
const describing = ref(false)
const querying = ref(false)
const error = ref('')
const displayed = ref<InstanceType<typeof MetricReportView> | null>(null)
const result = shallowRef<MetricReport | null>(null)

const measureNames = computed(() =>
  mapping.value ? measures(mapping.value).map((m) => m.name) : [])
const dimensionNames = computed(() =>
  mapping.value ? dimensions(mapping.value).map((m) => m.name) : [])

onMounted(async () => {
  try {
    profile.value = await findMetricsProfile()
  } catch (e) {
    error.value = errorMessage(e)
  } finally {
    probed.value = true
  }
})

async function describe() {
  if (!profile.value || !subject.value || querying.value || describing.value) return
  describing.value = true
  error.value = ''
  result.value = null
  try {
    mapping.value = await describeMapping(profile.value, subject.value)
    // Start with the first measure chosen: one click from a described subject
    // to a first answer.
    chosenMeasures.value = measureNames.value.slice(0, 1)
    chosenDimensions.value = []
  } catch (e) {
    mapping.value = null
    error.value = errorMessage(e)
  } finally {
    describing.value = false
  }
}

async function run() {
  if (!profile.value || !subject.value || querying.value || describing.value) return
  querying.value = true
  error.value = ''
  result.value = null
  const profileName = profile.value
  const query = {
    mappingSubject: subject.value,
    measures: [...chosenMeasures.value],
    dimensions: [...chosenDimensions.value],
    limit: limit.value,
  }
  try {
    const answer = await queryMetrics(profileName, query)
    result.value = metricReport(profileName, query, answer)
  } catch (e) {
    error.value = errorMessage(e)
  } finally {
    querying.value = false
  }
}

function exportReport() {
  if (!result.value) return
  error.value = ''
  try {
    downloadMetricReport(result.value, displayed.value?.$el)
  } catch (e) {
    error.value = `Could not export the metrics report. ${errorMessage(e)}`
  }
}
</script>
