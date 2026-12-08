<template>
  <v-dialog :model-value="modelValue" max-width="640" @update:model-value="emit('update:modelValue', $event)">
    <v-card rounded="lg">
      <v-card-title>{{ offerTaskId ? 'Offer a new attempt' : 'Offer a task' }}</v-card-title>
      <v-card-text>
        <v-alert v-if="offerError" type="error" variant="tonal" class="mb-3">{{ offerError }}</v-alert>
        <v-btn v-if="!offerTaskId" variant="tonal" class="mb-3" :loading="loadingSample"
               @click="loadSample">Use coordination example</v-btn>
        <v-select v-model="offerWorker" :items="workers.map((worker) => worker.workerId)"
                  label="Worker" density="compact" class="mb-2" />
        <v-textarea v-model="offerObjective" label="Objective" rows="2" auto-grow
                    density="compact" class="mb-2"
                    hint="What done means, in the worker's terms" persistent-hint />
        <v-text-field v-model="offerScopes" label="Allowed scopes (comma-separated)"
                      density="compact" class="mb-2" placeholder="apps/console, docs" />
        <div class="text-caption font-weight-medium mb-1">Acceptance checks</div>
        <p class="text-caption text-medium-emphasis mb-2">
          The worker must provide evidence for each check. Inspect that evidence before accepting.
        </p>
        <div v-for="(check, i) in offerChecks" :key="i" class="d-flex ga-2 mb-2">
          <v-text-field v-model="check.name" label="Check name" density="compact"
                        hide-details style="max-width: 200px" />
          <v-text-field v-model="check.description" label="What passing means"
                        density="compact" hide-details />
          <v-btn icon="mdi-close" variant="text" size="small"
                 aria-label="Remove check" @click="offerChecks.splice(i, 1)" />
        </div>
        <v-btn size="small" variant="tonal" prepend-icon="mdi-plus" class="mb-3"
               @click="offerChecks.push({ name: '', description: '' })">Add check</v-btn>
        <v-text-field v-model.number="offerLease" label="Lease minutes" type="number"
                      density="compact" style="max-width: 160px" />
        <div class="text-subtitle-2 mb-2">Typed deliverable</div>
        <p class="text-caption mb-2">
          Upload a protobuf descriptor set with imports and enter its message type.
          The coordinator derives the schema and validates results before review.
        </p>
        <input aria-label="Protobuf descriptor set" type="file" accept=".binpb,.pb,.bin,.protoset"
               @change="uploadContract" />
        <v-text-field v-model="offerTypeName" label="Fully qualified message type" class="mt-2"
                      placeholder="example.Report" />
        <div v-if="offerDescriptor" class="text-caption">{{ offerDescriptorLabel }}</div>
        <v-btn v-if="offerDescriptor" variant="text" size="small" @click="clearContract">Remove contract</v-btn>
        <p v-if="sampleLoaded" class="text-caption mt-2">
          This example uses a fixture worker, with no model calls or code execution.
          The finding count must equal the number of findings; the runtime checks this rule.
          <a :href="`${baseUrl}contracts/coordination_report.proto`" download>Download protobuf source</a>
        </p>
        <v-checkbox v-if="offerTaskId && resumeCheckpoint" v-model="resumeCheckpointEnabled"
                    :label="`Resume from attempt ${resumeCheckpoint.attempt}, checkpoint ${resumeCheckpoint.checkpointSeq}`" />
      </v-card-text>
      <v-card-actions>
        <v-spacer />
        <v-btn variant="text" @click="emit('update:modelValue', false)">Cancel</v-btn>
        <v-btn color="primary" :loading="offering"
               :disabled="!offerWorker || !offerObjective.trim() || !completeChecks.length || (!!offerDescriptor !== !!offerTypeName.trim())"
               @click="offerTask">Offer</v-btn>
      </v-card-actions>
    </v-card>
  </v-dialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import {
  taskApi,
  type DeliverableContract,
  type OfferedCheck,
  type OfferOptions,
  type WorkerSummary,
} from '../services/tasks'

export interface TaskOfferSeed {
  taskId: string
  workerId: string
  objective: string
  scopes: string
  checks: OfferedCheck[]
  contract?: DeliverableContract
  resumeFrom?: OfferOptions['resumeFrom']
}

const props = defineProps<{
  modelValue: boolean
  workers: WorkerSummary[]
  seed: TaskOfferSeed | null
}>()

const emit = defineEmits<{
  'update:modelValue': [open: boolean]
  offered: [taskId: string]
}>()

const offerWorker = ref('')
const offerObjective = ref('')
const offerScopes = ref('')
const offerChecks = ref<OfferedCheck[]>([{ name: '', description: '' }])
const offerLease = ref(30)
const offering = ref(false)
const offerError = ref('')
const offerTaskId = ref('')
const offerDescriptor = ref('')
const offerDescriptorLabel = ref('')
const offerTypeName = ref('')
const loadingSample = ref(false)
const sampleLoaded = ref(false)
const resumeCheckpoint = ref<OfferOptions['resumeFrom']>()
const resumeCheckpointEnabled = ref(false)
const baseUrl = import.meta.env.BASE_URL

const completeChecks = computed(() =>
  offerChecks.value.filter((check) => check.name.trim()))

watch(
  () => [props.modelValue, props.seed] as const,
  ([open, seed], previous) => {
    if (open && (!previous || !previous[0] || previous[1] !== seed)) {
      applySeed(seed)
    }
  },
  { immediate: true },
)

function clearContract() {
  offerDescriptor.value = ''
  offerTypeName.value = ''
  offerDescriptorLabel.value = ''
  sampleLoaded.value = false
}

function applySeed(seed: TaskOfferSeed | null) {
  offerTaskId.value = ''
  offerError.value = ''
  offerObjective.value = ''
  offerScopes.value = ''
  offerChecks.value = [{ name: '', description: '' }]
  offerLease.value = 30
  offerWorker.value = props.workers.find((worker) => worker.connected)?.workerId ?? ''
  clearContract()
  resumeCheckpoint.value = undefined
  resumeCheckpointEnabled.value = false
  if (!seed) return
  offerTaskId.value = seed.taskId
  offerWorker.value = seed.workerId
  offerObjective.value = seed.objective
  offerScopes.value = seed.scopes
  offerChecks.value = seed.checks.map((check) => ({
    name: check.name,
    description: check.description,
  }))
  if (seed.contract) {
    offerDescriptor.value = seed.contract.descriptorSet
    offerTypeName.value = seed.contract.typeName
    offerDescriptorLabel.value = 'Contract from the previous attempt'
  }
  resumeCheckpoint.value = seed.resumeFrom
}

async function offerTask() {
  if (!offerWorker.value || !offerObjective.value.trim()) return
  offering.value = true
  offerError.value = ''
  try {
    const scopes = offerScopes.value.split(',')
      .map((scope) => scope.trim()).filter(Boolean)
    const offered = await taskApi.offerTask(offerWorker.value,
      offerObjective.value.trim(),
      completeChecks.value.map((check) => ({
        name: check.name.trim(), description: check.description.trim(),
      })),
      scopes, offerLease.value, {
        ...(offerDescriptor.value ? { contract: {
          descriptorSet: offerDescriptor.value, typeName: offerTypeName.value.trim(),
        } } : {}),
        ...(offerTaskId.value ? { taskId: offerTaskId.value } : {}),
        ...(resumeCheckpointEnabled.value && resumeCheckpoint.value ? { resumeFrom: resumeCheckpoint.value } : {}),
      })
    emit('update:modelValue', false)
    offerObjective.value = ''
    offerChecks.value = [{ name: '', description: '' }]
    emit('offered', offered.taskId)
  } catch (failure) {
    offerError.value = message(failure)
  } finally {
    offering.value = false
  }
}

function bytesBase64(bytes: Uint8Array): string {
  let binary = ''
  for (const byte of bytes) binary += String.fromCharCode(byte)
  return btoa(binary)
}

async function uploadContract(event: Event) {
  const file = (event.target as HTMLInputElement).files?.[0]
  if (!file) return
  offerError.value = ''
  if (file.size === 0 || file.size > 512 * 1024) {
    offerError.value = 'Choose a descriptor set between 1 byte and 512 KiB.'
    return
  }
  try {
    offerDescriptor.value = bytesBase64(new Uint8Array(await file.arrayBuffer()))
    offerDescriptorLabel.value = file.name
    sampleLoaded.value = false
  } catch (failure) {
    offerError.value = message(failure)
  }
}

async function loadSample() {
  loadingSample.value = true
  offerError.value = ''
  try {
    const response = await fetch(`${baseUrl}contracts/coordination-report.binpb`)
    if (!response.ok) throw new Error('The example descriptor could not be loaded.')
    offerDescriptor.value = bytesBase64(new Uint8Array(await response.arrayBuffer()))
    offerDescriptorLabel.value = 'CoordinationReport example'
    offerTypeName.value = 'ai.protomolt.proto.samples.starter.v1.CoordinationReport'
    offerObjective.value = 'Produce a coordination report about this starter task.'
    offerChecks.value = [{ name: 'fixture-report-valid', description: 'Fixture report passes the runtime validator; no external test execution.' }]
    offerWorker.value = props.workers.find((worker) => worker.provider === 'fixture')?.workerId ?? offerWorker.value
    sampleLoaded.value = true
  } catch (failure) {
    offerError.value = message(failure)
  } finally {
    loadingSample.value = false
  }
}

function message(failure: unknown): string {
  return (failure as { message?: string })?.message ?? String(failure)
}
</script>
