<template>
  <div class="review-panel pa-4">
    <div class="d-flex align-center ga-2 mb-1">
      <v-icon icon="mdi-gavel" size="small" color="secondary" />
      <strong>Candidate revision {{ candidate.revision }} awaits your judgement</strong>
    </div>
    <p class="text-body-2 text-medium-emphasis mb-3">{{ candidate.summary }}</p>
    <v-text-field
      v-model="reviewVerdict"
      label="Acceptance verdict"
      hint="Why this candidate is done — your words go on the transcript"
      persistent-hint
      density="compact"
      class="mb-2"
    />
    <div class="d-flex mb-4">
      <v-btn
        color="success"
        prepend-icon="mdi-check-decagram"
        :loading="reviewing"
        :disabled="!reviewableCandidate || !reviewVerdict.trim()"
        @click="acceptCandidate"
      >Accept the work</v-btn>
    </div>
    <v-textarea
      v-model="reviewFeedback"
      label="Revision feedback"
      hint="What the next revision must change — recorded for the worker"
      persistent-hint
      rows="2"
      auto-grow
      density="compact"
      class="mb-1"
    />
    <div class="d-flex flex-wrap align-center ga-2 mb-2">
      <span class="text-caption text-medium-emphasis">Failed checks</span>
      <v-chip
        v-for="check in contract"
        :key="check.name"
        size="small"
        :variant="failedChecks.includes(check.name) ? 'flat' : 'outlined'"
        :color="failedChecks.includes(check.name) ? 'error' : undefined"
        @click="toggleFailedCheck(check.name)"
      >{{ check.name }}</v-chip>
    </div>
    <v-btn
      variant="tonal"
      color="warning"
      prepend-icon="mdi-file-undo-outline"
      :loading="reviewing"
      :disabled="!reviewableCandidate || !reviewFeedback.trim()"
      @click="requestRevision"
    >Request revision</v-btn>
  </div>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import {
  taskApi,
  type CandidateView,
  type CheckStatus,
} from '../services/tasks'

const props = defineProps<{
  taskId: string
  candidate: CandidateView
  contract: CheckStatus[]
  refresh: () => Promise<void>
}>()

const emit = defineEmits<{
  error: [message: string]
}>()

const reviewVerdict = ref('')
const reviewFeedback = ref('')
const failedChecks = ref<string[]>([])
const reviewing = ref(false)

const reviewableCandidate = computed(() =>
  props.candidate.attempt > 0 && props.candidate.revision > 0)
const reviewIdentity = computed(() =>
  `${props.taskId}:${props.candidate.attempt}:${props.candidate.revision}`)

watch(reviewIdentity, (next, previous) => {
  if (next !== previous) resetReviewDraft()
})

async function acceptCandidate() {
  if (!reviewableCandidate.value || !reviewVerdict.value.trim()) return
  reviewing.value = true
  try {
    await taskApi.reviewAccept(props.taskId, props.candidate.attempt,
      props.candidate.revision, reviewVerdict.value.trim())
    resetReviewDraft()
    await props.refresh()
  } catch (failure) {
    emit('error', message(failure))
  } finally {
    reviewing.value = false
  }
}

async function requestRevision() {
  if (!reviewableCandidate.value || !reviewFeedback.value.trim()) return
  reviewing.value = true
  try {
    await taskApi.reviewRevise(props.taskId, props.candidate.attempt,
      props.candidate.revision, reviewFeedback.value.trim(), failedChecks.value)
    resetReviewDraft()
    await props.refresh()
  } catch (failure) {
    emit('error', message(failure))
  } finally {
    reviewing.value = false
  }
}

function toggleFailedCheck(name: string) {
  failedChecks.value = failedChecks.value.includes(name)
    ? failedChecks.value.filter((check) => check !== name)
    : [...failedChecks.value, name]
}

function resetReviewDraft() {
  reviewVerdict.value = ''
  reviewFeedback.value = ''
  failedChecks.value = []
}

function message(failure: unknown): string {
  return (failure as { message?: string })?.message ?? String(failure)
}
</script>
