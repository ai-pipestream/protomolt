<template>
  <div class="text-body-2 py-2" aria-live="polite">
    <span v-if="!compact" class="font-weight-medium">Documentation at registration · </span>
    <span v-if="loading" class="text-medium-emphasis">Loading score…</span>
    <template v-else-if="error">
      <span class="text-error">Score unavailable</span>
      <v-btn size="small" variant="text" @click.stop="retry++">Retry</v-btn>
      <div v-if="!compact" class="text-caption">{{ error }}</div>
    </template>
    <span v-else-if="!score" class="text-medium-emphasis">No score recorded</span>
    <template v-else>
      <strong>{{ score.total }}/100</strong>
      <div v-if="compact" class="text-caption text-medium-emphasis">
        Coverage {{ score.coveragePoints }}/60 · Metadata {{ score.metadataPoints }}/30 · Reuse {{ score.reusePoints }}/10
      </div>
      <div v-else class="d-flex flex-wrap ga-4 mt-2 mb-2">
        <div>
          <div>Coverage {{ score.coveragePoints }}/60</div>
          <div class="text-caption">{{ score.documented }} of {{ score.eligible }} declarations described</div>
        </div>
        <div>
          <div>Metadata {{ score.metadataPoints }}/30</div>
          <div class="text-caption">
            Owner {{ score.owner ? 'present' : 'missing' }} ·
            License {{ score.license ? 'present' : 'missing' }} ·
            Version notes {{ score.versionNotes ? 'present' : 'missing' }}
          </div>
        </div>
        <div>
          <div>Reuse {{ score.reusePoints }}/10</div>
          <div class="text-caption">
            Referenced by {{ score.reusedBy }} other {{ score.reusedBy === 1 ? 'subject' : 'subjects' }}
          </div>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup lang="ts">
import { ref, shallowRef, watch } from 'vue'
import { errorMessage, registryApi } from '../services/api'
import type { DocumentationBreakdown } from '../gen/ai/protomolt/proto/schema/registry/v1/documentation_score_pb'

const props = defineProps<{ subject: string; version: number; compact?: boolean }>()
const score = shallowRef<DocumentationBreakdown>()
const loading = ref(false)
const error = ref('')
const retry = ref(0)

watch(
  [() => props.subject, () => props.version, retry],
  async ([subject, version], _previous, onCleanup) => {
    const controller = new AbortController()
    onCleanup(() => controller.abort())
    loading.value = true
    error.value = ''
    score.value = undefined
    try {
      const result = await registryApi.documentationScore(subject, version, controller.signal)
      if (!controller.signal.aborted) score.value = result
    } catch (e) {
      if (!controller.signal.aborted) error.value = errorMessage(e) || 'Could not read the score.'
    } finally {
      if (!controller.signal.aborted) loading.value = false
    }
  },
  { immediate: true },
)
</script>
