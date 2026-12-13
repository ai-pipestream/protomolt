<template>
  <div class="d-flex align-center flex-wrap ga-2 mb-2">
    <span class="text-subtitle-2">ConceptScheme hierarchy inspector</span>
    <v-spacer />
    <v-btn
      size="x-small"
      variant="text"
      :prepend-icon="showLoader ? 'mdi-chevron-up' : 'mdi-file-upload-outline'"
      data-testid="toggle-scheme-loader"
      @click="showLoader = !showLoader"
    >
      {{ showLoader ? 'Hide loader' : 'Load ConceptScheme protobuf' }}
    </v-btn>
  </div>

  <v-expand-transition>
    <div v-if="showLoader" class="mb-3 pa-3 rounded border" data-testid="scheme-loader-panel">
      <div class="text-caption text-medium-emphasis mb-2">
        Decode an operator <code>ai.protomolt.proto.types.v1.ConceptScheme</code> protobuf binary or base64 payload
        to inspect its hierarchy, labels, notations, and cross-scheme mappings locally.
      </div>
      <v-row density="compact">
        <v-col cols="12" sm="4">
          <v-text-field
            v-model="loaderSchemeId"
            label="Scheme ID"
            placeholder="topics"
            density="compact"
            hide-details
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="loader-scheme-id"
          />
        </v-col>
        <v-col cols="12" sm="4">
          <v-text-field
            v-model="loaderVersion"
            label="Version (optional)"
            placeholder="v1"
            density="compact"
            hide-details
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="loader-scheme-version"
          />
        </v-col>
        <v-col cols="12" sm="4" class="d-flex align-center">
          <label class="text-caption">
            <span class="d-block text-medium-emphasis">Binary file (.binpb)</span>
            <input
              type="file"
              accept=".binpb,.pb,application/octet-stream"
              data-testid="loader-file-input"
              @change="onSchemeFileChosen"
            />
          </label>
        </v-col>
        <v-col cols="12" class="mt-1">
          <v-textarea
            v-model="loaderBase64"
            label="ConceptScheme protobuf (base64)"
            rows="2"
            density="compact"
            hide-details
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="loader-base64-input"
          />
        </v-col>
      </v-row>
      <div class="d-flex align-center ga-2 mt-2">
        <v-btn size="small" variant="tonal" color="primary" data-testid="loader-decode-base64" @click="loadFromBase64">
          Decode base64 scheme
        </v-btn>
      </div>
      <v-alert
        v-if="loaderError"
        type="warning"
        variant="tonal"
        density="compact"
        class="mt-2"
        data-testid="loader-error"
      >
        {{ loaderError }}
      </v-alert>
    </div>
  </v-expand-transition>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import {
  decodeConceptScheme,
  decodeConceptSchemeBase64,
  type ConceptSchemeView,
} from '@/repository/conceptBrowserCore'

/** Expandable decoder panel for loading local binary or base64 ConceptScheme payloads. */
const emit = defineEmits<{
  loaded: [scheme: ConceptSchemeView]
}>()

const showLoader = ref(false)
const loaderSchemeId = ref('')
const loaderVersion = ref('')
const loaderBase64 = ref('')
const loaderError = ref<string | null>(null)

function loadFromBase64() {
  loaderError.value = null
  try {
    const view = decodeConceptSchemeBase64(loaderSchemeId.value, loaderBase64.value, loaderVersion.value || null)
    emit('loaded', view)
    loaderBase64.value = ''
    showLoader.value = false
  } catch (error) {
    loaderError.value = error instanceof Error ? error.message : String(error)
  }
}

async function onSchemeFileChosen(event: Event) {
  const input = event.target as HTMLInputElement | null
  const file = input?.files?.[0]
  if (!file) return
  loaderError.value = null
  try {
    const inferredId = loaderSchemeId.value.trim() || file.name.replace(/\.(binpb|pb)$/i, '')
    const bytes = new Uint8Array(await file.arrayBuffer())
    const view = decodeConceptScheme(inferredId, bytes, loaderVersion.value || null)
    emit('loaded', view)
    showLoader.value = false
  } catch (error) {
    loaderError.value = error instanceof Error ? error.message : String(error)
  } finally {
    if (input) input.value = ''
  }
}
</script>
