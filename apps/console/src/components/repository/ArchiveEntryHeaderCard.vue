<template>
  <v-card class="mb-4">
    <v-card-title class="text-subtitle-1 d-flex align-center flex-wrap ga-2">
      <v-btn
        icon="mdi-arrow-left"
        size="small"
        variant="text"
        aria-label="Archive entries"
        :to="{ name: 'repository-archive', query: { account: accountQuery, archive: archiveQuery } }"
      />
      <v-icon size="small">mdi-file-cabinet</v-icon>
      <span class="text-mono" data-testid="entry-id">{{ entryQuery }}</span>
      <v-chip v-if="pinned !== null" size="small" variant="tonal" class="text-mono" data-testid="version-chip">
        version {{ pinned }}{{ requested === null ? ' (current)' : '' }}
      </v-chip>
      <v-spacer />
      <v-btn
        v-if="hasManifest && hasAddress"
        size="small"
        variant="tonal"
        prepend-icon="mdi-file-document-outline"
        data-testid="open-entry-v2-document"
        @click="emit('openV2Document')"
      >
        Open as v2 document
      </v-btn>
      <v-btn
        v-if="hasManifest"
        size="small"
        variant="tonal"
        prepend-icon="mdi-pencil-box-multiple-outline"
        data-testid="toggle-put-entry"
        @click="emit('togglePutEntry')"
      >
        {{ showPutEntry ? 'Hide PutEntry' : 'Put entry' }}
      </v-btn>
      <v-btn
        v-if="hasManifest"
        size="small"
        variant="tonal"
        prepend-icon="mdi-shape-outline"
        data-testid="toggle-classify-bridge"
        @click="emit('toggleClassifyBridge')"
      >
        {{ showClassifyBridge ? 'Hide classify & bridge' : 'Classify & bridge' }}
      </v-btn>
      <v-btn
        v-if="hasManifest"
        size="small"
        variant="tonal"
        prepend-icon="mdi-upload"
        data-testid="toggle-rendition-upload"
        @click="emit('toggleUpload')"
      >
        {{ showUpload ? 'Hide rendition upload' : 'Upload rendition' }}
      </v-btn>
      <v-btn
        v-if="hasManifest && requested === null && pinned !== null"
        size="small"
        color="error"
        variant="tonal"
        prepend-icon="mdi-delete-outline"
        data-testid="delete-archive-entry"
        @click="emit('deleteEntry')"
      >
        Delete entry
      </v-btn>
      <v-btn
        v-if="requested !== null"
        size="small"
        variant="text"
        data-testid="open-current-version"
        @click="emit('openCurrentVersion')"
      >
        Open current version
      </v-btn>
    </v-card-title>
    <v-card-text v-if="info" class="text-body-2 pt-0" data-testid="entry-info">
      <div>{{ info.title || info.filename }}</div>
      <div class="text-caption text-medium-emphasis">
        {{ info.contentType }} · {{ classification }} · updated {{ instant(info.updatedAt) ?? 'not recorded' }}
        <span v-if="info.entryUuid"> · UUID <span class="text-mono">{{ info.entryUuid }}</span></span>
        <span v-if="info.sourceUri"> · {{ info.sourceUri }}</span>
      </div>
      <div v-if="classificationEvidence.length > 0" class="d-flex flex-wrap ga-1 mt-1" data-testid="entry-classification-evidence">
        <v-chip
          v-for="(ev, idx) in classificationEvidence"
          :key="idx"
          size="x-small"
          variant="tonal"
          color="info"
          class="text-mono"
          :data-testid="`classification-evidence-${ev.signal}`"
        >
          {{ ev.signal }}: {{ ev.observation }}
        </v-chip>
      </div>
      <div v-if="entryMetadata.length > 0" class="d-flex flex-wrap ga-1 mt-2" data-testid="entry-metadata">
        <v-chip
          v-for="m in entryMetadata"
          :key="m.key"
          size="x-small"
          variant="outlined"
          class="text-mono"
          :data-testid="`entry-meta-${m.key}`"
        >
          {{ m.key }}={{ m.value }}
        </v-chip>
      </div>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import type { EntryInfo } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import { instant } from '@/repository/formatCore'

defineProps<{
  accountQuery: string
  archiveQuery: string
  entryQuery: string
  pinned: bigint | null
  requested: bigint | null
  hasManifest: boolean
  hasAddress: boolean
  showPutEntry: boolean
  showClassifyBridge: boolean
  showUpload: boolean
  info: EntryInfo | null
  classification: string
  classificationEvidence: { signal: string; observation: string }[]
  entryMetadata: { key: string; value: string }[]
}>()

const emit = defineEmits<{
  openV2Document: []
  togglePutEntry: []
  toggleClassifyBridge: []
  toggleUpload: []
  deleteEntry: []
  openCurrentVersion: []
}>()
</script>
