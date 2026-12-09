<template>
  <v-card class="mb-4" data-testid="put-entry-panel">
    <v-card-title class="text-subtitle-2">Atomic metadata &amp; inline renditions commit (ArchiveService.PutEntry)</v-card-title>
    <v-card-text>
      <fieldset :disabled="putAttempt !== null" class="put-fields">
        <v-row density="compact">
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="putForm.title"
              label="Entry title"
              density="compact"
              hide-details
              data-testid="put-entry-title"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="putForm.filename"
              label="Original filename (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="put-entry-filename"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="putForm.contentType"
              label="Primary content type (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="put-entry-content-type"
            />
          </v-col>
          <v-col cols="12" sm="5" class="mt-2">
            <v-text-field
              v-model="putForm.sourceUri"
              label="Source URI (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="put-entry-source-uri"
            />
          </v-col>
          <v-col cols="12" sm="4" class="mt-2">
            <v-text-field
              v-model="putForm.producingModule"
              label="Writer module (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="put-entry-module"
            />
          </v-col>
          <v-col cols="12" sm="3" class="mt-2">
            <v-text-field
              v-model="expectedVersionText"
              label="Expected version (0 = any)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="put-entry-expected-version"
            />
          </v-col>
        </v-row>

        <div class="d-flex align-center justify-space-between mt-3 mb-1">
          <span class="text-caption font-weight-medium">Metadata labels (replaces map when non-empty)</span>
          <v-btn size="x-small" variant="tonal" prepend-icon="mdi-plus" data-testid="put-entry-add-meta" @click="emit('addMeta')">
            Add label
          </v-btn>
        </div>
        <v-row v-for="(m, idx) in putForm.metadata" :key="idx" density="compact" class="mb-1 align-center">
          <v-col cols="5">
            <v-text-field
              v-model="m.key"
              label="Key"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              :data-testid="`put-entry-meta-key-${idx}`"
            />
          </v-col>
          <v-col cols="6">
            <v-text-field
              v-model="m.value"
              label="Value"
              density="compact"
              hide-details
              :data-testid="`put-entry-meta-val-${idx}`"
            />
          </v-col>
          <v-col cols="1" class="text-right">
            <v-btn
              icon="mdi-close"
              size="x-small"
              variant="text"
              aria-label="Remove metadata label"
              :data-testid="`put-entry-meta-remove-${idx}`"
              @click="putForm.metadata.splice(idx, 1)"
            />
          </v-col>
        </v-row>

        <div class="d-flex align-center justify-space-between mt-3 mb-1">
          <span class="text-caption font-weight-medium">Inline renditions (siblings not listed are carried forward)</span>
          <v-btn size="x-small" variant="tonal" prepend-icon="mdi-plus" data-testid="put-entry-add-rendition" @click="emit('addRendition')">
            Add inline rendition
          </v-btn>
        </div>
        <v-card v-for="(r, idx) in putForm.renditions" :key="idx" variant="outlined" class="mb-2 pa-2" :data-testid="`put-rendition-row-${idx}`">
          <v-row density="compact" class="align-center">
            <v-col cols="12" sm="3">
              <v-text-field
                v-model="r.name"
                label="Rendition name (e.g. markdown)"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="off"
                spellcheck="false"
                :data-testid="`put-rendition-name-${idx}`"
              />
            </v-col>
            <v-col cols="12" sm="3">
              <v-text-field
                v-model="r.subKey"
                label="Sub-key (optional)"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="off"
                spellcheck="false"
                :data-testid="`put-rendition-subkey-${idx}`"
              />
            </v-col>
            <v-col cols="12" sm="3">
              <v-text-field
                v-model="r.mediaType"
                label="Media type"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="off"
                spellcheck="false"
                :data-testid="`put-rendition-mime-${idx}`"
              />
            </v-col>
            <v-col cols="10" sm="2">
              <v-text-field
                v-model="r.schemaSubject"
                label="Schema subject"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="off"
                spellcheck="false"
                :data-testid="`put-rendition-schema-${idx}`"
              />
            </v-col>
            <v-col cols="2" sm="1" class="text-right">
              <v-btn
                icon="mdi-delete-outline"
                size="x-small"
                variant="text"
                aria-label="Remove inline rendition"
                :data-testid="`put-rendition-remove-${idx}`"
                @click="putForm.renditions.splice(idx, 1)"
              />
            </v-col>
            <v-col cols="12" class="mt-1">
              <v-textarea
                v-model="r.text"
                label="UTF-8 payload text / JSON / Markdown"
                rows="2"
                density="compact"
                hide-details
                :data-testid="`put-rendition-text-${idx}`"
              />
            </v-col>
          </v-row>
        </v-card>
      </fieldset>
      <v-alert v-if="putAttempt && !putBusy" type="warning" variant="tonal" class="mt-2" data-testid="put-entry-unsettled">
        The save is not confirmed. Retry sends the same entry, bytes and operation ID.
        Keep this page open until it is settled. Operation: <span class="text-mono">{{ putAttempt.operationId }}</span>
      </v-alert>
      <v-alert v-if="putInputError" type="warning" variant="tonal" density="compact" class="mt-2" data-testid="put-entry-input-error">
        {{ putInputError }}
      </v-alert>
      <RpcFailureAlert v-if="putFailure" :failure="putFailure" title="Saving entry via PutEntry" class="mt-2" />
      <div class="d-flex align-center ga-2 mt-2">
        <v-btn size="small" color="primary" :loading="putBusy" data-testid="put-entry-submit" @click="emit('submit')">
          {{ putAttempt ? 'Retry same save' : 'Commit PutEntry' }}
        </v-btn>
      </div>
      <v-alert
        v-if="putOutcome"
        :type="putOutcome.deduplicated || putOutcome.replayed ? 'info' : 'success'"
        variant="tonal"
        density="compact"
        class="mt-2"
        data-testid="put-entry-outcome"
      >
        <div class="d-flex align-center flex-wrap ga-2">
          <v-chip size="x-small" variant="flat" class="text-mono" data-testid="put-entry-status-chip">
            {{ putOutcome.statusLabel }}
          </v-chip>
          <span class="font-weight-medium">{{ putOutcome.headline }}</span>
        </div>
        <div class="text-caption text-mono mt-1">
          root checksum {{ putOutcome.rootChecksum || '—' }} · {{ byteSize(putOutcome.totalBytes) }}
          <template v-if="putOutcome.operationId">
            · op:
            <router-link
              :to="{ name: 'repository-lookup', query: { account: accountQuery, op: putOutcome.operationId } }"
              class="text-mono"
              data-testid="put-entry-op-link"
            >
              {{ putOutcome.operationId }}
            </router-link>
          </template>
        </div>
      </v-alert>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { PutEntryRequest } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { PutEntryForm, PutEntryOutcomeSummary } from '@/repository/archiveWriteCore'
import { byteSize } from '@/repository/formatCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'

const expectedVersionText = defineModel<string>('expectedVersionText', { required: true })

defineProps<{
  putForm: PutEntryForm
  putAttempt: PutEntryRequest | null
  putBusy: boolean
  putInputError: string | null
  putFailure: RpcFailure | null
  putOutcome: PutEntryOutcomeSummary | null
  accountQuery: string
}>()

const emit = defineEmits<{
  addMeta: []
  addRendition: []
  submit: []
}>()
</script>

<style scoped>
.put-fields { border: 0; padding: 0; margin: 0; min-width: 0; }
</style>
