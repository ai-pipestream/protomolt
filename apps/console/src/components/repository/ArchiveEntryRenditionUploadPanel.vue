<template>
  <v-card class="mb-4" data-testid="rendition-upload-panel">
    <v-card-title class="text-subtitle-2">Upload rendition (/v1/archive:upload)</v-card-title>
    <v-card-text>
      <fieldset :disabled="uploadAttempt !== null" class="upload-fields" data-testid="rendition-upload-fields">
        <v-row density="compact">
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="uploadForm.rendition"
              label="Rendition name"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="rendition-up-name"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="uploadForm.subKey"
              label="Sub-key (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="rendition-up-subkey"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="uploadForm.expectedVersion"
              label="Expected version (blank or 0 for any)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="rendition-up-expected"
            />
          </v-col>
          <v-col cols="12" sm="6" class="mt-1">
            <v-text-field
              v-model="uploadForm.contentType"
              label="Media type (optional, defaults to file type)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="rendition-up-type"
            />
          </v-col>
          <v-col cols="12" sm="6" class="mt-1">
            <v-text-field
              v-model="uploadForm.module"
              label="Producing module (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="rendition-up-module"
            />
          </v-col>
        </v-row>
        <div class="mt-2">
          <input type="file" data-testid="rendition-up-file" @change="emit('pickFile', $event)" />
          <span v-if="uploadFile" class="text-caption text-mono ml-2">
            {{ uploadFile.name }} · {{ byteSize(uploadFile.size) }}
          </span>
        </div>
      </fieldset>
      <v-alert v-if="uploadAttempt" type="info" variant="tonal" density="compact" class="mt-2">
        This upload is unsettled. Retry sends the same file and operation. Keep this page open until it settles.
      </v-alert>
      <v-alert v-if="uploadInputError" type="warning" variant="tonal" density="compact" class="mt-2" data-testid="rendition-up-input-error">
        {{ uploadInputError }}
      </v-alert>
      <RpcFailureAlert v-if="uploadFailure" :failure="uploadFailure" title="Uploading rendition" class="mt-2" />
      <div class="d-flex align-center ga-2 mt-3">
        <v-btn size="small" color="primary" :loading="uploadBusy" :disabled="uploadBusy" data-testid="rendition-up-submit" @click="emit('submit')">
          Upload rendition
        </v-btn>
      </div>
      <v-alert
        v-if="uploadSaved"
        type="success"
        variant="tonal"
        density="compact"
        class="mt-3"
        data-testid="rendition-upload-committed"
      >
        <div class="font-weight-medium">
          Committed as version {{ uploadSaved.version }}
          <span v-if="uploadSaved.replayed"> (replayed)</span>
        </div>
        <div class="text-caption text-mono">
          SHA-256 {{ uploadSaved.sha256 }} · operation
          <router-link
            v-if="uploadSaved.operationId"
            :to="{ name: 'repository-lookup', query: { account: accountQuery, op: uploadSaved.operationId } }"
            class="text-mono"
            data-testid="rendition-upload-op-link"
          >
            {{ uploadSaved.operationId }}
          </router-link>
        </div>
        <v-btn
          size="x-small"
          variant="tonal"
          class="mt-2"
          data-testid="rendition-upload-open-version"
          @click="emit('openVersion', uploadSaved.version)"
        >
          Open version {{ uploadSaved.version }}
        </v-btn>
      </v-alert>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { UploadRenditionResponse } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import { byteSize } from '@/repository/formatCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'
import type { EditableRenditionUploadForm, RenditionAttempt } from '@/views/repository/useArchiveEntryRenditionUpload'

defineProps<{
  uploadForm: EditableRenditionUploadForm
  uploadFile: File | null
  uploadAttempt: RenditionAttempt | null
  uploadInputError: string | null
  uploadFailure: RpcFailure | null
  uploadBusy: boolean
  uploadSaved: UploadRenditionResponse | null
  accountQuery: string
}>()

const emit = defineEmits<{
  pickFile: [event: Event]
  submit: []
  openVersion: [version: bigint]
}>()
</script>

<style scoped>
.upload-fields { border: 0; margin: 0; padding: 0; min-width: 0; }
</style>
