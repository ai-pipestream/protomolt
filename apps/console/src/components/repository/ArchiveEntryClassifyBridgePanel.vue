<template>
  <v-card class="mb-4" data-testid="classify-bridge-panel">
    <v-card-title class="text-subtitle-2">Characterization &amp; format bridges</v-card-title>
    <v-card-text>
      <v-row density="compact">
        <v-col cols="12" md="6">
          <div class="text-subtitle-2 mb-2">Classify &amp; characterize (ArchiveService.ClassifyEntry)</div>
          <v-select
            v-model="classifyForm.formatCase"
            :items="DECLARED_FORMAT_ITEMS"
            label="Declared format"
            density="compact"
            hide-details
            class="mb-2"
            data-testid="classify-format"
          />
          <v-text-field
            v-if="classifyForm.formatCase !== ''"
            v-model="classifyForm.filename"
            label="Declared filename"
            density="compact"
            hide-details
            class="mb-2"
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="classify-filename"
          />
          <v-row v-if="classifyForm.formatCase === 'delimited'" density="compact" class="mb-2">
            <v-col cols="6">
              <v-text-field
                v-model="classifyForm.delimiter"
                label="Delimiter (e.g. , or \t)"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="off"
                spellcheck="false"
                data-testid="classify-delimiter"
              />
            </v-col>
            <v-col cols="6">
              <v-select
                v-model="classifyForm.header"
                :items="headerPresenceItems"
                label="Header row"
                density="compact"
                hide-details
                data-testid="classify-header"
              />
            </v-col>
          </v-row>
          <v-text-field
            v-if="classifyForm.formatCase === 'image'"
            v-model="classifyForm.mediaType"
            label="Image media type (e.g. image/png)"
            density="compact"
            hide-details
            class="mb-2"
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="classify-image-media-type"
          />
          <v-text-field
            v-model="classifyForm.module"
            label="Producing module (optional)"
            density="compact"
            hide-details
            class="mb-2"
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="classify-module"
          />
          <v-alert v-if="classifyInputError" type="warning" variant="tonal" density="compact" class="mb-2" data-testid="classify-input-error">
            {{ classifyInputError }}
          </v-alert>
          <RpcFailureAlert v-if="classifyFailure" :failure="classifyFailure" title="Classifying the entry" class="mb-2" />
          <v-btn size="small" color="primary" :loading="classifyBusy" data-testid="classify-submit" @click="emit('submitClassify')">
            Classify entry
          </v-btn>
          <v-alert v-if="classifyResolved" type="success" variant="tonal" density="compact" class="mt-2" data-testid="classify-result">
            <div class="font-weight-medium">Resolved: {{ classificationLabel(classifyResolved) }}</div>
            <div v-for="(ev, idx) in classificationEvidenceRows(classifyResolved)" :key="idx" class="text-caption text-mono">
              {{ ev.signal }}: {{ ev.observation }}
            </div>
          </v-alert>
        </v-col>

        <v-col cols="12" md="6">
          <div class="text-subtitle-2 mb-2">Format bridges (ArchiveService.BridgeEntry)</div>
          <v-select
            v-model="selectedBridges"
            :items="BRIDGE_KIND_ITEMS"
            label="Bridges to run (empty runs all applicable)"
            multiple
            chips
            closable-chips
            density="compact"
            hide-details
            class="mb-2"
            data-testid="bridge-kinds"
          />
          <v-text-field
            v-model="bridgeModule"
            label="Producing module (optional)"
            density="compact"
            hide-details
            class="mb-2"
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            data-testid="bridge-module"
          />
          <RpcFailureAlert v-if="bridgeFailure" :failure="bridgeFailure" title="Bridging the entry" class="mb-2" />
          <v-btn size="small" color="primary" :loading="bridgeBusy" data-testid="bridge-submit" @click="emit('submitBridge')">
            Run bridges
          </v-btn>
          <div v-if="bridgeResponse" class="mt-2" data-testid="bridge-result">
            <div class="text-caption text-mono mb-1" data-testid="bridge-result-version">
              Entry version after run: {{ bridgeResponse.version }}
            </div>
            <v-table v-if="bridgeOutcomes.length > 0" density="compact" data-testid="bridge-outcomes-table">
              <thead>
                <tr>
                  <th scope="col">Bridge</th>
                  <th scope="col">Rendition</th>
                  <th scope="col">Status</th>
                  <th scope="col">Detail</th>
                  <th scope="col"><span class="d-sr-only">Actions</span></th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(row, i) in bridgeOutcomes" :key="i" :data-testid="`bridge-outcome-${row.bridge}`">
                  <td class="text-mono text-caption">{{ row.bridge }}</td>
                  <td class="text-mono text-caption">{{ row.rendition || '—' }}</td>
                  <td>
                    <v-chip size="x-small" variant="tonal" :color="bridgeStatusColor(row.status)" class="text-mono">
                      {{ row.status }}
                    </v-chip>
                  </td>
                  <td class="text-caption">{{ row.detail || '—' }}</td>
                  <td>
                    <v-btn
                      v-if="row.inspectable"
                      size="x-small"
                      variant="tonal"
                      :data-testid="`bridge-inspect-${row.rendition}`"
                      @click="emit('inspectRendition', row.rendition, bridgeResponse.version)"
                    >
                      Inspect bytes
                    </v-btn>
                  </td>
                </tr>
              </tbody>
            </v-table>
          </div>
        </v-col>
      </v-row>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { BridgeKind } from '@/gen/ai/protomolt/proto/asset/v1/bridge_pb'
import type { Classification } from '@/gen/ai/protomolt/proto/asset/v1/classification_pb'
import { HeaderPresence } from '@/gen/ai/protomolt/proto/asset/v1/format_pb'
import type { BridgeEntryResponse } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  BRIDGE_KIND_ITEMS,
  DECLARED_FORMAT_ITEMS,
  classificationEvidenceRows,
  classificationLabel,
  type BridgeOutcomeRow,
  type ClassifyEntryForm,
} from '@/repository/archiveClassifyBridgeCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'

const selectedBridges = defineModel<BridgeKind[]>('selectedBridges', { required: true })
const bridgeModule = defineModel<string>('bridgeModule', { required: true })

defineProps<{
  classifyForm: ClassifyEntryForm
  classifyInputError: string | null
  classifyFailure: RpcFailure | null
  classifyBusy: boolean
  classifyResolved: Classification | null
  bridgeFailure: RpcFailure | null
  bridgeBusy: boolean
  bridgeResponse: BridgeEntryResponse | null
  bridgeOutcomes: BridgeOutcomeRow[]
}>()

const emit = defineEmits<{
  submitClassify: []
  submitBridge: []
  inspectRendition: [renditionName: string, version: bigint]
}>()

const headerPresenceItems = [
  { title: 'PRESENT (first row names columns)', value: HeaderPresence.PRESENT },
  { title: 'ABSENT (data starts at row 1)', value: HeaderPresence.ABSENT },
]

function bridgeStatusColor(status: string): string {
  return status === 'PRODUCED'
    ? 'success'
    : status === 'UNCHANGED'
      ? 'info'
      : status === 'DEFERRED'
        ? 'warning'
        : status === 'FAILED'
          ? 'error'
          : 'default'
}
</script>
