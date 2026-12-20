<template>
  <SourceSpanHighlightPanel
    v-if="!tombstone"
    :pinned-revision="pinnedRevision"
    :query-highlight="queryHighlight"
    :segmentation="segmentation"
    :resolved-source-text="resolvedSourceText"
    :source-busy="sourceBusy"
    :source-error="sourceError"
    @open-bound-revision="emit('openBoundRevision', $event)"
    @clear-query-highlight="emit('clearQueryHighlight')"
  />
  <v-card class="mb-4">
    <v-card-text>
      <div v-if="tombstone" class="text-body-2 text-medium-emphasis">
        A tombstone revision holds no parts. Earlier revisions keep their bytes; open one from History.
      </div>
      <template v-else>
        <v-alert
          v-if="saveAsAccess.readOnly && savableByPart.some(Boolean)"
          type="info"
          variant="tonal"
          density="compact"
          class="mb-3"
          data-testid="save-as-readonly-notice"
        >
          {{ saveAsAccess.reason }}
        </v-alert>
        <RpcFailureAlert
          v-if="saveAsDestinationFailure"
          :failure="saveAsDestinationFailure"
          title="Reading the archive entry's current version for Save-as"
          class="mb-3"
          data-testid="save-as-destination-failure"
        />
        <v-table density="compact" data-testid="parts-table">
          <thead>
            <tr>
              <th>Part</th>
              <th>State</th>
              <th>Size</th>
              <th>SHA-256</th>
              <th>Written in</th>
              <th>Provenance</th>
              <th />
            </tr>
          </thead>
          <tbody>
            <tr v-for="(row, i) in parts" :key="row.label">
              <td>
                <div class="d-flex align-center flex-wrap ga-2">
                  <span>{{ row.label }}</span>
                  <v-chip v-if="row.opaque" size="x-small" color="warning" variant="tonal">opaque</v-chip>
                  <FormatIcon
                    :media-type="row.opaque ? 'application/octet-stream' : 'application/x-protobuf'"
                    :authoritative-protobuf="!row.opaque && Boolean(retainedSchemaByPart[i])"
                  />
                </div>
              </td>
              <td>
                {{ row.state }}
                <div v-if="row.deletedReason" class="text-caption text-medium-emphasis">{{ row.deletedReason }}</div>
              </td>
              <td class="text-mono">{{ byteSize(row.sizeBytes) }}</td>
              <td class="text-mono text-caption">{{ row.sha256 }}</td>
              <td class="text-mono">{{ row.writtenInRevision }}</td>
              <td class="text-caption">{{ row.owner }}</td>
              <td>
                <div class="d-flex align-center ga-1 flex-wrap">
                  <v-btn v-if="row.state === 'PRESENT'" size="x-small" variant="tonal" :loading="partBusy === i"
                         :data-testid="`read-part-${i}`" @click="emit('readPart', i)">Read</v-btn>
                  <v-btn
                    v-if="savableByPart[i]"
                    size="x-small"
                    variant="outlined"
                    :disabled="saveAsAccess.readOnly"
                    :title="saveAsAccess.reason || undefined"
                    :data-testid="`save-as-part-${i}`"
                    @click="emit('savePartAs', i)"
                  >
                    Save as…
                  </v-btn>
                </div>
              </td>
            </tr>
          </tbody>
        </v-table>
      </template>
      <v-checkbox v-model="allowOpaque" density="compact" hide-details class="mt-2"
                  label="Allow opaque payloads (the read is refused otherwise when a part holds opaque content)" />
    </v-card-text>
  </v-card>

  <RpcFailureAlert v-if="partFailure" :failure="partFailure" title="Reading the part" />
  <v-card v-if="partView" class="mb-4" data-testid="part-view">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <FormatIcon
        :media-type="partView.decoded.kind === 'decoded' ? 'application/x-protobuf' : 'application/octet-stream'"
        :authoritative-protobuf="partView.decoded.kind === 'decoded'"
        compact
      />
      <span>{{ partView.label }}</span>
      <v-btn size="x-small" variant="text" data-testid="download-part" @click="downloadPart">Download protobuf</v-btn>
      <v-btn
        v-if="partView.decoded.kind === 'decoded'"
        size="x-small"
        variant="outlined"
        :disabled="saveAsAccess.readOnly"
        :title="saveAsAccess.reason || undefined"
        data-testid="save-as-open-part"
        @click="emit('saveLoadedPartAs')"
      >
        Save as rendition…
      </v-btn>
      <span class="text-caption text-medium-emphasis">revision {{ partView.revision }} · {{ byteSize(partView.size) }}</span>
    </v-card-title>
    <v-card-text>
      <template v-if="partView.decoded.kind === 'decoded'">
        <div class="text-caption text-medium-emphasis mb-2" data-testid="decoded-with">
          Decoded as {{ partView.decoded.typeUrl }} with the descriptor retained at
          <span class="text-mono">{{ partView.decoded.descriptorSha256 }}</span>
        </div>
        <v-alert v-if="partView.schemaFailure" type="warning" variant="tonal" density="compact" class="mb-2"
                 data-testid="part-schema-failure">
          The schemas retained for the Any payloads of this part did not load
          ({{ partView.schemaFailure.code }}: {{ partView.schemaFailure.message }}).
          Their payloads are marked "Schema retained, not loaded" and are not decoded.
        </v-alert>
        <div class="d-flex align-center flex-wrap ga-2 mb-2">
          <v-text-field
            v-model="treeFilter"
            label="Filter decoded fields, types, or values"
            placeholder="field, type, or value"
            persistent-placeholder
            density="compact"
            hide-details
            clearable
            autocorrect="off"
            autocapitalize="off"
            spellcheck="false"
            style="min-width: 320px; max-width: 400px"
            data-testid="part-tree-filter"
          />
          <v-chip
            v-if="(treeFilter ?? '').trim()"
            size="small"
            variant="tonal"
            color="primary"
            data-testid="part-tree-match-count"
          >
            {{ filteredPartView.matchCount }} {{ filteredPartView.matchCount === 1 ? 'match' : 'matches' }}
          </v-chip>
        </div>
        <v-alert
          v-if="(treeFilter ?? '').trim() && filteredPartView.nodes.length === 0"
          type="info"
          variant="tonal"
          density="compact"
          class="mb-2"
          data-testid="part-tree-no-matches"
        >
          No decoded fields or values match "{{ (treeFilter ?? '').trim() }}".
        </v-alert>
        <div v-else class="pmv" data-testid="part-decoded">
          <ProtoMessageNode v-for="(node, n) in filteredPartView.nodes" :key="n" :node="node" :depth="0" />
        </div>
        <WasmPreview :type-url="partView.decoded.typeUrl" :bytes="partView.bytes"
                     :descriptor-set="partView.decoded.descriptorSet" :unavailable="partView.previewUnavailable" />
      </template>
      <template v-else>
        <v-alert
          v-if="partView.schemaFailure"
          type="warning"
          variant="tonal"
          density="compact"
          class="mb-2"
          data-testid="part-schema-failure"
        >
          The retained fragment schema for this part did not load
          ({{ partView.schemaFailure.code }}: {{ partView.schemaFailure.message }}).
          Metadata, raw protobuf bytes, and Download remain available.
        </v-alert>
        <v-alert type="info" variant="tonal" density="compact" class="mb-2" data-testid="raw-reason">
          {{ partView.decoded.reason }} Showing the raw bytes.
        </v-alert>
        <div v-if="partView.size > 4096n" class="text-caption text-medium-emphasis mb-1">
          The first 4096 of {{ partView.size }} bytes:
        </div>
        <pre class="text-mono text-caption hexdump">{{ partView.hex.join('\n') }}</pre>
      </template>
    </v-card-text>
  </v-card>
</template>

<script lang="ts">
import type { PartSelector } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import type { ViewNode } from '@/lib/message-view/messageTree'
import type { DecodedPart } from '@/repository/partReadCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'
import type { ResolvedOccurrenceOption } from '@/repository/saveAsProvenanceCore'

export interface LoadedPartView {
  label: string
  selector: PartSelector
  revision: bigint
  size: bigint
  decoded: DecodedPart
  /** Why the retained fragment or Any schemas did not load; the part is still shown. */
  schemaFailure: RpcFailure | null
  bytes: Uint8Array
  previewUnavailable: string | null
  occurrenceOptions: ResolvedOccurrenceOption[]
  tree: ViewNode[]
  hex: string[]
}
</script>

<script setup lang="ts">
import { computed } from 'vue'
import ProtoMessageNode from '@/components/ProtoMessageNode.vue'
import WasmPreview from '@/components/WasmPreview.vue'
import FormatIcon from './FormatIcon.vue'
import RpcFailureAlert from './RpcFailureAlert.vue'
import SourceSpanHighlightPanel from './SourceSpanHighlightPanel.vue'
import { filterViewTree } from '@/lib/message-view/messageTree'
import type { PartRow } from '@/repository/documentCore'
import { byteSize } from '@/repository/formatCore'
import type { SaveAsSessionAccess } from '@/repository/saveAsCore'
import type {
  ParsedHighlightQuery,
  ReflectedSegmentationView,
} from '@/repository/sourceSpanQuery'

const props = withDefaults(
  defineProps<{
    tombstone: boolean
    parts: readonly PartRow[]
    retainedSchemaByPart: readonly boolean[]
    savableByPart: readonly boolean[]
    saveAsAccess: SaveAsSessionAccess
    saveAsDestinationFailure: RpcFailure | null
    partBusy: number | null
    partFailure: RpcFailure | null
    partView: LoadedPartView | null
    pinnedRevision?: bigint | null
    queryHighlight?: ParsedHighlightQuery | null
    segmentation?: ReflectedSegmentationView | null
    resolvedSourceText?: string | null
    sourceBusy?: boolean
    sourceError?: string | null
  }>(),
  {
    pinnedRevision: null,
    queryHighlight: null,
    segmentation: null,
    resolvedSourceText: null,
    sourceBusy: false,
    sourceError: null,
  },
)

const allowOpaque = defineModel<boolean>('allowOpaque', { required: true })
const treeFilter = defineModel<string | null>('treeFilter', { required: true })

const emit = defineEmits<{
  readPart: [index: number]
  savePartAs: [index: number]
  saveLoadedPartAs: []
  openBoundRevision: [revision: bigint]
  clearQueryHighlight: []
}>()

const filteredPartView = computed(() =>
  filterViewTree(props.partView?.tree ?? [], treeFilter.value ?? ''),
)

function downloadPart() {
  if (!props.partView) return
  const blob = new Blob([Uint8Array.from(props.partView.bytes)], { type: 'application/x-protobuf' })
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = `part-r${props.partView.revision}.pb`
  link.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}
</script>

<style scoped>
.hexdump {
  white-space: pre;
  overflow-x: auto;
}
.pmv {
  font-family: var(--pm-font-mono, 'JetBrains Mono Variable', monospace);
  font-size: 0.82rem;
  line-height: 1.7;
}
</style>
