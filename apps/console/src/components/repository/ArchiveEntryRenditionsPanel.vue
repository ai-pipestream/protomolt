<template>
  <v-card class="mb-4">
    <v-card-title class="text-subtitle-2">Renditions</v-card-title>
    <v-card-text>
      <div class="text-caption text-medium-emphasis mb-2">
        {{ byteSize(manifest.totalBytes) }} in this version<span v-if="manifest.rootChecksum"> · root checksum
        <span class="text-mono">{{ manifest.rootChecksum }}</span></span>
      </div>
      <v-alert
        v-if="saveAsAccess.readOnly && renditions.some((r) => r.canSaveAsSource)"
        type="info"
        variant="tonal"
        density="compact"
        class="mb-3"
        data-testid="save-as-readonly-notice"
      >
        {{ saveAsAccess.reason }}
      </v-alert>
      <RpcFailureAlert v-if="provenanceFailure" :failure="provenanceFailure" title="Reading rendition provenance" class="mb-3" />
      <v-table v-if="renditions.length > 0" density="compact" class="mb-3" data-testid="rendition-table">
        <thead>
          <tr>
            <th scope="col">Rendition</th>
            <th scope="col">Format &amp; media type</th>
            <th scope="col">State</th>
            <th scope="col">Size</th>
            <th scope="col">SHA-256</th>
            <th scope="col">Content profile</th>
            <th scope="col">Written &amp; provenance</th>
            <th scope="col"><span class="d-sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in renditions" :key="r.key" :data-testid="`rendition-${r.label}`">
            <td class="text-mono">
              <div>{{ r.label }}</div>
              <div v-if="r.safeExternalUrl" class="text-caption mt-1">
                <a :href="r.safeExternalUrl" target="_blank" rel="noopener noreferrer" data-testid="rendition-external-link">
                  External source
                </a>
              </div>
            </td>
            <td>
              <FormatIcon
                :media-type="r.mediaType"
                :filename="r.name === 'original' ? viewedVersionMetadata(manifest, info).filename : undefined"
                :authoritative-protobuf="r.authoritativeProtobuf"
                :derived="r.isDerived"
                :stale="r.isStale"
                :stale-reason="r.staleExplanation"
                show-media-type
              />
            </td>
            <td>
              {{ r.state }}
              <div v-if="r.deletedReason" class="text-caption text-medium-emphasis">{{ r.deletedReason }}</div>
            </td>
            <td class="text-mono">{{ byteSize(r.sizeBytes) }}</td>
            <td class="text-mono text-caption">{{ r.sha256 }}</td>
            <td class="text-caption" :data-testid="`rendition-profile-${r.label}`">{{ r.contentProfile ?? '—' }}</td>
            <td class="text-caption" :data-testid="`rendition-provenance-${r.label}`">
              <div>{{ r.writtenAt ?? '' }}</div>
              <div v-if="r.writtenBy">{{ r.writtenBy }}</div>
              <div v-if="r.sourceRevision > 0n" class="mt-1">
                Source revision: <span class="text-mono">r{{ r.sourceRevision.toString() }}</span>
                <span v-if="r.currentSourceRevision > 0n"> (current <span class="text-mono">r{{ r.currentSourceRevision.toString() }}</span>)</span>
              </div>
              <div v-if="r.isStale && r.staleExplanation" class="text-warning mt-1" :data-testid="`rendition-stale-${r.label}`">
                Stale: {{ r.staleExplanation }}
              </div>
              <div v-if="r.providerId !== ''" class="mt-1">
                Provider: <code>{{ r.providerId }}</code>
                <template v-if="r.providerVersion !== ''"> v{{ r.providerVersion }}</template>
                <template v-if="r.sourceProfile !== ''"> ({{ r.sourceProfile }})</template>
              </div>
              <div v-if="r.mappingId !== '' || r.policyId !== ''" class="mt-1">
                <span v-if="r.mappingId !== ''">Mapping: <code>{{ r.mappingId }}</code></span>
                <span v-if="r.mappingId !== '' && r.policyId !== ''"> · </span>
                <span v-if="r.policyId !== ''">Policy: <code>{{ r.policyId }}</code></span>
              </div>
              <div v-if="r.lossDescription !== ''" class="mt-1" :data-testid="`rendition-loss-${r.label}`">
                Fidelity: {{ r.lossDescription }}
              </div>
            </td>
            <td>
              <div class="d-flex align-center ga-1 flex-wrap">
                <v-btn v-if="r.readable" size="x-small" variant="tonal" :data-testid="`select-rendition-${r.label}`" @click="emit('select', r)">Select</v-btn>
                <v-btn
                  v-if="r.canSaveAsSource"
                  size="x-small"
                  variant="outlined"
                  :disabled="saveAsAccess.readOnly"
                  :title="saveAsAccess.reason || undefined"
                  :data-testid="`save-as-rendition-${r.label}`"
                  @click="emit('saveAs', r)"
                >
                  Save as…
                </v-btn>
              </div>
            </td>
          </tr>
        </tbody>
      </v-table>
      <div v-else class="text-body-2 text-medium-emphasis">This version records no renditions.</div>
      <ByteReader
        v-if="selected"
        :key="selected.key + String(pinned)"
        :title="selected.label"
        :filename="filenameFor(selected)"
        :media-type="selected.mediaType || null"
        :read="readSelected"
      />
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import ByteReader from './ByteReader.vue'
import FormatIcon from './FormatIcon.vue'
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { EntryInfo, VersionManifest } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import type { RenditionRow } from '@/repository/archiveCore'
import type { ByteRead } from '@/repository/byteReadCore'
import { byteSize } from '@/repository/formatCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'
import type { SaveAsSessionAccess } from '@/repository/saveAsCore'
import { viewedVersionMetadata, type EnrichedRenditionRow } from '@/repository/saveAsProvenanceCore'

const props = defineProps<{
  manifest: VersionManifest
  info: EntryInfo | null
  entryQuery: string
  pinned: bigint | null
  renditions: EnrichedRenditionRow[]
  saveAsAccess: SaveAsSessionAccess
  provenanceFailure: RpcFailure | null
  selected: RenditionRow | null
  readSelected: ByteRead
}>()

const emit = defineEmits<{
  select: [row: EnrichedRenditionRow]
  saveAs: [row: EnrichedRenditionRow]
}>()

// The suggested save name: the rendition's name and sub-key ahead of the
// entry's filename; the save dialog can change it.
function filenameFor(r: RenditionRow): string {
  const base = props.info?.filename || props.entryQuery
  return `${r.name}${r.subKey ? `-${r.subKey}` : ''}-${base}`
}
</script>
