<template>
  <v-card class="mb-4" data-testid="version-compare">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <span>Version comparison</span>
      <v-switch
        v-model="changedOnly"
        label="Changed only"
        density="compact"
        hide-details
        color="primary"
        class="ml-2"
        data-testid="version-compare-changed-only"
      />
      <v-spacer />
      <v-btn size="x-small" variant="text" prepend-icon="mdi-swap-horizontal" data-testid="version-compare-swap" @click="emit('swap')">
        Swap
      </v-btn>
      <v-btn size="x-small" variant="text" data-testid="version-compare-close" @click="emit('close')">
        Close comparison
      </v-btn>
    </v-card-title>
    <v-card-text>
      <RpcFailureAlert v-if="compareFailure" :failure="compareFailure" title="Reading the compared version manifest" />
      <template v-else-if="compareManifest">
        <div class="text-caption text-mono mb-2" data-testid="version-compare-heading">
          version {{ compareManifest.version }} ({{ byteSize(compareManifest.totalBytes) }}) → version {{ manifest.version }} ({{ byteSize(manifest.totalBytes) }})
        </div>
        <p v-if="comparedRenditions.length === 0" class="text-body-2 text-medium-emphasis" data-testid="version-compare-empty">
          No renditions differ between version {{ compareManifest.version }} and version {{ manifest.version }}.
        </p>
        <v-table v-else density="compact" data-testid="version-compare-table">
          <thead>
            <tr>
              <th scope="col">Rendition</th>
              <th scope="col">Change</th>
              <th scope="col">Version {{ compareManifest.version }}</th>
              <th scope="col">Version {{ manifest.version }}</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in comparedRenditions" :key="row.key" :data-testid="`version-diff-${row.label}`">
              <td class="text-mono">{{ row.label }}</td>
              <td>
                <v-chip size="x-small" variant="tonal" :color="diffChipColor(row.change)">{{ row.change }}</v-chip>
                <div v-if="row.differs.length > 0" class="text-caption text-medium-emphasis">{{ row.differs.join(', ') }}</div>
              </td>
              <td class="text-caption">
                <template v-if="row.base">
                  <div :class="{ 'font-weight-bold': row.differs.includes('state') }">{{ row.base.state }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('mediaType') }" class="text-mono">{{ row.base.mediaType }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('sizeBytes') }">{{ byteSize(row.base.sizeBytes) }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('sha256') }" class="text-mono">
                    {{ row.base.sha256 ? `sha256 ${row.base.sha256.slice(0, 16)}` : 'no digest' }}
                  </div>
                  <div v-if="row.base.contentProfile" :class="{ 'font-weight-bold': row.differs.includes('contentProfile') }">
                    {{ row.base.contentProfile }}
                  </div>
                </template>
                <span v-else class="text-medium-emphasis">absent</span>
              </td>
              <td class="text-caption">
                <template v-if="row.target">
                  <div :class="{ 'font-weight-bold': row.differs.includes('state') }">{{ row.target.state }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('mediaType') }" class="text-mono">{{ row.target.mediaType }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('sizeBytes') }">{{ byteSize(row.target.sizeBytes) }}</div>
                  <div :class="{ 'font-weight-bold': row.differs.includes('sha256') }" class="text-mono">
                    {{ row.target.sha256 ? `sha256 ${row.target.sha256.slice(0, 16)}` : 'no digest' }}
                  </div>
                  <div v-if="row.target.contentProfile" :class="{ 'font-weight-bold': row.differs.includes('contentProfile') }">
                    {{ row.target.contentProfile }}
                  </div>
                </template>
                <span v-else class="text-medium-emphasis">absent</span>
              </td>
            </tr>
          </tbody>
        </v-table>
      </template>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { VersionManifest } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import { renditionDiff, type RenditionChange } from '@/repository/archiveCore'
import { byteSize } from '@/repository/formatCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'

const changedOnly = defineModel<boolean>('changedOnly', { required: true })

const props = defineProps<{
  manifest: VersionManifest
  compareManifest: VersionManifest | null
  compareFailure: RpcFailure | null
}>()

const emit = defineEmits<{
  swap: []
  close: []
}>()

const comparedRenditions = computed(() => {
  if (!props.compareManifest) return []
  const rows = renditionDiff(props.compareManifest, props.manifest)
  return changedOnly.value ? rows.filter((r) => r.change !== 'unchanged') : rows
})

function diffChipColor(change: RenditionChange): string {
  return change === 'added' ? 'success' : change === 'removed' ? 'error' : change === 'changed' ? 'warning' : 'default'
}
</script>
