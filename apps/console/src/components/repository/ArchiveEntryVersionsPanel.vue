<template>
  <v-card class="mb-4" data-testid="versions">
    <v-card-title class="text-subtitle-2">Versions</v-card-title>
    <v-card-text>
      <RpcFailureAlert v-if="versionsFailure" :failure="versionsFailure" title="Listing versions" />
      <v-table v-if="versions.length > 0" density="compact">
        <thead>
          <tr>
            <th scope="col">Version</th>
            <th scope="col">Created</th>
            <th scope="col">Renditions</th>
            <th scope="col">Bytes</th>
            <th scope="col"><span class="d-sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="v in versions" :key="v.version.toString()" :data-testid="`version-${v.version}`">
            <td class="text-mono">{{ v.version }}</td>
            <td class="text-mono text-caption">{{ v.createdAt ?? '' }}</td>
            <td>{{ v.renditions ?? '—' }}</td>
            <td>{{ v.totalBytes === null ? '—' : byteSize(v.totalBytes) }}</td>
            <td class="d-flex align-center ga-1">
              <template v-if="v.version !== pinned">
                <v-btn size="x-small" variant="tonal" :data-testid="`open-version-${v.version}`" @click="emit('openVersion', v.version)">
                  Open
                </v-btn>
                <v-btn size="x-small" variant="text" :data-testid="`compare-version-${v.version}`" @click="emit('compareVersion', v.version)">
                  Compare
                </v-btn>
              </template>
              <span v-else class="text-caption text-medium-emphasis">shown</span>
            </td>
          </tr>
        </tbody>
      </v-table>
      <v-btn v-if="versionsNext" size="small" variant="text" class="mt-2" data-testid="versions-more" @click="emit('loadMore')">
        Older versions
      </v-btn>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { VersionRow } from '@/repository/archiveCore'
import { byteSize } from '@/repository/formatCore'
import type { RpcFailure } from '@/repository/rpcErrorCore'

defineProps<{
  versions: VersionRow[]
  versionsNext: string
  versionsFailure: RpcFailure | null
  pinned: bigint | null
}>()

const emit = defineEmits<{
  openVersion: [version: bigint]
  compareVersion: [version: bigint]
  loadMore: []
}>()
</script>
