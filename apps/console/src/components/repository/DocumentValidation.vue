<template>
  <v-card class="mb-4" data-testid="validation-view">
    <v-card-text>
      <v-table density="compact" class="mb-3">
        <tbody>
          <tr><th>Status</th><td>{{ summary.status }}</td></tr>
          <tr><th>Candidate SHA-256</th><td class="text-mono text-caption">{{ summary.candidateSha256 }}</td></tr>
          <tr><th>Validator profile</th><td>{{ summary.validatorProfile }}</td></tr>
          <tr><th>Write authority</th><td>{{ summary.authority }}</td></tr>
        </tbody>
      </v-table>
      <div class="text-subtitle-2 mb-1">Schema artifacts</div>
      <v-table v-if="summary.schemas.length > 0" density="compact" class="mb-3" data-testid="schema-table">
        <thead>
          <tr>
            <th scope="col">Bound to</th>
            <th scope="col">Type URL</th>
            <th scope="col">Descriptor SHA-256</th>
            <th scope="col">Metadata SHA-256</th>
            <th scope="col" />
          </tr>
        </thead>
        <tbody>
          <tr v-for="(s, i) in summary.schemas" :key="i">
            <td>{{ s.usage }}</td>
            <td class="text-mono text-caption">{{ s.typeUrl }}</td>
            <td class="text-mono text-caption">{{ s.descriptorSha256 }}</td>
            <td class="text-mono text-caption">{{ s.metadataSha256 }}</td>
            <td class="text-right text-no-wrap">
              <v-btn
                v-if="s.descriptorSha256"
                size="x-small"
                variant="tonal"
                class="mr-1"
                :loading="schemaBusy === i"
                :data-testid="`inspect-schema-${i}`"
                @click="inspectSchemaAt(i)"
              >
                Inspect descriptor
              </v-btn>
              <v-btn
                v-if="presentPartIndex(s.partLabel) >= 0"
                size="x-small"
                variant="text"
                :data-testid="`open-schema-part-${i}`"
                @click="openPart(s.partLabel)"
              >
                Read part
              </v-btn>
            </td>
          </tr>
        </tbody>
      </v-table>
      <div v-else class="text-body-2 text-medium-emphasis mb-3">No schema artifacts are bound.</div>
      <RpcFailureAlert v-if="schemaFailure" :failure="schemaFailure" title="Reading the retained schema descriptor" class="mb-3" />
      <v-card v-if="schemaView" variant="outlined" class="mb-3" data-testid="validation-descriptor-view">
        <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
          <span>Retained descriptor: {{ schemaView.usage }}</span>
          <span class="text-caption text-mono text-medium-emphasis">{{ schemaView.typeUrl }}</span>
          <v-chip size="x-small" variant="tonal" color="success" data-testid="validation-descriptor-verified">
            SHA-256 verified ({{ schemaView.descriptorSha256.slice(0, 12) }}…)
          </v-chip>
          <v-spacer />
          <v-btn size="x-small" variant="text" data-testid="close-schema-view" @click="schemaView = null">Close</v-btn>
        </v-card-title>
        <v-card-text>
          <TypeExplorerPanel :model="schemaView.model" :loading="false" error="" />
        </v-card-text>
      </v-card>
      <template v-if="summary.opaque.length > 0">
        <div class="text-subtitle-2 mb-1">Opaque values</div>
        <v-table density="compact" class="mb-3">
          <thead>
            <tr>
              <th scope="col">In</th>
              <th scope="col">Type URL</th>
              <th scope="col">SHA-256</th>
              <th scope="col">Length</th>
              <th scope="col">Owner</th>
              <th scope="col" />
            </tr>
          </thead>
          <tbody>
            <tr v-for="(o, i) in summary.opaque" :key="i">
              <td>{{ o.at }}</td><td class="text-mono text-caption">{{ o.typeUrl }}</td>
              <td class="text-mono text-caption">{{ o.sha256 }}</td><td>{{ o.length }}</td><td>{{ o.owner }}</td>
              <td class="text-right">
                <v-btn
                  v-if="presentPartIndex(o.at) >= 0"
                  size="x-small"
                  variant="text"
                  :data-testid="`open-opaque-part-${i}`"
                  @click="openOpaquePart(o.at)"
                >
                  Read part
                </v-btn>
              </td>
            </tr>
          </tbody>
        </v-table>
      </template>
      <template v-if="summary.rules.length > 0">
        <div class="text-subtitle-2 mb-1">Rules not evaluated</div>
        <v-table density="compact">
          <thead><tr><th>Rule</th><th>Field</th><th>State</th></tr></thead>
          <tbody>
            <tr v-for="(r, i) in summary.rules" :key="i">
              <td class="text-mono">{{ r.ruleId }}</td><td class="text-mono">{{ r.fieldPath }}</td><td>{{ r.state }}</td>
            </tr>
          </tbody>
        </v-table>
      </template>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { ref, shallowRef, watch } from 'vue'
import TypeExplorerPanel from '@/components/TypeExplorerPanel.vue'
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import { useRepositoryClients } from '@/repository/clients'
import type { PartRow, ValidationView } from '@/repository/documentCore'
import { retainedDescriptorSet } from '@/repository/partReadCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'
import { buildDescriptorModel, type DescriptorModel } from '@/services/descriptorModel'

const props = defineProps<{
  address: NodeAddress
  revision: bigint
  summary: ValidationView
  parts: readonly PartRow[]
}>()

const emit = defineEmits<{
  openPart: [index: number]
  openOpaquePart: [index: number]
}>()

const clients = useRepositoryClients()
const schemaScope = useCallScope()
const schemaBusy = ref<number | null>(null)
const schemaFailure = ref<RpcFailure | null>(null)
const schemaView = shallowRef<{
  usage: string
  typeUrl: string
  descriptorSha256: string
  model: DescriptorModel
} | null>(null)

watch(
  () => [props.address, props.revision],
  () => {
    schemaScope.next()
    schemaBusy.value = null
    schemaFailure.value = null
    schemaView.value = null
  },
)

function presentPartIndex(label: string | null): number {
  if (label === null) return -1
  return props.parts.findIndex((p) => p.label === label && p.state === 'PRESENT')
}

function openPart(label: string | null) {
  const index = presentPartIndex(label)
  if (index >= 0) emit('openPart', index)
}

function openOpaquePart(label: string) {
  const index = presentPartIndex(label)
  if (index >= 0) emit('openOpaquePart', index)
}

async function inspectSchemaAt(index: number) {
  const artifact = props.summary.schemas[index]
  if (!artifact || !artifact.descriptorSha256) return
  const signal = schemaScope.next()
  schemaBusy.value = index
  schemaFailure.value = null
  schemaView.value = null
  try {
    const bytes = await retainedDescriptorSet(
      clients.documents,
      props.address,
      props.revision,
      artifact.descriptorSha256,
      signal,
    )
    if (signal.aborted) return
    const model = buildDescriptorModel(bytes)
    schemaView.value = {
      usage: artifact.usage,
      typeUrl: artifact.typeUrl,
      descriptorSha256: artifact.descriptorSha256,
      model,
    }
  } catch (error) {
    if (!signal.aborted) schemaFailure.value = rpcFailure(error)
  } finally {
    if (!signal.aborted) schemaBusy.value = null
  }
}
</script>
