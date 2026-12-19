<template>
  <div data-testid="external-publications">
    <v-card v-if="unconfigured" class="mb-4" data-testid="external-publications-unconfigured">
      <v-card-title class="text-subtitle-2 d-flex align-center ga-2">
        <v-icon size="small">mdi-export-variant</v-icon>
        <span>External publications</span>
      </v-card-title>
      <v-card-text class="text-body-2 text-medium-emphasis">
        External publications are not enabled on this repository host.
      </v-card-text>
    </v-card>

    <template v-else>
      <v-card class="mb-4" data-testid="external-publications-summary">
        <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
          <v-icon size="small">mdi-export-variant</v-icon>
          <span>External publications</span>
          <v-chip v-if="complete" size="x-small" variant="tonal" data-testid="external-projection-counts">
            {{ view.activeProjectionCount }} active · {{ view.totalProjectionCount }} total across {{ view.groups.length }} binding{{ view.groups.length === 1 ? '' : 's' }}
          </v-chip>
          <v-chip size="x-small" variant="outlined" class="text-mono text-caption" data-testid="external-viewed-revision">
            viewing rev {{ revision }}{{ !isPinnedRoute ? ' (current)' : headRevision !== null ? ` · current is rev ${headRevision}` : '' }}
          </v-chip>
          <v-spacer />
          <v-btn
            v-if="isPinnedRoute"
            size="x-small"
            variant="tonal"
            prepend-icon="mdi-fast-forward-outline"
            data-testid="external-header-open-current"
            @click="emit('openRevision', null)"
          >
            {{ headRevision !== null ? `Open current rev ${headRevision}` : 'Open current revision' }}
          </v-btn>
          <v-btn
            size="x-small"
            variant="text"
            prepend-icon="mdi-refresh"
            :loading="loading"
            data-testid="refresh-external-publications"
            @click="reloadAll"
          >
            Refresh
          </v-btn>
        </v-card-title>
        <v-card-text class="pt-0">
          <div class="text-caption text-medium-emphasis">
            Confirmed external-system derived artifacts locked to an exact repository source revision by verified provider receipt.
          </div>
          <v-progress-linear v-if="loading" indeterminate class="mt-2" />
          <RpcFailureAlert v-if="bindingsFailure" :failure="bindingsFailure" title="Listing external-system bindings" class="mt-2" />
          <div v-if="headFailure" data-testid="external-head-failure">
            <RpcFailureAlert :failure="headFailure" title="Reading the current revision" class="mt-2" />
          </div>
          <RpcFailureAlert
            v-for="item in ledgerFailures"
            :key="item.bindingId"
            :failure="item.failure"
            :title="`Reading external publication ledger for binding ${item.bindingId}`"
            class="mt-2"
          />
          <div
            v-if="complete && rawBindings.length === 0 && rawLedgers.size === 0"
            class="text-body-2 text-medium-emphasis mt-3"
            data-testid="external-publications-no-bindings"
          >
            No external-system bindings are configured for account <span class="text-mono">{{ address.accountId }}</span>.
          </div>
          <div
            v-else-if="complete && view.groups.length === 0"
            class="text-body-2 text-medium-emphasis mt-3"
            data-testid="external-publications-empty"
          >
            This document has no recorded external publications across {{ view.unlinkedBindings.length }} configured binding{{ view.unlinkedBindings.length === 1 ? '' : 's' }}.
          </div>
        </v-card-text>
      </v-card>

      <v-card
        v-for="group in view.groups"
        :key="group.binding.bindingId"
        class="mb-4"
        :data-testid="`binding-group-${group.binding.bindingId}`"
      >
        <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
          <span class="text-mono font-weight-bold" :data-testid="`binding-id-${group.binding.bindingId}`">
            {{ group.binding.bindingId }}
          </span>
          <v-chip
            size="x-small"
            variant="tonal"
            :color="bindingLifecycleColor(group.binding.bindingLifecycle)"
            :data-testid="`binding-lifecycle-${group.binding.bindingId}`"
          >
            {{ group.binding.bindingLifecycle }}
          </v-chip>
          <v-chip size="x-small" variant="outlined" class="text-mono text-caption">
            {{ group.binding.provider }}
          </v-chip>
          <v-chip size="x-small" variant="outlined" class="text-mono text-caption">
            binding rev {{ group.binding.currentBindingRevision }}
          </v-chip>
          <v-chip v-if="group.tombstonedAtSourceRevision !== null" size="x-small" color="warning" variant="tonal" class="text-mono text-caption">
            tombstoned at rev {{ group.tombstonedAtSourceRevision }}
          </v-chip>
          <v-chip v-if="group.sourcePurged" size="x-small" color="error" variant="tonal">
            source purged
          </v-chip>
        </v-card-title>

        <v-card-text>
          <div class="text-caption text-mono text-medium-emphasis mb-3 d-flex flex-wrap ga-3" :data-testid="`binding-meta-${group.binding.bindingId}`">
            <span>dataset {{ group.binding.dataset }} / {{ group.binding.namespace }}</span>
            <span>· contract {{ group.binding.contractVersion }}</span>
            <span v-if="group.binding.endpointSummary !== null">· endpoint {{ group.binding.endpointSummary }}</span>
            <span v-if="group.highestFencedSourceRevision > 0n">· fenced rev {{ group.highestFencedSourceRevision }}</span>
            <span v-if="group.binding.retiredReason !== null">· retired: {{ group.binding.retiredReason }}</span>
          </div>

          <div
            v-if="group.projections.length > 0"
            tabindex="0"
            role="region"
            :aria-labelledby="`ext-caption-${group.binding.bindingId}`"
            class="ext-table-wrapper"
          >
            <table class="ext-projections-table" :data-testid="`binding-projections-${group.binding.bindingId}`">
              <caption :id="`ext-caption-${group.binding.bindingId}`" class="sr-only">
                External projections for binding {{ group.binding.bindingId }}
              </caption>
              <thead>
                <tr>
                  <th scope="col">External object</th>
                  <th scope="col">Lifecycle &amp; serving</th>
                  <th scope="col">Source revision</th>
                  <th scope="col">Confirmation</th>
                  <th scope="col">Provider target</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  v-for="proj in group.projections"
                  :key="proj.row.key"
                  :data-testid="`projection-row-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                >
                  <th scope="row" class="ext-row-header">
                    <div class="text-mono font-weight-medium" :data-testid="`external-object-id-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`">
                      {{ proj.row.externalObjectId }}
                    </div>
                    <div class="d-flex align-center flex-wrap ga-1 mt-1">
                      <v-chip v-if="proj.row.externalVersion !== null" size="x-small" variant="outlined" class="text-mono">
                        ver {{ proj.row.externalVersion }}
                      </v-chip>
                      <span v-else class="text-caption text-medium-emphasis">unversioned</span>
                      <v-chip
                        v-if="proj.bindingRotatedSinceProjection"
                        size="x-small"
                        variant="tonal"
                        color="info"
                        class="text-mono"
                        :data-testid="`binding-snapshot-rev-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                      >
                        snapshot binding rev {{ proj.row.bindingRevision }} ({{ proj.row.namespace }})
                      </v-chip>
                    </div>
                  </th>
                  <td>
                    <div class="d-flex align-center flex-wrap ga-1">
                      <v-chip
                        size="x-small"
                        variant="tonal"
                        :color="projectionLifecycleColor(proj.row.projectionLifecycle)"
                        :data-testid="`projection-lifecycle-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                      >
                        {{ proj.row.projectionLifecycle }}
                      </v-chip>
                      <v-chip
                        v-if="proj.row.servingVisibility !== null"
                        size="x-small"
                        variant="outlined"
                        :color="servingVisibilityColor(proj.row.servingVisibility)"
                        class="text-mono"
                        :data-testid="`serving-visibility-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                      >
                        serving: {{ proj.row.servingVisibility }}
                      </v-chip>
                    </div>
                  </td>
                  <td>
                    <div class="d-flex flex-column align-start ga-1">
                      <div class="d-flex align-center flex-wrap ga-1">
                        <span class="text-mono font-weight-medium">rev {{ proj.row.sourceRevision }}</span>
                        <v-chip
                          size="x-small"
                          variant="tonal"
                          :color="proj.revisionNav.statusColor"
                          :data-testid="`revision-status-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                        >
                          {{ proj.revisionNav.statusLabel }}
                        </v-chip>
                      </div>
                      <div v-if="proj.revisionNav.openSourceRevision !== null || proj.revisionNav.openCurrentRevision" class="d-flex flex-wrap ga-1">
                        <v-btn
                          v-if="proj.revisionNav.openSourceRevision !== null"
                          size="x-small"
                          variant="tonal"
                          color="primary"
                          :data-testid="`open-source-rev-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                          @click="emit('openRevision', proj.revisionNav.openSourceRevision)"
                        >
                          Open source rev {{ proj.revisionNav.openSourceRevision }}
                        </v-btn>
                        <v-btn
                          v-if="proj.revisionNav.openCurrentRevision"
                          size="x-small"
                          variant="tonal"
                          :data-testid="`open-current-rev-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                          @click="emit('openRevision', null)"
                        >
                          {{ proj.revisionNav.currentButtonLabel }}
                        </v-btn>
                      </div>
                    </div>
                  </td>
                  <td>
                    <div class="text-mono text-caption">receipt {{ proj.row.providerReceiptId }}</div>
                    <div class="text-mono text-caption text-medium-emphasis">
                      op {{ proj.row.confirmedByOperationId }}
                    </div>
                    <div v-if="proj.row.confirmedAt !== null" class="text-mono text-caption text-medium-emphasis">
                      {{ proj.row.confirmedAt }}
                    </div>
                  </td>
                  <td>
                    <a
                      v-if="proj.row.displayHref !== null"
                      :href="proj.row.displayHref"
                      target="_blank"
                      rel="noopener noreferrer"
                      class="ext-provider-link text-mono text-caption"
                      :data-testid="`provider-link-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                    >
                      Open in provider ↗
                    </a>
                    <v-chip
                      v-else-if="proj.displayUrlRefused"
                      size="x-small"
                      color="warning"
                      variant="tonal"
                      :data-testid="`provider-url-refused-${proj.row.bindingId}-rev-${proj.row.sourceRevision}`"
                    >
                      URL refused by guard
                    </v-chip>
                    <span v-else class="text-caption text-medium-emphasis">ID only (no URL)</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>

          <div
            v-if="group.nonConfirmedOperations.length > 0"
            class="mt-3 pt-2 ext-ops-note"
            :data-testid="`binding-pending-ops-${group.binding.bindingId}`"
          >
            <div class="text-caption font-weight-medium mb-1">Unsettled or failed operations (distinct from confirmed projections)</div>
            <div
              v-for="op in group.nonConfirmedOperations"
              :key="op.operationId"
              class="text-caption text-mono d-flex flex-wrap align-center ga-2 mb-1"
            >
              <span>op {{ op.operationId }}</span>
              <v-chip size="x-small" variant="tonal" :color="op.outcome === 'FAILED' ? 'error' : 'warning'">
                {{ op.outcome }}{{ op.pendingPhase !== null ? ` · ${op.pendingPhase}` : '' }}
              </v-chip>
              <span v-if="op.sourceRevision !== null">rev {{ op.sourceRevision }}</span>
              <span v-if="op.externalObjectId !== ''">→ {{ op.externalObjectId }}</span>
              <span v-if="op.failureCode !== null" class="text-error">({{ op.failureCode }})</span>
            </div>
          </div>
        </v-card-text>
      </v-card>

      <div
        v-if="view.groups.length > 0 && view.unlinkedBindings.length > 0"
        class="text-caption text-medium-emphasis mb-4"
        data-testid="unlinked-bindings-note"
      >
        Configured bindings with no publications for this document:
        <span class="text-mono">{{ view.unlinkedBindings.map((b) => b.bindingId).join(', ') }}</span>
      </div>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, shallowRef, watch } from 'vue'
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import RpcFailureAlert from './RpcFailureAlert.vue'
import type { ExternalSystemBinding } from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_pb'
import type { GetExternalPublicationLedgerResponse } from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_service_pb'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import { GetManifestRequestSchema } from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import { useRepositoryClients } from '@/repository/clients'
import { revisionSelector } from '@/repository/documentCore'
import {
  buildExternalPublicationsView,
  getExternalPublicationLedgerRequest,
  listExternalBindingsRequest,
} from '@/repository/externalLinksViewCore'
import { unambiguousKey } from '@/repository/linksCore'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{
  address: NodeAddress
  revision: bigint
  isPinnedRoute: boolean
}>()

const emit = defineEmits<{
  openRevision: [revision: bigint | null]
}>()

const clients = useRepositoryClients()
const loadScope = useCallScope()
const headScope = useCallScope()

const loading = ref(false)
const loaded = ref(false)
const unconfigured = ref(false)
const bindingsFailure = ref<RpcFailure | null>(null)
const ledgerFailures = shallowRef<{ bindingId: string; failure: RpcFailure }[]>([])
const complete = computed(() => loaded.value && !bindingsFailure.value && ledgerFailures.value.length === 0)
const rawBindings = shallowRef<ExternalSystemBinding[]>([])
const rawLedgers = shallowRef<Map<string, GetExternalPublicationLedgerResponse>>(new Map())
const headRevision = ref<bigint | null>(null)
// Set when the current-revision read fails for any reason other than a deleted
// document, so a pinned route never silently loses its "current rev" context.
const headFailure = ref<RpcFailure | null>(null)

let loadedAddressKey = ''

// Bounds ledger fan-out: one worker per slot pulls bindings from a shared
// queue, so an account with many bindings does not open a ledger stream per
// binding at once. Output matches an unbounded fan-out: ledgers land in a
// keyed map and failures are sorted before render.
const LEDGER_FETCH_CONCURRENCY = 8

function addressKey(addr: NodeAddress): string {
  return unambiguousKey([addr.accountId, addr.graphId, addr.graphAddressId, addr.docId])
}

const view = computed(() =>
  buildExternalPublicationsView(rawBindings.value, rawLedgers.value, {
    shownRevision: props.revision,
    isPinnedRoute: props.isPinnedRoute,
    currentRevision: props.isPinnedRoute ? headRevision.value : props.revision,
  }),
)

function bindingLifecycleColor(lifecycle: string): string {
  return lifecycle === 'ACTIVE' ? 'success' : 'warning'
}

function projectionLifecycleColor(lifecycle: string): string {
  if (lifecycle === 'ACTIVE') return 'success'
  if (lifecycle === 'DELETION_PENDING') return 'warning'
  if (lifecycle === 'DELETED') return 'error'
  return 'default'
}

function servingVisibilityColor(visibility: string): string {
  if (visibility === 'CURRENT_ROWS') return 'success'
  if (visibility === 'CURRENT_EMPTY' || visibility === 'CURRENT_TOMBSTONE') return 'info'
  if (visibility === 'UNAVAILABLE') return 'warning'
  return 'default'
}

async function refreshHeadRevision() {
  const signal = headScope.next()
  headFailure.value = null
  if (!props.isPinnedRoute) {
    headRevision.value = props.revision
    return
  }
  try {
    const answer = await clients.documents.getManifest(
      create(GetManifestRequestSchema, { address: props.address, revision: revisionSelector(null) }),
      { signal },
    )
    if (!signal.aborted && answer.manifest !== undefined) {
      headRevision.value = answer.manifest.revision
    }
  } catch (error) {
    if (isOwnCancellation(error, signal)) return
    headRevision.value = null
    // A deleted document has no current revision; that is the one expected
    // absence (RepositoryDocumentView treats NotFound the same way). Any other
    // failure is surfaced instead of being rendered as "no current revision".
    if (ConnectError.from(error).code !== Code.NotFound) {
      headFailure.value = rpcFailure(error)
    }
  }
}

async function loadBindingsAndLedgers() {
  const signal = loadScope.next()
  loading.value = true
  loaded.value = false
  unconfigured.value = false
  bindingsFailure.value = null
  ledgerFailures.value = []
  rawBindings.value = []
  rawLedgers.value = new Map()

  const bindings: ExternalSystemBinding[] = []
  try {
    const seenTokens = new Set<string>()
    let token = ''
    do {
      if (seenTokens.has(token)) {
        throw new Error('ListExternalBindings repeated a page token; binding list is incomplete.')
      }
      seenTokens.add(token)
      const page = await clients.externalPublications.listExternalBindings(
        listExternalBindingsRequest(props.address.accountId, token),
        { signal },
      )
      if (signal.aborted) return
      bindings.push(...page.bindings)
      token = page.nextPageToken
    } while (token !== '')
  } catch (error) {
    if (isOwnCancellation(error, signal)) return
    if (ConnectError.from(error).code === Code.Unimplemented) {
      unconfigured.value = true
      loading.value = false
      return
    }
    bindingsFailure.value = rpcFailure(error)
    loading.value = false
    loaded.value = true
    return
  }

  const ledgers = new Map<string, GetExternalPublicationLedgerResponse>()
  const failures: { bindingId: string; failure: RpcFailure }[] = []
  const pending = [...bindings]
  async function fetchNextLedger(): Promise<void> {
    const binding = pending.shift()
    if (binding === undefined) return
    try {
      const ledger = await clients.externalPublications.getExternalPublicationLedger(
        getExternalPublicationLedgerRequest(props.address, binding.bindingId),
        { signal },
      )
      if (!signal.aborted) {
        ledgers.set(binding.bindingId, ledger)
      }
    } catch (error) {
      if (isOwnCancellation(error, signal)) return
      const code = ConnectError.from(error).code
      if (code === Code.Unimplemented) {
        unconfigured.value = true
      } else if (code !== Code.NotFound) {
        failures.push({ bindingId: binding.bindingId, failure: rpcFailure(error) })
      }
    }
    if (signal.aborted) return
    await fetchNextLedger()
  }
  await Promise.all(
    Array.from({ length: Math.min(LEDGER_FETCH_CONCURRENCY, pending.length) }, () =>
      fetchNextLedger(),
    ),
  )
  if (signal.aborted) return
  failures.sort((a, b) => a.bindingId.localeCompare(b.bindingId))
  // Only a missing ledger confirms absence. A failed read leaves publication state unknown.
  const failedIds = new Set(failures.map(({ bindingId }) => bindingId))
  rawBindings.value = bindings.filter(binding => !failedIds.has(binding.bindingId))
  rawLedgers.value = ledgers
  ledgerFailures.value = failures
  loaded.value = true
  loading.value = false
}

async function reloadAll() {
  loadedAddressKey = addressKey(props.address)
  await Promise.all([loadBindingsAndLedgers(), refreshHeadRevision()])
}

onMounted(() => {
  void reloadAll()
})

watch(
  () => [props.address, props.revision, props.isPinnedRoute] as const,
  ([nextAddr]) => {
    const nextKey = addressKey(nextAddr)
    if (nextKey !== loadedAddressKey) {
      headRevision.value = null
      void reloadAll()
      return
    }
    // Revision navigation normally remounts this tab, because the parent's
    // routeDocumentKey includes the revision. This branch covers a prop update
    // that keeps the same document (for example a replaced address object), where
    // only the head needs re-reading.
    void refreshHeadRevision()
  },
)
</script>

<style scoped>
.sr-only {
  position: absolute;
  inline-size: 1px;
  block-size: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip: rect(0, 0, 0, 0);
  white-space: nowrap;
  border: 0;
}

.ext-table-wrapper {
  overflow: auto;
  max-inline-size: 100%;
  container-type: inline-size;
  border: 1px solid rgba(120, 144, 156, 0.22);
  border-radius: 6px;
}

.ext-projections-table {
  inline-size: 100%;
  border-collapse: separate;
  border-spacing: 0;
  font-size: 0.8125rem;
  --label-2: 'Lifecycle & serving';
  --label-3: 'Source revision';
  --label-4: 'Confirmation';
  --label-5: 'Provider target';
}

.ext-projections-table thead {
  position: sticky;
  inset-block-start: 0;
  z-index: 1;
  background: rgb(var(--v-theme-surface));
}

.ext-projections-table th,
.ext-projections-table td {
  text-align: start;
  vertical-align: top;
  padding: 9px 10px;
  border-block-end: 1px solid rgba(120, 144, 156, 0.16);
}

.ext-projections-table thead th {
  font-size: 0.75rem;
  font-weight: 600;
  color: rgba(var(--v-theme-on-surface), 0.72);
  white-space: nowrap;
}

.ext-projections-table tbody tr:last-child th,
.ext-projections-table tbody tr:last-child td {
  border-block-end: none;
}

.ext-row-header {
  font-weight: 500;
  background: rgb(var(--v-theme-surface));
}

.ext-provider-link {
  color: rgb(var(--v-theme-primary));
  text-decoration: none;
  font-weight: 500;
  white-space: nowrap;
}

.ext-provider-link:hover,
.ext-provider-link:focus-visible {
  text-decoration: underline;
}

.ext-ops-note {
  border-block-start: 1px dashed rgba(120, 144, 156, 0.28);
}

@container (width < 640px) {
  .ext-projections-table,
  .ext-projections-table thead,
  .ext-projections-table tbody,
  .ext-projections-table tr,
  .ext-projections-table th,
  .ext-projections-table td {
    display: block;
  }

  .ext-projections-table thead {
    display: none;
  }

  .ext-projections-table tbody tr {
    border-block-end: 1px solid rgba(120, 144, 156, 0.28);
    padding-block: 4px;
  }

  .ext-projections-table tbody th,
  .ext-projections-table tbody td {
    border-block-end: none;
    padding-block: 6px;
    white-space: normal;
  }

  .ext-projections-table td:nth-child(2)::before {
    content: var(--label-2) ': ';
    font-weight: 600;
    color: rgba(var(--v-theme-on-surface), 0.7);
  }

  .ext-projections-table td:nth-child(3)::before {
    content: var(--label-3) ': ';
    font-weight: 600;
    color: rgba(var(--v-theme-on-surface), 0.7);
  }

  .ext-projections-table td:nth-child(4)::before {
    content: var(--label-4) ': ';
    font-weight: 600;
    color: rgba(var(--v-theme-on-surface), 0.7);
  }

  .ext-projections-table td:nth-child(5)::before {
    content: var(--label-5) ': ';
    font-weight: 600;
    color: rgba(var(--v-theme-on-surface), 0.7);
  }
}
</style>
