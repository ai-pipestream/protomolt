<template>
  <v-card class="mb-4" data-testid="recent-outcomes-panel">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-clipboard-pulse-outline</v-icon>
      <span id="recent-outcomes-heading">Recent operation outcomes &amp; rejections</span>
      <v-chip
        v-if="outcomes.length > 0"
        size="x-small"
        variant="tonal"
        class="text-mono"
        data-testid="outcomes-count-chip"
      >
        {{ outcomes.length }}{{ nextPageToken !== '' ? '+' : '' }}
      </v-chip>
      <v-spacer />
      <div role="search" aria-label="Filter operation outcomes by status" class="d-flex align-center flex-wrap ga-1">
        <v-btn
          v-for="choice in filterChoices"
          :key="choice.value"
          type="button"
          size="x-small"
          :variant="filter === choice.value ? 'flat' : 'tonal'"
          :color="filter === choice.value ? choice.color : undefined"
          :aria-pressed="filter === choice.value ? 'true' : 'false'"
          :disabled="accountId.trim() === ''"
          :data-testid="`outcomes-filter-${choice.value}`"
          @click="chooseFilter(choice.value)"
        >
          {{ choice.label }}
        </v-btn>
      </div>
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-refresh"
        :loading="loading"
        :disabled="accountId.trim() === ''"
        data-testid="outcomes-refresh"
        @click="reloadFirstPage"
      >
        Refresh
      </v-btn>
    </v-card-title>

    <v-card-text>
      <div v-if="accountId.trim() === ''" class="text-body-2 text-medium-emphasis" data-testid="outcomes-empty-account">
        Select or enter an account ID above to inspect recent committed saves and recorded rejections.
      </div>

      <template v-else>
        <v-progress-linear v-if="loading && outcomes.length === 0" indeterminate class="mb-2" />
        <RpcFailureAlert v-if="listFailure" :failure="listFailure" title="Listing recent operation outcomes" />

        <div
          v-if="outcomes.length > 0"
          tabindex="0"
          role="region"
          aria-labelledby="recent-outcomes-heading"
          class="admin-table-region"
        >
          <table
            class="admin-data-table"
            data-testid="recent-outcomes-table"
            style="--label-2: 'Outcome'; --label-3: 'Target'; --label-4: 'Recorded at'; --label-5: 'Inspect'"
          >
            <thead>
              <tr>
                <th scope="col">Operation ID</th>
                <th scope="col">Outcome &amp; detail</th>
                <th scope="col">Target document &amp; mode</th>
                <th scope="col">Recorded at</th>
                <th scope="col">Inspect</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="row in outcomes"
                :key="row.operationId"
                :data-testid="`outcome-row-${row.operationId}`"
              >
                <th scope="row" class="text-mono">{{ row.operationId }}</th>
                <td>
                  <div class="d-flex align-center flex-wrap ga-1">
                    <v-chip
                      size="x-small"
                      variant="tonal"
                      :color="statusColor(row.statusKind)"
                      :prepend-icon="statusIcon(row.statusKind)"
                      :data-testid="`outcome-status-${row.operationId}`"
                    >
                      {{ row.statusLabel }}
                    </v-chip>
                    <v-chip
                      v-if="row.rejectionReason"
                      size="x-small"
                      variant="flat"
                      color="error"
                      class="text-mono"
                      :data-testid="`outcome-reason-${row.operationId}`"
                    >
                      {{ row.rejectionReason }}
                    </v-chip>
                    <v-chip v-if="row.violationCount > 0" size="x-small" variant="tonal" color="warning">
                      {{ row.violationCount }} violation{{ row.violationCount === 1 ? '' : 's' }}
                    </v-chip>
                  </div>
                  <div class="text-caption text-medium-emphasis mt-1">{{ row.summaryText }}</div>
                </td>
                <td>
                  <div v-if="row.targetAddressLabel" class="text-mono admin-cell-nowrap">
                    {{ row.targetAddressLabel }}
                  </div>
                  <div v-else class="text-caption text-medium-emphasis">No target recorded</div>
                  <div v-if="row.targetModeLabel" class="text-caption text-medium-emphasis">
                    {{ row.targetModeLabel }} · intent <span class="text-mono" :title="row.intentSha256">{{ row.shortIntentSha256 }}</span>
                  </div>
                </td>
                <td class="text-mono admin-cell-nowrap">{{ row.recordedAt ?? 'Unknown' }}</td>
                <td class="admin-cell-nowrap">
                  <div class="d-flex align-center ga-1">
                    <v-btn
                      type="button"
                      size="x-small"
                      :color="selectedOperationId === row.operationId ? 'primary' : undefined"
                      :variant="selectedOperationId === row.operationId ? 'flat' : 'tonal'"
                      prepend-icon="mdi-clipboard-search-outline"
                      :data-testid="`inspect-outcome-${row.operationId}`"
                      @click="inspectRow(row.operationId)"
                    >
                      Inspect
                    </v-btn>
                    <v-btn
                      v-if="row.documentRoute"
                      size="x-small"
                      variant="text"
                      :to="row.documentRoute"
                      :data-testid="`open-outcome-doc-${row.operationId}`"
                    >
                      Revision
                    </v-btn>
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else-if="!loading && !listFailure" class="text-body-2 text-medium-emphasis" data-testid="outcomes-empty">
          No recorded operation outcomes matched filter <span class="text-mono">{{ filter }}</span> in account
          <span class="text-mono">{{ accountId }}</span>.
        </div>

        <div v-if="nextPageToken !== ''" class="mt-3">
          <v-btn
            type="button"
            size="small"
            variant="tonal"
            :loading="loadingMore"
            data-testid="outcomes-load-more"
            @click="loadMore"
          >
            Load more outcomes
          </v-btn>
        </div>

        <div class="mt-4" data-testid="admin-outcome-drilldown">
          <OperationOutcomeInspector
            :key="`${accountId}:${inspectorNonce}`"
            :account-id="accountId"
            :initial-operation-id="selectedOperationId"
          />
        </div>
      </template>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import './adminTables.css'
import { ref, watch } from 'vue'
import OperationOutcomeInspector from '@/components/repository/OperationOutcomeInspector.vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import {
  AdminInputError,
  buildListRecentOutcomesRequest,
  describeListedOutcome,
  sanitizeRpcFailure,
  type OutcomeStatusFilterChoice,
  type RecentOutcomeRow,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{
  accountId: string
  filter: OutcomeStatusFilterChoice
  selectedOperationId: string
}>()
const emit = defineEmits<{
  'update:filter': [filter: OutcomeStatusFilterChoice]
  selectOperation: [operationId: string]
}>()

const filterChoices: { value: OutcomeStatusFilterChoice; label: string; color: string }[] = [
  { value: 'ALL', label: 'All', color: 'primary' },
  { value: 'REJECTED', label: 'Rejected', color: 'error' },
  { value: 'SUCCEEDED', label: 'Succeeded', color: 'success' },
]

const clients = useRepositoryClients()
const scope = useCallScope()
const outcomes = ref<RecentOutcomeRow[]>([])
const nextPageToken = ref('')
const loading = ref(false)
const loadingMore = ref(false)
const listFailure = ref<RpcFailure | null>(null)
const inspectorNonce = ref(0)

function statusColor(kind: RecentOutcomeRow['statusKind']): string {
  if (kind === 'rejected') return 'error'
  if (kind === 'unchanged') return 'info'
  return 'success'
}

function statusIcon(kind: RecentOutcomeRow['statusKind']): string {
  if (kind === 'rejected') return 'mdi-alert-circle-outline'
  if (kind === 'unchanged') return 'mdi-equal-box'
  return 'mdi-check-circle-outline'
}

function chooseFilter(choice: OutcomeStatusFilterChoice) {
  if (choice !== props.filter) {
    emit('update:filter', choice)
  }
}

function inspectRow(operationId: string) {
  if (operationId === props.selectedOperationId) {
    inspectorNonce.value += 1
  }
  emit('selectOperation', operationId)
}

async function fetchPage(pageToken: string, append: boolean) {
  listFailure.value = null
  if (props.accountId.trim() === '') {
    outcomes.value = []
    nextPageToken.value = ''
    return
  }
  let request
  try {
    request = buildListRecentOutcomesRequest(props.accountId, props.filter, pageToken)
  } catch (error) {
    if (error instanceof AdminInputError) {
      listFailure.value = { code: 'CONSOLE', codeNumber: null, message: error.message }
      return
    }
    throw error
  }
  const signal = scope.next()
  if (append) loadingMore.value = true
  else loading.value = true
  try {
    const response = await clients.admin.listRecentOperationOutcomes(request, { signal })
    if (signal.aborted) return
    const rows = response.outcomes.map(describeListedOutcome)
    if (append) {
      const seen = new Set(outcomes.value.map((r) => r.operationId))
      outcomes.value = [...outcomes.value, ...rows.filter((r) => !seen.has(r.operationId))]
    } else {
      outcomes.value = rows
    }
    nextPageToken.value = response.nextPageToken
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      listFailure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) {
      loading.value = false
      loadingMore.value = false
    }
  }
}

function reloadFirstPage() {
  void fetchPage('', false)
}

function loadMore() {
  if (nextPageToken.value !== '' && !loadingMore.value) {
    void fetchPage(nextPageToken.value, true)
  }
}

watch(
  () => [props.accountId, props.filter] as const,
  () => {
    outcomes.value = []
    nextPageToken.value = ''
    void fetchPage('', false)
  },
  { immediate: true },
)
</script>
