<template>
  <v-card class="mb-4" data-testid="outbox-health-card">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-tray-full</v-icon>
      <span id="outbox-health-heading">Outbox relay health</span>
      <v-chip
        v-if="summary"
        size="x-small"
        variant="tonal"
        :color="severityColor(summary.severity)"
        :prepend-icon="severityIcon(summary.severity)"
        data-testid="outbox-status-chip"
      >
        {{ severityLabel(summary.severity) }}
      </v-chip>
      <v-spacer />
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-refresh"
        :loading="loading"
        :disabled="accountId.trim() === ''"
        data-testid="outbox-refresh"
        @click="refresh"
      >
        Refresh
      </v-btn>
    </v-card-title>
    <v-card-text>
      <div v-if="accountId.trim() === ''" class="text-body-2 text-medium-emphasis" data-testid="outbox-empty-account">
        Select or enter an account ID above to inspect pending outbox events and relay lag.
      </div>
      <template v-else>
        <v-progress-linear v-if="loading && !summary" indeterminate class="mb-2" />
        <v-alert v-if="inputError" type="warning" variant="tonal" density="compact" class="mb-2" data-testid="outbox-input-error">
          {{ inputError }}
        </v-alert>
        <RpcFailureAlert v-if="failure" :failure="failure" title="Reading outbox health" />
        <div v-if="isAuthorizationRefusal(failure)" class="text-caption text-medium-emphasis mb-2" data-testid="outbox-authz-note">
          Outbox health requires explicit administrative authority over account
          <span class="text-mono">{{ accountId }}</span>.
        </div>

        <v-row v-if="summary" density="compact" data-testid="outbox-metrics">
          <v-col cols="12" sm="6" md="3">
            <div class="pa-3 rounded border h-100">
              <div class="text-caption text-medium-emphasis">Pending events</div>
              <div class="text-h6 text-mono mt-1" data-testid="outbox-pending-count">{{ summary.pendingCount }}</div>
            </div>
          </v-col>
          <v-col cols="12" sm="6" md="3">
            <div class="pa-3 rounded border h-100">
              <div class="text-caption text-medium-emphasis">Relay lag</div>
              <div class="text-h6 text-mono mt-1" data-testid="outbox-relay-lag">{{ summary.relayLagLabel }}</div>
            </div>
          </v-col>
          <v-col cols="12" sm="6" md="3">
            <div class="pa-3 rounded border h-100">
              <div class="text-caption text-medium-emphasis">Oldest pending event</div>
              <div class="text-body-2 text-mono mt-2" data-testid="outbox-oldest-pending">
                {{ summary.oldestPendingAt ?? 'None pending' }}
              </div>
            </div>
          </v-col>
          <v-col cols="12" sm="6" md="3">
            <div class="pa-3 rounded border h-100">
              <div class="text-caption text-medium-emphasis">Observed at</div>
              <div class="text-body-2 text-mono mt-2" data-testid="outbox-observed-at">
                {{ summary.observedAt ?? 'Not reported' }}
              </div>
            </div>
          </v-col>
        </v-row>
      </template>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { ref, shallowRef, watch } from 'vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import {
  AdminInputError,
  buildGetOutboxSummaryRequest,
  describeOutboxSummary,
  isAuthorizationRefusal,
  sanitizeRpcFailure,
  type OutboxHealthView,
  type OutboxSeverity,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{ accountId: string }>()

const clients = useRepositoryClients()
const scope = useCallScope()
const loading = ref(false)
const inputError = ref<string | null>(null)
const failure = ref<RpcFailure | null>(null)
const summary = shallowRef<OutboxHealthView | null>(null)

function severityColor(severity: OutboxSeverity): string {
  if (severity === 'healthy') return 'success'
  if (severity === 'lagging') return 'warning'
  return 'info'
}

function severityIcon(severity: OutboxSeverity): string {
  if (severity === 'healthy') return 'mdi-check-circle-outline'
  if (severity === 'lagging') return 'mdi-alert-outline'
  return 'mdi-clock-outline'
}

function severityLabel(severity: OutboxSeverity): string {
  if (severity === 'healthy') return 'Relay caught up'
  if (severity === 'lagging') return 'Relay lagging'
  return 'Events queued'
}

async function refresh() {
  inputError.value = null
  failure.value = null
  if (props.accountId.trim() === '') {
    summary.value = null
    return
  }
  let request
  try {
    request = buildGetOutboxSummaryRequest(props.accountId)
  } catch (error) {
    if (error instanceof AdminInputError) {
      inputError.value = error.message
      summary.value = null
      return
    }
    throw error
  }
  const signal = scope.next()
  loading.value = true
  try {
    const response = await clients.admin.getOutboxSummary(request, { signal })
    if (signal.aborted) return
    summary.value = describeOutboxSummary(response)
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      summary.value = null
      failure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) loading.value = false
  }
}

watch(
  () => props.accountId,
  () => {
    summary.value = null
    void refresh()
  },
  { immediate: true },
)
</script>
