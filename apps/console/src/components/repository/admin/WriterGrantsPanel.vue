<template>
  <v-card class="mb-4" data-testid="writer-grants-panel">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-shield-check-outline</v-icon>
      <span id="writer-grants-heading">Writer grants</span>
      <v-chip v-if="grants.length > 0" size="x-small" variant="tonal" class="text-mono" data-testid="grants-count-chip">
        {{ grants.length }}{{ nextPageToken !== '' ? '+' : '' }}
      </v-chip>
      <v-spacer />
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-plus"
        :disabled="accountId.trim() === ''"
        data-testid="toggle-install-grant"
        @click="showInstallForm = !showInstallForm"
      >
        {{ showInstallForm ? 'Hide install form' : 'Install writer grant' }}
      </v-btn>
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-refresh"
        :loading="loading"
        :disabled="accountId.trim() === ''"
        data-testid="grants-refresh"
        @click="reloadFirstPage"
      >
        Refresh
      </v-btn>
    </v-card-title>

    <v-card-text>
      <div v-if="accountId.trim() === ''" class="text-body-2 text-medium-emphasis" data-testid="grants-empty-account">
        Select or enter an account ID above to list, provision, or revoke M2M writer grants.
      </div>

      <template v-else>
        <InstallWriterGrantForm
          v-if="showInstallForm"
          :account-id="accountId"
          :suggested-issuers="suggestedIssuers"
          @installed="onGrantInstalled"
          @cancel="showInstallForm = false"
        />

        <div v-if="statusNotice" role="status" aria-live="polite" class="text-caption text-success mb-2" data-testid="grant-status-notice">
          {{ statusNotice }}
        </div>

        <v-progress-linear v-if="loading && grants.length === 0" indeterminate class="mb-2" />
        <RpcFailureAlert v-if="listFailure" :failure="listFailure" title="Listing writer grants" />

        <div
          v-if="grants.length > 0"
          tabindex="0"
          role="region"
          aria-labelledby="writer-grants-heading"
          class="admin-table-region"
        >
          <table
            class="admin-data-table"
            data-testid="writer-grants-table"
            style="--label-2: 'Account'; --label-3: 'Credential'; --label-4: 'Scope'; --label-5: 'Snapshot'; --label-6: 'Status'; --label-7: 'Actions'"
          >
            <thead>
              <tr>
                <th scope="col">Grant ID</th>
                <th scope="col">Account</th>
                <th scope="col">Credential</th>
                <th scope="col">Scope &amp; mode</th>
                <th scope="col">Snapshot SHA-256</th>
                <th scope="col">Status</th>
                <th scope="col">Actions</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in grants" :key="row.grantId" :data-testid="`grant-row-${row.grantId}`">
                <th scope="row" class="text-mono">{{ row.grantId }}</th>
                <td class="text-mono admin-cell-nowrap">{{ row.accountId }}</td>
                <td>
                  <div class="text-mono admin-cell-nowrap">{{ row.issuer }}</div>
                  <div class="text-caption text-mono text-medium-emphasis admin-cell-nowrap">{{ row.credentialId }}</div>
                </td>
                <td>
                  <div class="text-mono admin-cell-nowrap">{{ row.scopeTarget }}</div>
                  <div class="text-caption text-medium-emphasis">
                    {{ row.scopeDetail }} · {{ row.writeModeLabel }}
                    <span v-if="row.opaqueTypeUrls.length > 0">
                      · {{ row.opaqueTypeUrls.length }} opaque type{{ row.opaqueTypeUrls.length === 1 ? '' : 's' }}
                    </span>
                  </div>
                </td>
                <td class="text-mono admin-cell-nowrap" :title="row.snapshotSha256">{{ row.shortSnapshotSha256 }}</td>
                <td class="admin-cell-nowrap">
                  <v-chip
                    size="x-small"
                    variant="tonal"
                    :color="row.revoked ? 'error' : 'success'"
                    :prepend-icon="row.revoked ? 'mdi-cancel' : 'mdi-check-circle-outline'"
                    :data-testid="`grant-status-${row.grantId}`"
                  >
                    {{ row.statusLabel }}
                  </v-chip>
                </td>
                <td class="admin-cell-nowrap">
                  <v-btn
                    v-if="!row.revoked"
                    type="button"
                    size="x-small"
                    color="error"
                    variant="tonal"
                    :data-testid="`revoke-grant-${row.grantId}`"
                    @click="openRevokeDialog(row)"
                  >
                    Revoke
                  </v-btn>
                  <span v-else class="text-caption text-medium-emphasis">Permanent</span>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else-if="!loading && !listFailure" class="text-body-2 text-medium-emphasis" data-testid="grants-empty">
          No writer grants are recorded for account <span class="text-mono">{{ accountId }}</span>.
        </div>

        <div v-if="nextPageToken !== ''" class="mt-3">
          <v-btn
            type="button"
            size="small"
            variant="tonal"
            :loading="loadingMore"
            data-testid="grants-load-more"
            @click="loadMore"
          >
            Load more grants
          </v-btn>
        </div>
      </template>
    </v-card-text>

    <v-dialog :model-value="revokeTarget !== null" max-width="520" persistent @update:model-value="closeRevokeDialog">
      <v-card v-if="revokeTarget" data-testid="revoke-grant-dialog">
        <v-card-title class="text-subtitle-1">Revoke writer grant?</v-card-title>
        <v-card-text>
          <p class="text-body-2 mb-2">
            Permanently revoke grant <span class="text-mono">{{ revokeTarget.grantId }}</span> in account
            <span class="text-mono">{{ revokeTarget.accountId }}</span>?
          </p>
          <p class="text-caption text-medium-emphasis mb-0">
            Historical revision evidence referencing this grant remains intact, but no further saves will be admitted
            under it. Scope changes always require installing a new grant ID.
          </p>
          <RpcFailureAlert v-if="revokeFailure" :failure="revokeFailure" title="Revoking writer grant" class="mt-3" />
        </v-card-text>
        <v-card-actions>
          <v-spacer />
          <v-btn type="button" variant="text" autofocus :disabled="revoking" data-testid="revoke-grant-cancel" @click="closeRevokeDialog">
            Cancel
          </v-btn>
          <v-btn type="button" color="error" variant="flat" :loading="revoking" data-testid="revoke-grant-confirm" @click="confirmRevoke">
            Revoke grant
          </v-btn>
        </v-card-actions>
      </v-card>
    </v-dialog>
  </v-card>
</template>

<script setup lang="ts">
import './adminTables.css'
import { computed, ref, watch } from 'vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import InstallWriterGrantForm from './InstallWriterGrantForm.vue'
import {
  AdminInputError,
  buildListWriterGrantsRequest,
  buildRevokeWriterGrantRequest,
  describeWriterGrant,
  sanitizeRpcFailure,
  type WriterGrantRow,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = withDefaults(defineProps<{ accountId: string; suggestedIssuers?: string[] }>(), {
  suggestedIssuers: () => [],
})

const clients = useRepositoryClients()
const listScope = useCallScope()
const mutateScope = useCallScope()
const grants = ref<WriterGrantRow[]>([])
const nextPageToken = ref('')
const loading = ref(false)
const loadingMore = ref(false)
const listFailure = ref<RpcFailure | null>(null)
const showInstallForm = ref(false)
const statusNotice = ref<string | null>(null)

const revokeTarget = ref<WriterGrantRow | null>(null)
const revoking = ref(false)
const revokeFailure = ref<RpcFailure | null>(null)

const suggestedIssuers = computed(() => props.suggestedIssuers)

function mergeGrantRow(updated: WriterGrantRow) {
  const existingIndex = grants.value.findIndex((item) => item.grantId === updated.grantId)
  if (existingIndex >= 0) {
    const copy = [...grants.value]
    copy[existingIndex] = updated
    grants.value = copy
    return
  }
  const copy = [...grants.value, updated]
  copy.sort((a, b) => (a.grantId < b.grantId ? -1 : a.grantId > b.grantId ? 1 : 0))
  grants.value = copy
}

function onGrantInstalled(installed: WriterGrantRow) {
  mergeGrantRow(installed)
  statusNotice.value = `Installed writer grant ${installed.grantId}.`
  showInstallForm.value = false
}

async function fetchPage(pageToken: string, append: boolean) {
  listFailure.value = null
  if (props.accountId.trim() === '') {
    grants.value = []
    nextPageToken.value = ''
    return
  }
  let request
  try {
    request = buildListWriterGrantsRequest(props.accountId, pageToken)
  } catch (error) {
    if (error instanceof AdminInputError) {
      listFailure.value = { code: 'CONSOLE', codeNumber: null, message: error.message }
      return
    }
    throw error
  }
  const signal = listScope.next()
  if (append) loadingMore.value = true
  else loading.value = true
  try {
    const response = await clients.admin.listWriterGrants(request, { signal })
    if (signal.aborted) return
    const rows = response.grants.map(describeWriterGrant)
    if (append) {
      const seen = new Set(grants.value.map((r) => r.grantId))
      grants.value = [...grants.value, ...rows.filter((r) => !seen.has(r.grantId))]
    } else {
      grants.value = rows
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
  statusNotice.value = null
  void fetchPage('', false)
}

function loadMore() {
  if (nextPageToken.value !== '' && !loadingMore.value) {
    void fetchPage(nextPageToken.value, true)
  }
}

function openRevokeDialog(row: WriterGrantRow) {
  revokeFailure.value = null
  revokeTarget.value = row
}

function closeRevokeDialog() {
  if (!revoking.value) {
    revokeTarget.value = null
    revokeFailure.value = null
  }
}

async function confirmRevoke() {
  const target = revokeTarget.value
  if (target === null) return
  revokeFailure.value = null
  const request = buildRevokeWriterGrantRequest(target.accountId, target.grantId)
  const signal = mutateScope.next()
  revoking.value = true
  try {
    const response = await clients.admin.revokeWriterGrant(request, { signal })
    if (signal.aborted) return
    if (response.grant) {
      const updated = describeWriterGrant(response.grant)
      mergeGrantRow(updated)
      statusNotice.value = `Revoked writer grant ${updated.grantId}.`
    }
    revokeTarget.value = null
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      revokeFailure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) revoking.value = false
  }
}

watch(
  () => props.accountId,
  () => {
    grants.value = []
    nextPageToken.value = ''
    statusNotice.value = null
    void fetchPage('', false)
  },
  { immediate: true },
)
</script>
