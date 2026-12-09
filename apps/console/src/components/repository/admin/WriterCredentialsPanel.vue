<template>
  <v-card class="mb-4" data-testid="writer-credentials-panel">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-key-chain-variant</v-icon>
      <span id="writer-credentials-heading">Registered M2M writer credentials</span>
      <v-chip
        v-if="credentials.length > 0"
        size="x-small"
        variant="tonal"
        class="text-mono"
        data-testid="credentials-count-chip"
      >
        {{ credentials.length }}{{ nextPageToken !== '' ? '+' : '' }}
      </v-chip>
      <v-spacer />
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-plus"
        data-testid="toggle-register-credential"
        @click="showRegisterForm = !showRegisterForm"
      >
        {{ showRegisterForm ? 'Hide register form' : 'Register credential' }}
      </v-btn>
      <v-btn
        type="button"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-refresh"
        :loading="loading"
        :disabled="issuer.trim() === ''"
        data-testid="credentials-refresh"
        @click="reloadFirstPage"
      >
        Refresh
      </v-btn>
    </v-card-title>

    <v-card-text>
      <div role="search" aria-label="Select credential issuer namespace" class="mb-3">
        <form class="d-flex align-start flex-wrap ga-2" novalidate @submit.prevent="submitIssuerSearch">
          <div class="flex-grow-1" style="min-width: 240px">
            <v-text-field
              v-model="issuerDraft"
              name="credential_issuer_query"
              label="Credential issuer namespace"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="none"
              spellcheck="false"
              data-testid="credential-issuer-input"
            />
          </div>
          <v-btn type="submit" size="small" color="primary" :loading="loading" data-testid="credentials-load">
            Load issuer
          </v-btn>
        </form>
        <div v-if="suggestedIssuers.length > 0" class="d-flex align-center flex-wrap ga-1 mt-2">
          <span class="text-caption text-medium-emphasis mr-1">Session admin issuers:</span>
          <v-chip
            v-for="candidate in suggestedIssuers"
            :key="candidate"
            size="x-small"
            :color="candidate === issuer ? 'primary' : undefined"
            variant="tonal"
            class="text-mono"
            :data-testid="`cred-pick-issuer-${candidate}`"
            @click="selectSuggestedIssuer(candidate)"
          >
            {{ candidate }}
          </v-chip>
        </div>
      </div>
      <v-alert v-if="issuerError" type="warning" variant="tonal" density="compact" class="mb-3" data-testid="credentials-issuer-error">
        {{ issuerError }}
      </v-alert>
      <RegisterWriterCredentialForm
        v-if="showRegisterForm"
        :default-issuer="issuer || suggestedIssuers[0] || ''"
        @registered="onCredentialRegistered"
        @cancel="showRegisterForm = false"
      />
      <div v-if="statusNotice" role="status" aria-live="polite" class="text-caption text-success mb-2" data-testid="credential-status-notice">
        {{ statusNotice }}
      </div>
      <div v-if="issuer.trim() === ''" class="text-body-2 text-medium-emphasis" data-testid="credentials-empty-issuer">
        Enter or select a credential issuer namespace above to inspect and manage its M2M writer credentials.
      </div>
      <template v-else>
        <v-progress-linear v-if="loading && credentials.length === 0" indeterminate class="mb-2" />
        <RpcFailureAlert v-if="listFailure" :failure="listFailure" title="Listing writer credentials" />
        <div v-if="isAuthorizationRefusal(listFailure)" class="text-caption text-medium-emphasis mb-2" data-testid="credentials-authz-note">
          Managing credentials under issuer <span class="text-mono">{{ issuer }}</span> requires that issuer in
          <span class="text-mono">admin_credential_issuers</span> or process authority.
        </div>

        <div
          v-if="credentials.length > 0"
          tabindex="0"
          role="region"
          aria-labelledby="writer-credentials-heading"
          class="admin-table-region"
        >
          <table
            class="admin-data-table"
            data-testid="writer-credentials-table"
            style="--label-2: 'Issuer'; --label-3: 'Principal'; --label-4: 'Generation'; --label-5: 'Status'; --label-6: 'Actions'"
          >
            <thead>
              <tr>
                <th scope="col">Credential UUID</th>
                <th scope="col">Issuer</th>
                <th scope="col">Principal</th>
                <th scope="col">Generation</th>
                <th scope="col">Status</th>
                <th scope="col">Actions</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in credentials" :key="`${row.issuer}/${row.credentialId}`" :data-testid="`credential-row-${row.credentialId}`">
                <th scope="row" class="text-mono">{{ row.credentialId }}</th>
                <td class="text-mono admin-cell-nowrap">{{ row.issuer }}</td>
                <td class="text-mono admin-cell-nowrap">{{ row.principal }}</td>
                <td class="admin-cell-nowrap">
                  <v-chip size="x-small" variant="tonal" class="text-mono" :data-testid="`credential-generation-${row.credentialId}`">
                    gen {{ row.generation }}
                  </v-chip>
                </td>
                <td class="admin-cell-nowrap">
                  <v-chip
                    size="x-small"
                    variant="tonal"
                    :color="row.revoked ? 'error' : 'success'"
                    :prepend-icon="row.revoked ? 'mdi-cancel' : 'mdi-check-circle-outline'"
                    :data-testid="`credential-status-${row.credentialId}`"
                  >
                    {{ row.statusLabel }}
                  </v-chip>
                </td>
                <td class="admin-cell-nowrap">
                  <div v-if="!row.revoked" class="d-flex align-center ga-1">
                    <v-btn
                      type="button"
                      size="x-small"
                      variant="tonal"
                      color="primary"
                      :data-testid="`rotate-credential-${row.credentialId}`"
                      @click="openActionDialog('rotate', row)"
                    >
                      Rotate
                    </v-btn>
                    <v-btn
                      type="button"
                      size="x-small"
                      variant="tonal"
                      color="error"
                      :data-testid="`revoke-credential-${row.credentialId}`"
                      @click="openActionDialog('revoke', row)"
                    >
                      Revoke
                    </v-btn>
                  </div>
                  <span v-else class="text-caption text-medium-emphasis">Revoked at gen {{ row.generation }}</span>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else-if="!loading && !listFailure" class="text-body-2 text-medium-emphasis" data-testid="credentials-empty">
          No writer credentials are registered under issuer <span class="text-mono">{{ issuer }}</span>.
        </div>

        <div v-if="nextPageToken !== ''" class="mt-3">
          <v-btn
            type="button"
            size="small"
            variant="tonal"
            :loading="loadingMore"
            data-testid="credentials-load-more"
            @click="loadMore"
          >
            Load more credentials
          </v-btn>
        </div>
      </template>
    </v-card-text>

    <v-dialog :model-value="pendingAction !== null" max-width="520" persistent @update:model-value="closeActionDialog">
      <v-card v-if="pendingAction" data-testid="credential-action-dialog">
        <v-card-title class="text-subtitle-1">
          {{ pendingAction.kind === 'rotate' ? 'Rotate writer credential?' : 'Revoke writer credential?' }}
        </v-card-title>
        <v-card-text>
          <p v-if="pendingAction.kind === 'rotate'" class="text-body-2 mb-2">
            Advance credential <span class="text-mono">{{ pendingAction.row.credentialId }}</span> (principal
            <span class="text-mono">{{ pendingAction.row.principal }}</span>) in issuer
            <span class="text-mono">{{ pendingAction.row.issuer }}</span> past generation
            <span class="text-mono">{{ pendingAction.row.generation }}</span>?
          </p>
          <p v-else class="text-body-2 mb-2">
            Permanently revoke credential <span class="text-mono">{{ pendingAction.row.credentialId }}</span> (principal
            <span class="text-mono">{{ pendingAction.row.principal }}</span>) at generation
            <span class="text-mono">{{ pendingAction.row.generation }}</span>?
          </p>
          <p class="text-caption text-medium-emphasis mb-0">
            {{
              pendingAction.kind === 'rotate'
                ? 'Bound writer grants remain active across rotation because grants do not pin a generation, while tokens bound to older generations stop authenticating.'
                : 'Revocation is permanent for this credential UUID; any future access requires registering a new credential UUID.'
            }}
          </p>
          <RpcFailureAlert
            v-if="actionFailure"
            :failure="actionFailure"
            :title="pendingAction.kind === 'rotate' ? 'Rotating writer credential' : 'Revoking writer credential'"
            class="mt-3"
          />
        </v-card-text>
        <v-card-actions>
          <v-spacer />
          <v-btn type="button" variant="text" autofocus :disabled="acting" data-testid="credential-action-cancel" @click="closeActionDialog">
            Cancel
          </v-btn>
          <v-btn
            type="button"
            :color="pendingAction.kind === 'rotate' ? 'primary' : 'error'"
            variant="flat"
            :loading="acting"
            data-testid="credential-action-confirm"
            @click="confirmAction"
          >
            {{ pendingAction.kind === 'rotate' ? 'Rotate generation' : 'Revoke credential' }}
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
import RegisterWriterCredentialForm from './RegisterWriterCredentialForm.vue'
import {
  AdminInputError,
  MAX_ADMIN_ISSUER_LENGTH,
  buildListWriterCredentialsRequest,
  buildRevokeWriterCredentialRequest,
  buildRotateWriterCredentialRequest,
  describeWriterCredential,
  isAuthorizationRefusal,
  requireCleanAdminField,
  sanitizeRpcFailure,
  type WriterCredentialRow,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = withDefaults(defineProps<{ issuer: string; suggestedIssuers?: string[] }>(), {
  suggestedIssuers: () => [],
})
const emit = defineEmits<{ 'update:issuer': [issuer: string] }>()

const clients = useRepositoryClients()
const listScope = useCallScope()
const mutateScope = useCallScope()

const issuerDraft = ref(props.issuer)
const issuerError = ref<string | null>(null)
const credentials = ref<WriterCredentialRow[]>([])
const nextPageToken = ref('')
const loading = ref(false)
const loadingMore = ref(false)
const listFailure = ref<RpcFailure | null>(null)
const statusNotice = ref<string | null>(null)
const showRegisterForm = ref(false)

const pendingAction = ref<{ kind: 'rotate' | 'revoke'; row: WriterCredentialRow } | null>(null)
const acting = ref(false)
const actionFailure = ref<RpcFailure | null>(null)

const suggestedIssuers = computed(() => props.suggestedIssuers)

function selectSuggestedIssuer(candidate: string) {
  issuerDraft.value = candidate
  issuerError.value = null
  if (candidate === props.issuer) reloadFirstPage()
  else emit('update:issuer', candidate)
}

function submitIssuerSearch() {
  issuerError.value = null
  try {
    const clean = requireCleanAdminField(issuerDraft.value, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH)
    issuerDraft.value = clean
    if (clean === props.issuer) reloadFirstPage()
    else emit('update:issuer', clean)
  } catch (error) {
    if (error instanceof AdminInputError) issuerError.value = error.message
    else throw error
  }
}

function upsertCredentialRow(updated: WriterCredentialRow) {
  const index = credentials.value.findIndex(
    (item) => item.issuer === updated.issuer && item.credentialId === updated.credentialId,
  )
  if (index >= 0) {
    const copy = [...credentials.value]
    copy[index] = updated
    credentials.value = copy
    return
  }
  if (updated.issuer === props.issuer) {
    credentials.value = [...credentials.value, updated]
  }
}

function onCredentialRegistered(registered: WriterCredentialRow) {
  statusNotice.value = `Registered credential ${registered.credentialId} at generation ${registered.generation}.`
  showRegisterForm.value = false
  if (props.issuer === registered.issuer) {
    upsertCredentialRow(registered)
  } else {
    emit('update:issuer', registered.issuer)
  }
}

async function fetchPage(pageToken: string, append: boolean) {
  listFailure.value = null
  if (props.issuer.trim() === '') {
    credentials.value = []
    nextPageToken.value = ''
    return
  }
  let request
  try {
    request = buildListWriterCredentialsRequest(props.issuer, pageToken)
  } catch (error) {
    if (error instanceof AdminInputError) {
      issuerError.value = error.message
      return
    }
    throw error
  }
  const signal = listScope.next()
  if (append) loadingMore.value = true
  else loading.value = true
  try {
    const response = await clients.admin.listWriterCredentials(request, { signal })
    if (signal.aborted) return
    const rows = response.credentials.map(describeWriterCredential)
    if (append) {
      const seen = new Set(credentials.value.map((r) => r.credentialId))
      credentials.value = [...credentials.value, ...rows.filter((r) => !seen.has(r.credentialId))]
    } else {
      credentials.value = rows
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

function openActionDialog(kind: 'rotate' | 'revoke', row: WriterCredentialRow) {
  actionFailure.value = null
  pendingAction.value = { kind, row }
}

function closeActionDialog() {
  if (!acting.value) {
    pendingAction.value = null
    actionFailure.value = null
  }
}

async function confirmAction() {
  const current = pendingAction.value
  if (current === null) return
  actionFailure.value = null
  const signal = mutateScope.next()
  acting.value = true
  try {
    if (current.kind === 'rotate') {
      const response = await clients.admin.rotateWriterCredential(
        buildRotateWriterCredentialRequest(current.row.issuer, current.row.credentialId),
        { signal },
      )
      if (signal.aborted) return
      if (response.credential) {
        const updated = describeWriterCredential(response.credential)
        upsertCredentialRow(updated)
        statusNotice.value = `Rotated credential ${updated.credentialId} to generation ${updated.generation}.`
      }
    } else {
      const response = await clients.admin.revokeWriterCredential(
        buildRevokeWriterCredentialRequest(current.row.issuer, current.row.credentialId),
        { signal },
      )
      if (signal.aborted) return
      if (response.credential) {
        const updated = describeWriterCredential(response.credential)
        upsertCredentialRow(updated)
        statusNotice.value = `Revoked credential ${updated.credentialId} at generation ${updated.generation}.`
      }
    }
    pendingAction.value = null
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      actionFailure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) acting.value = false
  }
}

watch(
  () => props.issuer,
  (next) => {
    issuerDraft.value = next
    credentials.value = []
    nextPageToken.value = ''
    statusNotice.value = null
    void fetchPage('', false)
  },
  { immediate: true },
)
</script>
