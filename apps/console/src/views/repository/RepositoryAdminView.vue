<template>
  <div data-testid="repository-admin-view">
    <v-card class="mb-4">
      <v-card-title class="text-subtitle-1 d-flex align-center flex-wrap ga-2">
        <v-btn icon="mdi-arrow-left" size="small" variant="text" :to="{ name: 'repository' }" aria-label="All accounts" />
        <v-icon size="small">mdi-shield-key-outline</v-icon>
        <span>Repository administration</span>
        <span v-if="activeAccountId" class="text-mono text-body-2 text-medium-emphasis">· {{ activeAccountId }}</span>
        <v-spacer />
        <v-btn
          v-if="activeAccountId"
          size="small"
          variant="tonal"
          prepend-icon="mdi-domain"
          data-testid="admin-open-account-docs"
          :to="{ name: 'repository-account', params: { accountId: activeAccountId } }"
        >
          Account documents
        </v-btn>
        <v-btn
          size="small"
          variant="tonal"
          prepend-icon="mdi-magnify"
          :to="{ name: 'repository-lookup', query: activeAccountId ? { account: activeAccountId } : {} }"
        >
          Look up
        </v-btn>
      </v-card-title>
      <v-card-text class="text-body-2 text-medium-emphasis pt-0">
        Manage M2M writer grants and registered writer credential authorities, inspect recent operation outcomes and
        rejections, and monitor per-account event outbox relay lag over <span class="text-mono">RepositoryAdminService</span>.
      </v-card-text>
    </v-card>

    <v-card class="mb-4" data-testid="admin-scope-card">
      <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
        <v-icon size="small">mdi-account-lock-outline</v-icon>
        <span>Administrative session &amp; target account</span>
      </v-card-title>
      <v-card-text>
        <v-progress-linear v-if="sessionLoading" indeterminate class="mb-2" />
        <RpcFailureAlert v-if="sessionFailure" :failure="sessionFailure" title="Reading console session" />

        <div v-if="authority.state === 'authorized'" class="mb-3" data-testid="admin-session-authorized">
          <div class="text-caption text-medium-emphasis mb-1" data-testid="admin-session-principal">
            Signed in as <span class="text-mono">{{ authority.principal }}</span>
          </div>
          <div v-if="authority.adminAccountIds.length > 0" class="d-flex align-center flex-wrap ga-1 mb-1">
            <span class="text-caption text-medium-emphasis mr-1">Admin accounts:</span>
            <v-chip
              v-for="acct in authority.adminAccountIds"
              :key="acct"
              size="x-small"
              :color="acct === activeAccountId ? 'primary' : undefined"
              variant="tonal"
              class="text-mono"
              :data-testid="`admin-account-chip-${acct}`"
              @click="selectAccount(acct)"
            >
              {{ acct }}
            </v-chip>
          </div>
          <div v-if="authority.adminCredentialIssuers.length > 0" class="d-flex align-center flex-wrap ga-1">
            <span class="text-caption text-medium-emphasis mr-1">Admin credential issuers:</span>
            <v-chip
              v-for="iss in authority.adminCredentialIssuers"
              :key="iss"
              size="x-small"
              :color="iss === activeIssuer ? 'primary' : undefined"
              variant="tonal"
              class="text-mono"
              :data-testid="`admin-issuer-chip-${iss}`"
              @click="setIssuer(iss)"
            >
              {{ iss }}
            </v-chip>
          </div>
        </div>

        <v-alert
          v-else-if="authority.state === 'unprivileged'"
          type="info"
          variant="tonal"
          density="compact"
          class="mb-3"
          data-testid="admin-session-unprivileged"
        >
          Signed in as <span class="text-mono">{{ authority.principal }}</span>, whose account binding lists no
          <span class="text-mono">admin_account_ids</span> or <span class="text-mono">admin_credential_issuers</span>.
          Administrative calls from this session will be refused with <span class="text-mono">PERMISSION_DENIED</span>
          unless authorized through process authority.
        </v-alert>

        <div
          v-else-if="authority.state === 'unauthenticated'"
          class="d-flex align-center flex-wrap ga-3 mb-3"
          data-testid="admin-session-signed-out"
        >
          <span class="text-body-2 text-medium-emphasis">
            No active browser sign-in session. Sign in to load your bound administrative accounts, or enter a target ID
            when operating with process authority.
          </span>
          <v-btn type="button" size="x-small" color="primary" data-testid="admin-sign-in" @click="signIn">
            Sign in
          </v-btn>
        </div>

        <div role="search" aria-label="Select target account for repository administration">
          <form class="d-flex align-start flex-wrap ga-2" data-testid="admin-account-form" novalidate @submit.prevent="submitAccount">
            <div class="flex-grow-1" style="min-width: 240px">
              <v-text-field
                v-model="accountDraft"
                name="admin_account_id"
                label="Target account ID"
                density="compact"
                hide-details
                autocorrect="off"
                autocapitalize="none"
                spellcheck="false"
                data-testid="admin-account-input"
              />
            </div>
            <v-btn type="submit" size="small" color="primary" data-testid="admin-account-load">
              Load account
            </v-btn>
          </form>
        </div>

        <v-alert v-if="accountError" type="warning" variant="tonal" density="compact" class="mt-2" data-testid="admin-account-error">
          {{ accountError }}
        </v-alert>
      </v-card-text>
    </v-card>

    <OutboxHealthCard :account-id="activeAccountId" />

    <WriterGrantsPanel
      :account-id="activeAccountId"
      :suggested-issuers="authority.adminCredentialIssuers"
    />

    <WriterCredentialsPanel
      :issuer="activeIssuer"
      :suggested-issuers="authority.adminCredentialIssuers"
      @update:issuer="setIssuer"
    />

    <RecentOutcomesPanel
      :account-id="activeAccountId"
      :filter="outcomeFilter"
      :selected-operation-id="selectedOperationId"
      @update:filter="setOutcomeFilter"
      @select-operation="setSelectedOperation"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import OutboxHealthCard from '@/components/repository/admin/OutboxHealthCard.vue'
import RecentOutcomesPanel from '@/components/repository/admin/RecentOutcomesPanel.vue'
import WriterCredentialsPanel from '@/components/repository/admin/WriterCredentialsPanel.vue'
import WriterGrantsPanel from '@/components/repository/admin/WriterGrantsPanel.vue'
import type { ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import {
  AdminInputError,
  MAX_ADMIN_ID_LENGTH,
  describeSessionAdminAuthority,
  parseOutcomeFilterChoice,
  requireCleanAdminField,
  sanitizeRpcFailure,
  type OutcomeStatusFilterChoice,
} from '@/repository/adminCore'
import { useRepositorySession, useSignIn } from '@/repository/clients'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { SessionApiError } from '@/services/session'

const route = useRoute()
const router = useRouter()
const sessions = useRepositorySession()
const signIn = useSignIn()

const initialAccount = typeof route.query.account === 'string' ? route.query.account.trim() : ''
const initialIssuer = typeof route.query.issuer === 'string' ? route.query.issuer.trim() : ''
const initialOp = typeof route.query.operationId === 'string' ? route.query.operationId.trim() : ''

const activeAccountId = ref(initialAccount)
const accountDraft = ref(initialAccount)
const accountError = ref<string | null>(null)
const activeIssuer = ref(initialIssuer)
const outcomeFilter = ref<OutcomeStatusFilterChoice>(parseOutcomeFilterChoice(route.query.outcomeFilter))
const selectedOperationId = ref(initialOp)

const session = shallowRef<ConsoleSessionStatus | null>(null)
const sessionLoading = ref(false)
const sessionFailure = ref<RpcFailure | null>(null)

const authority = computed(() => describeSessionAdminAuthority(session.value))

function syncQuery() {
  if (route.name !== 'repository-admin') return
  const nextQuery: Record<string, string> = {}
  if (activeAccountId.value !== '') nextQuery.account = activeAccountId.value
  if (activeIssuer.value !== '') nextQuery.issuer = activeIssuer.value
  if (outcomeFilter.value !== 'ALL') nextQuery.outcomeFilter = outcomeFilter.value
  if (selectedOperationId.value !== '') nextQuery.operationId = selectedOperationId.value
  void router.replace({ name: 'repository-admin', query: nextQuery })
}

function selectAccount(accountId: string) {
  accountError.value = null
  accountDraft.value = accountId
  if (activeAccountId.value !== accountId) {
    activeAccountId.value = accountId
    selectedOperationId.value = ''
    syncQuery()
  }
}

function submitAccount() {
  accountError.value = null
  try {
    const clean = requireCleanAdminField(accountDraft.value, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH)
    selectAccount(clean)
  } catch (error) {
    if (error instanceof AdminInputError) accountError.value = error.message
    else throw error
  }
}

function setIssuer(issuer: string) {
  activeIssuer.value = issuer
  syncQuery()
}

function setOutcomeFilter(next: OutcomeStatusFilterChoice) {
  outcomeFilter.value = next
  syncQuery()
}

function setSelectedOperation(operationId: string) {
  selectedOperationId.value = operationId
  syncQuery()
}

watch(
  () => [route.query.account, route.query.issuer, route.query.outcomeFilter, route.query.operationId],
  ([qAcct, qIssuer, qFilter, qOp]) => {
    if (typeof qAcct === 'string' && qAcct.trim() !== '' && qAcct.trim() !== activeAccountId.value) {
      activeAccountId.value = qAcct.trim()
      accountDraft.value = qAcct.trim()
    }
    if (typeof qIssuer === 'string' && qIssuer.trim() !== '' && qIssuer.trim() !== activeIssuer.value) {
      activeIssuer.value = qIssuer.trim()
    }
    outcomeFilter.value = parseOutcomeFilterChoice(qFilter)
    if (typeof qOp === 'string' && qOp.trim() !== selectedOperationId.value) {
      selectedOperationId.value = qOp.trim()
    }
  },
)

onMounted(async () => {
  sessionLoading.value = true
  try {
    const loaded = await sessions.status()
    session.value = loaded
    if (loaded.authenticated) {
      let changed = false
      if (activeAccountId.value === '' && loaded.adminAccountIds.length > 0) {
        activeAccountId.value = loaded.adminAccountIds[0]
        accountDraft.value = loaded.adminAccountIds[0]
        changed = true
      }
      if (activeIssuer.value === '' && loaded.adminCredentialIssuers.length > 0) {
        activeIssuer.value = loaded.adminCredentialIssuers[0]
        changed = true
      }
      if (changed) syncQuery()
    }
  } catch (error) {
    const raw =
      error instanceof SessionApiError
        ? { code: `HTTP ${error.status}`, codeNumber: null, message: error.message }
        : rpcFailure(error)
    sessionFailure.value = sanitizeRpcFailure(raw)
  } finally {
    sessionLoading.value = false
  }
})
</script>
