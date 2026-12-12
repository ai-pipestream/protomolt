<template>
  <form
    aria-labelledby="install-grant-heading"
    class="mb-4 pa-3 rounded border"
    data-testid="install-grant-form"
    novalidate
    @submit.prevent="submitInstall"
  >
    <div id="install-grant-heading" class="text-caption font-weight-medium mb-2">
      Provision immutable writer grant for <span class="text-mono">{{ accountId }}</span>
    </div>

    <div v-if="suggestedIssuers.length > 0" class="d-flex align-center flex-wrap ga-1 mb-2">
      <span class="text-caption text-medium-emphasis mr-1">Authorized issuers:</span>
      <v-chip
        v-for="iss in suggestedIssuers"
        :key="iss"
        size="x-small"
        color="primary"
        variant="tonal"
        class="text-mono"
        :data-testid="`grant-pick-issuer-${iss}`"
        @click="pickIssuer(iss)"
      >
        {{ iss }}
      </v-chip>
    </div>

    <v-row density="compact">
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="form.grantId"
          name="grant_id"
          label="Grant ID *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'grantId' ? 'true' : undefined"
          data-testid="grant-id-input"
          @update:model-value="clearFieldError('grantId')"
        />
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="form.issuer"
          name="issuer"
          label="Credential issuer *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'issuer' ? 'true' : undefined"
          data-testid="grant-issuer-input"
          @update:model-value="clearFieldError('issuer')"
        />
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="form.credentialId"
          name="credential_id"
          label="Credential UUID *"
          hint="Canonical 36-character UUID"
          persistent-hint
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'credentialId' ? 'true' : undefined"
          data-testid="grant-credential-id-input"
          @update:model-value="clearFieldError('credentialId')"
        />
      </v-col>
    </v-row>

    <div class="d-flex align-center flex-wrap ga-4 my-2">
      <fieldset class="admin-fieldset">
        <legend>Grant writer scope *</legend>
        <div class="d-flex align-center ga-4">
          <div class="d-flex align-center ga-1">
            <input
              id="grant-scope-intake-radio"
              v-model="form.scopeKind"
              type="radio"
              name="grant_scope_kind"
              value="intake"
              data-testid="grant-scope-intake"
              @change="clearFieldError('opaqueTypeUrls')"
            >
            <label for="grant-scope-intake-radio" class="text-body-2">Intake datasource</label>
          </div>
          <div class="d-flex align-center ga-1">
            <input
              id="grant-scope-step-radio"
              v-model="form.scopeKind"
              type="radio"
              name="grant_scope_kind"
              value="step"
              data-testid="grant-scope-step"
              @change="clearFieldError('opaqueTypeUrls')"
            >
            <label for="grant-scope-step-radio" class="text-body-2">Processing step module</label>
          </div>
        </div>
      </fieldset>

      <div class="d-flex align-center ga-2">
        <input
          id="grant-allow-create-checkbox"
          v-model="form.allowCreate"
          type="checkbox"
          name="allow_create"
          data-testid="grant-allow-create"
        >
        <label for="grant-allow-create-checkbox" class="text-body-2">
          Allow creating new documents (in addition to updates)
        </label>
      </div>
    </div>

    <v-row v-if="form.scopeKind === 'intake'" density="compact" class="mt-1">
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.datasourceId"
          name="datasource_id"
          label="Datasource ID *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'datasourceId' ? 'true' : undefined"
          data-testid="grant-datasource-input"
          @update:model-value="clearFieldError('datasourceId')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.connectorId"
          name="connector_id"
          label="Connector ID (optional, blank covers all connectors)"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'connectorId' ? 'true' : undefined"
          data-testid="grant-connector-input"
          @update:model-value="clearFieldError('connectorId')"
        />
      </v-col>
    </v-row>

    <v-row v-else density="compact" class="mt-1">
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.moduleId"
          name="module_id"
          label="Step module ID *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'moduleId' ? 'true' : undefined"
          data-testid="grant-module-input"
          @update:model-value="clearFieldError('moduleId')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.nodeId"
          name="node_id"
          label="Node ID (optional, blank covers all nodes)"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'nodeId' ? 'true' : undefined"
          data-testid="grant-node-input"
          @update:model-value="clearFieldError('nodeId')"
        />
      </v-col>
      <v-col cols="12">
        <v-textarea
          v-model="form.opaqueTypeUrlsText"
          name="opaque_type_urls"
          label="Opaque Any type URLs (optional, one per line)"
          rows="2"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'opaqueTypeUrls' ? 'true' : undefined"
          data-testid="grant-opaque-urls-input"
          @update:model-value="clearFieldError('opaqueTypeUrls')"
        />
      </v-col>
    </v-row>

    <v-alert
      v-if="formError"
      type="warning"
      variant="tonal"
      density="compact"
      role="alert"
      class="mt-2"
      data-testid="install-grant-error"
    >
      {{ formError }}
    </v-alert>
    <RpcFailureAlert v-if="installFailure" :failure="installFailure" title="Installing writer grant" class="mt-2" />

    <div class="d-flex align-center ga-2 mt-2">
      <v-btn type="submit" size="small" color="primary" :loading="installing" data-testid="install-grant-submit">
        Install writer grant
      </v-btn>
      <v-btn type="button" size="small" variant="text" :disabled="installing" @click="emit('cancel')">
        Cancel
      </v-btn>
    </div>
  </form>
</template>

<script setup lang="ts">
import './adminTables.css'
import { reactive, ref, watch } from 'vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import {
  AdminInputError,
  buildInstallWriterGrantRequest,
  describeWriterGrant,
  emptyInstallGrantForm,
  sanitizeRpcFailure,
  type InstallGrantFormInput,
  type WriterGrantRow,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = withDefaults(defineProps<{ accountId: string; suggestedIssuers?: string[] }>(), {
  suggestedIssuers: () => [],
})
const emit = defineEmits<{ installed: [row: WriterGrantRow]; cancel: [] }>()

const clients = useRepositoryClients()
const scope = useCallScope()
const form = reactive<InstallGrantFormInput>(emptyInstallGrantForm(props.accountId, props.suggestedIssuers[0] ?? ''))
const formError = ref<string | null>(null)
const invalidField = ref<string | null>(null)
const installFailure = ref<RpcFailure | null>(null)
const installing = ref(false)

function pickIssuer(issuer: string) {
  form.issuer = issuer
  clearFieldError('issuer')
}

function clearFieldError(field: string) {
  if (invalidField.value === field) {
    invalidField.value = null
    formError.value = null
  }
}

async function submitInstall() {
  formError.value = null
  invalidField.value = null
  installFailure.value = null
  form.accountId = props.accountId
  let request
  try {
    request = buildInstallWriterGrantRequest(form)
  } catch (error) {
    if (error instanceof AdminInputError) {
      invalidField.value = error.field
      formError.value = error.message
      return
    }
    throw error
  }
  const signal = scope.next()
  installing.value = true
  try {
    const response = await clients.admin.installWriterGrant(request, { signal })
    if (signal.aborted) return
    const keepIssuer = form.issuer
    Object.assign(form, emptyInstallGrantForm(props.accountId, keepIssuer))
    if (response.grant) {
      emit('installed', describeWriterGrant(response.grant))
    }
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      installFailure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) installing.value = false
  }
}

watch(
  () => props.accountId,
  (next) => {
    form.accountId = next
  },
)
</script>
