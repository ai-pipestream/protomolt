<template>
  <form
    aria-labelledby="register-credential-heading"
    class="mb-4 pa-3 rounded border"
    data-testid="register-credential-form"
    novalidate
    @submit.prevent="submitRegister"
  >
    <div id="register-credential-heading" class="text-caption font-weight-medium mb-1">
      Register writer credential authority row (generation 1)
    </div>
    <div class="text-caption text-medium-emphasis mb-3">
      Catalog authority rows record only non-secret identity metadata (issuer, UUID, principal, and generation). Never
      enter raw bearer tokens or secret material here.
    </div>

    <v-row density="compact">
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
          data-testid="register-cred-issuer-input"
          @update:model-value="clearError('issuer')"
        />
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="form.credentialId"
          name="credential_id"
          label="Credential UUID *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'credentialId' ? 'true' : undefined"
          data-testid="register-cred-id-input"
          @update:model-value="clearError('credentialId')"
        >
          <template #append-inner>
            <v-btn
              type="button"
              size="x-small"
              variant="text"
              data-testid="register-cred-generate-uuid"
              @click="fillGeneratedUuid"
            >
              UUID
            </v-btn>
          </template>
        </v-text-field>
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="form.principal"
          name="principal"
          label="Principal / subject *"
          density="compact"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          :aria-invalid="invalidField === 'principal' ? 'true' : undefined"
          data-testid="register-cred-principal-input"
          @update:model-value="clearError('principal')"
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
      data-testid="register-credential-error"
    >
      {{ formError }}
    </v-alert>
    <RpcFailureAlert v-if="registerFailure" :failure="registerFailure" title="Registering writer credential" class="mt-2" />

    <div class="d-flex align-center ga-2 mt-2">
      <v-btn type="submit" size="small" color="primary" :loading="registering" data-testid="register-credential-submit">
        Register credential
      </v-btn>
      <v-btn type="button" size="small" variant="text" :disabled="registering" @click="emit('cancel')">
        Cancel
      </v-btn>
    </div>
  </form>
</template>

<script setup lang="ts">
import { reactive, ref, watch } from 'vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import {
  AdminInputError,
  buildRegisterWriterCredentialRequest,
  describeWriterCredential,
  generateCredentialUuid,
  sanitizeRpcFailure,
  type RegisterCredentialFormInput,
  type WriterCredentialRow,
} from '@/repository/adminCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{ defaultIssuer: string }>()
const emit = defineEmits<{ registered: [row: WriterCredentialRow]; cancel: [] }>()

const clients = useRepositoryClients()
const scope = useCallScope()
const form = reactive<RegisterCredentialFormInput>({ issuer: props.defaultIssuer, credentialId: '', principal: '' })
const formError = ref<string | null>(null)
const invalidField = ref<string | null>(null)
const registerFailure = ref<RpcFailure | null>(null)
const registering = ref(false)

function fillGeneratedUuid() {
  form.credentialId = generateCredentialUuid()
  clearError('credentialId')
}

function clearError(field: string) {
  if (invalidField.value === field) {
    invalidField.value = null
    formError.value = null
  }
}

async function submitRegister() {
  formError.value = null
  invalidField.value = null
  registerFailure.value = null
  let request
  try {
    request = buildRegisterWriterCredentialRequest(form)
  } catch (error) {
    if (error instanceof AdminInputError) {
      invalidField.value = error.field
      formError.value = error.message
      return
    }
    throw error
  }
  const signal = scope.next()
  registering.value = true
  try {
    const response = await clients.admin.registerWriterCredential(request, { signal })
    if (signal.aborted) return
    form.credentialId = ''
    form.principal = ''
    if (response.credential) {
      emit('registered', describeWriterCredential(response.credential))
    }
  } catch (error) {
    if (!isOwnCancellation(error, signal)) {
      registerFailure.value = sanitizeRpcFailure(rpcFailure(error))
    }
  } finally {
    if (!signal.aborted) registering.value = false
  }
}

watch(
  () => props.defaultIssuer,
  (next) => {
    if (form.issuer.trim() === '') form.issuer = next
  },
)
</script>
