import { inject, reactive, ref, shallowRef, type ShallowRef } from 'vue'
import { Code } from '@connectrpc/connect'
import type { UploadRenditionResponse } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { EntryAddress } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  planRenditionUpload,
  sendRenditionUpload,
  type RenditionUploadForm,
  type RenditionUploadPlan,
} from '@/repository/archiveCore'
import { REPOSITORY_UPLOAD_REQUEST } from '@/repository/clients'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { UploadInputError, fileSha256, newOperationId } from '@/repository/uploadCore'
import { useCallScope } from '@/repository/useCallScope'

export interface RenditionAttempt {
  form: RenditionUploadForm
  file: File
  operationId: string
  plan: RenditionUploadPlan | null
}

export interface EditableRenditionUploadForm {
  rendition: string
  subKey: string
  expectedVersion: string
  contentType: string
  module: string
}

export function useArchiveEntryRenditionUpload(options: {
  address: ShallowRef<EntryAddress | null>
  queryText: (name: string) => string
}) {
  const newRequest = inject(REPOSITORY_UPLOAD_REQUEST, () => new XMLHttpRequest())
  const uploadScope = useCallScope()

  const showUpload = ref(false)
  const uploadForm = reactive<EditableRenditionUploadForm>({
    rendition: 'original',
    subKey: '',
    expectedVersion: '',
    contentType: '',
    module: '',
  })
  const uploadFile = shallowRef<File | null>(null)
  const uploadBusy = ref(false)
  const uploadInputError = ref<string | null>(null)
  const uploadFailure = ref<RpcFailure | null>(null)
  const uploadSaved = shallowRef<UploadRenditionResponse | null>(null)
  const pendingUploads: RenditionAttempt[] = []
  const uploadAttempt = shallowRef<RenditionAttempt | null>(null)

  function releaseUpload(attempt: RenditionAttempt) {
    const index = pendingUploads.indexOf(attempt)
    if (index >= 0) pendingUploads.splice(index, 1)
    if (uploadAttempt.value === attempt) uploadAttempt.value = null
  }

  function resetRenditionUpload() {
    uploadScope.next()
    uploadBusy.value = false
    uploadFailure.value = null
    uploadInputError.value = null
    uploadSaved.value = null
    showUpload.value = false
    const pending = pendingUploads.find(({ form }) => form.accountId === options.queryText('account')
      && form.archive === options.queryText('archive') && form.entryId === options.queryText('entry')) ?? null
    uploadAttempt.value = pending
    uploadFile.value = pending?.file ?? null
    Object.assign(uploadForm, pending?.form ?? {
      rendition: 'original',
      subKey: '',
      expectedVersion: '',
      contentType: '',
      module: '',
    })
  }

  function pickUploadFile(event: Event) {
    const files = (event.target as HTMLInputElement).files
    uploadFile.value = files && files.length > 0 ? files[0] : null
  }

  async function submitRenditionUpload() {
    if (uploadBusy.value || !options.address.value) return
    uploadInputError.value = null
    uploadFailure.value = null
    uploadSaved.value = null
    let attempt = uploadAttempt.value
    if (!attempt) {
      if (!uploadFile.value) {
        uploadInputError.value = 'File: choose a rendition file to upload'
        return
      }
      const form: RenditionUploadForm = {
        ...uploadForm,
        accountId: options.address.value.accountId,
        archive: options.address.value.archive,
        entryId: options.address.value.entryId,
      }
      attempt = { form, file: uploadFile.value, operationId: newOperationId(), plan: null }
      try {
        planRenditionUpload(form, attempt.file, attempt.operationId, '0'.repeat(64))
      } catch (error) {
        if (error instanceof UploadInputError) {
          uploadInputError.value = error.message
          return
        }
        throw error
      }
      pendingUploads.push(attempt)
      uploadAttempt.value = attempt
    }
    const signal = uploadScope.next()
    uploadBusy.value = true
    try {
      if (!attempt.plan) {
        const sha256 = await fileSha256(attempt.file, signal)
        if (signal.aborted) return
        attempt.plan = planRenditionUpload(attempt.form, attempt.file, attempt.operationId, sha256)
      }
      const result = await sendRenditionUpload(attempt.plan, newRequest, () => {}, signal)
      const refused = result.kind === 'failed' && result.failure.codeNumber !== null
        && [
          Code.InvalidArgument,
          Code.OutOfRange,
          Code.NotFound,
          Code.AlreadyExists,
          Code.PermissionDenied,
          Code.Unauthenticated,
          Code.FailedPrecondition,
          Code.Aborted,
          Code.Unimplemented,
        ].includes(result.failure.codeNumber)
      if (result.kind === 'saved' || refused) releaseUpload(attempt)
      if (signal.aborted) return
      if (result.kind === 'saved') uploadSaved.value = result.response
      else uploadFailure.value = result.failure
    } catch (error) {
      if (!signal.aborted) uploadFailure.value = rpcFailure(error)
    } finally {
      // A failure before constructing a plan has never sent anything.
      if (!attempt.plan) releaseUpload(attempt)
      if (!signal.aborted) uploadBusy.value = false
    }
  }

  return {
    showUpload,
    uploadForm,
    uploadFile,
    uploadBusy,
    uploadInputError,
    uploadFailure,
    uploadSaved,
    uploadAttempt,
    resetRenditionUpload,
    pickUploadFile,
    submitRenditionUpload,
  }
}
