import { reactive, ref, shallowRef, type Ref, type ShallowRef } from 'vue'
import { Code, ConnectError, type Client } from '@connectrpc/connect'
import type { ArchiveService, PutEntryRequest } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { EntryAddress, EntryInfo } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  buildPutEntryRequest,
  describePutEntryOutcome,
  type PutEntryForm,
  type PutEntryOutcomeSummary,
} from '@/repository/archiveWriteCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { UploadInputError, newOperationId } from '@/repository/uploadCore'
import { useCallScope } from '@/repository/useCallScope'

export function sameEntry(left: EntryAddress | null, right: EntryAddress): boolean {
  return left !== null && left.accountId === right.accountId
    && left.archive === right.archive && left.entryId === right.entryId
}

export interface UseArchiveEntryPutOptions {
  archives: Client<typeof ArchiveService>
  address: ShallowRef<EntryAddress | null>
  info: ShallowRef<EntryInfo | null>
  pinned: Ref<bigint | null>
  reload: () => Promise<void>
}

export function useArchiveEntryPut(options: UseArchiveEntryPutOptions) {
  const putScope = useCallScope()

  const showPutEntry = ref(false)
  const putExpectedVersionText = ref('0')
  const putForm = reactive<PutEntryForm>({
    title: '',
    filename: '',
    contentType: '',
    sourceUri: '',
    expectedVersion: 0n,
    producingModule: 'console',
    metadata: [],
    renditions: [],
  })
  const putBusy = ref(false)
  const putInputError = ref<string | null>(null)
  const putFailure = ref<RpcFailure | null>(null)
  const putOutcome = shallowRef<PutEntryOutcomeSummary | null>(null)

  // An unresolved attempt keeps its exact protobuf request, including its original
  // entry and expected version. Navigation must not turn it into a new write.
  const putAttempt = shallowRef<PutEntryRequest | null>(null)
  let putDraftAddress: EntryAddress | null = null
  const pendingPuts: { request: PutEntryRequest; form: PutEntryForm; expectedText: string }[] = []

  function copyPutForm(form: PutEntryForm): PutEntryForm {
    return {
      ...form,
      metadata: form.metadata.map(row => ({ ...row })),
      renditions: form.renditions.map(row => ({ ...row })),
    }
  }

  function resetPutEntry() {
    putScope.next()
    putBusy.value = false
    putAttempt.value = null
    putDraftAddress = null
    showPutEntry.value = false
    putInputError.value = null
    putFailure.value = null
    putOutcome.value = null
    Object.assign(putForm, {
      title: '',
      filename: '',
      contentType: '',
      sourceUri: '',
      expectedVersion: 0n,
      producingModule: 'console',
      metadata: [],
      renditions: [],
    })
    putExpectedVersionText.value = '0'
  }

  function resetPutEntryIfDifferentEntry(target: EntryAddress) {
    if (putDraftAddress !== null && !sameEntry(putDraftAddress, target)) {
      resetPutEntry()
    }
  }

  function settlePut(request: PutEntryRequest) {
    const index = pendingPuts.findIndex(pending => pending.request === request)
    if (index >= 0) pendingPuts.splice(index, 1)
  }

  function togglePutEntry() {
    showPutEntry.value = !showPutEntry.value
    if (!showPutEntry.value || !options.info.value || !options.address.value) return
    if (sameEntry(putDraftAddress, options.address.value)) return
    putDraftAddress = options.address.value
    const pending = pendingPuts.find(item => sameEntry(item.request.address ?? null, options.address.value!))
    if (pending) {
      Object.assign(putForm, copyPutForm(pending.form))
      putExpectedVersionText.value = pending.expectedText
      putAttempt.value = pending.request
      return
    }
    putForm.title = options.info.value.title
    putForm.filename = options.info.value.filename
    putForm.contentType = options.info.value.contentType
    putForm.sourceUri = options.info.value.sourceUri
    putExpectedVersionText.value = (options.pinned.value ?? 0n).toString()
    putForm.metadata = Object.entries(options.info.value.metadata ?? {})
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, value]) => ({ key, value }))
  }

  function addPutMetaRow() {
    putForm.metadata.push({ key: '', value: '' })
  }

  function addPutRenditionRow() {
    putForm.renditions.push({
      name: '',
      subKey: '',
      mediaType: 'text/plain; charset=utf-8',
      schemaSubject: '',
      text: '',
    })
  }

  async function submitPutEntry() {
    putInputError.value = null
    putFailure.value = null
    putOutcome.value = null
    if (putBusy.value || !options.address.value || !sameEntry(putDraftAddress, options.address.value)) return
    const rawExpected = putExpectedVersionText.value.trim()
    let expectedVersion = 0n
    if (rawExpected !== '') {
      try {
        expectedVersion = BigInt(rawExpected)
      } catch {
        putInputError.value = `Expected version: "${rawExpected}" is not a whole number`
        return
      }
    }
    putForm.expectedVersion = expectedVersion
    let req = putAttempt.value
    try {
      if (req === null) {
        req = buildPutEntryRequest(putDraftAddress!, putForm, newOperationId())
        pendingPuts.push({ request: req, form: copyPutForm(putForm), expectedText: putExpectedVersionText.value })
        putAttempt.value = req
      }
    } catch (error) {
      if (error instanceof UploadInputError) {
        putInputError.value = error.message
        return
      }
      throw error
    }
    const signal = putScope.next()
    putBusy.value = true
    try {
      const answer = await options.archives.putEntry(req, { signal })
      settlePut(req)
      if (signal.aborted) return
      putAttempt.value = null
      putOutcome.value = describePutEntryOutcome(answer)
      putExpectedVersionText.value = answer.version.toString()
      await options.reload()
    } catch (error) {
      // Only a definite service refusal releases the intent. Capacity, transport,
      // cancellation and unexpected failures leave it available for an exact retry.
      const refused = error instanceof ConnectError && [
        Code.InvalidArgument,
        Code.OutOfRange,
        Code.NotFound,
        Code.AlreadyExists,
        Code.PermissionDenied,
        Code.Unauthenticated,
        Code.FailedPrecondition,
        Code.Aborted,
        Code.Unimplemented,
      ].includes(error.code)
      if (refused) settlePut(req)
      if (!signal.aborted) {
        if (refused) putAttempt.value = null
        putFailure.value = rpcFailure(error)
      }
    } finally {
      if (!signal.aborted) putBusy.value = false
    }
  }

  return {
    showPutEntry,
    putExpectedVersionText,
    putForm,
    putBusy,
    putInputError,
    putFailure,
    putOutcome,
    putAttempt,
    resetPutEntry,
    resetPutEntryIfDifferentEntry,
    togglePutEntry,
    addPutMetaRow,
    addPutRenditionRow,
    submitPutEntry,
  }
}
