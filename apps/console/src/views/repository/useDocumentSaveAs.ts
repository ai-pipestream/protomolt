import { computed, ref, shallowRef, type ComputedRef, type Ref, type ShallowRef } from 'vue'
import { create, equals } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import type { ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import { GetEntryManifestRequestSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import { EntryAddressSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import {
  PartSelectorSchema,
  type DocumentManifest,
  type RevisionValidation,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import type { RepositoryClients, useRepositorySession } from '@/repository/clients'
import type { CallNumber, PartRow } from '@/repository/documentCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import {
  evaluateSaveAsSessionAccess,
  type DocumentPartSourceInput,
} from '@/repository/saveAsCore'
import { commitFollowUp, documentBacksEntry, type SinkJobSummary } from '@/repository/saveAsJobCore'
import type { ResolvedOccurrenceOption } from '@/repository/saveAsProvenanceCore'
import { useCallScope } from '@/repository/useCallScope'
import type { LoadedPartView } from './useDocumentPartReader'

export interface DocumentSaveAsInput {
  archives: RepositoryClients['archives']
  sessions: ReturnType<typeof useRepositorySession>
  call: Ref<CallNumber | null>
  address: ShallowRef<NodeAddress | null>
  requested: Ref<bigint | null>
  pinned: Ref<bigint | null>
  manifest: ShallowRef<DocumentManifest | null>
  validation: ShallowRef<RevisionValidation | null>
  parts: ComputedRef<PartRow[]>
  partView: ShallowRef<LoadedPartView | null>
  accountQuery: () => string
  openRevision: (revision: bigint | null) => void
  reloadCurrent: () => void
}

export function useDocumentSaveAs(input: DocumentSaveAsInput) {
  const saveAsScope = useCallScope()
  const sessionStatus = shallowRef<ConsoleSessionStatus | null>(null)
  let sessionLoaded = false
  const sessionLookupFailure = ref<string | null>(null)
  const saveAsDialogOpen = ref(false)
  const saveAsDocumentSource = shallowRef<Omit<DocumentPartSourceInput, 'occurrenceFieldPath'> | null>(null)
  const saveAsOccurrenceOptions = shallowRef<ResolvedOccurrenceOption[]>([])
  const saveAsSourceLabel = ref('')
  const saveAsExpectedVersion = ref<bigint | null>(null)
  const saveAsDestinationFailure = ref<RpcFailure | null>(null)

  const saveAsAccess = computed(() =>
    evaluateSaveAsSessionAccess(
      sessionStatus.value,
      input.address.value?.accountId ?? input.accountQuery(),
      sessionLookupFailure.value,
    ),
  )

  const defaultSaveAsArchive = computed(() => {
    const c = input.call.value
    if (c === null) return ''
    if (c.graphId === `archive:${c.accountId}`) return c.graphAddressId
    return ''
  })

  function hasRetainedPartSchema(index: number): boolean {
    const selector = input.manifest.value?.parts[index]?.selector
    if (!selector || !input.validation.value) return false
    return input.validation.value.partSchemas.some(
      (b) => b.part !== undefined && equals(PartSelectorSchema, b.part, selector) && Boolean(b.fragmentSchema?.descriptorSha256),
    )
  }

  function canSavePartAs(index: number): boolean {
    const row = input.parts.value[index]
    if (!row || row.state !== 'PRESENT' || row.opaque) return false
    return hasRetainedPartSchema(index)
  }

  const retainedSchemaByPart = computed(() => input.parts.value.map((_, index) => hasRetainedPartSchema(index)))
  const savableByPart = computed(() => input.parts.value.map((_, index) => canSavePartAs(index)))

  /**
   * The destination precondition for a Save-as into the archive entry this document is behind is
   * that entry's current version, which is independent of the source revision being exported.
   * Viewing the current revision, that is the revision on screen. Viewing a historical one, the
   * entry is asked; if it cannot answer, Save-as does not open rather than guess.
   */
  async function prepareSaveAsDestination(signal: AbortSignal): Promise<boolean> {
    saveAsDestinationFailure.value = null
    saveAsExpectedVersion.value = null
    const c = input.call.value
    if (c === null || input.manifest.value === null) return false
    if (c.graphId !== `archive:${c.accountId}`) return true
    if (input.requested.value === null) {
      saveAsExpectedVersion.value = input.manifest.value.revision
      return true
    }
    try {
      const answer = await input.archives.getEntryManifest(
        create(GetEntryManifestRequestSchema, {
          address: create(EntryAddressSchema, { accountId: c.accountId, archive: c.graphAddressId, entryId: c.docId }),
          version: 0n,
        }),
        { signal },
      )
      if (signal.aborted) return false
      const current = answer.info?.currentVersion
      if (current === undefined || current <= 0n) {
        throw new Error('GetEntryManifest answered without the entry\'s current version.')
      }
      saveAsExpectedVersion.value = current
      return true
    } catch (error) {
      if (!signal.aborted) saveAsDestinationFailure.value = rpcFailure(error)
      return false
    }
  }

  async function openSaveAs(
    source: Omit<DocumentPartSourceInput, 'occurrenceFieldPath'>,
    label: string,
    occurrences: ResolvedOccurrenceOption[],
  ) {
    // Each signal belongs to one selection: a newer selection, load() and unmount abort it, so a
    // response a transport delivers despite the abort still cannot publish state.
    const signal = saveAsScope.next()
    if (!(await prepareSaveAsDestination(signal)) || signal.aborted) return
    saveAsDocumentSource.value = source
    saveAsOccurrenceOptions.value = occurrences
    saveAsSourceLabel.value = label
    saveAsDialogOpen.value = true
  }

  async function openSaveAsForPartIndex(index: number) {
    const entry = input.manifest.value?.parts[index]
    const row = input.parts.value[index]
    if (saveAsAccess.value.readOnly || !entry?.selector || !row || !input.address.value || input.pinned.value === null) return
    const source = { address: input.address.value, selector: entry.selector, revision: input.pinned.value }
    const occurrences = input.partView.value && equals(PartSelectorSchema, input.partView.value.selector, entry.selector)
      ? input.partView.value.occurrenceOptions : []
    await openSaveAs(source, `${source.address.docId} · part ${row.label}`, occurrences)
  }

  async function openSaveAsForLoadedPart() {
    const pv = input.partView.value
    if (saveAsAccess.value.readOnly || !pv || pv.decoded.kind !== 'decoded' || !input.address.value) return
    const source = { address: input.address.value, selector: pv.selector, revision: pv.revision }
    await openSaveAs(source, `${source.address.docId} · part ${pv.label}`, pv.occurrenceOptions)
  }

  function onSaveAsReloadSource() {
    saveAsDialogOpen.value = false
    if (input.requested.value !== null) {
      input.openRevision(null)
      return
    }
    input.reloadCurrent()
  }

  /**
   * A Save-as that wrote to the archive entry this document is behind made a new revision of it.
   * While the dialog is still open the page follows: a pinned older revision gives way to the
   * current one, and the current one is read again.
   */
  function onSaveAsCommitted(job: SinkJobSummary) {
    const followUp = commitFollowUp({
      dialogOpen: saveAsDialogOpen.value,
      sameEntry: input.address.value !== null && documentBacksEntry(input.address.value, job.destinationAddress),
      viewedVersion: input.requested.value,
      committedVersion: job.destinationVersion,
    })
    if (followUp === 'open-version') {
      input.openRevision(null)
    } else if (followUp === 'reload') {
      input.reloadCurrent()
    }
  }

  async function ensureSessionLoaded() {
    if (sessionLoaded) return
    sessionLoaded = true
    sessionLookupFailure.value = null
    try {
      sessionStatus.value = await input.sessions.status()
    } catch (error) {
      // The server still authorizes every write, but an access check that failed is not the
      // same as one that passed: Save-as is withheld with the reason, and the next load asks
      // again.
      if (error instanceof ConnectError && error.code === Code.Unimplemented) {
        // This server has no session service to ask. That is not a failed check.
        return
      }
      const failure = rpcFailure(error)
      sessionLookupFailure.value = `${failure.code}: ${failure.message}`
      sessionLoaded = false
    }
  }

  function resetSaveAs() {
    saveAsScope.next()
    saveAsExpectedVersion.value = null
    saveAsDestinationFailure.value = null
    saveAsDocumentSource.value = null
    saveAsOccurrenceOptions.value = []
    saveAsSourceLabel.value = ''
    saveAsDialogOpen.value = false
  }

  return {
    saveAsDialogOpen,
    saveAsDocumentSource,
    saveAsOccurrenceOptions,
    saveAsSourceLabel,
    saveAsExpectedVersion,
    saveAsDestinationFailure,
    saveAsAccess,
    defaultSaveAsArchive,
    retainedSchemaByPart,
    savableByPart,
    openSaveAsForPartIndex,
    openSaveAsForLoadedPart,
    onSaveAsReloadSource,
    onSaveAsCommitted,
    ensureSessionLoaded,
    resetSaveAs,
  }
}
