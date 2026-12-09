import { computed, reactive, ref, shallowRef, type ComputedRef, type Ref, type ShallowRef } from 'vue'
import type { Client } from '@connectrpc/connect'
import type { BridgeKind } from '@/gen/ai/protomolt/proto/asset/v1/bridge_pb'
import type { Classification } from '@/gen/ai/protomolt/proto/asset/v1/classification_pb'
import { HeaderPresence } from '@/gen/ai/protomolt/proto/asset/v1/format_pb'
import type { ArchiveService, BridgeEntryResponse } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { EntryAddress, EntryInfo } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  bridgeOutcomeRows,
  buildBridgeEntryRequest,
  buildClassifyEntryRequest,
  classificationEvidenceRows,
  classificationLabel,
  type ClassifyEntryForm,
} from '@/repository/archiveClassifyBridgeCore'
import type { RenditionRow } from '@/repository/archiveCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import type { EnrichedRenditionRow } from '@/repository/saveAsProvenanceCore'
import { UploadInputError } from '@/repository/uploadCore'
import { useCallScope } from '@/repository/useCallScope'
import { sameEntry } from './useArchiveEntryPut'

export interface UseArchiveEntryClassifyBridgeOptions {
  archives: Client<typeof ArchiveService>
  address: ShallowRef<EntryAddress | null>
  requested: Ref<bigint | null>
  pinned: Ref<bigint | null>
  info: ShallowRef<EntryInfo | null>
  renditions: ComputedRef<EnrichedRenditionRow[]>
  selected: Ref<RenditionRow | null>
  reload: () => Promise<void>
  openVersion: (version: bigint | null) => void
}

export function useArchiveEntryClassifyBridge(options: UseArchiveEntryClassifyBridgeOptions) {
  const classifyScope = useCallScope()
  const bridgeScope = useCallScope()

  const showClassifyBridge = ref(false)
  const classifyForm = reactive<ClassifyEntryForm>({
    formatCase: '',
    filename: '',
    delimiter: ',',
    header: HeaderPresence.PRESENT,
    mediaType: 'image/png',
    module: '',
  })
  const classifyBusy = ref(false)
  const classifyInputError = ref<string | null>(null)
  const classifyFailure = ref<RpcFailure | null>(null)
  const classifyResolved = shallowRef<Classification | null>(null)

  const selectedBridges = ref<BridgeKind[]>([])
  const bridgeModule = ref('')
  const bridgeBusy = ref(false)
  const bridgeFailure = ref<RpcFailure | null>(null)
  const bridgeResponse = shallowRef<BridgeEntryResponse | null>(null)
  const bridgeOutcomes = computed(() => (bridgeResponse.value ? bridgeOutcomeRows(bridgeResponse.value) : []))

  let pendingInspection: { address: EntryAddress; version: bigint; rendition: string } | null = null

  const classification = computed(() =>
    classificationLabel(classifyResolved.value ?? options.info.value?.classification),
  )
  const classificationEvidence = computed(() =>
    classificationEvidenceRows(classifyResolved.value ?? options.info.value?.classification),
  )

  function selectPendingInspection() {
    const pending = pendingInspection
    if (!pending || !sameEntry(options.address.value, pending.address) || options.pinned.value !== pending.version) {
      return
    }
    options.selected.value = options.renditions.value.find(r => r.name === pending.rendition && r.readable) ?? null
    pendingInspection = null
  }

  function clearPendingInspection() {
    pendingInspection = null
  }

  function clearPendingInspectionIfMismatch(target: EntryAddress, requestedVersion: bigint | null) {
    if (pendingInspection && (!sameEntry(target, pendingInspection.address)
        || requestedVersion !== pendingInspection.version)) {
      pendingInspection = null
    }
  }

  function resetBridgeOnInvalidRoute() {
    bridgeScope.next()
    bridgeResponse.value = null
  }

  function resetBridgeOnEntryChange() {
    bridgeScope.next()
    bridgeResponse.value = null
    bridgeBusy.value = false
  }

  function resetClassifyOnRouteChange() {
    // A refresh after ClassifyEntry keeps its result. Navigation does not: even
    // an answer that arrives after the new manifest must belong to its old route.
    classifyScope.next()
    classifyResolved.value = null
    classifyFailure.value = null
    classifyInputError.value = null
    classifyBusy.value = false
  }

  function toggleClassifyBridge() {
    showClassifyBridge.value = !showClassifyBridge.value
    if (showClassifyBridge.value && classifyForm.filename.trim() === '' && options.info.value?.filename) {
      classifyForm.filename = options.info.value.filename
    }
  }

  async function submitClassifyEntry() {
    classifyInputError.value = null
    classifyFailure.value = null
    classifyResolved.value = null
    if (!options.address.value) return
    let req
    try {
      req = buildClassifyEntryRequest(options.address.value, classifyForm)
    } catch (error) {
      if (error instanceof UploadInputError) {
        classifyInputError.value = error.message
        return
      }
      throw error
    }
    const signal = classifyScope.next()
    classifyBusy.value = true
    try {
      const answer = await options.archives.classifyEntry(req, { signal })
      if (signal.aborted) return
      classifyResolved.value = answer.classification ?? null
      await options.reload()
    } catch (error) {
      if (!signal.aborted) classifyFailure.value = rpcFailure(error)
    } finally {
      if (!signal.aborted) classifyBusy.value = false
    }
  }

  async function submitBridgeEntry() {
    bridgeFailure.value = null
    bridgeResponse.value = null
    if (!options.address.value) return
    const req = buildBridgeEntryRequest(options.address.value, selectedBridges.value, bridgeModule.value)
    const signal = bridgeScope.next()
    bridgeBusy.value = true
    try {
      const answer = await options.archives.bridgeEntry(req, { signal })
      if (signal.aborted) return
      bridgeResponse.value = answer
      await options.reload()
    } catch (error) {
      if (!signal.aborted) bridgeFailure.value = rpcFailure(error)
    } finally {
      if (!signal.aborted) bridgeBusy.value = false
    }
  }

  function inspectBridgedRendition(renditionName: string, version: bigint) {
    if (!options.address.value) return
    pendingInspection = { address: options.address.value, version, rendition: renditionName }
    if (options.requested.value !== version) {
      options.openVersion(version)
      return
    }
    selectPendingInspection()
  }

  return {
    showClassifyBridge,
    classifyForm,
    classifyBusy,
    classifyInputError,
    classifyFailure,
    classifyResolved,
    selectedBridges,
    bridgeModule,
    bridgeBusy,
    bridgeFailure,
    bridgeResponse,
    bridgeOutcomes,
    classification,
    classificationEvidence,
    selectPendingInspection,
    clearPendingInspection,
    clearPendingInspectionIfMismatch,
    resetBridgeOnInvalidRoute,
    resetBridgeOnEntryChange,
    resetClassifyOnRouteChange,
    toggleClassifyBridge,
    submitClassifyEntry,
    submitBridgeEntry,
    inspectBridgedRendition,
  }
}
