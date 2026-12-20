<template>
  <div>
    <ArchiveDeleteReceiptBanner v-if="showBanner" />
    <ArchiveEntryHeaderCard
      :account-query="queryText('account')"
      :archive-query="queryText('archive')"
      :entry-query="queryText('entry')"
      :pinned="pinned"
      :requested="requested"
      :has-manifest="manifest !== null"
      :has-address="address !== null"
      :show-put-entry="showPutEntry"
      :show-classify-bridge="showClassifyBridge"
      :show-upload="showUpload"
      :info="info"
      :classification="classification"
      :classification-evidence="classificationEvidence"
      :entry-metadata="entryMetadata"
      @open-v2-document="openAsV2Document"
      @toggle-put-entry="togglePutEntry"
      @toggle-classify-bridge="toggleClassifyBridge"
      @toggle-upload="showUpload = !showUpload"
      @delete-entry="deletingEntry = true"
      @open-current-version="openVersion(null)"
    />

    <ArchiveEntryPutPanel
      v-if="showPutEntry && address"
      v-model:expected-version-text="putExpectedVersionText"
      :put-form="putForm"
      :put-attempt="putAttempt"
      :put-busy="putBusy"
      :put-input-error="putInputError"
      :put-failure="putFailure"
      :put-outcome="putOutcome"
      :account-query="queryText('account')"
      @add-meta="addPutMetaRow"
      @add-rendition="addPutRenditionRow"
      @submit="submitPutEntry"
    />

    <ArchiveEntryClassifyBridgePanel
      v-if="showClassifyBridge && address"
      v-model:selected-bridges="selectedBridges"
      v-model:bridge-module="bridgeModule"
      :classify-form="classifyForm"
      :classify-input-error="classifyInputError"
      :classify-failure="classifyFailure"
      :classify-busy="classifyBusy"
      :classify-resolved="classifyResolved"
      :bridge-failure="bridgeFailure"
      :bridge-busy="bridgeBusy"
      :bridge-response="bridgeResponse"
      :bridge-outcomes="bridgeOutcomes"
      @submit-classify="submitClassifyEntry"
      @submit-bridge="submitBridgeEntry"
      @inspect-rendition="inspectBridgedRendition"
    />

    <ArchiveEntryRenditionUploadPanel
      v-if="showUpload && address"
      :upload-form="uploadForm"
      :upload-file="uploadFile"
      :upload-attempt="uploadAttempt"
      :upload-input-error="uploadInputError"
      :upload-failure="uploadFailure"
      :upload-busy="uploadBusy"
      :upload-saved="uploadSaved"
      :account-query="queryText('account')"
      @pick-file="pickUploadFile"
      @submit="submitRenditionUpload"
      @open-version="openVersion"
    />

    <v-alert v-if="routeError" type="warning" variant="tonal" density="compact" class="mb-3" data-testid="route-error">{{ routeError }}</v-alert>
    <RpcFailureAlert v-if="manifestFailure" :failure="manifestFailure" title="Reading the entry manifest" />

    <ArchiveEntryVersionComparePanel
      v-if="manifest && compareVersion !== null"
      v-model:changed-only="compareChangedOnly"
      :manifest="manifest"
      :compare-manifest="compareManifest"
      :compare-failure="compareFailure"
      @swap="swapVersionCompare"
      @close="closeVersionCompare"
    />

    <ArchiveEntryRenditionsPanel
      v-if="manifest"
      :manifest="manifest"
      :info="info"
      :entry-query="queryText('entry')"
      :pinned="pinned"
      :renditions="renditions"
      :save-as-access="saveAsAccess"
      :provenance-failure="provenanceFailure"
      :selected="selected"
      :read-selected="readSelected"
      @select="selected = $event"
      @save-as="openSaveAsForRendition"
    />

    <SaveAsRenditionDialog
      :access="saveAsAccess"
      :open="saveAsDialogOpen"
      source-kind="archive-rendition"
      :source-label="saveAsSourceLabel"
      :account-id="address?.accountId ?? ''"
      :archive-source="saveAsArchiveSource"
      :default-destination-archive="address?.archive ?? ''"
      :default-destination-entry-id="address?.entryId ?? ''"
      :default-expected-destination-version="info?.currentVersion ?? pinned"
      @close="saveAsDialogOpen = false"
      @saved="onSaveAsCommitted"
      @reload-source="onSaveAsReloadSource"
    />

    <ArchiveEntryVersionsPanel
      v-if="manifest"
      :versions="versions"
      :versions-next="versionsNext"
      :versions-failure="versionsFailure"
      :pinned="pinned"
      @open-version="openVersion"
      @compare-version="openVersionCompare"
      @load-more="loadVersions(false)"
    />

    <DeleteArchiveEntryDialog
      v-if="deletingEntry && address && pinned !== null"
      :address="address"
      :version="pinned"
      @deleted="onEntryDeleted"
      @reload="onEntryReloadAfterConflict"
      @close="deletingEntry = false"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import ArchiveDeleteReceiptBanner from '@/components/repository/ArchiveDeleteReceiptBanner.vue'
import ArchiveEntryClassifyBridgePanel from '@/components/repository/ArchiveEntryClassifyBridgePanel.vue'
import ArchiveEntryHeaderCard from '@/components/repository/ArchiveEntryHeaderCard.vue'
import ArchiveEntryPutPanel from '@/components/repository/ArchiveEntryPutPanel.vue'
import ArchiveEntryRenditionUploadPanel from '@/components/repository/ArchiveEntryRenditionUploadPanel.vue'
import ArchiveEntryRenditionsPanel from '@/components/repository/ArchiveEntryRenditionsPanel.vue'
import ArchiveEntryVersionComparePanel from '@/components/repository/ArchiveEntryVersionComparePanel.vue'
import ArchiveEntryVersionsPanel from '@/components/repository/ArchiveEntryVersionsPanel.vue'
import DeleteArchiveEntryDialog from '@/components/repository/DeleteArchiveEntryDialog.vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import SaveAsRenditionDialog from '@/components/repository/SaveAsRenditionDialog.vue'
import type { ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import type { ArchiveMutationReceipt } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_mutation_pb'
import {
  GetEntryManifestRequestSchema,
  ListVersionsRequestSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { EntryAddress, EntryInfo, VersionManifest } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import type { ListRenditionProvenanceResponse } from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { useArchiveDeleteReceiptHost } from '@/repository/archiveDeleteReceipts'
import {
  entryAddress,
  entryCallNumber,
  parseVersion,
  renditionRows,
  summaryRow,
  versionRow,
  type RenditionRow,
  type VersionRow,
} from '@/repository/archiveCore'
import { readRendition } from '@/repository/archiveRenditionReadCore'
import type { ByteRead } from '@/repository/byteReadCore'
import { useRepositoryClients, useRepositorySession } from '@/repository/clients'
import { documentRoute } from '@/repository/linksCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import {
  evaluateSaveAsSessionAccess,
  type ArchiveRenditionSourceInput,
} from '@/repository/saveAsCore'
import {
  commitFollowUp,
  type SinkJobSummary,
} from '@/repository/saveAsJobCore'
import {
  buildListRenditionProvenanceRequest,
  mergeRenditionsWithProvenance,
  viewedVersionMetadata,
  type EnrichedRenditionRow,
} from '@/repository/saveAsProvenanceCore'
import { useCallScope } from '@/repository/useCallScope'
import { useArchiveEntryClassifyBridge } from './useArchiveEntryClassifyBridge'
import { sameEntry, useArchiveEntryPut } from './useArchiveEntryPut'
import { useArchiveEntryRenditionUpload } from './useArchiveEntryRenditionUpload'

const VERSIONS_PAGE_SIZE = 25

const clients = useRepositoryClients()
const sessions = useRepositorySession()
const route = useRoute()
const router = useRouter()
const readScope = useCallScope()
const versionsScope = useCallScope()
const compareScope = useCallScope()

function queryText(name: string): string {
  const value = route.query[name]
  return typeof value === 'string' ? value : ''
}

const routeError = ref<string | null>(null)
const address = shallowRef<EntryAddress | null>(null)
const requested = ref<bigint | null>(null)
const pinned = ref<bigint | null>(null)
const info = shallowRef<EntryInfo | null>(null)
const manifest = shallowRef<VersionManifest | null>(null)
const manifestFailure = ref<RpcFailure | null>(null)
const selected = ref<RenditionRow | null>(null)

const versions = shallowRef<VersionRow[]>([])
const versionsNext = ref('')
const versionsFailure = ref<RpcFailure | null>(null)

const compareVersion = ref<bigint | null>(null)
const compareManifest = shallowRef<VersionManifest | null>(null)
const compareFailure = ref<RpcFailure | null>(null)
const compareChangedOnly = ref(false)

const deletingEntry = ref(false)

const provenanceResponse = shallowRef<ListRenditionProvenanceResponse | null>(null)
const provenanceFailure = ref<RpcFailure | null>(null)
const provenanceSettled = ref(false)
const sessionStatus = shallowRef<ConsoleSessionStatus | null>(null)
let sessionLoaded = false
const sessionLookupFailure = ref<string | null>(null)
const saveAsDialogOpen = ref(false)
const saveAsArchiveSource = shallowRef<ArchiveRenditionSourceInput | null>(null)
const saveAsSourceLabel = ref('')

const saveAsAccess = computed(() =>
  evaluateSaveAsSessionAccess(
    sessionStatus.value,
    address.value?.accountId ?? queryText('account'),
    sessionLookupFailure.value,
  ),
)

const renditions = computed<EnrichedRenditionRow[]>(() =>
  manifest.value
    ? mergeRenditionsWithProvenance(renditionRows(manifest.value), provenanceResponse.value, {
        viewedEntryVersion: pinned.value ?? undefined,
        originalFilename: viewedVersionMetadata(manifest.value, info.value).filename,
        sourceUri: viewedVersionMetadata(manifest.value, info.value).sourceUri,
        // Unknown while the call is still out, as well as when it failed.
        provenanceUnavailable: !provenanceSettled.value || provenanceFailure.value !== null,
      })
    : [],
)

const entryMetadata = computed(() => {
  const map = info.value?.metadata
  if (!map) return []
  return Object.entries(map)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([key, value]) => ({ key, value }))
})

const {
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
} = useArchiveEntryPut({
  archives: clients.archives,
  address,
  info,
  pinned,
  reload: load,
})

const {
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
} = useArchiveEntryClassifyBridge({
  archives: clients.archives,
  address,
  requested,
  pinned,
  info,
  renditions,
  selected,
  reload: load,
  openVersion,
})

const {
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
} = useArchiveEntryRenditionUpload({
  address,
  queryText,
})

const { showBanner } = useArchiveDeleteReceiptHost()
let viewUnmounted = false
onBeforeUnmount(() => {
  viewUnmounted = true
})

function openAsV2Document() {
  if (!address.value) return
  void router.push(documentRoute(entryCallNumber(address.value), pinned.value))
}

function onEntryDeleted(deletedReceipt: ArchiveMutationReceipt) {
  if (viewUnmounted || route.name !== 'repository-archive-entry') return
  const deletedAddress = deletedReceipt.address
  if (!deletedAddress || !sameEntry(address.value, deletedAddress) || requested.value !== null) return
  deletingEntry.value = false
  void router.push({
    name: 'repository-archive',
    query: { account: deletedAddress.accountId, archive: deletedAddress.archive },
  })
}

function onEntryReloadAfterConflict() {
  deletingEntry.value = false
  void load()
}

function openSaveAsForRendition(row: EnrichedRenditionRow) {
  if (saveAsAccess.value.readOnly || !address.value || pinned.value === null) return
  saveAsArchiveSource.value = {
    address: address.value,
    rendition: {
      name: row.name,
      subKey: row.subKey,
      mediaType: row.mediaType,
    },
    revision: pinned.value,
  }
  saveAsSourceLabel.value = `${address.value.archive} / ${address.value.entryId} · rendition "${row.label}"`
  saveAsDialogOpen.value = true
}

function onSaveAsCommitted(job: SinkJobSummary) {
  const dest = job.destinationAddress
  const followUp = commitFollowUp({
    dialogOpen: saveAsDialogOpen.value,
    sameEntry: Boolean(dest && address.value && sameEntry(address.value, dest)),
    viewedVersion: requested.value,
    committedVersion: job.destinationVersion,
  })
  if (followUp === 'open-version') {
    openVersion(job.destinationVersion)
  } else if (followUp === 'reload') {
    void load()
  }
}

function onSaveAsReloadSource() {
  saveAsDialogOpen.value = false
  if (requested.value !== null) {
    openVersion(null)
    return
  }
  void load()
}

const readSelected: ByteRead = async (range, sink, signal, onProgress, stopAfter) => {
  const r = selected.value
  if (r === null || address.value === null || pinned.value === null) throw new Error('No rendition is selected.')
  const result = await readRendition(
    clients.archives,
    { address: address.value, version: pinned.value, name: r.name, subKey: r.subKey, range },
    sink,
    signal,
    onProgress,
    stopAfter,
  )
  return { receivedBytes: result.receivedBytes, verification: result.verification, mediaType: result.header.rendition?.mediaType ?? '' }
}

async function loadVersions(first: boolean) {
  const target = address.value
  if (target === null) return
  const signal = versionsScope.next()
  versionsFailure.value = null
  try {
    const page = await clients.archives.listVersions(
      create(ListVersionsRequestSchema, { address: target, limit: VERSIONS_PAGE_SIZE, continuationToken: first ? '' : versionsNext.value }),
      { signal },
    )
    if (signal.aborted) return
    const rows = page.versions.length > 0
      ? page.versions.map(versionRow)
      : page.summaries.map(summaryRow)
    versions.value = first ? rows : [...versions.value, ...rows]
    versionsNext.value = page.nextContinuationToken
  } catch (error) {
    if (!signal.aborted) versionsFailure.value = rpcFailure(error)
  }
}

async function loadCompareVersion(target: EntryAddress, baseVersion: bigint) {
  const signal = compareScope.next()
  compareManifest.value = null
  compareFailure.value = null
  try {
    const answer = await clients.archives.getEntryManifest(
      create(GetEntryManifestRequestSchema, { address: target, version: baseVersion }),
      { signal },
    )
    if (signal.aborted) return
    if (answer.manifest === undefined) throw new Error('GetEntryManifest answered without a manifest.')
    compareManifest.value = answer.manifest
  } catch (error) {
    if (!signal.aborted) compareFailure.value = rpcFailure(error)
  }
}

async function ensureSessionLoaded() {
  if (sessionLoaded) return
  sessionLoaded = true
  sessionLookupFailure.value = null
  try {
    sessionStatus.value = await sessions.status()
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

async function loadProvenance(target: EntryAddress, version: bigint, signal: AbortSignal) {
  provenanceFailure.value = null
  provenanceSettled.value = false
  try {
    const resp = await clients.repositorySink.listRenditionProvenance(
      buildListRenditionProvenanceRequest(target, version),
      { signal },
    )
    if (!signal.aborted) {
      provenanceResponse.value = resp
      provenanceSettled.value = true
    }
  } catch (error) {
    if (signal.aborted) return
    provenanceSettled.value = true
    if (error instanceof ConnectError && error.code === Code.Unimplemented) {
      provenanceResponse.value = null
      return
    }
    provenanceFailure.value = rpcFailure(error)
  }
}

async function load() {
  void ensureSessionLoaded()
  const previousAddress = address.value
  const signal = readScope.next()
  versionsScope.next()
  compareScope.next()
  deletingEntry.value = false
  provenanceResponse.value = null
  provenanceFailure.value = null
  routeError.value = null
  manifestFailure.value = null
  info.value = null
  manifest.value = null
  pinned.value = null
  selected.value = null
  versions.value = []
  versionsNext.value = ''
  compareManifest.value = null
  compareFailure.value = null
  address.value = null
  let target: EntryAddress
  try {
    target = entryAddress(queryText('account'), queryText('archive'), queryText('entry'))
    requested.value = parseVersion(queryText('version'))
    compareVersion.value = parseVersion(queryText('compare'))
  } catch (error) {
    resetPutEntry()
    clearPendingInspection()
    resetBridgeOnInvalidRoute()
    compareVersion.value = null
    routeError.value = (error as Error).message
    return
  }
  resetPutEntryIfDifferentEntry(target)
  if (previousAddress !== null && !sameEntry(previousAddress, target)) {
    resetBridgeOnEntryChange()
  }
  clearPendingInspectionIfMismatch(target, requested.value)
  address.value = target
  try {
    const answer = await clients.archives.getEntryManifest(
      create(GetEntryManifestRequestSchema, { address: target, version: requested.value ?? 0n }),
      { signal },
    )
    if (signal.aborted) return
    if (answer.manifest === undefined) throw new Error('GetEntryManifest answered without a manifest.')
    if (requested.value !== null && answer.manifest.version !== requested.value) {
      throw new Error(`GetEntryManifest answered for version ${answer.manifest.version}; version ${requested.value} was requested.`)
    }
    info.value = answer.info ?? null
    manifest.value = answer.manifest
    // Rendition reads pin the version this manifest describes.
    pinned.value = answer.manifest.version
    selectPendingInspection()
    void loadProvenance(target, answer.manifest.version, signal)
  } catch (error) {
    if (!signal.aborted) manifestFailure.value = rpcFailure(error)
    return
  }
  if (compareVersion.value !== null) {
    void loadCompareVersion(target, compareVersion.value)
  }
  void loadVersions(true)
}

function openVersion(version: bigint | null) {
  const query = { ...route.query }
  if (version === null) delete query.version
  else query.version = version.toString()
  delete query.compare
  void router.push({ name: 'repository-archive-entry', query })
}

function openVersionCompare(baseVersion: bigint) {
  const version = pinned.value ?? requested.value
  if (version === null) return
  const query: Record<string, string> = {
    account: queryText('account'),
    archive: queryText('archive'),
    entry: queryText('entry'),
    version: version.toString(),
    compare: baseVersion.toString(),
  }
  void router.push({ name: 'repository-archive-entry', query })
}

function swapVersionCompare() {
  if (compareVersion.value === null || pinned.value === null) return
  const query: Record<string, string> = {
    account: queryText('account'),
    archive: queryText('archive'),
    entry: queryText('entry'),
    version: compareVersion.value.toString(),
    compare: pinned.value.toString(),
  }
  void router.push({ name: 'repository-archive-entry', query })
}

function closeVersionCompare() {
  const query = { ...route.query }
  delete query.compare
  void router.push({ name: 'repository-archive-entry', query })
}

watch(() => route.fullPath, () => {
  saveAsDialogOpen.value = false
  resetClassifyOnRouteChange()
  resetRenditionUpload()
  void load()
}, { immediate: true })
</script>
