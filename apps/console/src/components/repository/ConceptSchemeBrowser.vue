<template>
  <v-card data-testid="concept-scheme-browser">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-sitemap-outline</v-icon>
      <span>SKOS concept lookup &amp; scheme browser</span>
      <v-spacer />
      <v-btn
        v-if="canOpenInAccount"
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-open-in-new"
        data-testid="concept-open-in-account"
        @click="openInAccount"
      >
        Open in account documents
      </v-btn>
    </v-card-title>

    <v-card-text>
      <div class="text-body-2 text-medium-emphasis mb-3">
        Query documents tagged with a SKOS <code>ConceptRef</code> through <code>ListDocuments</code>, inspect the
        mounted scheme versions and expansion evidence, or browse a <code>ConceptScheme</code> hierarchy.
      </div>

      <ConceptLookupForm :draft="draft" :loading="lookupLoading" @submit="runConceptLookup(true)" />

      <v-alert
        v-if="lookupInputError"
        type="warning"
        variant="tonal"
        density="compact"
        class="mt-3"
        data-testid="concept-lookup-input-error"
      >
        {{ lookupInputError }}
      </v-alert>

      <RpcFailureAlert v-if="lookupFailure" :failure="lookupFailure" title="Listing documents by concept" class="mt-3" />

      <div v-if="mountedSchemes.length > 0" class="d-flex align-center flex-wrap ga-1 mt-3" data-testid="mounted-schemes-bar">
        <span class="text-caption text-medium-emphasis mr-1">Mounted schemes observed:</span>
        <v-chip
          v-for="m in mountedSchemes"
          :key="m.schemeId"
          size="x-small"
          variant="tonal"
          class="text-mono"
          :data-testid="`mounted-scheme-chip-${m.schemeId}`"
          @click="useSchemeId(m.schemeId)"
        >
          {{ m.schemeId }}@{{ m.version }}
        </v-chip>
      </div>

      <ConceptEvidence v-if="evidence" :evidence="evidence" class="mt-3" />

      <v-table v-if="rows.length > 0" density="compact" hover class="mt-2" data-testid="concept-lookup-results">
        <thead>
          <tr>
            <th>Document</th>
            <th>Title</th>
            <th>Type</th>
            <th>Revision</th>
            <th>Committed</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="row in rows"
            :key="row.key"
            class="cursor-pointer"
            :data-testid="`concept-doc-row-${row.docId}`"
            @click="openDocumentRow(row)"
          >
            <td>
              <div class="text-mono">{{ row.docId }}</div>
              <div class="text-caption text-medium-emphasis text-mono">{{ row.graphId }} / {{ row.graphAddressId }}</div>
            </td>
            <td>
              <v-chip v-if="row.tombstone" size="x-small" color="warning" variant="tonal" class="mr-1">tombstone</v-chip>
              <span v-if="row.title !== null">{{ row.title }}</span>
              <span v-else class="text-medium-emphasis">(no title)</span>
            </td>
            <td>{{ row.documentType ?? '' }}</td>
            <td class="text-mono">{{ row.revision }}</td>
            <td class="text-mono text-caption">{{ row.committedAt ?? '' }}</td>
          </tr>
        </tbody>
      </v-table>
      <div
        v-else-if="lookupExecuted && !lookupLoading && !lookupFailure"
        class="text-body-2 text-medium-emphasis mt-3"
        data-testid="concept-no-documents"
      >
        No documents match this concept filter.
      </div>

      <div v-if="cursor.hasPrevious || cursor.hasNext" class="d-flex align-center ga-2 mt-2">
        <v-btn
          size="x-small"
          variant="text"
          :disabled="!cursor.hasPrevious || lookupLoading"
          data-testid="concept-prev-page"
          @click="previousPage"
        >
          Previous
        </v-btn>
        <span class="text-caption text-medium-emphasis">Page {{ cursor.page }}</span>
        <v-btn
          size="x-small"
          variant="text"
          :disabled="!cursor.hasNext || lookupLoading"
          data-testid="concept-next-page"
          @click="nextPage"
        >
          Next
        </v-btn>
      </div>

      <v-divider class="my-4" />

      <ConceptSchemeLoader @loaded="upsertScheme" />

      <div v-if="schemes.length > 0">
        <div class="d-flex align-center flex-wrap ga-1 mb-3" data-testid="loaded-schemes-list">
          <v-chip
            v-for="s in schemes"
            :key="s.schemeId"
            size="small"
            :color="activeScheme?.schemeId === s.schemeId ? 'primary' : undefined"
            :variant="activeScheme?.schemeId === s.schemeId ? 'flat' : 'tonal'"
            :data-testid="`scheme-chip-${s.schemeId}`"
            @click="selectScheme(s.schemeId)"
          >
            <span>{{ s.primaryLabel }}</span>
            <span class="text-mono ml-1">({{ s.schemeId }}{{ s.version ? `@${s.version}` : '' }}, {{ s.concepts.length }})</span>
          </v-chip>
        </div>

        <v-row v-if="activeScheme" density="compact">
          <v-col cols="12" md="5">
            <ConceptHierarchyTree
              :scheme="activeScheme"
              :selected-concept-id="selectedConcept?.id ?? null"
              :expanded-node-ids="expandedNodeIds"
              @select="selectConcept"
              @toggle="toggleTreeNode"
            />
          </v-col>

          <v-col cols="12" md="7">
            <ConceptDetailPanel
              v-if="selectedConcept"
              :concept="selectedConcept"
              :expansion-preview="expansionPreview"
              :embedded="embedded"
              :narrower="draft.narrower"
              :close-match="draft.closeMatch"
              @select-concept="selectConcept"
              @select-cross-scheme-target="selectCrossSchemeTarget"
              @apply="emitSelection"
              @query="querySelectedConcept"
            />
          </v-col>
        </v-row>
      </div>
      <div v-else class="text-caption text-medium-emphasis" data-testid="no-loaded-schemes">
        No <code>ConceptScheme</code> protobuf is loaded yet. Use <strong>Load ConceptScheme protobuf</strong> to
        inspect a scheme's hierarchy and labels, or run <strong>Find documents by concept</strong> directly against
        the repository's mounted schemes.
      </div>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import ConceptDetailPanel from '@/components/repository/ConceptDetailPanel.vue'
import ConceptEvidence from '@/components/repository/ConceptEvidence.vue'
import ConceptHierarchyTree from '@/components/repository/ConceptHierarchyTree.vue'
import ConceptLookupForm from '@/components/repository/ConceptLookupForm.vue'
import ConceptSchemeLoader from '@/components/repository/ConceptSchemeLoader.vue'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import { useRepositoryClients } from '@/repository/clients'
import {
  buildConceptLookupRequest,
  conceptAccountRouteQuery,
  expandConceptInScheme,
  mergeMountedSchemes,
  newConceptLookupDraft,
  type ConceptNodeView,
  type ConceptSchemeView,
} from '@/repository/conceptBrowserCore'
import { evidenceView, type EvidenceView } from '@/repository/linksCore'
import {
  ListingInputError,
  PageCursor,
  documentRow,
  type DocumentRow,
} from '@/repository/listingCore'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = withDefaults(
  defineProps<{
    accountId?: string
    initialSchemes?: ConceptSchemeView[]
    embedded?: boolean
  }>(),
  {
    accountId: '',
    initialSchemes: () => [],
    embedded: false,
  },
)

const emit = defineEmits<{
  select: [selection: { schemeId: string; conceptId: string; narrower: boolean; closeMatch: boolean }]
}>()

const router = useRouter()
const clients = useRepositoryClients()
const scope = useCallScope()

const draft = reactive(newConceptLookupDraft(props.accountId))
watch(
  () => props.accountId,
  (next) => {
    if (next.trim() !== '' && draft.accountId !== next) {
      draft.accountId = next
    }
  },
)

const cursor = reactive(new PageCursor())
const rows = ref<DocumentRow[]>([])
const loadedAccountId = ref('')
const evidence = ref<EvidenceView | null>(null)
const mountedSchemes = ref<{ schemeId: string; version: string }[]>([])
const lookupLoading = ref(false)
const lookupExecuted = ref(false)
const lookupInputError = ref<string | null>(null)
const lookupFailure = ref<RpcFailure | null>(null)

const canOpenInAccount = computed(
  () => draft.accountId.trim() !== '' && draft.schemeId.trim() !== '' && draft.conceptId.trim() !== '',
)

async function runConceptLookup(resetPage: boolean) {
  lookupInputError.value = null
  lookupFailure.value = null
  if (resetPage) cursor.reset()

  let request
  try {
    request = buildConceptLookupRequest(draft, cursor.token)
  } catch (error) {
    if (error instanceof ListingInputError) {
      lookupInputError.value = error.message
      return
    }
    throw error
  }

  const signal = scope.next()
  lookupLoading.value = true
  if (resetPage) {
    rows.value = []
    loadedAccountId.value = ''
    evidence.value = null
  }
  try {
    const response = await clients.documents.listDocuments(request, { signal })
    if (signal.aborted) return
    rows.value = response.documents.map(documentRow)
    loadedAccountId.value = request.accountId
    const ev = evidenceView(response.conceptEvidence)
    evidence.value = ev
    mountedSchemes.value = mergeMountedSchemes(mountedSchemes.value, ev)
    cursor.answered(response.nextPageToken)
    lookupExecuted.value = true
  } catch (error) {
    if (isOwnCancellation(error, signal)) return
    lookupFailure.value = rpcFailure(error)
  } finally {
    if (!signal.aborted) lookupLoading.value = false
  }
}

function nextPage() {
  cursor.forward()
  void runConceptLookup(false)
}

function previousPage() {
  cursor.back()
  void runConceptLookup(false)
}

function openInAccount() {
  lookupInputError.value = null
  try {
    const query = conceptAccountRouteQuery(draft)
    void router.push({
      name: 'repository-account',
      params: { accountId: draft.accountId.trim() },
      query,
    })
  } catch (error) {
    if (error instanceof ListingInputError) {
      lookupInputError.value = error.message
      return
    }
    throw error
  }
}

function openDocumentRow(row: DocumentRow) {
  void router.push({
    name: 'repository-document',
    query: {
      account: loadedAccountId.value || draft.accountId.trim(),
      graph: row.graphId,
      node: row.graphAddressId,
      doc: row.docId,
    },
  })
}

// Scheme hierarchy browser state
const schemes = ref<ConceptSchemeView[]>([...props.initialSchemes])
const activeSchemeId = ref<string>(props.initialSchemes[0]?.schemeId ?? '')
const selectedConceptId = ref<string>(props.initialSchemes[0]?.topConcepts[0]?.id ?? '')
const expandedNodeIds = reactive(new Set<string>())

watch(
  () => props.initialSchemes,
  (next) => {
    for (const scheme of next) upsertScheme(scheme)
  },
)

const activeScheme = computed<ConceptSchemeView | null>(
  () => schemes.value.find((s) => s.schemeId === activeSchemeId.value) ?? schemes.value[0] ?? null,
)

const selectedConcept = computed<ConceptNodeView | null>(() => {
  const scheme = activeScheme.value
  if (scheme === null) return null
  return scheme.byId.get(selectedConceptId.value) ?? scheme.topConcepts[0] ?? scheme.concepts[0] ?? null
})

const expansionPreview = computed(() => {
  const scheme = activeScheme.value
  const concept = selectedConcept.value
  if (scheme === null || concept === null) return null
  return expandConceptInScheme(scheme, concept.id, {
    narrower: draft.narrower,
    closeMatch: draft.closeMatch,
  })
})

function expandDefaultRoots(scheme: ConceptSchemeView) {
  for (const root of scheme.topConcepts) {
    expandedNodeIds.add(root.id)
  }
}

for (const initial of props.initialSchemes) {
  expandDefaultRoots(initial)
}

function upsertScheme(scheme: ConceptSchemeView) {
  const idx = schemes.value.findIndex((s) => s.schemeId === scheme.schemeId)
  if (idx >= 0) schemes.value.splice(idx, 1, scheme)
  else schemes.value.push(scheme)
  activeSchemeId.value = scheme.schemeId
  expandDefaultRoots(scheme)
  const firstId = scheme.topConcepts[0]?.id ?? scheme.concepts[0]?.id ?? ''
  selectedConceptId.value = firstId
  draft.schemeId = scheme.schemeId
  if (firstId !== '' && draft.conceptId.trim() === '') {
    draft.conceptId = firstId
  }
}

function useSchemeId(schemeId: string) {
  draft.schemeId = schemeId
  if (schemes.value.some((s) => s.schemeId === schemeId)) {
    selectScheme(schemeId)
  }
}

function selectScheme(schemeId: string) {
  activeSchemeId.value = schemeId
  draft.schemeId = schemeId
  const scheme = schemes.value.find((s) => s.schemeId === schemeId)
  if (scheme !== undefined) {
    const nextConcept = scheme.topConcepts[0]?.id ?? scheme.concepts[0]?.id ?? ''
    selectedConceptId.value = nextConcept
    if (nextConcept !== '') draft.conceptId = nextConcept
  }
}

function toggleTreeNode(conceptId: string) {
  if (expandedNodeIds.has(conceptId)) expandedNodeIds.delete(conceptId)
  else expandedNodeIds.add(conceptId)
}

function selectConcept(conceptId: string) {
  selectedConceptId.value = conceptId
  if (activeScheme.value !== null) {
    draft.schemeId = activeScheme.value.schemeId
  }
  draft.conceptId = conceptId
}

function querySelectedConcept(concept: ConceptNodeView) {
  draft.schemeId = concept.schemeId
  draft.conceptId = concept.id
  void runConceptLookup(true)
}

function emitSelection(concept: ConceptNodeView) {
  draft.schemeId = concept.schemeId
  draft.conceptId = concept.id
  emit('select', {
    schemeId: concept.schemeId,
    conceptId: concept.id,
    narrower: draft.narrower,
    closeMatch: draft.closeMatch,
  })
}

function selectCrossSchemeTarget(schemeId: string, conceptId: string) {
  draft.schemeId = schemeId
  draft.conceptId = conceptId
  const targetScheme = schemes.value.find((s) => s.schemeId === schemeId)
  if (targetScheme !== undefined) {
    activeSchemeId.value = schemeId
    if (targetScheme.byId.has(conceptId)) {
      selectedConceptId.value = conceptId
    }
  }
}
</script>
