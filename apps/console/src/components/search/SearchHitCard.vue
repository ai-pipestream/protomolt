<template>
  <v-card variant="flat" border class="mb-2" data-testid="search-hit-card">
    <v-card-text class="py-3">
      <div class="d-flex align-center flex-wrap ga-2 mb-1">
        <span class="text-body-2 text-mono font-weight-medium">{{ hit.docId }}</span>
        <v-chip v-if="hit.chunkId" size="x-small" variant="tonal">
          chunk {{ chunkOrdinal(hit.chunkId) }}
        </v-chip>
        <v-spacer />
        <span
          v-if="hit.engineScore !== undefined"
          class="text-caption text-medium-emphasis text-mono"
          data-testid="hit-engine-score"
        >
          engine {{ hit.engineScore.toFixed(4) }}
        </span>
        <span
          v-if="hit.rerankScore !== undefined"
          class="text-caption text-medium-emphasis text-mono"
          data-testid="hit-rerank-score"
        >
          rerank {{ hit.rerankScore.toFixed(4) }}
        </span>
        <span class="text-caption text-medium-emphasis text-mono" data-testid="hit-score">
          score {{ (hit.score ?? 0).toFixed(4) }}
        </span>
      </div>

      <div v-if="evidence" class="d-flex align-center flex-wrap ga-1 mb-2" data-testid="hit-chunk-evidence">
        <v-chip size="x-small" variant="tonal" class="text-mono" data-testid="hit-span-chip">
          [{{ evidence.startOffset }}..{{ evidence.endOffset }}) {{ offsetUnitLabel(evidence.offsetUnit) }}
        </v-chip>
        <v-chip v-if="sourceChip" size="x-small" variant="tonal" class="text-mono">
          {{ sourceChip }}
        </v-chip>
        <v-chip v-if="evidence.revision !== undefined" size="x-small" variant="tonal" class="text-mono">
          rev {{ evidence.revision }}
        </v-chip>
        <v-chip v-if="evidence.schemaVersion" size="x-small" variant="tonal" class="text-mono">
          schema {{ String(evidence.schemaVersion).slice(0, 12) }}
        </v-chip>
        <v-chip v-if="lineageChip" size="x-small" variant="tonal" class="text-mono">
          {{ lineageChip }}
        </v-chip>
        <v-chip v-if="evidence.sourceUri" size="x-small" variant="tonal" class="text-mono">
          {{ evidence.sourceUri }}
        </v-chip>
        <v-btn
          v-if="directDocumentLink"
          size="x-small"
          variant="tonal"
          color="primary"
          :to="directDocumentLink"
          data-testid="open-highlighted-document"
        >
          Inspect bound source
        </v-btn>
        <v-btn
          v-else
          size="x-small"
          variant="text"
          :aria-pressed="locateOpen"
          data-testid="toggle-locate-form"
          @click="locateOpen = !locateOpen"
        >
          Locate in repository
        </v-btn>
      </div>

      <div v-if="evidence && !directDocumentLink && locateOpen" class="mb-2 pa-2 locate-box" data-testid="locate-form">
        <v-row dense>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="locateAccount"
              label="Account"
              density="compact"
              hide-details
              data-testid="locate-account"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="locateGraph"
              label="Graph"
              density="compact"
              hide-details
              data-testid="locate-graph"
            />
          </v-col>
          <v-col cols="12" sm="4" class="d-flex align-center ga-2">
            <v-text-field
              v-model="locateNode"
              label="Graph address"
              density="compact"
              hide-details
              data-testid="locate-node"
            />
            <v-btn
              size="small"
              color="primary"
              variant="tonal"
              :disabled="!canLocate"
              :to="locatedDocumentLink ?? undefined"
              data-testid="submit-locate-document"
            >
              Open
            </v-btn>
          </v-col>
        </v-row>
      </div>

      <div
        v-if="inlinePreview && inlinePreview.ok"
        class="hit-span-preview text-body-2 mb-2"
        data-testid="search-hit-preview"
      >
        <span v-if="inlinePreview.truncatedBefore" class="hit-span-ellipsis" aria-hidden="true">…</span><span>{{ inlinePreview.contextBefore }}</span><mark class="hit-span-mark" data-testid="search-hit-mark">{{ inlinePreview.match }}</mark><span>{{ inlinePreview.contextAfter }}</span><span v-if="inlinePreview.truncatedAfter" class="hit-span-ellipsis" aria-hidden="true">…</span>
      </div>
      <v-alert
        v-else-if="inlinePreview && !inlinePreview.ok"
        type="warning"
        variant="tonal"
        density="compact"
        class="mb-2"
        data-testid="search-hit-span-warning"
      >
        {{ inlinePreview.reason }}
      </v-alert>

      <dl class="stored">
        <template v-for="(value, field) in hit.stored ?? {}" :key="field">
          <dt class="text-caption text-medium-emphasis text-mono">{{ field }}</dt>
          <dd class="text-body-2">{{ renderStored(value) }}</dd>
        </template>
      </dl>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import type { RouteLocationRaw } from 'vue-router'
import { offsetUnitLabel, resolveHighlightedSpan, type SpanHighlightResult } from '@/repository/sourceSpanHighlight'
import { buildHighlightQuery } from '@/repository/sourceSpanQuery'
import { renderStored, type SearchHit } from '@/services/search'

const props = defineProps<{
  hit: SearchHit
}>()

const locateOpen = ref(false)
const locateAccount = ref('')
const locateGraph = ref('')
const locateNode = ref('')

const evidence = computed(() => props.hit.chunkEvidence ?? null)

const sourceChip = computed(() => {
  const ev = evidence.value
  if (!ev) return ''
  if (ev.sourceFieldPath) return ev.sourceFieldPath
  if (ev.derivedTextId) return `derived:${ev.derivedTextId}`
  if (ev.sourceField) return ev.sourceField
  return ''
})

const lineageChip = computed(() => {
  const lin = evidence.value?.lineage
  if (!lin?.producerId) return ''
  return lin.producerVersion ? `${lin.producerId}@${lin.producerVersion}` : lin.producerId
})

// The inline preview needs the whole bound source field on the hit. Engines
// that store it (OpenSearch, Solr, Qdrant payloads) get a verified preview;
// Lucene chunk children store only chunk_text, which cannot be checked against
// a binding of the whole text, so they show none and the verified highlight is
// the document link below.
const inlinePreview = computed<SpanHighlightResult | null>(() => {
  const ev = evidence.value
  const stored = props.hit.stored
  if (!ev || !stored) return null
  const candidate =
    (ev.sourceField && stored[ev.sourceField]?.stringValue !== undefined
      ? stored[ev.sourceField]?.stringValue
      : undefined)
    ?? (ev.sourceFieldPath && stored[ev.sourceFieldPath]?.stringValue !== undefined
      ? stored[ev.sourceFieldPath]?.stringValue
      : undefined)
  if (candidate === undefined) return null
  return resolveHighlightedSpan(candidate, {
    startOffset: ev.startOffset,
    endOffset: ev.endOffset,
    offsetUnit: ev.offsetUnit,
    sourceTextBinding: ev.sourceTextBinding ?? null,
  })
})

function buildDocumentRoute(account: string, graph: string, node: string, doc: string): RouteLocationRaw | null {
  const ev = evidence.value
  if (!ev) return null
  const query: Record<string, string> = {
    account,
    graph,
    node,
    doc,
    ...buildHighlightQuery({
      startOffset: ev.startOffset,
      endOffset: ev.endOffset,
      offsetUnit: ev.offsetUnit,
      resolvedTextSha256: ev.sourceTextBinding?.resolvedTextSha256,
      utf8Length: ev.sourceTextBinding?.utf8Length,
      boundRevision: ev.revision ?? null,
      sourceFieldPath: ev.sourceFieldPath,
      segmentationId: ev.segmentationId,
      derivedTextId: ev.derivedTextId,
      chunkId: props.hit.chunkId,
    }),
  }
  if (ev.revision !== undefined && String(ev.revision).trim() !== '') {
    query.revision = String(ev.revision).trim()
  }
  return { name: 'repository-document', query }
}

const directDocumentLink = computed<RouteLocationRaw | null>(() => {
  const addr = evidence.value?.address
  if (!addr?.accountId || !addr.graphId || !addr.graphAddressId) return null
  const doc = addr.docId || props.hit.docId
  if (!doc) return null
  return buildDocumentRoute(addr.accountId, addr.graphId, addr.graphAddressId, doc)
})

const canLocate = computed(
  () =>
    locateAccount.value.trim() !== ''
    && locateGraph.value.trim() !== ''
    && locateNode.value.trim() !== ''
    && props.hit.docId.trim() !== '',
)

const locatedDocumentLink = computed<RouteLocationRaw | null>(() => {
  if (!canLocate.value) return null
  return buildDocumentRoute(
    locateAccount.value.trim(),
    locateGraph.value.trim(),
    locateNode.value.trim(),
    props.hit.docId.trim(),
  )
})

/** "<doc>#<digest>#<ordinal>": the ordinal is the part a person can scan quickly. */
function chunkOrdinal(chunkId: string): string {
  const at = chunkId.lastIndexOf('#')
  return at >= 0 ? chunkId.slice(at + 1) : chunkId
}
</script>

<style scoped>
.stored {
  display: grid;
  grid-template-columns: minmax(120px, max-content) 1fr;
  column-gap: 16px;
  row-gap: 2px;
  align-items: baseline;
}
.stored dd {
  margin: 0;
  overflow-wrap: anywhere;
}
.locate-box {
  border-radius: 6px;
  border: 1px solid rgba(var(--v-theme-on-surface), 0.14);
  background: rgba(var(--v-theme-on-surface), 0.02);
}
.hit-span-preview {
  padding: 0.5rem 0.7rem;
  border-radius: 6px;
  border: 1px solid rgba(var(--v-theme-on-surface), 0.14);
  background: rgba(var(--v-theme-on-surface), 0.03);
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  line-height: 1.6;
}
.hit-span-mark {
  background-color: #fce588;
  color: #16191c;
  padding: 0.05em 0.18em;
  border-radius: 3px;
  border-bottom: 2px solid #8d5b00;
  text-decoration: underline;
  text-decoration-thickness: 1.5px;
  font-weight: 550;
}
.hit-span-ellipsis {
  color: rgb(var(--v-theme-on-surface-variant));
  padding: 0 0.15em;
}
@media (forced-colors: active) {
  .hit-span-mark {
    background-color: Mark;
    color: MarkText;
    outline: 2px solid Highlight;
    border-bottom: none;
  }
}
</style>
