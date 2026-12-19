<template>
  <v-card v-if="visible" class="mb-4" border variant="flat" data-testid="source-span-panel">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <v-icon size="small">mdi-marker</v-icon>
      <span>Bound source-span highlight</span>
      <v-chip v-if="sourceLabel" size="x-small" variant="tonal" class="text-mono" data-testid="highlight-source-label">
        {{ sourceLabel }}
      </v-chip>
      <v-chip v-if="spanSummary" size="x-small" variant="tonal" class="text-mono" data-testid="highlight-span-summary">
        {{ spanSummary }}
      </v-chip>
      <v-chip v-if="boundRevision !== null" size="x-small" variant="tonal" class="text-mono">
        bound rev {{ boundRevision }}
      </v-chip>
      <v-spacer />
      <v-btn
        v-if="hasQueryHighlight"
        size="x-small"
        variant="text"
        data-testid="clear-highlight"
        @click="emit('clearQueryHighlight')"
      >
        Clear highlight
      </v-btn>
    </v-card-title>

    <v-card-text>
      <div v-if="segmentation && segmentation.segments.length > 0" class="mb-3">
        <div class="text-caption text-medium-emphasis mb-1">
          Segments in <span class="text-mono">chunks {{ segmentation.segmentationId }}</span>
          ({{ segmentation.segments.length }}):
        </div>
        <div class="d-flex flex-wrap ga-1" role="group" aria-label="Segmentation segments">
          <v-btn
            v-for="(seg, idx) in segmentation.segments"
            :key="seg.segmentId || idx"
            size="x-small"
            :variant="selectedSegmentIndex === idx ? 'flat' : 'tonal'"
            :color="selectedSegmentIndex === idx ? 'primary' : undefined"
            class="text-mono"
            :aria-pressed="selectedSegmentIndex === idx"
            :data-testid="`select-segment-${idx}`"
            @click="selectSegment(idx)"
          >
            #{{ seg.ordinal }} {{ seg.segmentId }} [{{ seg.start }}..{{ seg.end }})
          </v-btn>
        </div>
      </div>

      <v-progress-linear v-if="sourceBusy" indeterminate class="mb-2" data-testid="highlight-loading" />

      <v-alert
        v-if="result && !result.ok && result.kind === 'revision-mismatch'"
        type="warning"
        variant="tonal"
        density="compact"
        class="mb-2"
        data-testid="highlight-revision-mismatch"
      >
        <div class="d-flex align-center flex-wrap ga-2">
          <span>{{ result.reason }}</span>
          <v-btn
            v-if="result.boundRevision !== undefined"
            size="small"
            variant="tonal"
            data-testid="jump-bound-revision"
            @click="emit('openBoundRevision', result.boundRevision)"
          >
            Open bound revision {{ result.boundRevision }}
          </v-btn>
        </div>
      </v-alert>

      <v-alert
        v-else-if="sourceError"
        type="warning"
        variant="tonal"
        density="compact"
        class="mb-2"
        data-testid="highlight-source-error"
      >
        {{ sourceError }}
      </v-alert>

      <v-alert
        v-else-if="result && !result.ok"
        type="error"
        variant="tonal"
        density="compact"
        class="mb-2"
        data-testid="highlight-error"
      >
        {{ result.reason }}
      </v-alert>

      <template v-else-if="result && result.ok">
        <div class="d-flex align-center flex-wrap ga-2 mb-2">
          <v-chip size="x-small" color="success" variant="tonal" class="text-mono" data-testid="highlight-verified">
            SHA-256 verified ({{ result.utf8Length }} UTF-8 B)
          </v-chip>
          <v-btn
            v-if="result.truncatedBefore || result.truncatedAfter || showFullSource"
            size="x-small"
            variant="tonal"
            data-testid="toggle-full-context"
            @click="showFullSource = !showFullSource"
          >
            {{ showFullSource ? 'Show context window' : 'Show full source text' }}
          </v-btn>
          <v-btn
            size="x-small"
            variant="text"
            data-testid="scroll-to-match"
            @click="scrollToMark"
          >
            Scroll to match
          </v-btn>
        </div>
        <div ref="containerRef" class="span-source-box text-body-2" data-testid="highlight-source-text">
          <span v-if="!showFullSource && result.truncatedBefore" class="span-ellipsis" aria-hidden="true">…</span><span>{{ showFullSource ? result.before : result.contextBefore }}</span><mark ref="markRef" class="span-highlight-mark" data-testid="highlight-mark">{{ result.match }}</mark><span>{{ showFullSource ? result.after : result.contextAfter }}</span><span v-if="!showFullSource && result.truncatedAfter" class="span-ellipsis" aria-hidden="true">…</span>
        </div>
      </template>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { computed, nextTick, ref, watch } from 'vue'
import {
  offsetUnitLabel,
  resolveHighlightedSpan,
  type SpanHighlightResult,
} from '@/repository/sourceSpanHighlight'
import type {
  ParsedHighlightQuery,
  ReflectedSegmentationView,
} from '@/repository/sourceSpanQuery'

const props = defineProps<{
  pinnedRevision: bigint | null
  queryHighlight: ParsedHighlightQuery | null
  segmentation: ReflectedSegmentationView | null
  resolvedSourceText: string | null
  sourceBusy: boolean
  sourceError: string | null
}>()

const emit = defineEmits<{
  openBoundRevision: [revision: bigint]
  clearQueryHighlight: []
}>()

const selectedSegmentIndex = ref(0)
const showFullSource = ref(false)
const markRef = ref<HTMLElement | null>(null)

const hasQueryHighlight = computed(() => props.queryHighlight !== null)
const visible = computed(
  () => props.queryHighlight !== null || (props.segmentation !== null && props.segmentation.segments.length > 0),
)

const activeSegment = computed(() => {
  if (!props.segmentation || props.segmentation.segments.length === 0) return null
  const idx = Math.min(Math.max(0, selectedSegmentIndex.value), props.segmentation.segments.length - 1)
  return props.segmentation.segments[idx] ?? null
})

const boundRevision = computed<bigint | null>(() => {
  if (props.queryHighlight?.boundRevision !== null && props.queryHighlight?.boundRevision !== undefined) {
    return props.queryHighlight.boundRevision
  }
  return props.pinnedRevision
})

const sourceLabel = computed(() => {
  if (props.segmentation) {
    if (props.segmentation.fieldPath) return props.segmentation.fieldPath
    if (props.segmentation.derivedText) return `derived:${props.segmentation.derivedText.derivationId}`
  }
  if (props.queryHighlight?.sourceFieldPath) return props.queryHighlight.sourceFieldPath
  if (props.queryHighlight?.derivedTextId) return `derived:${props.queryHighlight.derivedTextId}`
  return ''
})

const spanSummary = computed(() => {
  if (props.segmentation && activeSegment.value) {
    return `[${activeSegment.value.start}..${activeSegment.value.end}) ${offsetUnitLabel(props.segmentation.offsetUnit)}`
  }
  if (props.queryHighlight) {
    return `[${props.queryHighlight.startOffset}..${props.queryHighlight.endOffset}) ${offsetUnitLabel(props.queryHighlight.offsetUnit)}`
  }
  return ''
})

const result = computed<SpanHighlightResult | null>(() => {
  // A malformed link is refused outright rather than read as "no binding" or "no revision".
  if (props.queryHighlight?.error) {
    return { ok: false, kind: 'invalid-link', reason: props.queryHighlight.error }
  }
  // Check revision mismatch first so stale offsets never apply even before reading bytes.
  if (
    props.queryHighlight?.boundRevision !== null
    && props.queryHighlight?.boundRevision !== undefined
    && props.pinnedRevision !== null
    && props.queryHighlight.boundRevision !== props.pinnedRevision
  ) {
    return resolveHighlightedSpan('', {
      startOffset: props.queryHighlight.startOffset,
      endOffset: props.queryHighlight.endOffset,
      offsetUnit: props.queryHighlight.offsetUnit,
      sourceTextBinding: props.queryHighlight.sourceTextBinding,
      boundRevision: props.queryHighlight.boundRevision,
      viewedRevision: props.pinnedRevision,
    })
  }
  if (props.sourceBusy || props.sourceError || props.resolvedSourceText === null) {
    return null
  }
  if (props.segmentation && activeSegment.value) {
    return resolveHighlightedSpan(props.resolvedSourceText, {
      startOffset: activeSegment.value.start,
      endOffset: activeSegment.value.end,
      offsetUnit: props.segmentation.offsetUnit,
      sourceTextBinding: props.segmentation.binding,
      boundRevision: props.pinnedRevision,
      viewedRevision: props.pinnedRevision,
      expectedText: activeSegment.value.text,
    })
  }
  if (props.queryHighlight) {
    return resolveHighlightedSpan(props.resolvedSourceText, {
      startOffset: props.queryHighlight.startOffset,
      endOffset: props.queryHighlight.endOffset,
      offsetUnit: props.queryHighlight.offsetUnit,
      sourceTextBinding: props.queryHighlight.sourceTextBinding,
      boundRevision: props.queryHighlight.boundRevision,
      viewedRevision: props.pinnedRevision,
    })
  }
  return null
})

function selectSegment(index: number) {
  selectedSegmentIndex.value = index
}

function scrollToMark() {
  if (typeof markRef.value?.scrollIntoView === 'function') {
    markRef.value.scrollIntoView({ block: 'center', behavior: 'instant' })
  }
}

watch(
  () => props.segmentation,
  (seg) => {
    if (!seg) {
      selectedSegmentIndex.value = 0
      return
    }
    if (props.queryHighlight) {
      const matchIdx = seg.segments.findIndex(
        (s) =>
          String(s.start) === props.queryHighlight?.startOffset
          && String(s.end) === props.queryHighlight?.endOffset,
      )
      selectedSegmentIndex.value = matchIdx >= 0 ? matchIdx : 0
    } else {
      selectedSegmentIndex.value = 0
    }
  },
  { immediate: true },
)

watch(
  () => (result.value?.ok ? `${result.value.utf16Start}:${result.value.utf16End}:${showFullSource.value}` : ''),
  async (key) => {
    if (!key) return
    await nextTick()
    scrollToMark()
  },
)
</script>

<style scoped>
.span-source-box {
  max-height: 22rem;
  overflow-y: auto;
  padding: 0.75rem 0.9rem;
  border-radius: 6px;
  border: 1px solid rgba(var(--v-theme-on-surface), 0.16);
  background: rgba(var(--v-theme-on-surface), 0.03);
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  line-height: 1.65;
}

.span-highlight-mark {
  background-color: #fce588;
  color: #16191c;
  padding: 0.06em 0.2em;
  border-radius: 3px;
  border-bottom: 2px solid #8d5b00;
  text-decoration: underline;
  text-decoration-thickness: 1.5px;
  font-weight: 550;
}

.span-ellipsis {
  color: rgb(var(--v-theme-on-surface-variant));
  padding: 0 0.2em;
}

@media (forced-colors: active) {
  .span-highlight-mark {
    background-color: Mark;
    color: MarkText;
    outline: 2px solid Highlight;
    border-bottom: none;
  }
}
</style>
