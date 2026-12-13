<template>
  <v-text-field
    v-model="conceptSearch"
    label="Filter concepts (label, hidden label, notation, ID)"
    density="compact"
    hide-details
    clearable
    prepend-inner-icon="mdi-magnify"
    autocorrect="off"
    autocapitalize="off"
    spellcheck="false"
    class="mb-2"
    data-testid="scheme-concept-filter"
  />

  <div
    v-if="conceptSearch.trim() !== ''"
    class="rounded border pa-2"
    style="max-height: 360px; overflow-y: auto"
    data-testid="concept-filtered-list"
  >
    <div v-if="filteredConcepts.length === 0" class="text-caption text-medium-emphasis" data-testid="concept-filter-empty">
      No concepts in <code>{{ scheme.schemeId }}</code> match "{{ conceptSearch.trim() }}".
    </div>
    <div
      v-for="item in filteredConcepts"
      :key="item.id"
      class="d-flex align-center justify-space-between py-1 px-2 rounded cursor-pointer"
      :class="{ 'bg-surface-light': selectedConceptId === item.id }"
      :data-testid="`filtered-concept-${item.id}`"
      @click="emit('select', item.id)"
    >
      <div>
        <span class="text-body-2">{{ item.primaryLabel }}</span>
        <span class="text-caption text-mono text-medium-emphasis ml-1">({{ item.id }})</span>
        <v-chip v-if="item.deprecated" size="x-small" color="warning" variant="tonal" class="ml-1">deprecated</v-chip>
      </div>
    </div>
  </div>

  <div
    v-else
    role="tree"
    :aria-label="`Concept hierarchy for ${scheme.schemeId}`"
    class="rounded border pa-2"
    style="max-height: 360px; overflow-y: auto"
    data-testid="concept-hierarchy-tree"
  >
    <div
      v-for="row in visibleTreeRows"
      :key="row.key"
      role="treeitem"
      :aria-level="row.depth + 1"
      :aria-expanded="row.hasChildren ? row.expanded : undefined"
      :aria-selected="selectedConceptId === row.concept.id"
      class="d-flex align-center py-1 rounded"
      :class="{ 'bg-surface-light': selectedConceptId === row.concept.id }"
      :style="{ paddingLeft: `${row.depth * 16 + 4}px` }"
      :data-testid="`tree-row-${row.concept.id}`"
    >
      <button
        v-if="row.hasChildren"
        type="button"
        class="btn-plain mr-1 text-caption text-mono"
        :aria-label="`${row.expanded ? 'Collapse' : 'Expand'} ${row.concept.primaryLabel}`"
        :data-testid="`tree-toggle-${row.concept.id}`"
        @click.stop="emit('toggle', row.concept.id)"
      >
        {{ row.expanded ? '▾' : '▸' }}
      </button>
      <span v-else class="mr-3" />
      <button
        type="button"
        class="btn-plain text-left flex-grow-1"
        :data-testid="`tree-select-${row.concept.id}`"
        @click="emit('select', row.concept.id)"
      >
        <span class="text-body-2">{{ row.concept.primaryLabel }}</span>
        <span class="text-caption text-mono text-medium-emphasis ml-1">({{ row.concept.id }})</span>
        <v-chip v-if="row.concept.deprecated" size="x-small" color="warning" variant="tonal" class="ml-1">
          deprecated
        </v-chip>
        <v-chip v-if="row.cycleDetected" size="x-small" color="error" variant="tonal" class="ml-1">
          cycle guard
        </v-chip>
      </button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import {
  filterConcepts,
  type ConceptNodeView,
  type ConceptSchemeView,
  type ConceptTreeNode,
} from '@/repository/conceptBrowserCore'

/** Filterable list and cycle-guarded ARIA hierarchy tree for an active ConceptSchemeView. */
const props = defineProps<{
  scheme: ConceptSchemeView
  selectedConceptId: string | null
  expandedNodeIds: ReadonlySet<string>
}>()

const emit = defineEmits<{
  select: [conceptId: string]
  toggle: [conceptId: string]
}>()

interface FlatTreeRow {
  key: string
  concept: ConceptNodeView
  depth: number
  hasChildren: boolean
  expanded: boolean
  cycleDetected: boolean
}

const conceptSearch = ref('')

const filteredConcepts = computed<ConceptNodeView[]>(() =>
  filterConcepts(props.scheme, conceptSearch.value),
)

const visibleTreeRows = computed<FlatTreeRow[]>(() => {
  const out: FlatTreeRow[] = []
  const visit = (nodes: readonly ConceptTreeNode[], depth: number, pathKey: string) => {
    for (const node of nodes) {
      const key = `${pathKey}/${node.concept.id}`
      const hasChildren = node.children.length > 0
      const expanded = props.expandedNodeIds.has(node.concept.id)
      out.push({
        key,
        concept: node.concept,
        depth,
        hasChildren,
        expanded,
        cycleDetected: node.cycleDetected,
      })
      if (hasChildren && expanded) {
        visit(node.children, depth + 1, key)
      }
    }
  }
  visit(props.scheme.tree, 0, props.scheme.schemeId)
  return out
})
</script>

<style scoped>
.btn-plain {
  background: none;
  border: none;
  padding: 0;
  color: inherit;
  font: inherit;
  cursor: pointer;
}
</style>
