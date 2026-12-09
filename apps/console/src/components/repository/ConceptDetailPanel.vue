<template>
  <div class="rounded border pa-3" data-testid="concept-detail-panel">
    <div class="d-flex align-center flex-wrap ga-2 mb-2">
      <span class="text-subtitle-2">{{ concept.primaryLabel }}</span>
      <v-chip v-if="concept.primaryLang" size="x-small" variant="outlined">
        {{ concept.primaryLang }}
      </v-chip>
      <code class="text-caption">{{ concept.refKey }}</code>
      <v-chip v-if="concept.deprecated" size="x-small" color="warning" variant="tonal" data-testid="concept-deprecated-chip">
        deprecated
      </v-chip>
      <v-spacer />
      <v-btn
        v-if="embedded"
        size="x-small"
        color="primary"
        variant="flat"
        :data-testid="`concept-apply-btn-${concept.id}`"
        @click="emit('apply', concept)"
      >
        Apply to filter
      </v-btn>
      <v-btn
        size="x-small"
        color="primary"
        variant="tonal"
        :data-testid="`concept-query-btn-${concept.id}`"
        @click="emit('query', concept)"
      >
        Query documents
      </v-btn>
    </div>

    <div v-if="concept.iri !== null" class="text-caption mb-2" data-testid="concept-iri">
      <span class="text-medium-emphasis">IRI: </span>
      <a
        v-if="concept.safeIriHref !== null"
        :href="concept.safeIriHref"
        target="_blank"
        rel="noopener noreferrer"
        class="text-mono"
        data-testid="concept-iri-link"
      >{{ concept.iri }}</a>
      <code v-else data-testid="concept-iri-text">{{ concept.iri }}</code>
    </div>

    <div v-if="concept.replacedBy.length > 0" class="text-caption mb-2" data-testid="concept-replaced-by">
      <span class="text-medium-emphasis">Replaced by: </span>
      <span v-for="(rep, i) in concept.replacedBy" :key="rep.conceptId">
        <button
          v-if="rep.known"
          type="button"
          class="btn-link text-mono"
          :data-testid="`relation-replaced-by-${rep.conceptId}`"
          @click="emit('selectConcept', rep.conceptId)"
        >
          {{ rep.primaryLabel }} ({{ rep.conceptId }})
        </button>
        <code v-else>{{ rep.conceptId }} (unresolved)</code>
        <span v-if="i < concept.replacedBy.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.replaces.length > 0" class="text-caption mb-2" data-testid="concept-replaces">
      <span class="text-medium-emphasis">Replaces deprecated: </span>
      <span v-for="(pred, i) in concept.replaces" :key="pred.conceptId">
        <button
          type="button"
          class="btn-link text-mono"
          :data-testid="`relation-replaces-${pred.conceptId}`"
          @click="emit('selectConcept', pred.conceptId)"
        >
          {{ pred.primaryLabel }} ({{ pred.conceptId }})
        </button>
        <span v-if="i < concept.replaces.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.prefLabels.length > 1" class="text-caption mb-2" data-testid="concept-pref-labels">
      <span class="text-medium-emphasis">Preferred labels: </span>
      <span v-for="(lbl, i) in concept.prefLabels" :key="i">
        {{ lbl.text }}<span v-if="lbl.lang"> [{{ lbl.lang }}]</span><span v-if="i < concept.prefLabels.length - 1">; </span>
      </span>
    </div>

    <div v-if="concept.altLabels.length > 0" class="text-caption mb-2" data-testid="concept-alt-labels">
      <span class="text-medium-emphasis">Alternate labels: </span>
      <span v-for="(lbl, i) in concept.altLabels" :key="i">
        {{ lbl.text }}<span v-if="lbl.lang"> [{{ lbl.lang }}]</span><span v-if="i < concept.altLabels.length - 1">; </span>
      </span>
    </div>

    <div v-if="concept.notations.length > 0" class="text-caption mb-2" data-testid="concept-notations">
      <span class="text-medium-emphasis">Notations: </span>
      <span v-for="(n, i) in concept.notations" :key="i">
        <code>{{ n.value }}</code>
        <template v-if="n.datatypeIri !== null">
          (<a
            v-if="n.safeDatatypeHref !== null"
            :href="n.safeDatatypeHref"
            target="_blank"
            rel="noopener noreferrer"
            class="text-mono"
          >{{ n.datatypeIri }}</a><code v-else>{{ n.datatypeIri }}</code>)
        </template>
        <span v-if="i < concept.notations.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.definitions.length > 0" class="text-caption mb-2" data-testid="concept-definitions">
      <div class="text-medium-emphasis">Definition:</div>
      <div v-for="(def, i) in concept.definitions" :key="i">
        {{ def.text }}<span v-if="def.lang" class="text-medium-emphasis"> [{{ def.lang }}]</span>
      </div>
    </div>

    <div v-if="concept.scopeNotes.length > 0" class="text-caption mb-2" data-testid="concept-scope-notes">
      <div class="text-medium-emphasis">Scope note:</div>
      <div v-for="(note, i) in concept.scopeNotes" :key="i">
        {{ note.text }}<span v-if="note.lang" class="text-medium-emphasis"> [{{ note.lang }}]</span>
      </div>
    </div>

    <div v-if="concept.broader.length > 0" class="text-caption mb-1" data-testid="concept-broader">
      <span class="text-medium-emphasis">Broader: </span>
      <span v-for="(b, i) in concept.broader" :key="b.conceptId">
        <button
          v-if="b.known"
          type="button"
          class="btn-link text-mono"
          :data-testid="`relation-broader-${b.conceptId}`"
          @click="emit('selectConcept', b.conceptId)"
        >
          {{ b.primaryLabel }} ({{ b.conceptId }})
        </button>
        <code v-else>{{ b.conceptId }} (unresolved)</code>
        <span v-if="i < concept.broader.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.narrower.length > 0" class="text-caption mb-1" data-testid="concept-narrower">
      <span class="text-medium-emphasis">Narrower: </span>
      <span v-for="(n, i) in concept.narrower" :key="n.conceptId">
        <button
          type="button"
          class="btn-link text-mono"
          :data-testid="`relation-narrower-${n.conceptId}`"
          @click="emit('selectConcept', n.conceptId)"
        >
          {{ n.primaryLabel }} ({{ n.conceptId }})
        </button>
        <span v-if="i < concept.narrower.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.related.length > 0" class="text-caption mb-2" data-testid="concept-related">
      <span class="text-medium-emphasis">Related: </span>
      <span v-for="(r, i) in concept.related" :key="r.conceptId">
        <button
          v-if="r.known"
          type="button"
          class="btn-link text-mono"
          :data-testid="`relation-related-${r.conceptId}`"
          @click="emit('selectConcept', r.conceptId)"
        >
          {{ r.primaryLabel }} ({{ r.conceptId }})
        </button>
        <code v-else>{{ r.conceptId }} (unresolved)</code>
        <span v-if="i < concept.related.length - 1">, </span>
      </span>
    </div>

    <div v-if="concept.mappings.length > 0" class="text-caption mb-2" data-testid="concept-mappings">
      <div class="text-medium-emphasis">Cross-scheme mappings:</div>
      <div v-for="group in concept.mappings" :key="group.kind">
        <span>{{ group.label }}: </span>
        <span v-for="(target, i) in group.targets" :key="target.key">
          <button
            type="button"
            class="btn-link text-mono"
            :data-testid="`mapping-target-${target.key}`"
            @click="emit('selectCrossSchemeTarget', target.schemeId, target.conceptId)"
          >
            {{ target.key }}
          </button>
          <span v-if="i < group.targets.length - 1">, </span>
        </span>
      </div>
    </div>

    <div v-if="expansionPreview" class="text-caption mt-3 pt-2 border-t" data-testid="in-scheme-expansion-preview">
      <div class="text-medium-emphasis">
        In-scheme expansion preview (narrower: {{ narrower ? 'on' : 'off' }}, close_match:
        {{ closeMatch ? 'on' : 'off' }}):
      </div>
      <div v-if="expansionPreview.replacedRedirected" data-testid="expansion-redirected">
        Redirects deprecated <code>{{ expansionPreview.requestedId }}</code> to
        <code>{{ expansionPreview.canonicalIds.join(', ') }}</code>
      </div>
      <div>
        In-scheme concepts ({{ expansionPreview.inSchemeConcepts.length }}):
        <code v-for="(c, i) in expansionPreview.inSchemeConcepts" :key="c.id">
          {{ c.id }}<span v-if="i < expansionPreview.inSchemeConcepts.length - 1">, </span>
        </code>
      </div>
      <div v-if="expansionPreview.crossSchemeTargets.length > 0" data-testid="expansion-cross-scheme">
        Cross-scheme expansion targets:
        <code v-for="(t, i) in expansionPreview.crossSchemeTargets" :key="t.key">
          {{ t.key }} ({{ t.kind }})<span v-if="i < expansionPreview.crossSchemeTargets.length - 1">, </span>
        </code>
      </div>
      <div v-if="expansionPreview.unresolvedInScheme.length > 0" data-testid="expansion-unresolved">
        Unresolved in-scheme references:
        <code v-for="(u, i) in expansionPreview.unresolvedInScheme" :key="i">
          {{ u.fromId }} {{ u.relation }} {{ u.targetId }}<span v-if="i < expansionPreview.unresolvedInScheme.length - 1">, </span>
        </code>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import type { ConceptNodeView, InSchemeExpansionPreview } from '@/repository/conceptBrowserCore'

/** Detail view for a selected SKOS concept, its relations, cross-scheme mappings, and expansion preview. */
defineProps<{
  concept: ConceptNodeView
  expansionPreview: InSchemeExpansionPreview | null
  embedded: boolean
  narrower: boolean
  closeMatch: boolean
}>()

const emit = defineEmits<{
  selectConcept: [conceptId: string]
  selectCrossSchemeTarget: [schemeId: string, conceptId: string]
  apply: [concept: ConceptNodeView]
  query: [concept: ConceptNodeView]
}>()
</script>

<style scoped>
.btn-link {
  background: none;
  border: none;
  padding: 0;
  color: rgb(var(--v-theme-primary));
  text-decoration: underline;
  font: inherit;
  cursor: pointer;
}
</style>
