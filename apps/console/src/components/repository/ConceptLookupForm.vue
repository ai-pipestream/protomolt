<template>
  <v-form @submit.prevent="emit('submit')">
    <v-row density="compact">
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="draft.accountId"
          label="Account ID"
          density="compact"
          hide-details
          autocorrect="off"
          autocapitalize="off"
          spellcheck="false"
          data-testid="concept-lookup-account"
        />
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="draft.schemeId"
          label="Concept scheme ID"
          placeholder="topics"
          density="compact"
          hide-details
          autocorrect="off"
          autocapitalize="off"
          spellcheck="false"
          data-testid="concept-lookup-scheme"
        />
      </v-col>
      <v-col cols="12" sm="4">
        <v-text-field
          v-model="draft.conceptId"
          label="Concept ID"
          placeholder="wind"
          density="compact"
          hide-details
          autocorrect="off"
          autocapitalize="off"
          spellcheck="false"
          data-testid="concept-lookup-concept"
        />
      </v-col>
      <v-col cols="6" sm="3">
        <v-checkbox
          v-model="draft.narrower"
          label="Include narrower concepts"
          density="compact"
          hide-details
          data-testid="concept-lookup-narrower"
        />
      </v-col>
      <v-col cols="6" sm="3">
        <v-checkbox
          v-model="draft.closeMatch"
          label="Include close matches"
          density="compact"
          hide-details
          data-testid="concept-lookup-close-match"
        />
      </v-col>
      <v-col cols="6" sm="3">
        <v-text-field
          v-model="draft.graphId"
          label="Graph ID (optional)"
          density="compact"
          hide-details
          autocorrect="off"
          autocapitalize="off"
          spellcheck="false"
          data-testid="concept-lookup-graph"
        />
      </v-col>
      <v-col cols="6" sm="3">
        <v-text-field
          v-model="draft.graphAddressId"
          label="Graph address ID (optional)"
          density="compact"
          hide-details
          autocorrect="off"
          autocapitalize="off"
          spellcheck="false"
          data-testid="concept-lookup-node"
        />
      </v-col>
    </v-row>

    <div class="d-flex align-center flex-wrap ga-2 mt-2">
      <v-btn
        type="submit"
        color="primary"
        size="small"
        :loading="loading"
        data-testid="concept-lookup-submit"
      >
        Find documents by concept
      </v-btn>
      <v-switch
        v-model="draft.includeTombstoned"
        label="Include tombstoned"
        density="compact"
        hide-details
        color="primary"
        class="ml-2"
        data-testid="concept-lookup-tombstoned"
      />
    </div>
  </v-form>
</template>

<script setup lang="ts">
import type { ConceptLookupDraft } from '@/repository/conceptBrowserCore'

/** Form fields for querying documents by SKOS ConceptRef. The parent browser owns the reactive draft. */
defineProps<{
  draft: ConceptLookupDraft
  loading: boolean
}>()

const emit = defineEmits<{
  submit: []
}>()
</script>
