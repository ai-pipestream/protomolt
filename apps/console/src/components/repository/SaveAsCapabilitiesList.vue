<template>
  <v-alert
    v-if="!view.hasAnyProviders"
    type="info"
    variant="tonal"
    class="mb-3"
    data-testid="save-as-empty-providers"
  >
    {{ view.emptyStateMessage }}
  </v-alert>

  <template v-else>
    <div v-if="view.selectable.length === 0" class="mb-3">
      <v-alert
        type="warning"
        variant="tonal"
        data-testid="save-as-no-compatible"
      >
        None of the enabled conversion providers are compatible with this protobuf source.
      </v-alert>
    </div>

    <div v-if="view.selectable.length > 0" class="mb-4">
      <div class="text-subtitle-2 mb-2">Compatible target formats</div>
      <div
        role="radiogroup"
        aria-label="Compatible target formats"
        class="d-flex flex-column ga-2"
        data-testid="save-as-compatible-list"
      >
        <v-sheet
          v-for="cap in view.selectable"
          :key="cap.key"
          rounded
          border
          class="pa-3 capability-card"
          :class="{ 'capability-card--selected': selectedKey === cap.key }"
          :data-testid="`save-as-capability-${cap.providerId}`"
        >
          <label class="d-flex align-start ga-3 capability-card__label">
            <input
              type="radio"
              name="save-as-capability"
              :value="cap.key"
              :checked="selectedKey === cap.key"
              :disabled="locked"
              class="mt-1"
              @change="emit('select', cap)"
            />
            <div class="flex-grow-1">
              <div class="d-flex align-center justify-space-between flex-wrap ga-2">
                <div class="d-flex align-center flex-wrap ga-2">
                  <FormatIcon :media-type="cap.mediaType" :filename="cap.extension" show-media-type />
                  <v-chip
                    v-if="cap.remediableByColumns"
                    size="x-small"
                    color="info"
                    variant="tonal"
                    label
                    data-testid="save-as-remediable-badge"
                  >
                    Requires column selection
                  </v-chip>
                </div>
                <span class="text-caption">
                  <code>{{ cap.providerId }}</code> · v{{ cap.providerVersion }}
                </span>
              </div>
              <div class="text-caption mt-1">
                Profile: <code>{{ cap.sourceProfile }}</code>
                <template v-if="cap.extension !== ''"> · Extension: <code>{{ cap.extension }}</code></template>
                <template v-if="cap.maxOutputBytes > 0n"> · Max output: {{ byteSize(cap.maxOutputBytes) }}</template>
              </div>
              <div
                v-if="cap.remediableByColumns"
                class="text-caption mt-1"
                data-testid="save-as-remediation-note"
              >
                Exclude unsupported columns (<code>{{ cap.incompatibleColumns.join(', ') }}</code>) in Parquet options below to export.
              </div>
              <div
                v-if="cap.lossDescription !== ''"
                class="text-body-2 mt-1 capability-loss"
                data-testid="save-as-loss-description"
              >
                Fidelity note: {{ cap.lossDescription }}
              </div>
            </div>
          </label>
        </v-sheet>
      </div>
    </div>

    <div v-if="view.incompatible.length > 0" class="mb-4" data-testid="save-as-incompatible-list">
      <div class="text-subtitle-2 mb-2">Incompatible providers for this source</div>
      <v-sheet
        v-for="cap in view.incompatible"
        :key="cap.key"
        rounded
        border
        class="pa-2 mb-2 capability-card capability-card--incompatible"
        :data-testid="`save-as-incompatible-${cap.providerId}`"
      >
        <div class="d-flex align-center justify-space-between flex-wrap ga-2">
          <FormatIcon :media-type="cap.mediaType" :filename="cap.extension" show-media-type />
          <v-chip size="x-small" color="warning" variant="tonal" label>Incompatible</v-chip>
        </div>
        <div class="text-caption mt-1">
          <code>{{ cap.providerId }}</code> ({{ cap.sourceProfile }}): {{ cap.incompatibilityReason }}
        </div>
      </v-sheet>
    </div>
  </template>
</template>

<script setup lang="ts">
import FormatIcon from '@/components/repository/FormatIcon.vue'
import { byteSize } from '@/repository/formatCore'
import type { SaveAsCapabilitiesView, SaveAsCapabilityItem } from '@/repository/saveAsCore'

defineProps<{
  view: SaveAsCapabilitiesView
  selectedKey: string
  locked: boolean
}>()

const emit = defineEmits<{
  select: [capability: SaveAsCapabilityItem]
}>()
</script>

<style scoped>
.capability-card {
  border-color: rgba(var(--v-theme-on-surface), 0.22);
  transition: border-color 0.12s ease, background-color 0.12s ease;
}

.capability-card--selected {
  border-color: rgb(var(--v-theme-primary));
  background-color: rgba(var(--v-theme-primary), 0.06);
}

.capability-card--incompatible {
  opacity: 0.85;
}

.capability-card__label {
  cursor: pointer;
}

.capability-loss {
  color: rgb(var(--v-theme-on-surface));
  opacity: 0.88;
}
</style>
