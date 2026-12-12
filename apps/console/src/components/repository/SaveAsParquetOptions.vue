<template>
  <div class="mb-4" data-testid="save-as-parquet-options">
    <div class="d-flex align-center justify-space-between flex-wrap ga-2 mb-2">
      <div class="text-subtitle-2">Parquet projection &amp; masking options</div>
      <v-btn
        size="small"
        variant="text"
        :loading="checkingOptions"
        :disabled="disabled || checkingOptions"
        data-testid="parquet-check-options-btn"
        @click="emit('checkOptions')"
      >
        Check options
      </v-btn>
    </div>

    <v-alert
      v-if="capability !== null && capability.remediableByColumns"
      type="info"
      variant="tonal"
      density="compact"
      class="mb-3"
      data-testid="parquet-column-remediation"
    >
      <div class="text-body-2">
        All-column export is unavailable because
        <code>{{ capability.incompatibleColumns.join(', ') }}</code>
        cannot be rendered directly to Parquet. Select a subset of compatible columns to proceed.
      </div>
      <div
        v-if="capability.fieldIncompatibilities.length > 0"
        class="text-caption mt-1"
        data-testid="parquet-incompatible-fields"
      >
        <div v-for="item in capability.fieldIncompatibilities" :key="item.fieldPath">
          <code>{{ item.fieldPath }}</code>: {{ item.reason }}
        </div>
      </div>
      <div class="d-flex align-center justify-space-between flex-wrap ga-2 mt-2">
        <span class="text-caption" data-testid="parquet-compatible-columns">
          Compatible columns: <code>{{ capability.compatibleColumns.join(', ') }}</code>
        </span>
        <v-btn
          size="x-small"
          variant="tonal"
          color="primary"
          :disabled="disabled"
          data-testid="parquet-use-compatible-columns-btn"
          @click="applyCompatibleColumns"
        >
          Use compatible columns
        </v-btn>
      </div>
    </v-alert>

    <v-alert
      v-if="optionsVerdict !== null"
      :type="optionsVerdict.compatible ? 'success' : 'warning'"
      variant="tonal"
      density="compact"
      class="mb-3"
      data-testid="parquet-options-verdict"
    >
      <template v-if="optionsVerdict.compatible">
        Selected Parquet options are compatible with this source.
      </template>
      <template v-else>
        {{ optionsVerdict.reason || 'Selected Parquet options are incompatible with this source.' }}
      </template>
    </v-alert>

    <v-row density="compact">
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.columnsText"
          :label="capability?.remediableByColumns ? 'Projected columns (required)' : 'Projected columns (optional)'"
          :hint="columnsHint"
          persistent-hint
          density="compact"
          variant="outlined"
          :disabled="disabled"
          data-testid="parquet-columns-input"
          @update:model-value="emit('edited')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.maxOutputBytesText"
          label="Max output bytes (optional)"
          hint="Whole bytes; leave blank for provider ceiling"
          persistent-hint
          density="compact"
          variant="outlined"
          inputmode="numeric"
          :disabled="disabled"
          data-testid="parquet-max-bytes-input"
          @update:model-value="emit('edited')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.maskedSensitivityClassesText"
          label="Masked sensitivity classes (optional)"
          :hint="PARQUET_CLASSES_HINT"
          persistent-hint
          density="compact"
          variant="outlined"
          :disabled="disabled"
          data-testid="parquet-sensitivity-input"
          @update:model-value="emit('edited')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-select
          v-model="form.maskStrategy"
          :items="maskStrategyItems"
          item-title="title"
          item-value="value"
          label="Mask strategy"
          density="compact"
          variant="outlined"
          hide-details="auto"
          :disabled="disabled"
          data-testid="parquet-mask-strategy-select"
          @update:model-value="emit('edited')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.mappingId"
          label="Mapping ID (optional)"
          density="compact"
          variant="outlined"
          hide-details="auto"
          :disabled="disabled"
          data-testid="parquet-mapping-id-input"
          @update:model-value="emit('edited')"
        />
      </v-col>
      <v-col cols="12" sm="6">
        <v-text-field
          v-model="form.policyId"
          label="Policy ID (optional)"
          density="compact"
          variant="outlined"
          hide-details="auto"
          :disabled="disabled"
          data-testid="parquet-policy-id-input"
          @update:model-value="emit('edited')"
        />
      </v-col>
    </v-row>
  </div>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import {
  PARQUET_CLASSES_HINT,
  PARQUET_COLUMNS_HINT,
  PARQUET_MASK_STRATEGY_CHOICES,
  type ParquetOptionsFormInput,
  type SaveAsCapabilityItem,
} from '@/repository/saveAsCore'

/**
 * Parquet projection and masking fields of the Save-as draft. The dialog owns the form; any edit
 * emits `edited` so the dialog can drop a settled attempt and clear stale option-check verdicts.
 */
const props = withDefaults(
  defineProps<{
    form: ParquetOptionsFormInput
    disabled: boolean
    capability?: SaveAsCapabilityItem | null
    checkingOptions?: boolean
    optionsVerdict?: { compatible: boolean; reason: string } | null
  }>(),
  {
    capability: null,
    checkingOptions: false,
    optionsVerdict: null,
  },
)
const emit = defineEmits<{
  edited: []
  checkOptions: []
}>()

const maskStrategyItems = PARQUET_MASK_STRATEGY_CHOICES

const columnsHint = computed(() => {
  if (props.capability?.remediableByColumns) {
    return `Comma-separated compatible columns (exclude ${props.capability.incompatibleColumns.join(', ')})`
  }
  return PARQUET_COLUMNS_HINT
})

function applyCompatibleColumns() {
  if (props.capability === null || props.capability.compatibleColumns.length === 0) return
  props.form.columnsText = props.capability.compatibleColumns.join(', ')
  emit('edited')
}
</script>
