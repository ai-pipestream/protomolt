/**
 * Options-aware capability remediation helpers for Repository Save-as (`RepositorySinkService`):
 * extracts structured `SaveAsOptionRemediation` diagnostics, validates column-exclusion selections
 * for `ParquetRendererOptions`, and builds `ListSaveAsCapabilitiesRequest` probes carrying
 * `SaveAsCandidateOptions`.
 */
import { create } from '@bufbuild/protobuf'
import {
  ListSaveAsCapabilitiesRequestSchema,
  SaveAsCandidateOptionsSchema,
  type ListSaveAsCapabilitiesRequest,
  type SaveAsCandidateOptions,
  type SaveAsCapability,
  type SinkSource,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { sanitizeDisplayMetadata } from './formatIcons'
import {
  isProtoIdentifier,
  SaveAsInputError,
  splitCleanTokens,
} from './saveAsValidationCore'

export const COLUMNS_OPTION_FIELD = 'columns'

export interface SaveAsFieldIncompatibilityItem {
  optionField: string
  topLevelField: string
  fieldPath: string
  reason: string
}

export interface SaveAsColumnRemediation {
  remediableByColumns: boolean
  compatibleColumns: string[]
  incompatibleColumns: string[]
  fieldIncompatibilities: SaveAsFieldIncompatibilityItem[]
}

export interface RemediableColumnConstraint {
  compatible: boolean
  remediableByColumns: boolean
  compatibleColumns: readonly string[]
  incompatibleColumns: readonly string[]
}

/**
 * Extract structured column-exclusion remediation metadata from a `SaveAsCapability` entry.
 */
export function extractParquetColumnRemediation(
  entry: SaveAsCapability,
  optionsKind: 'parquet' | 'empty' | 'generic-default',
  compatible: boolean,
): SaveAsColumnRemediation {
  const rawRemediation = entry.optionRemediation
  if (rawRemediation === undefined) {
    return {
      remediableByColumns: false,
      compatibleColumns: [],
      incompatibleColumns: [],
      fieldIncompatibilities: [],
    }
  }

  const compatibleColumns: string[] = []
  const seenCompatible = new Set<string>()
  for (const col of rawRemediation.compatibleValues) {
    const trimmed = col.trim()
    if (trimmed !== '' && isProtoIdentifier(trimmed) && !seenCompatible.has(trimmed)) {
      seenCompatible.add(trimmed)
      compatibleColumns.push(trimmed)
    }
  }

  const fieldIncompatibilities: SaveAsFieldIncompatibilityItem[] = []
  const incompatibleColumns: string[] = []
  const seenIncompatible = new Set<string>()
  for (const item of rawRemediation.fieldIncompatibilities) {
    const optionField = sanitizeDisplayMetadata(item.optionField, 128)
    const topLevelField = item.topLevelField.trim()
    const fieldPath = sanitizeDisplayMetadata(item.fieldPath, 512)
    const reason = sanitizeDisplayMetadata(item.reason, 512)
    if (fieldPath === '') continue
    fieldIncompatibilities.push({
      optionField,
      topLevelField: sanitizeDisplayMetadata(topLevelField, 128),
      fieldPath,
      reason,
    })
    if (topLevelField !== '' && isProtoIdentifier(topLevelField) && !seenIncompatible.has(topLevelField)) {
      seenIncompatible.add(topLevelField)
      incompatibleColumns.push(topLevelField)
    }
  }

  const remediableByColumns =
    !compatible &&
    optionsKind === 'parquet' &&
    rawRemediation.remediable &&
    rawRemediation.optionField.trim() === COLUMNS_OPTION_FIELD &&
    compatibleColumns.length > 0

  return {
    remediableByColumns,
    compatibleColumns,
    incompatibleColumns,
    fieldIncompatibilities,
  }
}

/**
 * Validate that `columnsText` selects a valid non-empty subset excluding incompatible columns when
 * a Parquet capability requires column-exclusion remediation.
 */
export function validateRemediatedParquetColumns(
  columnsText: string,
  constraint: RemediableColumnConstraint,
): void {
  if (constraint.compatible || !constraint.remediableByColumns) {
    return
  }
  const columns = splitCleanTokens(columnsText)
  if (columns.length === 0) {
    const excluded = constraint.incompatibleColumns.join(', ')
    const detail = excluded !== '' ? ` (${excluded})` : ''
    throw new SaveAsInputError(
      `Projected columns: select at least one compatible column so unsupported fields${detail} are excluded.`,
    )
  }
  const incompatibleSet = new Set(constraint.incompatibleColumns)
  const compatibleSet = new Set(constraint.compatibleColumns)
  for (const col of columns) {
    if (col.includes('.') || !isProtoIdentifier(col)) {
      throw new SaveAsInputError(`Projected columns: '${col}' is not a valid top-level protobuf field identifier.`)
    }
    if (incompatibleSet.has(col)) {
      throw new SaveAsInputError(
        `Projected columns: '${col}' is incompatible with Parquet export and must be excluded.`,
      )
    }
    if (compatibleSet.size > 0 && !compatibleSet.has(col)) {
      throw new SaveAsInputError(
        `Projected columns: '${col}' is not among the compatible columns (${constraint.compatibleColumns.join(', ')}).`,
      )
    }
  }
}

/**
 * Returns true when `columnsText` satisfies all identifier, uniqueness, and column-remediation
 * rules for `constraint`.
 */
export function hasValidRemediatedParquetColumns(
  columnsText: string,
  constraint: RemediableColumnConstraint,
): boolean {
  if (constraint.compatible || !constraint.remediableByColumns) {
    return true
  }
  try {
    validateRemediatedParquetColumns(columnsText, constraint)
    const tokens = splitCleanTokens(columnsText)
    return new Set(tokens).size === tokens.length
  } catch {
    return false
  }
}

/**
 * Build a `SaveAsCandidateOptions` message for options-aware `ListSaveAsCapabilities` discovery.
 */
export function buildSaveAsCandidateOptions(
  providerId: string,
  optionsType: string,
  optionsBytes: Uint8Array,
): SaveAsCandidateOptions {
  return create(SaveAsCandidateOptionsSchema, {
    providerId,
    optionsType,
    options: optionsBytes,
  })
}

/**
 * Build an options-aware `ListSaveAsCapabilitiesRequest` carrying optional `candidateOptions`.
 */
export function buildOptionsAwareCapabilitiesRequest(
  source: SinkSource,
  candidateOptions: readonly SaveAsCandidateOptions[] = [],
): ListSaveAsCapabilitiesRequest {
  return create(ListSaveAsCapabilitiesRequestSchema, {
    source,
    candidateOptions: [...candidateOptions],
  })
}
