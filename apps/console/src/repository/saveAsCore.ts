/**
 * Pure view-models, request builders and options encoders for Repository Save-as
 * (`RepositorySinkService`): session access, sink sources, capability cards, Parquet options and
 * the publish request. Job lifecycle helpers live in `saveAsJobCore`, rendition provenance and
 * occurrence options in `saveAsProvenanceCore`.
 */
import { create, toBinary } from '@bufbuild/protobuf'
import type { ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import { ParquetMaskStrategy, ParquetRendererOptionsSchema } from '@/gen/ai/protomolt/proto/emit/parquet/v1/parquet_renderer_pb'
import {
  EntryAddressSchema,
  RenditionDescriptorSchema,
  WriteAttributionSchema,
  type EntryAddress,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  ArchiveRenditionSourceSchema,
  ConversionSpecSchema,
  DocumentPartSourceSchema,
  PublishRepositorySinkRequestSchema,
  RepositoryRevisionSourceSchema,
  SaveAsCompatibilityStatus,
  SinkDestinationSchema,
  SinkSourceSchema,
  type ListSaveAsCapabilitiesResponse,
  type PublishRepositorySinkRequest,
  type SaveAsCandidateOptions,
  type SaveAsCapability,
  type SinkSource,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { NodeAddressSchema, type NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import { RevisionSelectorSchema, type PartSelector } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import {
  classifyFormat,
  isProtobufMediaType,
  sanitizeDisplayMetadata,
  type FormatDescriptor,
} from './formatIcons'
import {
  buildOptionsAwareCapabilitiesRequest,
  buildSaveAsCandidateOptions,
  extractParquetColumnRemediation,
  hasValidRemediatedParquetColumns,
  validateRemediatedParquetColumns,
  type SaveAsFieldIncompatibilityItem,
} from './saveAsRemediationCore'
import { scopesIn } from './sessionWritersCore'
import {
  isProtoIdentifier,
  isSensitivityClass,
  PARQUET_MAX_OUTPUT_BYTES,
  parseOptionalNonNegativeBigInt,
  SaveAsInputError,
  splitCleanTokens,
  validateArchiveSlug,
  validateFreeFormIdentity,
  validateOptionId,
  validateParquetOptionId,
  validatePathSafeName,
} from './saveAsValidationCore'

export { SaveAsInputError } from './saveAsValidationCore'
export {
  buildSaveAsCandidateOptions,
  hasValidRemediatedParquetColumns,
  validateRemediatedParquetColumns,
  type SaveAsFieldIncompatibilityItem,
} from './saveAsRemediationCore'

export const PARQUET_OPTIONS_TYPE = 'ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions'
export const EMPTY_OPTIONS_TYPE = 'google.protobuf.Empty'
export const ZERO_PROVIDERS_MESSAGE = 'No Save-as conversion providers are enabled on this server.'

/**
 * The mask strategies as the Parquet renderer applies them (see `ParquetMaskStrategy`). Neither
 * removes a column: leaving a column out of the output is done with the column list.
 */
/**
 * What the column list does. The Parquet renderer expands an empty list to all of the row's
 * fields, so "blank" is the widest export, not a scalar-only one.
 */
export const PARQUET_COLUMNS_HINT =
  'Comma-separated top-level field names; leave blank to export every field, including nested, repeated and map fields'

/**
 * The masker compares a class to a field's declared sensitivity exactly, case included, so the
 * examples are written the way schemas declare them.
 */
export const PARQUET_CLASSES_HINT =
  'Comma-separated sensitivity classes, matched exactly as fields declare them, case included (e.g. pii, secret)'

export const PARQUET_MASK_STRATEGY_CHOICES: readonly { title: string; value: ParquetMaskStrategy }[] = [
  { title: 'Unspecified (redact when classes are set, otherwise no masking)', value: ParquetMaskStrategy.UNSPECIFIED },
  { title: 'Redact (strings become "***", other values are cleared)', value: ParquetMaskStrategy.REDACT },
  { title: 'Remove (values are cleared; the column stays unless left out of the column list)', value: ParquetMaskStrategy.REMOVE },
]

export interface SaveAsSessionAccess {
  readOnly: boolean
  reason: string | null
  principal: string | null
}

/**
 * Evaluates whether the signed-in console session can submit Save-as writes
 * in `accountId`. When session status is absent (null), returns advisory
 * non-blocking access so server authorization remains authoritative.
 */
export function evaluateSaveAsSessionAccess(
  session: ConsoleSessionStatus | null,
  accountId: string,
  sessionLookupFailure: string | null = null,
): SaveAsSessionAccess {
  if (session === null && sessionLookupFailure !== null) {
    // The lookup was made and failed. Nothing is known about this session, and offering
    // writes on that basis would hide the failure; reloading the page asks again.
    return {
      readOnly: true,
      reason: `Write access could not be confirmed (${sessionLookupFailure}). Reload to try again.`,
      principal: null,
    }
  }
  if (session === null) {
    return { readOnly: false, reason: null, principal: null }
  }
  if (!session.authenticated) {
    return {
      readOnly: true,
      reason: 'Sign in with a writer session to save derived renditions.',
      principal: null,
    }
  }
  // The account ID exactly as given: scopes name accounts verbatim.
  const acct = accountId
  const scopes = acct !== '' ? scopesIn(session.intakeWriters, acct) : session.intakeWriters
  if (scopes.length === 0) {
    return {
      readOnly: true,
      reason: acct !== ''
        ? `Session ${session.principal || '(signed-in)'} has read-only repository access for account ${acct}.`
        : `Session ${session.principal || '(signed-in)'} has read-only repository access.`,
      principal: session.principal || null,
    }
  }
  return {
    readOnly: false,
    reason: null,
    principal: session.principal || null,
  }
}

export interface ArchiveRenditionSourceInput {
  address: EntryAddress
  rendition: {
    name: string
    subKey?: string
    mediaType?: string
  }
  /** Explicit pinned entry version (> 0n) so Save-as binds to the viewed revision. */
  revision: bigint
  expectedSchemaFingerprint?: string
}

export interface DocumentPartSourceInput {
  address: NodeAddress
  selector: PartSelector
  /** Explicit pinned document revision (> 0n) so Save-as binds to the viewed revision. */
  revision: bigint
  occurrenceFieldPath?: string
  expectedSchemaFingerprint?: string
}

/** Build a `SinkSource` pinned to an exact archive entry version and rendition. */
export function buildArchiveRenditionSinkSource(input: ArchiveRenditionSourceInput): SinkSource {
  if (input.revision <= 0n) {
    throw new SaveAsInputError('Source revision: Save-as requires an explicit positive entry version.')
  }
  return create(SinkSourceSchema, {
    kind: {
      case: 'repositoryRevision',
      value: create(RepositoryRevisionSourceSchema, {
        target: {
          case: 'archiveRendition',
          value: create(ArchiveRenditionSourceSchema, {
            address: create(EntryAddressSchema, {
              // The viewed entry's own coordinates, exactly: " foo " and "foo" are two entries.
              accountId: input.address.accountId,
              archive: input.address.archive,
              entryId: input.address.entryId,
            }),
            revision: create(RevisionSelectorSchema, {
              selector: { case: 'revision', value: input.revision },
            }),
            rendition: create(RenditionDescriptorSchema, {
              name: input.rendition.name,
              subKey: input.rendition.subKey ?? '',
              mediaType: input.rendition.mediaType ?? '',
            }),
            expectedSchemaFingerprint: input.expectedSchemaFingerprint ?? '',
          }),
        },
      }),
    },
  })
}

/** Build a `SinkSource` pinned to an exact v2 document revision and part (plus optional occurrence path). */
export function buildDocumentPartSinkSource(input: DocumentPartSourceInput): SinkSource {
  if (input.revision <= 0n) {
    throw new SaveAsInputError('Source revision: Save-as requires an explicit positive document revision.')
  }
  return create(SinkSourceSchema, {
    kind: {
      case: 'repositoryRevision',
      value: create(RepositoryRevisionSourceSchema, {
        target: {
          case: 'documentPart',
          value: create(DocumentPartSourceSchema, {
            address: create(NodeAddressSchema, {
              accountId: input.address.accountId,
              graphId: input.address.graphId,
              graphAddressId: input.address.graphAddressId,
              docId: input.address.docId,
            }),
            revision: create(RevisionSelectorSchema, {
              selector: { case: 'revision', value: input.revision },
            }),
            selector: input.selector,
            occurrenceFieldPath: input.occurrenceFieldPath ?? '',
            expectedSchemaFingerprint: input.expectedSchemaFingerprint ?? '',
          }),
        },
      }),
    },
  })
}

export function buildListSaveAsCapabilitiesRequest(
  source: SinkSource,
  candidateOptions: readonly SaveAsCandidateOptions[] = [],
) {
  return buildOptionsAwareCapabilitiesRequest(source, candidateOptions)
}

/**
 * A capability's identity exactly as the server advertised it. A publish request must carry
 * these values unchanged: the server matches them exactly, so a shortened or cleaned label
 * names no capability at all.
 */
export interface SaveAsCapabilityWireIdentity {
  providerId: string
  providerVersion: string
  sourceProfile: string
  extension: string
}

export interface SaveAsCapabilityItem {
  key: string
  /** Display label; see {@link SaveAsCapabilityItem.wire} for the value sent to the server. */
  providerId: string
  /** Display label. */
  providerVersion: string
  /** Display label. */
  sourceProfile: string
  mediaType: string
  /** Display label. */
  extension: string
  wire: SaveAsCapabilityWireIdentity
  defaultRenditionName: string
  optionsType: string
  optionsFingerprint: string
  lossDescription: string
  maxInputBytes: bigint
  maxOutputBytes: bigint
  compatible: boolean
  remediableByColumns: boolean
  selectable: boolean
  compatibleColumns: string[]
  incompatibleColumns: string[]
  fieldIncompatibilities: SaveAsFieldIncompatibilityItem[]
  incompatibilityReason: string
  format: FormatDescriptor
  optionsKind: 'parquet' | 'empty' | 'generic-default'
}

export interface SaveAsCapabilitiesView {
  sourceSchemaType: string
  sourceSchemaFingerprint: string
  sourceRevision: bigint
  sourceSizeBytes: bigint
  compatible: SaveAsCapabilityItem[]
  remediable: SaveAsCapabilityItem[]
  selectable: SaveAsCapabilityItem[]
  incompatible: SaveAsCapabilityItem[]
  hasAnyProviders: boolean
  emptyStateMessage: string | null
}

function isDownloadableRenditionMediaType(mediaType: string): boolean {
  const normalized = mediaType.trim().toLowerCase()
  if (normalized === '') return false
  // External event transports (e.g. kafka:// or x-kafka) are never downloadable archive renditions.
  if (normalized.startsWith('kafka/') || normalized.includes('://')) return false
  return normalized.includes('/')
}

export function defaultRenditionSlotName(extension: string, providerId: string): string {
  let cleanedExt = extension.trim().toLowerCase()
  while (cleanedExt.startsWith('.')) {
    cleanedExt = cleanedExt.slice(1)
  }
  const candidate = cleanedExt !== '' ? cleanedExt : providerId.trim().toLowerCase()
  let slug = ''
  for (let i = 0; i < candidate.length; i++) {
    const c = candidate.charCodeAt(i)
    const isAlphaNum = (c >= 0x61 && c <= 0x7a) || (c >= 0x30 && c <= 0x39)
    if (isAlphaNum) {
      slug += candidate[i]
    } else if ((c === 0x2d || c === 0x5f || c === 0x2e || c === 0x3a) && slug !== '' && !slug.endsWith('-')) {
      slug += '-'
    }
  }
  while (slug.endsWith('-')) {
    slug = slug.slice(0, -1)
  }
  if (slug === '' || slug === 'parsed' || slug === 'original') {
    return slug === '' ? 'derived' : `${slug}-derived`
  }
  return slug.slice(0, 64)
}

function mapSaveAsCapability(entry: SaveAsCapability): SaveAsCapabilityItem | null {
  const cap = entry.capability
  if (cap === undefined) return null
  if (!isDownloadableRenditionMediaType(cap.mediaType)) return null

  const providerId = sanitizeDisplayMetadata(cap.providerId, 128)
  const providerVersion = sanitizeDisplayMetadata(cap.providerVersion, 64)
  const sourceProfile = sanitizeDisplayMetadata(cap.sourceProfile, 128)
  const mediaType = cap.mediaType.trim()
  const extension = sanitizeDisplayMetadata(cap.extension, 32)
  const optionsType = cap.optionsType.trim()
  const optionsFingerprint = cap.optionsFingerprint.trim()
  const lossDescription = sanitizeDisplayMetadata(cap.lossDescription, 512)
  const compatible = entry.status === SaveAsCompatibilityStatus.COMPATIBLE
  const incompatibilityReason = sanitizeDisplayMetadata(entry.incompatibilityReason, 512)

  const format = classifyFormat(mediaType, {
    filename: extension !== '' ? `output${extension.startsWith('.') ? extension : `.${extension}`}` : undefined,
    derived: true,
  })

  const optionsKind =
    optionsType === PARQUET_OPTIONS_TYPE
      ? 'parquet'
      : optionsType === '' || optionsType === EMPTY_OPTIONS_TYPE
        ? 'empty'
        : 'generic-default'

  const remediation = extractParquetColumnRemediation(entry, optionsKind, compatible)
  const selectable = compatible || remediation.remediableByColumns

  return {
    key: `${cap.providerId}@${cap.providerVersion}:${cap.sourceProfile}:${mediaType}`,
    providerId,
    providerVersion,
    sourceProfile,
    mediaType,
    extension,
    wire: {
      providerId: cap.providerId,
      providerVersion: cap.providerVersion,
      sourceProfile: cap.sourceProfile,
      extension: cap.extension,
    },
    defaultRenditionName: defaultRenditionSlotName(extension, cap.providerId),
    optionsType,
    optionsFingerprint,
    lossDescription,
    maxInputBytes: BigInt(cap.maxInputBytes),
    maxOutputBytes: BigInt(cap.maxOutputBytes),
    compatible,
    remediableByColumns: remediation.remediableByColumns,
    selectable,
    compatibleColumns: remediation.compatibleColumns,
    incompatibleColumns: remediation.incompatibleColumns,
    fieldIncompatibilities: remediation.fieldIncompatibilities,
    incompatibilityReason:
      incompatibilityReason !== ''
        ? incompatibilityReason
        : compatible
          ? ''
          : 'This conversion provider is incompatible with the selected protobuf source.',
    format,
    optionsKind,
  }
}

/**
 * Transform a `ListSaveAsCapabilitiesResponse` into compatible, option-remediable, and
 * genuinely incompatible provider lists, never inventing unconfigured formats when empty.
 */
export function describeSaveAsCapabilities(response: ListSaveAsCapabilitiesResponse): SaveAsCapabilitiesView {
  const compatible: SaveAsCapabilityItem[] = []
  const remediable: SaveAsCapabilityItem[] = []
  const incompatible: SaveAsCapabilityItem[] = []

  for (const raw of response.capabilities) {
    const item = mapSaveAsCapability(raw)
    if (item === null) continue
    if (item.compatible) {
      compatible.push(item)
    } else if (item.remediableByColumns) {
      remediable.push(item)
    } else {
      incompatible.push(item)
    }
  }

  const selectable = [...compatible, ...remediable]
  const hasAnyProviders = selectable.length > 0 || incompatible.length > 0
  return {
    sourceSchemaType: sanitizeDisplayMetadata(response.sourceSchemaType, 256),
    sourceSchemaFingerprint: sanitizeDisplayMetadata(response.sourceSchemaFingerprint, 128),
    sourceRevision: response.resolvedSourceRevision,
    sourceSizeBytes: response.sourceSizeBytes,
    compatible,
    remediable,
    selectable,
    incompatible,
    hasAnyProviders,
    emptyStateMessage: hasAnyProviders ? null : ZERO_PROVIDERS_MESSAGE,
  }
}

export interface ParquetOptionsFormInput {
  /** Comma- or newline-separated top-level protobuf field names; empty means every field. */
  columnsText: string
  /** Comma- or newline-separated sensitivity classes to mask. */
  maskedSensitivityClassesText: string
  maskStrategy: ParquetMaskStrategy
  /** Optional positive decimal integer limit in bytes; empty or "0" uses capability default. */
  maxOutputBytesText: string
  mappingId: string
  policyId: string
}

/**
 * Validate and serialize `ParquetRendererOptions` into canonical binary protobuf.
 */
export function encodeParquetRendererOptions(
  form: ParquetOptionsFormInput,
  capabilityMaxOutputBytes = 0n,
): { bytes: Uint8Array; mappingId: string; policyId: string } {
  const columns = splitCleanTokens(form.columnsText)
  if (columns.length === 0 && form.columnsText.trim() !== '') {
    // Something was typed and it names no column. An empty list means every field, so this
    // is refused instead of being read as "export everything".
    throw new SaveAsInputError('Projected columns: no field name found; clear the box to export every field.')
  }
  if (columns.length > 512) {
    throw new SaveAsInputError('Projected columns: at most 512 columns can be named.')
  }
  const seenColumns = new Set<string>()
  for (const col of columns) {
    if (col.includes('.')) {
      throw new SaveAsInputError(`Projected columns: '${col}' must be a top-level field name without dots.`)
    }
    if (!isProtoIdentifier(col)) {
      throw new SaveAsInputError(`Projected columns: '${col}' is not a valid protobuf field identifier.`)
    }
    if (seenColumns.has(col)) {
      throw new SaveAsInputError(`Projected columns: duplicate column '${col}'.`)
    }
    seenColumns.add(col)
  }

  const sensitivityClasses = splitCleanTokens(form.maskedSensitivityClassesText)
  if (sensitivityClasses.length === 0 && form.maskedSensitivityClassesText.trim() !== '') {
    throw new SaveAsInputError('Sensitivity classes: no class name found; clear the box to mask nothing.')
  }
  const seenClasses = new Set<string>()
  for (const cls of sensitivityClasses) {
    if (!isSensitivityClass(cls)) {
      throw new SaveAsInputError(`Sensitivity classes: '${cls}' contains invalid characters.`)
    }
    if (!seenClasses.has(cls)) {
      seenClasses.add(cls)
    }
  }
  const uniqueClasses = [...seenClasses]
  if (uniqueClasses.length > 128) {
    throw new SaveAsInputError('Sensitivity classes: at most 128 classes can be named.')
  }

  // Classes with the strategy left unspecified are valid: the renderer then redacts.
  if (uniqueClasses.length === 0 && form.maskStrategy !== ParquetMaskStrategy.UNSPECIFIED) {
    // The renderer refuses a strategy with nothing to apply it to; say so here instead of
    // letting every such job fail.
    throw new SaveAsInputError('Sensitivity classes: name at least one class for the chosen mask strategy.')
  }

  const maxOutputBytes = parseOptionalNonNegativeBigInt(form.maxOutputBytesText, 'Max output bytes')
  if (maxOutputBytes > PARQUET_MAX_OUTPUT_BYTES) {
    throw new SaveAsInputError(
      `Max output bytes: must be at most ${PARQUET_MAX_OUTPUT_BYTES.toString()} (64 MiB), the limit of the Parquet options.`,
    )
  }
  if (capabilityMaxOutputBytes > 0n && maxOutputBytes > capabilityMaxOutputBytes) {
    throw new SaveAsInputError(
      `Max output bytes: ${maxOutputBytes.toString()} exceeds provider ceiling of ${capabilityMaxOutputBytes.toString()} bytes.`,
    )
  }

  const mappingId = validateParquetOptionId(form.mappingId, 'Mapping ID')
  const policyId = validateParquetOptionId(form.policyId, 'Policy ID')

  const message = create(ParquetRendererOptionsSchema, {
    columns,
    maskedSensitivityClasses: uniqueClasses,
    maskStrategy: form.maskStrategy,
    maxOutputBytes,
    mappingId,
    policyId,
  })
  return {
    bytes: toBinary(ParquetRendererOptionsSchema, message),
    mappingId,
    policyId,
  }
}

export interface SaveAsDestinationInput {
  accountId: string
  archive: string
  entryId: string
  renditionName: string
  subKey?: string
  preconditionMode: 'unconditional' | 'expected-version' | 'create-only'
  expectedDestinationVersionText?: string
  writtenByModule?: string
}

export interface BuildPublishSaveAsInput {
  operationId: string
  source: SinkSource
  capability: SaveAsCapabilityItem
  destination: SaveAsDestinationInput
  parquetOptions?: ParquetOptionsFormInput
  genericMappingId?: string
  genericPolicyId?: string
  async?: boolean
}

/**
 * Construct a validated `PublishRepositorySinkRequest` bound to a deterministic
 * `operationId`, pinned `SinkSource`, compatible `SaveAsCapabilityItem`, and
 * explicit `SinkDestination`.
 */
export function buildPublishSaveAsRequest(input: BuildPublishSaveAsInput): PublishRepositorySinkRequest {
  const operationId = input.operationId.trim()
  if (operationId === '') {
    throw new SaveAsInputError('Operation ID: required.')
  }
  if (!input.capability.selectable) {
    throw new SaveAsInputError('Conversion provider: selected capability is incompatible with this source.')
  }

  const accountId = validateFreeFormIdentity(input.destination.accountId, 'Destination account', 200)
  const archive = validateArchiveSlug(input.destination.archive, 'Destination archive')
  const entryId = validateFreeFormIdentity(input.destination.entryId, 'Destination entry ID', 500)
  const renditionName = validatePathSafeName(input.destination.renditionName, 'Rendition name')
  if (renditionName === 'parsed' && !isProtobufMediaType(input.capability.mediaType)) {
    throw new SaveAsInputError("Rendition name: converted non-protobuf renditions cannot overwrite the 'parsed' protobuf slot.")
  }
  const subKeyRaw = input.destination.subKey ?? ''
  const subKey = subKeyRaw !== '' ? validatePathSafeName(subKeyRaw, 'Rendition sub-key') : ''

  let expectedDestinationVersion = 0n
  let createOnly = false
  if (input.destination.preconditionMode === 'create-only') {
    createOnly = true
  } else if (input.destination.preconditionMode === 'expected-version') {
    expectedDestinationVersion = parseOptionalNonNegativeBigInt(
      input.destination.expectedDestinationVersionText ?? '',
      'Expected destination version',
    )
    if (expectedDestinationVersion <= 0n) {
      throw new SaveAsInputError('Expected destination version: must be at least 1 when version precondition is selected.')
    }
  }

  let optionsBytes: Uint8Array = new Uint8Array(0)
  let mappingId = validateOptionId(input.genericMappingId ?? '', 'Mapping ID')
  let policyId = validateOptionId(input.genericPolicyId ?? '', 'Policy ID')

  if (input.capability.optionsKind === 'parquet') {
    const parquetForm = input.parquetOptions ?? {
      columnsText: '',
      maskedSensitivityClassesText: '',
      maskStrategy: ParquetMaskStrategy.UNSPECIFIED,
      maxOutputBytesText: '',
      mappingId: '',
      policyId: '',
    }
    validateRemediatedParquetColumns(parquetForm.columnsText, input.capability)
    const encoded = encodeParquetRendererOptions(parquetForm, input.capability.maxOutputBytes)
    optionsBytes = encoded.bytes
    mappingId = encoded.mappingId
    policyId = encoded.policyId
  }

  return create(PublishRepositorySinkRequestSchema, {
    operationId,
    source: input.source,
    conversion: create(ConversionSpecSchema, {
      providerId: input.capability.wire.providerId,
      providerVersion: input.capability.wire.providerVersion,
      sourceProfile: input.capability.wire.sourceProfile,
      mediaType: input.capability.mediaType,
      extension: input.capability.wire.extension,
      optionsType: input.capability.optionsType,
      optionsFingerprint: input.capability.optionsFingerprint,
      options: optionsBytes,
      mappingId,
      policyId,
    }),
    destination: create(SinkDestinationSchema, {
      address: create(EntryAddressSchema, {
        accountId,
        archive,
        entryId,
      }),
      rendition: create(RenditionDescriptorSchema, {
        name: renditionName,
        subKey,
        mediaType: input.capability.mediaType,
      }),
      expectedDestinationVersion,
      createOnly,
      writtenBy: create(WriteAttributionSchema, {
        module: (input.destination.writtenByModule ?? '').trim(),
      }),
    }),
    async: input.async ?? true,
  })
}
