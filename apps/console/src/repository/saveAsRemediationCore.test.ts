import { create, fromBinary } from '@bufbuild/protobuf'
import { describe, expect, it } from 'vitest'
import { ParquetRendererOptionsSchema } from '@/gen/ai/protomolt/proto/emit/parquet/v1/parquet_renderer_pb'
import { RendererCapabilitySchema } from '@/gen/ai/protomolt/proto/emit/v1/renderer_pb'
import { EntryAddressSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  ListSaveAsCapabilitiesResponseSchema,
  SaveAsCapabilitySchema,
  SaveAsCompatibilityStatus,
  SaveAsFieldIncompatibilitySchema,
  SaveAsOptionRemediationSchema,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import {
  buildArchiveRenditionSinkSource,
  buildListSaveAsCapabilitiesRequest,
  buildPublishSaveAsRequest,
  buildSaveAsCandidateOptions,
  describeSaveAsCapabilities,
  encodeParquetRendererOptions,
  hasValidRemediatedParquetColumns,
  PARQUET_OPTIONS_TYPE,
  SaveAsInputError,
  validateRemediatedParquetColumns,
} from './saveAsCore'
import { ParquetMaskStrategy } from '@/gen/ai/protomolt/proto/emit/parquet/v1/parquet_renderer_pb'

const parquetCapability = create(RendererCapabilitySchema, {
  providerId: 'ai.protomolt.emit.parquet.single',
  providerVersion: '1.0',
  sourceProfile: 'protobuf.single_message',
  mediaType: 'application/vnd.apache.parquet',
  extension: 'parquet',
  optionsType: PARQUET_OPTIONS_TYPE,
  optionsFingerprint: 'fp-parquet-1',
  lossDescription: 'Derived columnar representation.',
  maxInputBytes: 16_777_216,
  maxOutputBytes: 33_554_432,
})

describe('saveAsRemediationCore', () => {
  it('partitions column-remediable Parquet capabilities into selectable while keeping zero-column Any schemas incompatible', () => {
    const remediableParquet = create(SaveAsCapabilitySchema, {
      capability: parquetCapability,
      status: SaveAsCompatibilityStatus.INCOMPATIBLE,
      incompatibilityReason: "Opaque google.protobuf.Any field 'structured_data' cannot be rendered directly",
      optionRemediation: create(SaveAsOptionRemediationSchema, {
        remediable: true,
        optionField: 'columns',
        compatibleValues: ['doc_id', 'title'],
        fieldIncompatibilities: [
          create(SaveAsFieldIncompatibilitySchema, {
            optionField: 'columns',
            topLevelField: 'structured_data',
            fieldPath: 'structured_data',
            reason: "Opaque google.protobuf.Any field 'structured_data' cannot be rendered directly",
          }),
        ],
      }),
    })

    const onlyAnyParquet = create(SaveAsCapabilitySchema, {
      capability: create(RendererCapabilitySchema, {
        ...parquetCapability,
        providerId: 'parquet-only-any',
      }),
      status: SaveAsCompatibilityStatus.INCOMPATIBLE,
      incompatibilityReason: "Opaque google.protobuf.Any field 'primary_any' cannot be rendered directly",
      optionRemediation: create(SaveAsOptionRemediationSchema, {
        remediable: false,
        compatibleValues: [],
        fieldIncompatibilities: [
          create(SaveAsFieldIncompatibilitySchema, {
            optionField: 'columns',
            topLevelField: 'primary_any',
            fieldPath: 'primary_any',
            reason: 'Opaque google.protobuf.Any field',
          }),
        ],
      }),
    })

    const view = describeSaveAsCapabilities(
      create(ListSaveAsCapabilitiesResponseSchema, {
        resolvedSourceRevision: 2n,
        sourceSchemaType: 'ai.protomolt.proto.repo.v1.Document',
        sourceSchemaFingerprint: 'fp-doc',
        sourceSizeBytes: 128n,
        capabilities: [remediableParquet, onlyAnyParquet],
      }),
    )

    expect(view.compatible).toHaveLength(0)
    expect(view.remediable).toHaveLength(1)
    expect(view.selectable).toHaveLength(1)
    expect(view.incompatible).toHaveLength(1)
    expect(view.incompatible[0]!.providerId).toBe('parquet-only-any')
    expect(view.incompatible[0]!.selectable).toBe(false)

    const item = view.selectable[0]!
    expect(item.compatible).toBe(false)
    expect(item.remediableByColumns).toBe(true)
    expect(item.selectable).toBe(true)
    expect(item.compatibleColumns).toEqual(['doc_id', 'title'])
    expect(item.incompatibleColumns).toEqual(['structured_data'])
    expect(item.fieldIncompatibilities[0]?.fieldPath).toBe('structured_data')
  })

  it('enforces exclusion of incompatible Any columns before building PublishRepositorySinkRequest and encodes SaveAsCandidateOptions', () => {
    const view = describeSaveAsCapabilities(
      create(ListSaveAsCapabilitiesResponseSchema, {
        capabilities: [
          create(SaveAsCapabilitySchema, {
            capability: parquetCapability,
            status: SaveAsCompatibilityStatus.INCOMPATIBLE,
            incompatibilityReason: 'Opaque Any column',
            optionRemediation: create(SaveAsOptionRemediationSchema, {
              remediable: true,
              optionField: 'columns',
              compatibleValues: ['doc_id', 'title'],
              fieldIncompatibilities: [
                create(SaveAsFieldIncompatibilitySchema, {
                  optionField: 'columns',
                  topLevelField: 'structured_data',
                  fieldPath: 'structured_data',
                  reason: 'Opaque Any column',
                }),
              ],
            }),
          }),
        ],
      }),
    )
    const cap = view.selectable[0]!
    const source = buildArchiveRenditionSinkSource({
      address: create(EntryAddressSchema, { accountId: 'acct-a', archive: 'datasets', entryId: 'e-1' }),
      rendition: { name: 'parsed' },
      revision: 1n,
    })

    expect(hasValidRemediatedParquetColumns('', cap)).toBe(false)
    expect(hasValidRemediatedParquetColumns('doc_id, structured_data', cap)).toBe(false)
    expect(hasValidRemediatedParquetColumns('doc_id, unknown_col', cap)).toBe(false)
    expect(hasValidRemediatedParquetColumns('doc_id, title', cap)).toBe(true)

    expect(() => validateRemediatedParquetColumns('', cap)).toThrow(SaveAsInputError)
    expect(() => validateRemediatedParquetColumns('structured_data', cap)).toThrow('incompatible with Parquet export')

    // Rejects blank columnsText on publish when capability requires column remediation
    expect(() =>
      buildPublishSaveAsRequest({
        operationId: 'op-any-blank',
        source,
        capability: cap,
        destination: {
          accountId: 'acct-a',
          archive: 'datasets',
          entryId: 'e-1',
          renditionName: 'parquet',
          preconditionMode: 'unconditional',
        },
      }),
    ).toThrow('select at least one compatible column')

    // Succeeds once compatible column subset excluding structured_data is selected
    const parquetForm = {
      columnsText: 'doc_id, title',
      maskedSensitivityClassesText: '',
      maskStrategy: ParquetMaskStrategy.UNSPECIFIED,
      maxOutputBytesText: '',
      mappingId: 'no-any',
      policyId: '',
    }
    const publishReq = buildPublishSaveAsRequest({
      operationId: 'op-any-valid',
      source,
      capability: cap,
      destination: {
        accountId: 'acct-a',
        archive: 'datasets',
        entryId: 'e-1',
        renditionName: 'parquet',
        preconditionMode: 'unconditional',
      },
      parquetOptions: parquetForm,
    })
    const publishedOpts = fromBinary(ParquetRendererOptionsSchema, publishReq.conversion!.options)
    expect(publishedOpts.columns).toEqual(['doc_id', 'title'])

    const encodedCandidate = encodeParquetRendererOptions(parquetForm, cap.maxOutputBytes)
    const capReq = buildListSaveAsCapabilitiesRequest(source, [
      buildSaveAsCandidateOptions(cap.wire.providerId, cap.optionsType, encodedCandidate.bytes),
    ])
    expect(capReq.candidateOptions).toHaveLength(1)
    expect(capReq.candidateOptions[0]!.providerId).toBe('ai.protomolt.emit.parquet.single')
    expect(fromBinary(ParquetRendererOptionsSchema, capReq.candidateOptions[0]!.options).columns).toEqual([
      'doc_id',
      'title',
    ])
  })
})
