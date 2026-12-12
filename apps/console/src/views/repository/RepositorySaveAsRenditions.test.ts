// @vitest-environment jsdom
import { createHash } from 'node:crypto'
import { create, fromBinary, toBinary } from '@bufbuild/protobuf'
import { anyPack, StringValueSchema } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError, type ConnectRouter } from '@connectrpc/connect'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ParquetRendererOptionsSchema } from '@/gen/ai/protomolt/proto/emit/parquet/v1/parquet_renderer_pb'
import { RendererCapabilitySchema } from '@/gen/ai/protomolt/proto/emit/v1/renderer_pb'
import { ArchiveSchema, ArchiveStatsSchema, VersioningPolicy } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  ArchiveService,
  GetArchiveResponseSchema,
  GetArchiveStatsResponseSchema,
  GetEntryManifestResponseSchema,
  ListArchivesResponseSchema,
  ListEntriesResponseSchema,
  ListVersionsResponseSchema,
  ReadRenditionResponseSchema,
  RenditionReadHeaderSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  EntryInfoSchema,
  RenditionDescriptorSchema,
  RenditionManifestEntrySchema,
  RenditionState,
  VersionManifestSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  ListRenditionProvenanceResponseSchema,
  ListSaveAsCapabilitiesResponseSchema,
  PublishRepositorySinkResponseSchema,
  RenditionProvenanceEntrySchema,
  RenditionProvenanceSchema,
  RepositorySinkJobSchema,
  RepositorySinkJobState,
  RepositorySinkService,
  SaveAsCapabilitySchema,
  SaveAsCompatibilityStatus,
  SaveAsFieldIncompatibilitySchema,
  SaveAsOptionRemediationSchema,
  type ListSaveAsCapabilitiesRequest,
  type PublishRepositorySinkRequest,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { BlobBagSchema, BlobSchema, BlobsSchema, DocumentSchema } from '@/gen/ai/protomolt/proto/repo/v1/document_pb'
import {
  DocumentService,
  GetDocumentResponseSchema,
  GetManifestResponseSchema,
  GetSchemaDescriptorResponseSchema,
  ListRevisionsResponseSchema,
  PartDataSchema,
  ReadCompleteSchema,
  ReadDocumentResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import {
  DocumentManifestSchema,
  DocumentPart,
  PartManifestEntrySchema,
  PartSchemaBindingSchema,
  PartSelectorSchema,
  PartState,
  RevisionValidationSchema,
  ValidationStatus,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { testAddress } from '@/repository/repositoryTestKit'
import { settle } from '@/repository/repositoryViewKit'
import RepositoryArchiveEntryView from './RepositoryArchiveEntryView.vue'
import RepositoryArchiveView from './RepositoryArchiveView.vue'
import RepositoryDocumentView from './RepositoryDocumentView.vue'
import {
  DOC_DESCRIPTORS,
  DOC_DESCRIPTORS_SHA,
  entryAddr,
  metricsEntry,
  mountRepositoryView,
  PARQUET_BYTES,
  PARQUET_SHA,
  parquetCap,
  PROTO_BYTES,
  PROTO_SHA,
  STRING_DESCRIPTORS,
  STRING_DESCRIPTORS_SHA,
} from './repositorySaveAsTestKit'

afterEach(() => {
  vi.restoreAllMocks()
  delete (globalThis as Record<string, unknown>).showSaveFilePicker
  document.body.innerHTML = ''
})

describe('Repository Save-as discovery, options-aware column remediation, and format icons', () => {
  it('renders trusted format-family icons across RepositoryArchiveView without implying conversion support', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveView,
      { name: 'repository-archive', query: { account: 'acct-a', archive: 'datasets' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          getArchive: (r) =>
            create(GetArchiveResponseSchema, {
              archive: create(ArchiveSchema, { name: r.archive, accountId: r.accountId, versioning: VersioningPolicy.NONE }),
            }),
          getArchiveStats: (r) =>
            create(GetArchiveStatsResponseSchema, {
              stats: create(ArchiveStatsSchema, { archive: r.archive, entries: 3n, versions: 3n }),
            }),
          listEntries: () =>
            create(ListEntriesResponseSchema, {
              entries: [
                create(EntryInfoSchema, {
                  address: entryAddr('row-parquet'),
                  currentVersion: 1n,
                  title: 'Metrics slice',
                  filename: 'slice.parquet',
                  contentType: 'application/vnd.apache.parquet',
                }),
                create(EntryInfoSchema, {
                  address: entryAddr('row-hint'),
                  currentVersion: 1n,
                  title: 'Hinted PDF',
                  filename: 'scan.pdf',
                  contentType: 'application/octet-stream',
                }),
                create(EntryInfoSchema, {
                  address: entryAddr('row-unknown'),
                  currentVersion: 1n,
                  title: 'Custom binary',
                  filename: 'mystery.dat',
                  contentType: 'application/x-custom-vendor',
                }),
              ],
              totalCount: 3n,
            }),
        })
      },
    )

    const parquetRow = wrapper.get('[data-testid="entry-row-parquet"]')
    expect(parquetRow.get('[data-testid="format-icon"]').attributes('data-format-family')).toBe('parquet')
    expect(parquetRow.text()).toContain('Parquet')

    const hintRow = wrapper.get('[data-testid="entry-row-hint"]')
    expect(hintRow.get('[data-testid="format-icon"]').attributes('data-format-family')).toBe('pdf')
    expect(hintRow.get('[data-testid="format-extension-hint"]').text()).toBe('(filename hint)')

    const unknownRow = wrapper.get('[data-testid="entry-row-unknown"]')
    expect(unknownRow.get('[data-testid="format-icon"]').attributes('data-format-family')).toBe('unknown')
    expect(unknownRow.text()).toContain('Unknown format')
    wrapper.unmount()
  })

  it('shows provenance, stale derived rendition badge, verified download, and zero-provider Save-as state without inventing PDF or Markdown', async () => {
    const seenCapRequests: ListSaveAsCapabilitiesRequest[] = []
    const writtenChunks: Uint8Array[] = []
    ;(globalThis as Record<string, unknown>).showSaveFilePicker = async () => ({
      createWritable: async () => ({
        write: async (c: Uint8Array) => void writtenChunks.push(c.slice()),
        close: async () => {},
        abort: async () => {},
      }),
    })

    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })],
            }),
          getEntryManifest: () =>
            create(GetEntryManifestResponseSchema, {
              info: create(EntryInfoSchema, {
                address: entryAddr(),
                currentVersion: 3n,
                title: 'Quarterly metrics',
                filename: 'metrics.pb',
                contentType: 'application/x-protobuf',
                sourceUri: 'javascript:alert(1)',
              }),
              manifest: create(VersionManifestSchema, {
                address: entryAddr(),
                version: 3n,
                totalBytes: BigInt(PROTO_BYTES.length + PARQUET_BYTES.length),
                renditions: [
                  create(RenditionManifestEntrySchema, {
                    rendition: create(RenditionDescriptorSchema, {
                      name: 'parsed',
                      mediaType: 'application/x-protobuf',
                    }),
                    state: RenditionState.PRESENT,
                    sizeBytes: BigInt(PROTO_BYTES.length),
                    sha256: PROTO_SHA,
                  }),
                  create(RenditionManifestEntrySchema, {
                    rendition: create(RenditionDescriptorSchema, {
                      name: 'parquet',
                      mediaType: 'application/vnd.apache.parquet',
                    }),
                    state: RenditionState.PRESENT,
                    sizeBytes: BigInt(PARQUET_BYTES.length),
                    sha256: PARQUET_SHA,
                  }),
                ],
              }),
            }),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
          async *readRendition(req) {
            yield create(ReadRenditionResponseSchema, {
              frame: {
                case: 'header',
                value: create(RenditionReadHeaderSchema, {
                  version: req.version,
                  rendition: create(RenditionDescriptorSchema, {
                    name: 'parquet',
                    mediaType: 'application/vnd.apache.parquet',
                  }),
                  sizeBytes: BigInt(PARQUET_BYTES.length),
                  sha256: PARQUET_SHA,
                  offset: 0n,
                  length: BigInt(PARQUET_BYTES.length),
                  wholeObject: true,
                }),
              },
            })
            yield create(ReadRenditionResponseSchema, {
              frame: { case: 'data', value: PARQUET_BYTES },
            })
          },
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () =>
            create(ListRenditionProvenanceResponseSchema, {
              entries: [
                create(RenditionProvenanceEntrySchema, {
                  rendition: create(RenditionDescriptorSchema, { name: 'parsed', mediaType: 'application/x-protobuf' }),
                  provenance: create(RenditionProvenanceSchema, {
                    authoritativeProtobuf: true,
                    sourceRevision: 3n,
                  }),
                  currentSourceRevision: 3n,
                  sourceStale: false,
                }),
                create(RenditionProvenanceEntrySchema, {
                  rendition: create(RenditionDescriptorSchema, {
                    name: 'parquet',
                    mediaType: 'application/vnd.apache.parquet',
                  }),
                  provenance: create(RenditionProvenanceSchema, {
                    authoritativeProtobuf: false,
                    providerId: 'parquet-v1',
                    providerVersion: '1.0.0',
                    sourceProfile: 'tabular-scalar-v1',
                    sourceRevision: 1n,
                    sourceEntry: entryAddr(),
                    destinationAddress: entryAddr(),
                    mappingId: 'map-q1',
                    policyId: 'pol-internal',
                    lossDescription: 'Scalar fields only; <script>alert(1)</script>',
                  }),
                  currentSourceRevision: 3n,
                  sourceStale: true,
                }),
              ],
            }),
          listSaveAsCapabilities: (req) => {
            seenCapRequests.push(req)
            return create(ListSaveAsCapabilitiesResponseSchema, {
              resolvedSourceRevision: 3n,
              sourceSchemaType: DocumentSchema.typeName,
              sourceSchemaFingerprint: 'fp-doc',
              sourceSizeBytes: BigInt(PROTO_BYTES.length),
              capabilities: [],
            })
          },
        })
      },
    )

    expect(wrapper.find('[data-testid="rendition-external-link"]').exists()).toBe(false)

    const parsedRow = wrapper.get('[data-testid="rendition-parsed"]')
    expect(parsedRow.get('[data-testid="format-badge-protobuf"]').text()).toBe('Authoritative')
    expect(wrapper.find('[data-testid="save-as-rendition-parsed"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="save-as-rendition-parquet"]').exists()).toBe(false)

    const parquetRow = wrapper.get('[data-testid="rendition-parquet"]')
    expect(parquetRow.get('[data-testid="format-badge-derived"]').text()).toBe('Derived')
    expect(parquetRow.get('[data-testid="format-badge-stale"]').text()).toBe('Stale')
    expect(parquetRow.get('[data-testid="rendition-stale-parquet"]').text()).toContain('r1')
    expect(parquetRow.get('[data-testid="rendition-stale-parquet"]').text()).toContain('r3')
    expect(parquetRow.text()).toContain('parquet-v1')
    expect(parquetRow.text()).toContain('map-q1')
    expect(parquetRow.text()).toContain('pol-internal')
    expect(parquetRow.get('[data-testid="rendition-loss-parquet"]').text()).toContain('<script>alert(1)</script>')
    expect(parquetRow.find('script').exists()).toBe(false)

    await wrapper.get('[data-testid="select-rendition-parquet"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="download"]').trigger('click')
    await settle()
    expect(wrapper.get('[data-testid="verification"]').text()).toContain(PARQUET_SHA)
    expect(new Uint8Array(await new Blob(writtenChunks as Uint8Array<ArrayBuffer>[]).arrayBuffer())).toEqual(PARQUET_BYTES)

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()

    expect(seenCapRequests).toHaveLength(1)
    const dialog = document.body.querySelector('[data-testid="save-as-dialog"]')!
    expect(dialog).not.toBeNull()
    expect(dialog.textContent).toContain('No Save-as conversion providers are enabled on this server.')
    expect(dialog.textContent).not.toContain('PDF')
    expect(dialog.textContent).not.toContain('Markdown')
    expect(dialog.textContent).not.toContain('Parquet')
    expect(dialog.querySelector('[data-testid="save-as-submit-btn"]')).toBeNull()
    wrapper.unmount()
  })

  it('keeps RepositoryDocumentView part metadata, raw bytes, and Download operable when retained fragment schema loading fails, and supports Save-as on decoded parts with Any occurrences', async () => {
    let failFragmentSchema = true
    const seenCapRequests: ListSaveAsCapabilitiesRequest[] = []
    const packedAny = anyPack(StringValueSchema, create(StringValueSchema, { value: 'nested-row' }))
    const docWithAny = create(DocumentSchema, {
      docId: 'doc-1',
      structuredData: packedAny,
      blobBag: create(BlobBagSchema, {
        blobData: {
          case: 'blobs',
          value: create(BlobsSchema, {
            blob: [
              create(BlobSchema, {
                blobId: 'attachment-1',
                filename: 'archive.parquet',
                mimeType: 'application/vnd.apache.parquet',
                sizeBytes: 64n,
              }),
            ],
          }),
        },
      }),
    })
    const docBytes = toBinary(DocumentSchema, docWithAny)
    const docSha = createHash('sha256').update(docBytes).digest('hex')
    const coreSelector = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.CORE } })

    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      { name: 'repository-document', query: { account: 'acct-a', graph: 'intake:acct-a', node: 'ds-files', doc: 'doc-1' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'exports' })],
            }),
        })
        router.service(DocumentService, {
          getManifest: () =>
            create(GetManifestResponseSchema, {
              manifest: create(DocumentManifestSchema, {
                address: testAddress(),
                revision: 5n,
                parts: [
                  create(PartManifestEntrySchema, {
                    selector: coreSelector,
                    state: PartState.PRESENT,
                    sizeBytes: BigInt(docBytes.length),
                    sha256: docSha,
                    writtenInRevision: 5n,
                    contentIncluded: true,
                  }),
                ],
              }),
              validation: create(RevisionValidationSchema, {
                status: ValidationStatus.TYPED_VALID,
                partSchemas: [
                  create(PartSchemaBindingSchema, {
                    part: coreSelector,
                    fragmentSchema: {
                      typeUrl: `type.googleapis.com/${DocumentSchema.typeName}`,
                      descriptorSha256: DOC_DESCRIPTORS_SHA,
                    },
                  }),
                ],
                resolvedOccurrences: [
                  {
                    occurrence: { part: coreSelector, steps: [{ step: { case: 'fieldNumber', value: 4 } }] },
                    schema: {
                      typeUrl: packedAny.typeUrl,
                      descriptorSha256: STRING_DESCRIPTORS_SHA,
                    },
                    payloadSha256: createHash('sha256').update(packedAny.value).digest('hex'),
                    payloadLength: BigInt(packedAny.value.length),
                  },
                ],
              }),
            }),
          getDocument: () => create(GetDocumentResponseSchema, { document: docWithAny }),
          listRevisions: () => create(ListRevisionsResponseSchema),
          async *readDocument() {
            yield create(ReadDocumentResponseSchema, {
              frame: {
                case: 'manifest',
                value: create(DocumentManifestSchema, {
                  address: testAddress(),
                  revision: 5n,
                  parts: [
                    create(PartManifestEntrySchema, {
                      selector: coreSelector,
                      state: PartState.PRESENT,
                      sizeBytes: BigInt(docBytes.length),
                      sha256: docSha,
                      writtenInRevision: 5n,
                      contentIncluded: true,
                    }),
                  ],
                }),
              },
            })
            yield create(ReadDocumentResponseSchema, {
              frame: { case: 'partData', value: create(PartDataSchema, { selector: coreSelector, offset: 0n, data: docBytes, last: true }) },
            })
            yield create(ReadDocumentResponseSchema, { frame: { case: 'complete', value: create(ReadCompleteSchema) } })
          },
          getSchemaDescriptor: (req) => {
            if (failFragmentSchema) {
              throw new ConnectError('descriptor store offline', Code.Unavailable)
            }
            return create(GetSchemaDescriptorResponseSchema, {
              revision: 5n,
              descriptorSha256: req.descriptorSha256,
              descriptorSet: req.descriptorSha256 === DOC_DESCRIPTORS_SHA ? DOC_DESCRIPTORS : STRING_DESCRIPTORS,
            })
          },
        })
        router.service(RepositorySinkService, {
          listSaveAsCapabilities: (req) => {
            seenCapRequests.push(req)
            return create(ListSaveAsCapabilitiesResponseSchema, {
              resolvedSourceRevision: 5n,
              sourceSchemaType: DocumentSchema.typeName,
              sourceSizeBytes: BigInt(docBytes.length),
              capabilities: [
                create(SaveAsCapabilitySchema, {
                  capability: parquetCap,
                  status: SaveAsCompatibilityStatus.COMPATIBLE,
                }),
              ],
            })
          },
        })
      },
    )

    const tabs = wrapper.findAll('.v-tab')
    await tabs.find((t) => t.text() === 'Files')!.trigger('click')
    await settle()
    expect(wrapper.get('[data-testid="blob-attachment-1"] [data-testid="format-icon"]').attributes('data-format-family')).toBe('parquet')

    await tabs.find((t) => t.text() === 'Parts')!.trigger('click')
    await settle()

    await wrapper.get('[data-testid="read-part-0"]').trigger('click')
    await settle()
    const failedSchemaView = wrapper.get('[data-testid="part-view"]')
    expect(failedSchemaView.text()).toContain('CORE')
    expect(failedSchemaView.text()).toContain('revision 5')
    expect(failedSchemaView.find('[data-testid="download-part"]').exists()).toBe(true)
    expect(failedSchemaView.get('[data-testid="part-schema-failure"]').text()).toContain('descriptor store offline')

    failFragmentSchema = false
    await wrapper.get('[data-testid="read-part-0"]').trigger('click')
    await settle()
    const decodedView = wrapper.get('[data-testid="part-view"]')
    expect(decodedView.find('[data-testid="save-as-open-part"]').exists()).toBe(true)
    await decodedView.get('[data-testid="save-as-open-part"]').trigger('click')
    await settle()

    expect(seenCapRequests).toHaveLength(1)
    const capSource = seenCapRequests[0]!.source
    expect(capSource?.kind.case).toBe('repositoryRevision')
    if (capSource?.kind.case === 'repositoryRevision' && capSource.kind.value.target.case === 'documentPart') {
      expect(capSource.kind.value.target.value.revision?.selector).toEqual({ case: 'revision', value: 5n })
    }
    expect(document.body.querySelector('[data-testid="save-as-occurrence-picker"]')).not.toBeNull()
    expect(document.body.querySelector('[data-testid="save-as-capability-parquet-v1"]')).not.toBeNull()

    const archiveField = document.body.querySelector('[data-testid="save-as-archive-input"]')!
    expect(archiveField.textContent).not.toContain('exports')
    expect(archiveField.querySelector('.v-select__selection')).toBeNull()
    wrapper.unmount()
  })

  it('offers the Parquet column editor for a document with an Any field, verifies candidate options, and submits a valid column subset while keeping zero-column Any providers incompatible', async () => {
    const capRequests: ListSaveAsCapabilitiesRequest[] = []
    const publishCalls: PublishRepositorySinkRequest[] = []
    const zeroColumnParquetCap = create(RendererCapabilitySchema, {
      ...parquetCap,
      providerId: 'parquet-only-any',
      sourceProfile: 'only-any-profile',
    })

    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })],
            }),
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(2n, 2n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: (req) => {
            capRequests.push(req)
            const candidate = req.candidateOptions.find((c) => c.providerId === parquetCap.providerId)
            if (candidate !== undefined && candidate.options.length > 0) {
              const parsed = fromBinary(ParquetRendererOptionsSchema, candidate.options)
              const valid =
                parsed.columns.length > 0 &&
                !parsed.columns.includes('structured_data') &&
                parsed.columns.every((c) => c === 'doc_id' || c === 'search_metadata')
              return create(ListSaveAsCapabilitiesResponseSchema, {
                resolvedSourceRevision: 2n,
                sourceSchemaType: DocumentSchema.typeName,
                sourceSizeBytes: BigInt(PROTO_BYTES.length),
                capabilities: [
                  create(SaveAsCapabilitySchema, {
                    capability: parquetCap,
                    status: valid ? SaveAsCompatibilityStatus.COMPATIBLE : SaveAsCompatibilityStatus.INCOMPATIBLE,
                    incompatibilityReason: valid
                      ? ''
                      : "Opaque google.protobuf.Any field 'structured_data' cannot be rendered directly to Parquet",
                  }),
                ],
              })
            }
            return create(ListSaveAsCapabilitiesResponseSchema, {
              resolvedSourceRevision: 2n,
              sourceSchemaType: DocumentSchema.typeName,
              sourceSizeBytes: BigInt(PROTO_BYTES.length),
              capabilities: [
                create(SaveAsCapabilitySchema, {
                  capability: parquetCap,
                  status: SaveAsCompatibilityStatus.INCOMPATIBLE,
                  incompatibilityReason:
                    "Opaque google.protobuf.Any field 'structured_data' cannot be rendered directly to Parquet",
                  optionRemediation: create(SaveAsOptionRemediationSchema, {
                    remediable: true,
                    optionField: 'columns',
                    compatibleValues: ['doc_id', 'search_metadata'],
                    fieldIncompatibilities: [
                      create(SaveAsFieldIncompatibilitySchema, {
                        optionField: 'columns',
                        topLevelField: 'structured_data',
                        fieldPath: 'structured_data',
                        reason:
                          "Opaque google.protobuf.Any field 'structured_data' cannot be rendered directly to Parquet",
                      }),
                    ],
                  }),
                }),
                create(SaveAsCapabilitySchema, {
                  capability: zeroColumnParquetCap,
                  status: SaveAsCompatibilityStatus.INCOMPATIBLE,
                  incompatibilityReason: 'Row schema contains only google.protobuf.Any fields',
                  optionRemediation: create(SaveAsOptionRemediationSchema, {
                    remediable: false,
                    compatibleValues: [],
                    fieldIncompatibilities: [
                      create(SaveAsFieldIncompatibilitySchema, {
                        optionField: 'columns',
                        topLevelField: 'raw_any',
                        fieldPath: 'raw_any',
                        reason: 'Opaque google.protobuf.Any field',
                      }),
                    ],
                  }),
                }),
              ],
            })
          },
          publishRepositorySink: (req) => {
            publishCalls.push(req)
            return create(PublishRepositorySinkResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: 'acct-a',
                state: RepositorySinkJobState.SUCCEEDED,
                frozenSourceRevision: 2n,
                destinationAddress: req.destination?.address,
                destinationRendition: req.destination?.rendition,
                destinationVersion: 3n,
                bytesCommitted: BigInt(PARQUET_BYTES.length),
              }),
            })
          },
        })
      },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()

    const body = document.body
    expect(capRequests).toHaveLength(1)
    expect(body.querySelector('[data-testid="save-as-capability-parquet-v1"]')).not.toBeNull()
    expect(body.querySelector('[data-testid="save-as-remediable-badge"]')?.textContent).toContain(
      'Requires column selection',
    )
    // Non-remediable zero-column Any provider remains disabled in the incompatible list
    expect(body.querySelector('[data-testid="save-as-incompatible-parquet-only-any"]')).not.toBeNull()

    // Parquet options editor is open with remediation banner, and publish is initially disabled
    const remediationAlert = body.querySelector('[data-testid="parquet-column-remediation"]')!
    expect(remediationAlert.textContent).toContain('structured_data')
    expect(remediationAlert.textContent).toContain('doc_id, search_metadata')
    const submitBtn = () => body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement
    expect(submitBtn().disabled).toBe(true)

    // Typing a column subset that still includes structured_data stays disabled and fails Check options
    const colInput = body.querySelector('[data-testid="parquet-columns-input"] input') as HTMLInputElement
    colInput.value = 'doc_id, structured_data'
    colInput.dispatchEvent(new Event('input', { bubbles: true }))
    await settle()
    expect(submitBtn().disabled).toBe(true)

    ;(body.querySelector('[data-testid="parquet-check-options-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(capRequests).toHaveLength(2)
    expect(capRequests[1]!.candidateOptions).toHaveLength(1)
    expect(body.querySelector('[data-testid="parquet-options-verdict"]')?.textContent).toContain('structured_data')
    expect(submitBtn().disabled).toBe(true)

    // Clicking "Use compatible columns" excludes structured_data, passes Check options, and enables publish
    ;(body.querySelector('[data-testid="parquet-use-compatible-columns-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(colInput.value).toBe('doc_id, search_metadata')
    expect(submitBtn().disabled).toBe(false)

    ;(body.querySelector('[data-testid="parquet-check-options-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(capRequests).toHaveLength(3)
    expect(body.querySelector('[data-testid="parquet-options-verdict"]')?.textContent).toContain(
      'Selected Parquet options are compatible with this source.',
    )

    submitBtn().click()
    await settle()
    expect(publishCalls).toHaveLength(1)
    const decodedOpts = fromBinary(ParquetRendererOptionsSchema, publishCalls[0]!.conversion!.options)
    expect(decodedOpts.columns).toEqual(['doc_id', 'search_metadata'])
    expect(body.querySelector('[data-testid="save-as-job-status"]')?.getAttribute('data-job-phase')).toBe('succeeded')
    wrapper.unmount()
  })
})
