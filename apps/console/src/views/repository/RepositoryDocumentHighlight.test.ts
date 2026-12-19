// @vitest-environment jsdom
import { createHash } from 'node:crypto'
import { create, equals, toBinary } from '@bufbuild/protobuf'
import { Code, ConnectError, type ConnectRouter } from '@connectrpc/connect'
import { describe, expect, it } from 'vitest'
import {
  DerivedTextSchema,
  OffsetUnit,
  SegmentSchema,
  SegmentationKind,
  SegmentationSchema,
  SourceTextBindingSchema,
  TextSourceSchema,
} from '@/gen/ai/protomolt/proto/repo/semantic/v1/semantic_pb'
import {
  DocumentSchema,
  SearchMetadataSchema,
  file_ai_protomolt_proto_repo_v1_document,
} from '@/gen/ai/protomolt/proto/repo/v1/document_pb'
import { RepositorySchemaAssetReferenceSchema } from '@/gen/ai/protomolt/proto/repo/v1/schema_asset_reference_pb'
import {
  DocumentService,
  GetDocumentResponseSchema,
  GetManifestResponseSchema,
  GetSchemaDescriptorResponseSchema,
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
  SaveOwnerSchema,
  ValidationStatus,
  type PartSelector,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { buildHighlightQuery } from '@/repository/sourceSpanQuery'
import { descriptorSetOf, testAddress } from '@/repository/repositoryTestKit'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'
import RepositoryDocumentView from './RepositoryDocumentView.vue'

const CORE = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.CORE } })
const BLOBS = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.BLOBS } })
const CHUNKS_BODY = create(PartSelectorSchema, {
  selector: { case: 'segmentationId', value: 'seg-body' },
})
const CHUNKS_DERIVED = create(PartSelectorSchema, {
  selector: { case: 'segmentationId', value: 'seg-derived' },
})
const OWNER = create(SaveOwnerSchema, {
  owner: { case: 'intake', value: { datasourceId: 'ds-files' } },
})

const DESCRIPTORS = descriptorSetOf(file_ai_protomolt_proto_repo_v1_document)
const DESCRIPTORS_SHA = createHash('sha256').update(DESCRIPTORS).digest('hex')

const REV2_BODY = 'Intro Cafe\u0301 🧪實驗 :: exact span: 👨‍👩‍👧‍👦 retrieval evidence! Tail.'
const REV2_UTF8 = Buffer.from(REV2_BODY, 'utf8')
const REV2_SHA = createHash('sha256').update(REV2_UTF8).digest('hex')
const TARGET_SPAN = '👨‍👩‍👧‍👦 retrieval evidence!'
const TARGET_UTF8_START = Buffer.from('Intro Cafe\u0301 🧪實驗 :: exact span: ', 'utf8').length
const TARGET_UTF8_END = TARGET_UTF8_START + Buffer.from(TARGET_SPAN, 'utf8').length

const REV3_BODY = 'Completely rewritten revision 3 text where earlier byte offsets would slice garbage.'

const DERIVED_TEXT = 'Normalized header :: 🧪 derived match :: footer'
const DERIVED_UTF8 = Buffer.from(DERIVED_TEXT, 'utf8')
const DERIVED_SHA = createHash('sha256').update(DERIVED_UTF8).digest('hex')
const DERIVED_CP_START = Array.from('Normalized header :: ').length
const DERIVED_CP_END = DERIVED_CP_START + Array.from('🧪 derived match').length

function shaHex(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex')
}

function buildRepositoryFixture(options: { unboundBodySegmentation?: boolean } = {}) {
  const coreRev2 = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      docId: 'doc-1',
      searchMetadata: create(SearchMetadataSchema, { title: 'Rev 2', body: REV2_BODY }),
    }),
  )
  const coreRev3 = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      docId: 'doc-1',
      searchMetadata: create(SearchMetadataSchema, { title: 'Rev 3', body: REV3_BODY }),
    }),
  )
  const blobsEmpty = toBinary(DocumentSchema, create(DocumentSchema, { docId: 'doc-1' }))

  const segBodyBytes = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      searchMetadata: create(SearchMetadataSchema, {
        segmentations: [
          create(SegmentationSchema, {
            segmentationId: 'seg-body',
            contentDigest: '1'.repeat(64),
            kind: SegmentationKind.SENTENCE,
            offsetUnit: OffsetUnit.UTF8_BYTE,
            source: create(TextSourceSchema, {
              source: { case: 'fieldPath', value: 'search_metadata.body' },
              binding: options.unboundBodySegmentation
                ? undefined
                : create(SourceTextBindingSchema, {
                    resolvedTextSha256: REV2_SHA,
                    utf8Length: BigInt(REV2_UTF8.length),
                  }),
            }),
            segments: [
              create(SegmentSchema, {
                segmentId: 's0',
                ordinal: 0,
                text: 'Intro Cafe\u0301 🧪實驗',
                start: 0n,
                end: BigInt(Buffer.from('Intro Cafe\u0301 🧪實驗', 'utf8').length),
              }),
              create(SegmentSchema, {
                segmentId: 's1',
                ordinal: 1,
                text: TARGET_SPAN,
                start: BigInt(TARGET_UTF8_START),
                end: BigInt(TARGET_UTF8_END),
              }),
            ],
          }),
        ],
      }),
    }),
  )

  const segDerivedBytes = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      searchMetadata: create(SearchMetadataSchema, {
        segmentations: [
          create(SegmentationSchema, {
            segmentationId: 'seg-derived',
            contentDigest: '2'.repeat(64),
            kind: SegmentationKind.PARAGRAPH,
            offsetUnit: OffsetUnit.CODE_POINT,
            source: create(TextSourceSchema, {
              source: {
                case: 'derived',
                value: create(DerivedTextSchema, { derivationId: 'norm-v1', text: DERIVED_TEXT }),
              },
              binding: create(SourceTextBindingSchema, {
                resolvedTextSha256: DERIVED_SHA,
                utf8Length: BigInt(DERIVED_UTF8.length),
              }),
            }),
            segments: [
              create(SegmentSchema, {
                segmentId: 'd0',
                ordinal: 0,
                text: '🧪 derived match',
                start: BigInt(DERIVED_CP_START),
                end: BigInt(DERIVED_CP_END),
              }),
            ],
          }),
        ],
      }),
    }),
  )

  const schemaRef = create(RepositorySchemaAssetReferenceSchema, {
    typeUrl: 'type.googleapis.com/ai.protomolt.proto.repo.v1.Document',
    descriptorSha256: DESCRIPTORS_SHA,
  })

  function bytesFor(revision: bigint, selector: PartSelector): Uint8Array {
    if (equals(PartSelectorSchema, selector, CORE)) {
      return revision === 2n ? coreRev2 : coreRev3
    }
    if (equals(PartSelectorSchema, selector, BLOBS)) return blobsEmpty
    if (equals(PartSelectorSchema, selector, CHUNKS_BODY)) return segBodyBytes
    if (equals(PartSelectorSchema, selector, CHUNKS_DERIVED)) return segDerivedBytes
    throw new ConnectError('unknown part', Code.NotFound)
  }

  return (router: ConnectRouter) =>
    router.service(DocumentService, {
      getManifest(request) {
        const sel = request.revision?.selector
        const revision = sel?.case === 'revision' ? sel.value : 3n
        const selectors = revision === 2n ? [CORE, BLOBS, CHUNKS_BODY, CHUNKS_DERIVED] : [CORE, BLOBS]
        return create(GetManifestResponseSchema, {
          manifest: create(DocumentManifestSchema, {
            address: testAddress(),
            revision,
            parts: selectors.map((s) => {
              const b = bytesFor(revision, s)
              return create(PartManifestEntrySchema, {
                selector: s,
                state: PartState.PRESENT,
                sizeBytes: BigInt(b.length),
                sha256: shaHex(b),
                writtenInRevision: revision,
                owner: OWNER,
              })
            }),
          }),
          validation: create(RevisionValidationSchema, {
            status: ValidationStatus.TYPED_VALID,
            candidateSha256: 'c'.repeat(64),
            validatorProfile: 'house-v1',
            partSchemas: selectors.map((s) =>
              create(PartSchemaBindingSchema, { part: s, fragmentSchema: schemaRef }),
            ),
          }),
        })
      },
      getDocument() {
        return create(GetDocumentResponseSchema, {
          document: create(DocumentSchema, { docId: 'doc-1' }),
        })
      },
      async *readDocument(request) {
        const sel = request.revision?.selector
        const revision = sel?.case === 'revision' ? sel.value : 3n
        const partSel = request.selection?.selectors[0] ?? CORE
        const payload = bytesFor(revision, partSel)
        yield create(ReadDocumentResponseSchema, {
          frame: {
            case: 'manifest',
            value: create(DocumentManifestSchema, {
              address: testAddress(),
              revision,
              parts: [
                create(PartManifestEntrySchema, {
                  selector: partSel,
                  state: PartState.PRESENT,
                  contentIncluded: true,
                  sizeBytes: BigInt(payload.length),
                  sha256: shaHex(payload),
                  writtenInRevision: revision,
                  owner: OWNER,
                }),
              ],
            }),
          },
        })
        yield create(ReadDocumentResponseSchema, {
          frame: {
            case: 'partData',
            value: create(PartDataSchema, { selector: partSel, offset: 0n, data: payload, last: true }),
          },
        })
        yield create(ReadDocumentResponseSchema, {
          frame: { case: 'complete', value: create(ReadCompleteSchema, {}) },
        })
      },
      getSchemaDescriptor() {
        return create(GetSchemaDescriptorResponseSchema, { descriptorSet: DESCRIPTORS })
      },
    })
}

describe('RepositoryDocumentView bound source-span highlighting', () => {
  it('highlights exact UTF-8 byte spans at the bound revision when deep-linked from a search hit', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      {
        name: 'repository-document',
        query: {
          account: 'acct-a',
          graph: 'intake:acct-a',
          node: 'ds-files',
          doc: 'doc-1',
          revision: '2',
          ...buildHighlightQuery({
            startOffset: TARGET_UTF8_START,
            endOffset: TARGET_UTF8_END,
            offsetUnit: OffsetUnit.UTF8_BYTE,
            resolvedTextSha256: REV2_SHA,
            utf8Length: REV2_UTF8.length,
            boundRevision: 2n,
            sourceFieldPath: 'search_metadata.body',
          }),
        },
      },
      buildRepositoryFixture(),
    )

    expect(wrapper.find('[data-testid="source-span-panel"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="highlight-verified"]').exists()).toBe(true)
    const mark = wrapper.find('[data-testid="highlight-mark"]')
    expect(mark.exists()).toBe(true)
    expect(mark.text()).toBe(TARGET_SPAN)
    wrapper.unmount()
  })

  it('refuses stale offsets on a newer revision and jumps to the bound revision in one click', async () => {
    // Navigating without `revision=2` loads current revision 3 while `hlRevision=2` binds the span to rev 2.
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      {
        name: 'repository-document',
        query: {
          account: 'acct-a',
          graph: 'intake:acct-a',
          node: 'ds-files',
          doc: 'doc-1',
          ...buildHighlightQuery({
            startOffset: TARGET_UTF8_START,
            endOffset: TARGET_UTF8_END,
            offsetUnit: OffsetUnit.UTF8_BYTE,
            resolvedTextSha256: REV2_SHA,
            utf8Length: REV2_UTF8.length,
            boundRevision: 2n,
            sourceFieldPath: 'search_metadata.body',
          }),
        },
      },
      buildRepositoryFixture(),
    )

    expect(wrapper.find('[data-testid="revision-chip"]').text()).toContain('revision 3')
    expect(wrapper.find('[data-testid="highlight-revision-mismatch"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="highlight-mark"]').exists()).toBe(false)

    await wrapper.find('[data-testid="jump-bound-revision"]').trigger('click')
    await settle()

    expect(wrapper.find('[data-testid="revision-chip"]').text()).toContain('revision 2')
    expect(wrapper.find('[data-testid="highlight-revision-mismatch"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="highlight-mark"]').text()).toBe(TARGET_SPAN)
    wrapper.unmount()
  })

  it('highlights segments over CORE field_path and DerivedText when reading CHUNKS/<subKey> parts', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      {
        name: 'repository-document',
        query: {
          account: 'acct-a',
          graph: 'intake:acct-a',
          node: 'ds-files',
          doc: 'doc-1',
          revision: '2',
        },
      },
      buildRepositoryFixture(),
    )

    expect(wrapper.find('[data-testid="source-span-panel"]').exists()).toBe(false)

    // Part index 2 is CHUNKS/seg-body (bound to search_metadata.body in UTF-8 bytes).
    await wrapper.find('[data-testid="read-part-2"]').trigger('click')
    await settle()

    expect(wrapper.find('[data-testid="highlight-mark"]').text()).toBe('Intro Cafe\u0301 🧪實驗')
    const seg1Btn = wrapper.find('[data-testid="select-segment-1"]')
    expect(seg1Btn.attributes('aria-pressed')).toBe('false')
    await seg1Btn.trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="select-segment-1"]').attributes('aria-pressed')).toBe('true')
    expect(wrapper.find('[data-testid="highlight-mark"]').text()).toBe(TARGET_SPAN)

    // Part index 3 is CHUNKS/seg-derived (bound to inline DerivedText in Unicode code points).
    await wrapper.find('[data-testid="read-part-3"]').trigger('click')
    await settle()

    expect(wrapper.find('[data-testid="highlight-source-label"]').text()).toBe('derived:norm-v1')
    expect(wrapper.find('[data-testid="highlight-mark"]').text()).toBe('🧪 derived match')
    wrapper.unmount()
  })

  function linkQuery(drop: string[], extra: Record<string, string> = {}) {
    const highlight: Record<string, string> = buildHighlightQuery({
      startOffset: TARGET_UTF8_START,
      endOffset: TARGET_UTF8_END,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      resolvedTextSha256: REV2_SHA,
      utf8Length: REV2_UTF8.length,
      boundRevision: 2n,
      sourceFieldPath: 'search_metadata.body',
    })
    for (const key of drop) delete highlight[key]
    return {
      name: 'repository-document',
      query: {
        account: 'acct-a',
        graph: 'intake:acct-a',
        node: 'ds-files',
        doc: 'doc-1',
        revision: '2',
        ...highlight,
        ...extra,
      },
    }
  }

  it.each([
    ['hlSha256 missing', ['hlSha256'], {}, 'The link carries hlUtf8Len without hlSha256; a source-text binding needs both.'],
    ['hlUtf8Len missing', ['hlUtf8Len'], {}, 'The link carries hlSha256 without hlUtf8Len; a source-text binding needs both.'],
    ['hlRevision not a number', [], { hlRevision: 'abc' }, 'hlRevision "abc" is not a positive revision number.'],
    ['hlRevision empty', [], { hlRevision: '' }, 'hlRevision must have exactly one non-empty value.'],
  ])('refuses a deep link with %s instead of highlighting unverified text', async (_label, drop, extra, message) => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      linkQuery(drop, extra),
      buildRepositoryFixture(),
    )
    expect(wrapper.find('[data-testid="source-span-panel"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="highlight-error"]').text()).toBe(message)
    expect(wrapper.find('[data-testid="highlight-verified"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="highlight-mark"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('refuses a deep link that carries no source-text binding at all', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      linkQuery(['hlSha256', 'hlUtf8Len']),
      buildRepositoryFixture(),
    )
    expect(wrapper.get('[data-testid="highlight-error"]').text()).toContain('No SourceTextBinding')
    expect(wrapper.find('[data-testid="highlight-verified"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="highlight-mark"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('refuses to highlight a segmentation whose source carries no binding', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      {
        name: 'repository-document',
        query: { account: 'acct-a', graph: 'intake:acct-a', node: 'ds-files', doc: 'doc-1', revision: '2' },
      },
      buildRepositoryFixture({ unboundBodySegmentation: true }),
    )
    // Part index 2 is CHUNKS/seg-body, here without a SourceTextBinding.
    await wrapper.find('[data-testid="read-part-2"]').trigger('click')
    await settle()
    expect(wrapper.get('[data-testid="highlight-error"]').text()).toContain('No SourceTextBinding')
    expect(wrapper.find('[data-testid="highlight-verified"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="highlight-mark"]').exists()).toBe(false)
    wrapper.unmount()
  })
})
