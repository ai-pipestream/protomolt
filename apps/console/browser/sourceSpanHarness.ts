/** Browser fixture: real RepositoryDocumentView + binary Connect clients over in-memory router. */
import 'vuetify/styles'
import '@mdi/font/css/materialdesignicons.css'
import '@/styles/console.css'
import { createApp, h } from 'vue'
import { createVuetify } from 'vuetify'
import * as components from 'vuetify/components'
import * as directives from 'vuetify/directives'
import { createMemoryHistory, createRouter } from 'vue-router'
import { create, equals, toBinary } from '@bufbuild/protobuf'
import RepositoryDocumentView from '@/views/repository/RepositoryDocumentView.vue'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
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
import { REPOSITORY_CLIENTS, REPOSITORY_SESSION, REPOSITORY_SIGN_IN } from '@/repository/clients'
import { descriptorSetOf, routerClients, testAddress } from '@/repository/repositoryTestKit'
import { Sha256 } from '@/repository/sha256'
import { buildHighlightQuery } from '@/repository/sourceSpanQuery'
import { moltDark } from '@/styles/theme'

const ENCODER = new TextEncoder()

export interface BrowserSourceSpanOptions {
  startOnRevision?: '2' | '3'
  includeHighlightQuery?: boolean
}

export async function mountSourceSpanBrowserEntry(options: BrowserSourceSpanOptions = {}) {
  const coreSel = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.CORE } })
  const blobsSel = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.BLOBS } })
  const chunksBodySel = create(PartSelectorSchema, {
    selector: { case: 'segmentationId', value: 'seg-body' },
  })
  const chunksDerivedSel = create(PartSelectorSchema, {
    selector: { case: 'segmentationId', value: 'seg-derived' },
  })
  const owner = create(SaveOwnerSchema, {
    owner: { case: 'intake', value: { datasourceId: 'ds-files' } },
  })

  const descriptors = descriptorSetOf(file_ai_protomolt_proto_repo_v1_document)
  const descriptorsSha = new Sha256().update(descriptors).hex()

  const rev2Prefix = 'Intro Cafe\u0301 🧪實驗 :: exact span: '
  const targetSpan = '👨‍👩‍👧‍👦 retrieval evidence!'
  const rev2Body = `${rev2Prefix}${targetSpan} Tail.`
  const rev2Utf8 = ENCODER.encode(rev2Body)
  const rev2Sha = new Sha256().update(rev2Utf8).hex()
  const targetStart = ENCODER.encode(rev2Prefix).length
  const targetEnd = targetStart + ENCODER.encode(targetSpan).length

  const rev3Body = 'Mutated revision 3 document text where revision 2 byte offsets must not apply.'

  const derivedPrefix = 'Normalized header :: '
  const derivedSpan = '🧪 derived match'
  const derivedFull = `${derivedPrefix}${derivedSpan} :: footer`
  const derivedUtf8 = ENCODER.encode(derivedFull)
  const derivedSha = new Sha256().update(derivedUtf8).hex()

  const coreRev2 = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      docId: 'doc-1',
      searchMetadata: create(SearchMetadataSchema, { title: 'Rev 2', body: rev2Body }),
    }),
  )
  const coreRev3 = toBinary(
    DocumentSchema,
    create(DocumentSchema, {
      docId: 'doc-1',
      searchMetadata: create(SearchMetadataSchema, { title: 'Rev 3', body: rev3Body }),
    }),
  )
  const blobsEmpty = toBinary(DocumentSchema, create(DocumentSchema, { docId: 'doc-1' }))

  const firstSegText = 'Intro Cafe\u0301 🧪實驗'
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
              binding: create(SourceTextBindingSchema, {
                resolvedTextSha256: rev2Sha,
                utf8Length: BigInt(rev2Utf8.length),
              }),
            }),
            segments: [
              create(SegmentSchema, {
                segmentId: 's0',
                ordinal: 0,
                text: firstSegText,
                start: 0n,
                end: BigInt(ENCODER.encode(firstSegText).length),
              }),
              create(SegmentSchema, {
                segmentId: 's1',
                ordinal: 1,
                text: targetSpan,
                start: BigInt(targetStart),
                end: BigInt(targetEnd),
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
                value: create(DerivedTextSchema, { derivationId: 'norm-v1', text: derivedFull }),
              },
              binding: create(SourceTextBindingSchema, {
                resolvedTextSha256: derivedSha,
                utf8Length: BigInt(derivedUtf8.length),
              }),
            }),
            segments: [
              create(SegmentSchema, {
                segmentId: 'd0',
                ordinal: 0,
                text: derivedSpan,
                start: BigInt(Array.from(derivedPrefix).length),
                end: BigInt(Array.from(derivedPrefix).length + Array.from(derivedSpan).length),
              }),
            ],
          }),
        ],
      }),
    }),
  )

  const schemaRef = create(RepositorySchemaAssetReferenceSchema, {
    typeUrl: 'type.googleapis.com/ai.protomolt.proto.repo.v1.Document',
    descriptorSha256: descriptorsSha,
  })

  function bytesFor(rev: bigint, sel: PartSelector): Uint8Array {
    if (equals(PartSelectorSchema, sel, coreSel)) return rev === 2n ? coreRev2 : coreRev3
    if (equals(PartSelectorSchema, sel, blobsSel)) return blobsEmpty
    if (equals(PartSelectorSchema, sel, chunksBodySel)) return segBodyBytes
    return segDerivedBytes
  }

  const clients = routerClients((router) => {
    router.service(DocumentService, {
      getManifest(request) {
        const sel = request.revision?.selector
        const revision = sel?.case === 'revision' ? sel.value : 3n
        const selectors =
          revision === 2n
            ? [coreSel, blobsSel, chunksBodySel, chunksDerivedSel]
            : [coreSel, blobsSel]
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
                sha256: new Sha256().update(b).hex(),
                writtenInRevision: revision,
                owner,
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
      getDocument: () =>
        create(GetDocumentResponseSchema, {
          document: create(DocumentSchema, { docId: 'doc-1' }),
        }),
      async *readDocument(request) {
        const sel = request.revision?.selector
        const revision = sel?.case === 'revision' ? sel.value : 3n
        const partSel = request.selection?.selectors[0] ?? coreSel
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
                  sha256: new Sha256().update(payload).hex(),
                  writtenInRevision: revision,
                  owner,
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
      getSchemaDescriptor: () =>
        create(GetSchemaDescriptorResponseSchema, { descriptorSet: descriptors }),
    })
  })

  const session = {
    status: async () =>
      create(ConsoleSessionStatusSchema, {
        authenticated: true,
        principal: 'reader@example.com',
        accountIds: ['acct-a'],
      }),
  }

  const router = createRouter({
    history: createMemoryHistory(),
    routes: [
      'repository-document',
      'repository',
      'repository-account',
      'repository-upload',
      'repository-archive',
      'repository-archive-entry',
    ].map((name) => ({ path: `/${name}`, name, component: RepositoryDocumentView })),
  })

  const query: Record<string, string> = {
    account: 'acct-a',
    graph: 'intake:acct-a',
    node: 'ds-files',
    doc: 'doc-1',
  }
  if (options.startOnRevision) query.revision = options.startOnRevision
  if (options.includeHighlightQuery !== false) {
    Object.assign(
      query,
      buildHighlightQuery({
        startOffset: targetStart,
        endOffset: targetEnd,
        offsetUnit: OffsetUnit.UTF8_BYTE,
        resolvedTextSha256: rev2Sha,
        utf8Length: rev2Utf8.length,
        boundRevision: 2n,
        sourceFieldPath: 'search_metadata.body',
      }),
    )
  }
  await router.push({ name: 'repository-document', query })

  const app = createApp({
    render: () =>
      h(components.VApp, {}, () =>
        h(components.VMain, { style: 'padding: 24px; max-width: 1200px; margin: auto;' }, () =>
          h(RepositoryDocumentView),
        ),
      ),
  })
  app
    .use(createVuetify({ components, directives, theme: { defaultTheme: 'moltDark', themes: { moltDark } } }))
    .use(router)
    .provide(REPOSITORY_CLIENTS, clients)
    .provide(REPOSITORY_SESSION, session)
    .provide(REPOSITORY_SIGN_IN, () => {})
    .mount('#app')
}
