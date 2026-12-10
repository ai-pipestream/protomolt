import { createHash } from 'node:crypto'
import { create, toBinary } from '@bufbuild/protobuf'
import { StringValueSchema } from '@bufbuild/protobuf/wkt'
import type { ConnectRouter } from '@connectrpc/connect'
import { IntakeWriterScopeSchema } from '@/gen/ai/protomolt/proto/authz/v1/account_bindings_pb'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import { RendererCapabilitySchema } from '@/gen/ai/protomolt/proto/emit/v1/renderer_pb'
import { ArchiveSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  ArchiveService,
  type GetEntryManifestResponseSchema,
  ListArchivesResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  EntryAddressSchema,
  EntryInfoSchema,
  RenditionDescriptorSchema,
  RenditionManifestEntrySchema,
  RenditionState,
  VersionManifestSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  ListSaveAsCapabilitiesResponseSchema,
  type PublishRepositorySinkRequest,
  type PublishRepositorySinkResponseSchema,
  RepositorySinkService,
  SaveAsCapabilitySchema,
  SaveAsCompatibilityStatus,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { DocumentSchema } from '@/gen/ai/protomolt/proto/repo/v1/document_pb'
import {
  DocumentService,
  GetDocumentResponseSchema,
  GetManifestResponseSchema,
  ListRevisionsResponseSchema,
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
import { REPOSITORY_SESSION } from '@/repository/clients'
import { descriptorSetOf, testAddress } from '@/repository/repositoryTestKit'
import { mountRepositoryView as mountRepositoryViewBare } from '@/repository/repositoryViewKit'
import RepositoryDocumentView from './RepositoryDocumentView.vue'

/**
 * Shared Connect fixtures, binary protobuf payloads, and writer-session mounters for Repository
 * Save-as view tests.
 */
export const writerSession = {
  status: async () =>
    create(ConsoleSessionStatusSchema, {
      authenticated: true,
      principal: 'writer@example.com',
      accountIds: ['acct-a'],
      intakeWriters: [create(IntakeWriterScopeSchema, { accountId: 'acct-a', datasourceId: 'ds-1' })],
    }),
}

export const mountRepositoryView: typeof mountRepositoryViewBare = (component, path, routes, provide) =>
  mountRepositoryViewBare(component, path, routes, {
    [REPOSITORY_SESSION as symbol]: writerSession,
    ...(provide ?? {}),
  })

export const PARQUET_BYTES = new Uint8Array([0x50, 0x41, 0x52, 0x31, 1, 2, 3, 4, 0x50, 0x41, 0x52, 0x31])
export const PARQUET_SHA = createHash('sha256').update(PARQUET_BYTES).digest('hex')
export const PROTO_DOC = create(DocumentSchema, {
  docId: 'doc-1',
  searchMetadata: { title: 'Quarterly metrics' },
})
export const PROTO_BYTES = toBinary(DocumentSchema, PROTO_DOC)
export const PROTO_SHA = createHash('sha256').update(PROTO_BYTES).digest('hex')
export const DOC_DESCRIPTORS = descriptorSetOf(DocumentSchema.file)
export const DOC_DESCRIPTORS_SHA = createHash('sha256').update(DOC_DESCRIPTORS).digest('hex')
export const STRING_DESCRIPTORS = descriptorSetOf(StringValueSchema.file)
export const STRING_DESCRIPTORS_SHA = createHash('sha256').update(STRING_DESCRIPTORS).digest('hex')

export const entryAddr = (entryId = 'e-metrics') =>
  create(EntryAddressSchema, { accountId: 'acct-a', archive: 'datasets', entryId })

export const parquetCap = create(RendererCapabilitySchema, {
  providerId: 'parquet-v1',
  providerVersion: '1.0.0',
  sourceProfile: 'tabular-scalar-v1',
  mediaType: 'application/vnd.apache.parquet',
  extension: 'parquet',
  optionsType: 'ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions',
  optionsFingerprint: 'fp-parquet-opts',
  lossDescription: 'Projects scalar top-level columns only; nested messages are omitted.',
  maxInputBytes: 4_194_304,
  maxOutputBytes: 1_048_576,
})

export function metricsEntry(currentVersion: bigint, version: bigint) {
  return {
    info: create(EntryInfoSchema, { address: entryAddr(), currentVersion, title: 'Metrics' }),
    manifest: create(VersionManifestSchema, {
      address: entryAddr(),
      version,
      renditions: [
        create(RenditionManifestEntrySchema, {
          rendition: create(RenditionDescriptorSchema, { name: 'parsed', mediaType: 'application/x-protobuf' }),
          state: RenditionState.PRESENT,
          sizeBytes: BigInt(PROTO_BYTES.length),
          sha256: PROTO_SHA,
        }),
      ],
    }),
  }
}

export function compatibleParquet(revision: bigint) {
  return create(ListSaveAsCapabilitiesResponseSchema, {
    resolvedSourceRevision: revision,
    sourceSchemaType: DocumentSchema.typeName,
    sourceSizeBytes: BigInt(PROTO_BYTES.length),
    capabilities: [create(SaveAsCapabilitySchema, { capability: parquetCap, status: SaveAsCompatibilityStatus.COMPATIBLE })],
  })
}

/** Mounts `RepositoryDocumentView` on revision `revision` of the document behind `datasets/e-metrics`. */
export async function mountArchiveBackedDocumentAtRevision(
  revision: bigint,
  handlers: {
    getEntryManifest: (version: bigint) => ReturnType<typeof create<typeof GetEntryManifestResponseSchema>>
    publish: (req: PublishRepositorySinkRequest) => ReturnType<typeof create<typeof PublishRepositorySinkResponseSchema>>
  },
) {
  const address = testAddress({ graphId: 'archive:acct-a', graphAddressId: 'datasets', docId: 'e-metrics' })
  const coreSelector = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.CORE } })
  const manifest = create(DocumentManifestSchema, {
    address,
    revision,
    parts: [
      create(PartManifestEntrySchema, {
        selector: coreSelector,
        state: PartState.PRESENT,
        sizeBytes: BigInt(PROTO_BYTES.length),
        sha256: PROTO_SHA,
        writtenInRevision: revision,
        contentIncluded: true,
      }),
    ],
  })
  return mountRepositoryView(
    RepositoryDocumentView,
    {
      name: 'repository-document',
      query: { account: 'acct-a', graph: 'archive:acct-a', node: 'datasets', doc: 'e-metrics', revision: revision.toString() },
    },
    (router: ConnectRouter) => {
      router.service(ArchiveService, {
        listArchives: () => create(ListArchivesResponseSchema, { archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })] }),
        getEntryManifest: (req) => handlers.getEntryManifest(req.version),
      })
      router.service(DocumentService, {
        getManifest: () =>
          create(GetManifestResponseSchema, {
            manifest,
            validation: create(RevisionValidationSchema, {
              status: ValidationStatus.TYPED_VALID,
              partSchemas: [
                create(PartSchemaBindingSchema, {
                  part: coreSelector,
                  fragmentSchema: { typeUrl: `type.googleapis.com/${DocumentSchema.typeName}`, descriptorSha256: DOC_DESCRIPTORS_SHA },
                }),
              ],
            }),
          }),
        getDocument: () => create(GetDocumentResponseSchema, { document: PROTO_DOC }),
        listRevisions: () => create(ListRevisionsResponseSchema),
      })
      router.service(RepositorySinkService, {
        listSaveAsCapabilities: () => compatibleParquet(revision),
        publishRepositorySink: (req) => handlers.publish(req),
      })
    },
  )
}
