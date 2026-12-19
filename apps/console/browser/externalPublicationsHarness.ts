/**
 * Chromium browser harness for RepositoryDocumentView on the External publications
 * tab: mounts the real document view with Vuetify and in-memory binary Connect-ES
 * routers answering DocumentService and ExternalPublicationService.
 */
import 'vuetify/styles'
import '@mdi/font/css/materialdesignicons.css'
import '@/styles/console.css'
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { createApp, h } from 'vue'
import { createVuetify } from 'vuetify'
import * as components from 'vuetify/components'
import * as directives from 'vuetify/directives'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import {
  ExternalAttemptTrigger,
  ExternalBindingLifecycle,
  ExternalEndpointSummarySchema,
  ExternalIdentityProof,
  ExternalLinkSchema,
  ExternalPendingPhase,
  ExternalProjectionLifecycle,
  ExternalProviderEvidenceSchema,
  ExternalProviderSettlement,
  ExternalPublicationAction,
  ExternalPublicationAttemptSchema,
  ExternalPublicationIntentSchema,
  ExternalPublicationOperationRecordSchema,
  ExternalPublicationOutcome,
  ExternalRetentionPolicy,
  ExternalServingVisibility,
  ExternalSystemBindingSchema,
  ManagedSearchIdentitySchema,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_pb'
import {
  ExternalPublicationService,
  GetExternalPublicationLedgerResponseSchema,
  ListExternalBindingsResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_service_pb'
import {
  DocumentService,
  GetDocumentResponseSchema,
  GetManifestResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import {
  DocumentManifestSchema,
  DocumentPart,
  PartManifestEntrySchema,
  PartSelectorSchema,
  PartState,
  RevisionValidationSchema,
  SaveOwnerSchema,
  ValidationStatus,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { REPOSITORY_CLIENTS, REPOSITORY_SESSION, REPOSITORY_SIGN_IN } from '@/repository/clients'
import { at, routerClients, testAddress } from '@/repository/repositoryTestKit'
import { repositoryRouter } from '@/repository/repositoryViewKit'
import { moltDark } from '@/styles/theme'
import RepositoryDocumentView from '@/views/repository/RepositoryDocumentView.vue'

const SHA_A = '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08'
const SHA_B = '2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae'
const SHA_C = '4e07408562bedb8b60ce05c1decfe3ad16b72230967de01f640b7e4729b49fce'

export async function mountExternalPublicationsHarness(): Promise<void> {
  const docAddress = testAddress({
    accountId: 'acct-capital',
    graphId: 'intake:acct-capital',
    graphAddressId: 'ds-sec-filings',
    docId: '10k-2026-acme',
  })

  const searchBindingV1 = create(ExternalSystemBindingSchema, {
    bindingId: 'managed-search-sec',
    accountId: 'acct-capital',
    bindingRevision: 1n,
    provider: 'protomolt-search',
    serviceProfileId: 'search-cluster-east',
    serviceEndpointId: 'grpc-ingest',
    dataset: 'sec-filings-corpus',
    namespace: 'us-equities-v1',
    contractVersion: 'managed-search/v1',
    endpointSummary: create(ExternalEndpointSummarySchema, {
      host: 'search-east.rokkon.internal',
      port: 8443,
      tlsEnabled: true,
    }),
    lifecycle: ExternalBindingLifecycle.ACTIVE,
    retentionPolicy: ExternalRetentionPolicy.RETAIN_HISTORY,
    requiredIdentityProof: ExternalIdentityProof.MANAGED_SEARCH,
    createdAt: at('2026-12-01T10:00:00Z'),
  })

  const searchBindingV2 = create(ExternalSystemBindingSchema, {
    ...searchBindingV1,
    bindingRevision: 2n,
    namespace: 'us-equities-v2',
    createdAt: at('2026-12-06T14:30:00Z'),
  })

  const graphBinding = create(ExternalSystemBindingSchema, {
    bindingId: 'entity-graph-prod',
    accountId: 'acct-capital',
    bindingRevision: 1n,
    provider: 'neo4j-enterprise',
    serviceProfileId: 'issuer-graph',
    serviceEndpointId: 'bolt-tls',
    dataset: 'issuer-relationships',
    namespace: 'capital-markets',
    contractVersion: 'entity-graph/v1',
    endpointSummary: create(ExternalEndpointSummarySchema, {
      host: 'graph.rokkon.internal',
      port: 7687,
      tlsEnabled: true,
    }),
    lifecycle: ExternalBindingLifecycle.ACTIVE,
    retentionPolicy: ExternalRetentionPolicy.RETAIN_HISTORY,
    requiredIdentityProof: ExternalIdentityProof.RECEIPT,
    createdAt: at('2026-12-02T09:15:00Z'),
  })

  const coldArchiveBinding = create(ExternalSystemBindingSchema, {
    bindingId: 'regulatory-cold-export',
    accountId: 'acct-capital',
    bindingRevision: 1n,
    provider: 's3-glacier-catalog',
    serviceProfileId: 'cold-vault',
    serviceEndpointId: 'https-1',
    dataset: 'finra-17a4',
    namespace: 'annual-filings',
    contractVersion: 'vault-export/v1',
    endpointSummary: create(ExternalEndpointSummarySchema, {
      host: 'vault.rokkon.internal',
      port: 443,
      tlsEnabled: true,
    }),
    lifecycle: ExternalBindingLifecycle.ACTIVE,
    retentionPolicy: ExternalRetentionPolicy.RETAIN_HISTORY,
    requiredIdentityProof: ExternalIdentityProof.RECEIPT,
    createdAt: at('2026-12-01T08:00:00Z'),
  })

  const searchLinkRev3 = create(ExternalLinkSchema, {
    bindingId: 'managed-search-sec',
    bindingRevision: 1n,
    bindingSnapshot: searchBindingV1,
    externalObjectId: 'sec-filings-corpus:10k-2026-acme',
    externalVersion: 'cat-epoch-48',
    sourceAddress: docAddress,
    sourceRevision: 3n,
    managedSearch: create(ManagedSearchIdentitySchema, {
      historyId: new Uint8Array(16).fill(7),
      documentKey: new Uint8Array([1, 0, 12]),
      indexKey: new Uint8Array([2, 4]),
      acceptedVersion: 3n,
      acceptedSequence: 1084n,
      publishedCatalogEpoch: 48n,
      afterManifestSha256: SHA_A,
      servingVisibility: ExternalServingVisibility.CURRENT_ROWS,
    }),
    displayUrl: 'https://search.rokkon.example/indexes/sec-filings-corpus/docs/10k-2026-acme',
    confirmedByOperationId: 'op-pub-sec-rev3',
    confirmationEvidence: create(ExternalProviderEvidenceSchema, {
      provider: 'protomolt-search',
      contractVersion: 'managed-search/v1',
      verifiedServiceProfileId: 'search-cluster-east',
      verifiedServiceEndpointId: 'grpc-ingest',
      credentialBindingSha256: SHA_A,
      externalObjectId: 'sec-filings-corpus:10k-2026-acme',
      externalVersion: 'cat-epoch-48',
      requestIntentSha256: SHA_B,
      receiptSha256: SHA_C,
      providerReceiptId: 'rust-catalog-dec-4812',
      settlement: ExternalProviderSettlement.PUBLISHED,
      verifiedAt: at('2026-12-05T16:42:10Z'),
    }),
    projectionLifecycle: ExternalProjectionLifecycle.ACTIVE,
    confirmedAt: at('2026-12-05T16:42:10Z'),
  })

  const searchLinkRev1Superseded = create(ExternalLinkSchema, {
    ...searchLinkRev3,
    externalVersion: 'cat-epoch-19',
    sourceRevision: 1n,
    managedSearch: create(ManagedSearchIdentitySchema, {
      historyId: new Uint8Array(16).fill(7),
      documentKey: new Uint8Array([1, 0, 12]),
      indexKey: new Uint8Array([2, 4]),
      acceptedVersion: 1n,
      acceptedSequence: 612n,
      publishedCatalogEpoch: 19n,
      afterManifestSha256: SHA_B,
      servingVisibility: ExternalServingVisibility.NOT_CURRENT,
    }),
    displayUrl: undefined,
    confirmedByOperationId: 'op-pub-sec-rev1',
    confirmationEvidence: create(ExternalProviderEvidenceSchema, {
      ...searchLinkRev3.confirmationEvidence!,
      externalVersion: 'cat-epoch-19',
      providerReceiptId: 'rust-catalog-dec-1904',
      verifiedAt: at('2026-12-02T11:20:00Z'),
    }),
    projectionLifecycle: ExternalProjectionLifecycle.SUPERSEDED,
    confirmedAt: at('2026-12-02T11:20:00Z'),
    retiredByOperationId: 'op-pub-sec-rev3',
  })

  const pendingRev5Op = create(ExternalPublicationOperationRecordSchema, {
    operationId: 'op-pub-sec-rev5-stage',
    intentSha256: SHA_C,
    intent: create(ExternalPublicationIntentSchema, {
      encodingVersion: 1,
      accountId: 'acct-capital',
      sourceAddress: docAddress,
      sourceRevision: 5n,
      bindingId: 'managed-search-sec',
      bindingRevision: 2n,
      action: ExternalPublicationAction.PUBLISH,
      externalObjectId: 'sec-filings-corpus:10k-2026-acme',
    }),
    bindingSnapshot: searchBindingV2,
    outcome: ExternalPublicationOutcome.PENDING,
    pendingPhase: ExternalPendingPhase.ACCEPTED_AWAITING_PUBLICATION,
    attempts: [
      create(ExternalPublicationAttemptSchema, {
        attemptNumber: 1,
        trigger: ExternalAttemptTrigger.INITIAL,
        outcome: ExternalPublicationOutcome.PENDING,
        pendingPhase: ExternalPendingPhase.ACCEPTED_AWAITING_PUBLICATION,
        startedAt: at('2026-12-08T04:15:00Z'),
      }),
    ],
    createdAt: at('2026-12-08T04:15:00Z'),
    updatedAt: at('2026-12-08T04:15:02Z'),
  })

  const graphLinkRev5 = create(ExternalLinkSchema, {
    bindingId: 'entity-graph-prod',
    bindingRevision: 1n,
    bindingSnapshot: graphBinding,
    externalObjectId: 'issuer:cik-0001045810:filing-2026-10k',
    externalVersion: 'tx-90421',
    sourceAddress: docAddress,
    sourceRevision: 5n,
    displayUrl: 'https://graph.rokkon.example/entities/cik-0001045810/filings/2026-10k',
    confirmedByOperationId: 'op-pub-graph-rev5',
    confirmationEvidence: create(ExternalProviderEvidenceSchema, {
      provider: 'neo4j-enterprise',
      contractVersion: 'entity-graph/v1',
      verifiedServiceProfileId: 'issuer-graph',
      verifiedServiceEndpointId: 'bolt-tls',
      credentialBindingSha256: SHA_B,
      externalObjectId: 'issuer:cik-0001045810:filing-2026-10k',
      externalVersion: 'tx-90421',
      requestIntentSha256: SHA_A,
      receiptSha256: SHA_C,
      providerReceiptId: 'neo4j-commit-90421',
      settlement: ExternalProviderSettlement.PUBLISHED,
      verifiedAt: at('2026-12-08T04:18:45Z'),
    }),
    projectionLifecycle: ExternalProjectionLifecycle.ACTIVE,
    confirmedAt: at('2026-12-08T04:18:45Z'),
  })

  const coreSelector = create(PartSelectorSchema, { selector: { case: 'part', value: DocumentPart.CORE } })
  const owner = create(SaveOwnerSchema, { owner: { case: 'intake', value: { datasourceId: 'ds-sec-filings' } } })

  const clients = routerClients((routes) => {
    routes.service(DocumentService, {
      getManifest(request) {
        const sel = request.revision?.selector
        const revision = sel?.case === 'revision' ? sel.value : 5n
        return create(GetManifestResponseSchema, {
          manifest: create(DocumentManifestSchema, {
            address: docAddress,
            revision,
            parts: [
              create(PartManifestEntrySchema, {
                selector: coreSelector,
                state: PartState.PRESENT,
                sizeBytes: 18432n,
                sha256: SHA_A,
                writtenInRevision: revision,
                owner,
              }),
            ],
          }),
          validation: create(RevisionValidationSchema, {
            status: ValidationStatus.TYPED_VALID,
            candidateSha256: SHA_B,
            validatorProfile: 'house-v1',
          }),
        })
      },
      getDocument: () =>
        create(GetDocumentResponseSchema, {
          validation: create(RevisionValidationSchema, { status: ValidationStatus.TYPED_VALID }),
          metadata: { 'filing.form': '10-K', 'issuer.ticker': 'ACME' },
        }),
    })

    routes.service(ExternalPublicationService, {
      listExternalBindings: () =>
        create(ListExternalBindingsResponseSchema, {
          bindings: [searchBindingV2, graphBinding, coldArchiveBinding],
        }),
      getExternalPublicationLedger(request) {
        if (request.bindingId === 'managed-search-sec') {
          return create(GetExternalPublicationLedgerResponseSchema, {
            sourceAddress: docAddress,
            bindingId: 'managed-search-sec',
            currentLink: searchLinkRev3,
            historicalLinks: [searchLinkRev1Superseded],
            operations: [pendingRev5Op],
            highestFencedSourceRevision: 5n,
          })
        }
        if (request.bindingId === 'entity-graph-prod') {
          return create(GetExternalPublicationLedgerResponseSchema, {
            sourceAddress: docAddress,
            bindingId: 'entity-graph-prod',
            currentLink: graphLinkRev5,
            highestFencedSourceRevision: 5n,
          })
        }
        throw new ConnectError(`No ledger for ${request.bindingId}`, Code.NotFound)
      },
    })
  })

  const router = repositoryRouter()
  await router.push({
    name: 'repository-document',
    query: {
      account: 'acct-capital',
      graph: 'intake:acct-capital',
      node: 'ds-sec-filings',
      doc: '10k-2026-acme',
      tab: 'external',
    },
  })
  await router.isReady()

  const sessionApi = {
    status: async () =>
      create(ConsoleSessionStatusSchema, {
        authenticated: true,
        principal: 'ops-lead@rokkon.com',
        accountIds: ['acct-capital'],
      }),
  }

  const app = createApp({
    render: () =>
      h(components.VApp, {}, () =>
        h(components.VMain, { style: 'padding: 24px; max-width: 1360px; margin: auto;' }, () => [
          h(RepositoryDocumentView),
        ]),
      ),
  })
  app
    .use(createVuetify({ components, directives, theme: { defaultTheme: 'moltDark', themes: { moltDark } } }))
    .use(router)
    .provide(REPOSITORY_CLIENTS, clients)
    .provide(REPOSITORY_SESSION, sessionApi)
    .provide(REPOSITORY_SIGN_IN, () => {})
    .mount('#app')
}
