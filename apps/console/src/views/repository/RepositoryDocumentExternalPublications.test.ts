// @vitest-environment jsdom
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError, type ConnectRouter } from '@connectrpc/connect'
import { describe, expect, it } from 'vitest'
import {
  ExternalBindingLifecycle,
  ExternalEndpointSummarySchema,
  ExternalIdentityProof,
  ExternalLinkSchema,
  ExternalProjectionLifecycle,
  ExternalProviderEvidenceSchema,
  ExternalProviderSettlement,
  ExternalRetentionPolicy,
  ExternalServingVisibility,
  ExternalSystemBindingSchema,
  ManagedSearchIdentitySchema,
  type ExternalSystemBinding,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_pb'
import {
  ExternalPublicationService,
  GetExternalPublicationLedgerResponseSchema,
  ListExternalBindingsResponseSchema,
  type GetExternalPublicationLedgerRequest,
  type ListExternalBindingsRequest,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_service_pb'
import {
  DocumentService,
  GetDocumentResponseSchema,
  GetManifestResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import {
  DocumentManifestSchema,
  RevisionValidationSchema,
  ValidationStatus,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { at, testAddress } from '@/repository/repositoryTestKit'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'
import RepositoryDocumentView from './RepositoryDocumentView.vue'

const DOC_EXTERNAL = '/repository/document?account=acct-a&graph=intake:acct-a&node=ds-files&doc=doc-1&tab=external'

function bindingFixture(
  bindingId: string,
  options: {
    revision?: bigint
    provider?: string
    dataset?: string
    namespace?: string
    retired?: boolean
  } = {},
): ExternalSystemBinding {
  const retired = options.retired ?? false
  return create(ExternalSystemBindingSchema, {
    bindingId,
    accountId: 'acct-a',
    bindingRevision: options.revision ?? 1n,
    provider: options.provider ?? 'protomolt-search',
    serviceProfileId: 'search-profile',
    serviceEndpointId: 'grpc-1',
    dataset: options.dataset ?? 'claims-index',
    namespace: options.namespace ?? 'prod-us',
    contractVersion: 'managed-search/v1',
    endpointSummary: create(ExternalEndpointSummarySchema, {
      host: 'search.internal.example.org',
      port: 8443,
      tlsEnabled: true,
    }),
    lifecycle: retired ? ExternalBindingLifecycle.RETIRED : ExternalBindingLifecycle.ACTIVE,
    retentionPolicy: ExternalRetentionPolicy.RETAIN_HISTORY,
    requiredIdentityProof: ExternalIdentityProof.MANAGED_SEARCH,
    createdAt: at('2026-10-01T00:00:00Z'),
    retiredReason: retired ? 'rotated to successor binding' : undefined,
    retiredAt: retired ? at('2026-10-04T00:00:00Z') : undefined,
  })
}

function linkFixture(
  binding: ExternalSystemBinding,
  sourceRevision: bigint,
  options: {
    externalObjectId?: string
    externalVersion?: string
    displayUrl?: string
    lifecycle?: ExternalProjectionLifecycle
    withManagedSearch?: boolean
  } = {},
) {
  const externalObjectId = options.externalObjectId ?? `${binding.dataset}:doc-1`
  return create(ExternalLinkSchema, {
    bindingId: binding.bindingId,
    bindingRevision: binding.bindingRevision,
    bindingSnapshot: binding,
    externalObjectId,
    externalVersion: options.externalVersion,
    sourceAddress: testAddress({ docId: 'doc-1' }),
    sourceRevision,
    managedSearch:
      options.withManagedSearch === false
        ? undefined
        : create(ManagedSearchIdentitySchema, {
            historyId: new Uint8Array(16),
            documentKey: new Uint8Array([1, 2, 3]),
            indexKey: new Uint8Array([4, 5]),
            acceptedVersion: sourceRevision,
            acceptedSequence: 20n + sourceRevision,
            publishedCatalogEpoch: 11n,
            afterManifestSha256: 'a'.repeat(64),
            servingVisibility: ExternalServingVisibility.CURRENT_ROWS,
          }),
    displayUrl: options.displayUrl,
    confirmedByOperationId: `op-${binding.bindingId}-${sourceRevision}`,
    confirmationEvidence: create(ExternalProviderEvidenceSchema, {
      provider: binding.provider,
      contractVersion: binding.contractVersion,
      verifiedServiceProfileId: binding.serviceProfileId,
      verifiedServiceEndpointId: binding.serviceEndpointId,
      credentialBindingSha256: 'a'.repeat(64),
      externalObjectId,
      externalVersion: options.externalVersion,
      requestIntentSha256: 'b'.repeat(64),
      receiptSha256: 'c'.repeat(64),
      providerReceiptId: `decision-${sourceRevision}`,
      settlement: ExternalProviderSettlement.PUBLISHED,
      verifiedAt: at('2026-10-03T12:00:00Z'),
    }),
    projectionLifecycle: options.lifecycle ?? ExternalProjectionLifecycle.ACTIVE,
    confirmedAt: at('2026-10-03T12:00:00Z'),
  })
}

function registerDocumentsWithFailingHead(router: ConnectRouter, headCode: Code) {
  router.service(DocumentService, {
    getManifest(request) {
      const s = request.revision?.selector
      if (s?.case !== 'revision') {
        throw new ConnectError('head manifest read failed', headCode)
      }
      return create(GetManifestResponseSchema, {
        manifest: create(DocumentManifestSchema, { address: request.address, revision: s.value }),
        validation: create(RevisionValidationSchema, { status: ValidationStatus.TYPED_VALID }),
      })
    },
    getDocument: () => create(GetDocumentResponseSchema, { validation: create(RevisionValidationSchema) }),
  })
}

function registerDocumentsAtHead(router: ConnectRouter, headRevision = 5n) {
  router.service(DocumentService, {
    getManifest(request) {
      const s = request.revision?.selector
      const revision = s?.case === 'revision' ? s.value : headRevision
      return create(GetManifestResponseSchema, {
        manifest: create(DocumentManifestSchema, { address: request.address, revision }),
        validation: create(RevisionValidationSchema, { status: ValidationStatus.TYPED_VALID }),
      })
    },
    getDocument: () => create(GetDocumentResponseSchema, { validation: create(RevisionValidationSchema) }),
  })
}

describe('RepositoryDocumentView external publications', () => {
  it('groups externalLinkRows by binding across paginated bindings, guards provider URLs, and navigates between locked source and current revisions', async () => {
    const seenBindings: ListExternalBindingsRequest[] = []
    const seenLedgers: GetExternalPublicationLedgerRequest[] = []

    const searchSnapV1 = bindingFixture('search-primary', { revision: 1n, namespace: 'prod-v1' })
    const searchCurrentV2 = bindingFixture('search-primary', { revision: 2n, namespace: 'prod-v2' })
    const graphCurrent = bindingFixture('graph-entities', {
      revision: 1n,
      provider: 'neo4j',
      dataset: 'claims-graph',
      retired: true,
    })
    const unlinkedArchive = bindingFixture('cold-archive', { revision: 1n, dataset: 'archive-export' })

    const { wrapper, router } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 5n)
      routes.service(ExternalPublicationService, {
        listExternalBindings(request) {
          seenBindings.push(request)
          if (request.pageToken === '') {
            return create(ListExternalBindingsResponseSchema, {
              bindings: [searchCurrentV2, unlinkedArchive],
              nextPageToken: 'page-2',
            })
          }
          return create(ListExternalBindingsResponseSchema, {
            bindings: [graphCurrent],
            nextPageToken: '',
          })
        },
        getExternalPublicationLedger(request) {
          seenLedgers.push(request)
          if (request.bindingId === 'search-primary') {
            return create(GetExternalPublicationLedgerResponseSchema, {
              sourceAddress: request.source,
              bindingId: 'search-primary',
              currentLink: linkFixture(searchSnapV1, 3n, {
                externalVersion: 'epoch-11',
                displayUrl: 'https://console.example.org/search/claims-index/doc-1',
              }),
              historicalLinks: [
                linkFixture(searchSnapV1, 1n, {
                  externalVersion: 'epoch-4',
                  lifecycle: ExternalProjectionLifecycle.SUPERSEDED,
                  displayUrl: 'https://console.example.org/search/claims-index/doc-1?access_token=secret-token',
                }),
              ],
              highestFencedSourceRevision: 3n,
            })
          }
          if (request.bindingId === 'graph-entities') {
            return create(GetExternalPublicationLedgerResponseSchema, {
              sourceAddress: request.source,
              bindingId: 'graph-entities',
              currentLink: linkFixture(graphCurrent, 5n, {
                externalObjectId: 'node:claim:doc-1',
                withManagedSearch: false,
                displayUrl: 'javascript:alert(document.cookie)',
              }),
              highestFencedSourceRevision: 5n,
            })
          }
          throw new ConnectError(`No ledger for ${request.bindingId}`, Code.NotFound)
        },
      })
    })

    await settle()
    expect(seenBindings.map((r) => r.pageToken)).toEqual(['', 'page-2'])
    expect(seenLedgers.map((r) => r.bindingId).sort()).toEqual(['cold-archive', 'graph-entities', 'search-primary'])

    expect(wrapper.get('[data-testid="revision-chip"]').text()).toBe('revision 5 (current)')
    expect(wrapper.get('[data-testid="external-projection-counts"]').text()).toContain('2 active · 3 total across 2 bindings')
    expect(wrapper.get('[data-testid="unlinked-bindings-note"]').text()).toContain('cold-archive')

    // Binding metadata & rotated snapshot badge on search-primary
    const searchGroup = wrapper.get('[data-testid="binding-group-search-primary"]')
    expect(searchGroup.text()).toContain('dataset claims-index / prod-v2')
    expect(searchGroup.text()).toContain('tls://search.internal.example.org:8443')
    expect(wrapper.get('[data-testid="binding-snapshot-rev-search-primary-rev-3"]').text()).toContain(
      'snapshot binding rev 1 (prod-v1)',
    )
    expect(wrapper.get('[data-testid="serving-visibility-search-primary-rev-3"]').text()).toBe('serving: CURRENT_ROWS')
    expect(wrapper.get('[data-testid="revision-status-search-primary-rev-3"]').text()).toBe(
      'Locked to rev 3 (2 behind current rev 5)',
    )

    // Retired binding & matching current revision on graph-entities
    expect(wrapper.get('[data-testid="binding-lifecycle-graph-entities"]').text()).toBe('RETIRED')
    expect(wrapper.get('[data-testid="revision-status-graph-entities-rev-5"]').text()).toBe('Matches current (rev 5)')

    // Guarded vs refused provider URLs: only the safe https URL becomes an anchor href
    const anchors = wrapper.findAll('[data-testid="external-publications"] a[href]')
    expect(anchors.map((a) => a.attributes('href'))).toEqual(['https://console.example.org/search/claims-index/doc-1'])
    expect(anchors[0].attributes('rel')).toBe('noopener noreferrer')
    expect(anchors[0].attributes('target')).toBe('_blank')
    expect(wrapper.find('[data-testid="provider-url-refused-search-primary-rev-1"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="provider-url-refused-graph-entities-rev-5"]').exists()).toBe(true)
    expect(document.body.innerHTML).not.toContain('javascript:')
    expect(document.body.innerHTML).not.toContain('secret-token')

    // One-click revision navigation: current rev 5 -> locked source rev 3 -> back to current rev 5
    await wrapper.get('[data-testid="open-source-rev-search-primary-rev-3"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toEqual({
      account: 'acct-a',
      graph: 'intake:acct-a',
      node: 'ds-files',
      doc: 'doc-1',
      tab: 'external',
      revision: '3',
    })
    expect(wrapper.get('[data-testid="revision-chip"]').text()).toBe('revision 3')
    expect(wrapper.get('[data-testid="revision-status-search-primary-rev-3"]').text()).toBe(
      'Viewing locked rev 3 (current is rev 5)',
    )

    await wrapper.get('[data-testid="open-current-rev-search-primary-rev-3"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toEqual({
      account: 'acct-a',
      graph: 'intake:acct-a',
      node: 'ds-files',
      doc: 'doc-1',
      tab: 'external',
    })
    expect(wrapper.get('[data-testid="revision-chip"]').text()).toBe('revision 5 (current)')
    wrapper.unmount()
  })

  it('degrades cleanly when ExternalPublicationService is not mounted on the host (Code.Unimplemented)', async () => {
    const { wrapper } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 3n)
    })
    await settle()
    expect(wrapper.get('[data-testid="external-publications-unconfigured"]').text()).toContain(
      'External publications are not enabled on this repository host.',
    )
    expect(wrapper.find('[data-testid="rpc-failure"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="revision-chip"]').text()).toBe('revision 3 (current)')
    wrapper.unmount()
  })

  it('distinguishes accounts with zero bindings from documents with zero publications across configured bindings', async () => {
    const noBindings = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 2n)
      routes.service(ExternalPublicationService, {
        listExternalBindings: () => create(ListExternalBindingsResponseSchema, { bindings: [] }),
      })
    })
    await settle()
    expect(noBindings.wrapper.get('[data-testid="external-publications-no-bindings"]').text()).toContain(
      'No external-system bindings are configured for account acct-a.',
    )
    noBindings.wrapper.unmount()

    const noLedgers = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 2n)
      routes.service(ExternalPublicationService, {
        listExternalBindings: () =>
          create(ListExternalBindingsResponseSchema, {
            bindings: [bindingFixture('b-one'), bindingFixture('b-two')],
          }),
        getExternalPublicationLedger() {
          throw new ConnectError('ledger absent', Code.NotFound)
        },
      })
    })
    await settle()
    expect(noLedgers.wrapper.get('[data-testid="external-publications-empty"]').text()).toContain(
      'This document has no recorded external publications across 2 configured bindings.',
    )
    noLedgers.wrapper.unmount()
  })

  it('surfaces a per-binding ledger RPC failure without dropping projections from readable bindings', async () => {
    const readable = bindingFixture('search-readable')
    const denied = bindingFixture('search-denied')
    const { wrapper } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 4n)
      routes.service(ExternalPublicationService, {
        listExternalBindings: () =>
          create(ListExternalBindingsResponseSchema, { bindings: [readable, denied, bindingFixture('no-ledger')] }),
        getExternalPublicationLedger(request) {
          if (request.bindingId === 'no-ledger') {
            throw new ConnectError('ledger absent', Code.NotFound)
          }
          if (request.bindingId === 'search-denied') {
            throw new ConnectError('READ denied on ledger', Code.PermissionDenied)
          }
          return create(GetExternalPublicationLedgerResponseSchema, {
            sourceAddress: request.source,
            bindingId: 'search-readable',
            currentLink: linkFixture(readable, 4n),
            highestFencedSourceRevision: 4n,
          })
        },
      })
    })
    await settle()
    expect(wrapper.find('[data-testid="binding-group-search-readable"]').exists()).toBe(true)
    const alertText = wrapper.get('[data-testid="rpc-failure"]').text()
    expect(alertText).toContain('PERMISSION_DENIED')
    expect(alertText).toContain('READ denied on ledger')
    const unlinked = wrapper.get('[data-testid="unlinked-bindings-note"]').text()
    expect(unlinked).toContain('no-ledger')
    expect(unlinked).not.toContain('search-denied')
    expect(wrapper.find('[data-testid="external-projection-counts"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('still loads ledgers past the concurrency cap when earlier bindings have no ledger', async () => {
    const missing = Array.from({ length: 8 }, (_, i) => bindingFixture(`missing-${i}`))
    const present = bindingFixture('search-ninth')
    const { wrapper } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 4n)
      routes.service(ExternalPublicationService, {
        listExternalBindings: () =>
          create(ListExternalBindingsResponseSchema, { bindings: [...missing, present] }),
        getExternalPublicationLedger(request) {
          if (request.bindingId !== 'search-ninth') {
            throw new ConnectError('ledger absent', Code.NotFound)
          }
          return create(GetExternalPublicationLedgerResponseSchema, {
            sourceAddress: request.source,
            bindingId: 'search-ninth',
            currentLink: linkFixture(present, 4n),
            highestFencedSourceRevision: 4n,
          })
        },
      })
    })
    await settle()
    expect(wrapper.find('[data-testid="binding-group-search-ninth"]').exists()).toBe(true)
    wrapper.unmount()
  })
  it('surfaces a failed current-revision read on a pinned route instead of hiding it', async () => {
    const binding = bindingFixture('search-primary')
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      `${DOC_EXTERNAL}&revision=5`,
      (routes) => {
        registerDocumentsWithFailingHead(routes, Code.Unavailable)
        routes.service(ExternalPublicationService, {
          listExternalBindings: () => create(ListExternalBindingsResponseSchema, { bindings: [binding] }),
          getExternalPublicationLedger: (request) =>
            create(GetExternalPublicationLedgerResponseSchema, {
              sourceAddress: request.source,
              bindingId: 'search-primary',
              currentLink: linkFixture(binding, 5n),
              highestFencedSourceRevision: 5n,
            }),
        })
      },
    )
    await settle()
    expect(wrapper.get('[data-testid="revision-chip"]').text()).toBe('revision 5')
    const alert = wrapper.get('[data-testid="external-head-failure"]').text()
    expect(alert).toContain('Reading the current revision')
    expect(alert).toContain('UNAVAILABLE')
    expect(alert).toContain('head manifest read failed')
    expect(wrapper.get('[data-testid="external-header-open-current"]').text()).toBe('Open current revision')
    wrapper.unmount()
  })

  it('treats a NotFound current-revision read on a pinned route as a deleted document, not a failure', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryDocumentView,
      `${DOC_EXTERNAL}&revision=2`,
      (routes) => {
        registerDocumentsWithFailingHead(routes, Code.NotFound)
        routes.service(ExternalPublicationService, {
          listExternalBindings: () => create(ListExternalBindingsResponseSchema, { bindings: [] }),
        })
      },
    )
    await settle()
    expect(wrapper.find('[data-testid="external-head-failure"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="external-viewed-revision"]').text()).toBe('viewing rev 2')
    wrapper.unmount()
  })

  it('refuses a binding listing that repeats a page token instead of looping or showing a partial list', async () => {
    const seenTokens: string[] = []
    const { wrapper } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 3n)
      routes.service(ExternalPublicationService, {
        listExternalBindings(request) {
          seenTokens.push(request.pageToken)
          return create(ListExternalBindingsResponseSchema, {
            bindings: [bindingFixture(`b-${seenTokens.length}`)],
            nextPageToken: 'same-token',
          })
        },
        getExternalPublicationLedger() {
          throw new ConnectError('ledger absent', Code.NotFound)
        },
      })
    })
    await settle()
    expect(seenTokens).toEqual(['', 'same-token'])
    const alert = wrapper.get('[data-testid="rpc-failure"]').text()
    expect(alert).toContain('Listing external-system bindings')
    expect(alert).toContain('ListExternalBindings repeated a page token; binding list is incomplete.')
    expect(wrapper.find('[data-testid="external-publications-empty"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="external-publications-no-bindings"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('keeps at most 8 ledger reads in flight and still reads every binding', async () => {
    const bindings = Array.from({ length: 20 }, (_, i) => bindingFixture(`b-${String(i).padStart(2, '0')}`))
    let inFlight = 0
    let maxInFlight = 0
    const started: string[] = []
    let release: () => void = () => {}
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const { wrapper } = await mountRepositoryView(RepositoryDocumentView, DOC_EXTERNAL, (routes) => {
      registerDocumentsAtHead(routes, 4n)
      routes.service(ExternalPublicationService, {
        listExternalBindings: () => create(ListExternalBindingsResponseSchema, { bindings }),
        async getExternalPublicationLedger(request) {
          started.push(request.bindingId)
          inFlight += 1
          maxInFlight = Math.max(maxInFlight, inFlight)
          await gate
          inFlight -= 1
          const binding = bindings.find((b) => b.bindingId === request.bindingId)!
          return create(GetExternalPublicationLedgerResponseSchema, {
            sourceAddress: request.source,
            bindingId: request.bindingId,
            currentLink: linkFixture(binding, 4n),
            highestFencedSourceRevision: 4n,
          })
        },
      })
    })
    // Wait on the condition, not on time: every slot is taken once 8 reads block on the gate.
    for (let i = 0; i < 20 && inFlight < 8; i++) {
      await settle()
    }
    await settle()
    expect(inFlight).toBe(8)
    expect(started).toHaveLength(8)
    release()
    for (let i = 0; i < 40 && started.length < 20; i++) {
      await settle()
    }
    await settle()
    expect(maxInFlight).toBe(8)
    expect([...started].sort()).toEqual(bindings.map((b) => b.bindingId))
    expect(wrapper.get('[data-testid="external-projection-counts"]').text()).toContain('20 active · 20 total across 20 bindings')
    wrapper.unmount()
  })
})
