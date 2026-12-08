import { create } from '@bufbuild/protobuf'
import { describe, expect, it } from 'vitest'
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
  type ExternalSystemBinding,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_pb'
import { GetExternalPublicationLedgerResponseSchema } from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_service_pb'
import {
  EXTERNAL_BINDING_PAGE_SIZE,
  buildExternalPublicationsView,
  buildRevisionNavigation,
  externalRevisionRoute,
  getExternalPublicationLedgerRequest,
  listExternalBindingsRequest,
} from './externalLinksViewCore'
import { at, testAddress } from './repositoryTestKit'

function makeBinding(
  bindingId: string,
  overrides: {
    revision?: bigint
    provider?: string
    dataset?: string
    namespace?: string
    retired?: boolean
  } = {},
): ExternalSystemBinding {
  const retired = overrides.retired ?? false
  return create(ExternalSystemBindingSchema, {
    bindingId,
    accountId: 'acct-a',
    bindingRevision: overrides.revision ?? 1n,
    provider: overrides.provider ?? 'protomolt-search',
    serviceProfileId: 'search-profile',
    serviceEndpointId: 'grpc-1',
    dataset: overrides.dataset ?? 'claims-index',
    namespace: overrides.namespace ?? 'prod-us',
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
    retiredReason: retired ? 'decommissioned cluster' : undefined,
    retiredAt: retired ? at('2026-10-05T00:00:00Z') : undefined,
  })
}

function makeLink(
  binding: ExternalSystemBinding,
  sourceRevision: bigint,
  overrides: {
    externalObjectId?: string
    externalVersion?: string
    displayUrl?: string
    lifecycle?: ExternalProjectionLifecycle
    withManagedSearch?: boolean
  } = {},
) {
  const objectId = overrides.externalObjectId ?? `${binding.dataset}:doc-1`
  return create(ExternalLinkSchema, {
    bindingId: binding.bindingId,
    bindingRevision: binding.bindingRevision,
    bindingSnapshot: binding,
    externalObjectId: objectId,
    externalVersion: overrides.externalVersion,
    sourceAddress: testAddress({ docId: 'doc-1' }),
    sourceRevision,
    managedSearch:
      overrides.withManagedSearch === false
        ? undefined
        : create(ManagedSearchIdentitySchema, {
            historyId: new Uint8Array(16),
            documentKey: new Uint8Array([1, 2, 3]),
            indexKey: new Uint8Array([4, 5]),
            acceptedVersion: sourceRevision,
            acceptedSequence: 100n + sourceRevision,
            publishedCatalogEpoch: 9n,
            afterManifestSha256: 'a'.repeat(64),
            servingVisibility: ExternalServingVisibility.CURRENT_ROWS,
          }),
    displayUrl: overrides.displayUrl,
    confirmedByOperationId: `op-${binding.bindingId}-${sourceRevision}`,
    confirmationEvidence: create(ExternalProviderEvidenceSchema, {
      provider: binding.provider,
      contractVersion: binding.contractVersion,
      verifiedServiceProfileId: binding.serviceProfileId,
      verifiedServiceEndpointId: binding.serviceEndpointId,
      credentialBindingSha256: 'a'.repeat(64),
      externalObjectId: objectId,
      externalVersion: overrides.externalVersion,
      requestIntentSha256: 'b'.repeat(64),
      receiptSha256: 'c'.repeat(64),
      providerReceiptId: `rcpt-${sourceRevision}`,
      settlement: ExternalProviderSettlement.PUBLISHED,
      verifiedAt: at('2026-10-03T12:00:00Z'),
    }),
    projectionLifecycle: overrides.lifecycle ?? ExternalProjectionLifecycle.ACTIVE,
    confirmedAt: at('2026-10-03T12:00:00Z'),
  })
}

describe('externalLinksViewCore requests and routes', () => {
  it('builds binding list and ledger read requests with exact coordinates', () => {
    const listReq = listExternalBindingsRequest('acct-a', 'tok-2')
    expect(listReq).toMatchObject({
      accountId: 'acct-a',
      pageSize: EXTERNAL_BINDING_PAGE_SIZE,
      pageToken: 'tok-2',
    })
    const addr = testAddress({ docId: 'doc-9' })
    const ledgerReq = getExternalPublicationLedgerRequest(addr, 'search-primary')
    expect(ledgerReq.source).toEqual(addr)
    expect(ledgerReq.bindingId).toBe('search-primary')
  })

  it('builds bookmarkable routes targeting the external publications tab', () => {
    const call = { accountId: 'acct-a', graphId: 'intake:acct-a', graphAddressId: 'ds-files', docId: 'doc-1' }
    expect(externalRevisionRoute(call, 3n)).toEqual({
      name: 'repository-document',
      query: { account: 'acct-a', graph: 'intake:acct-a', node: 'ds-files', doc: 'doc-1', revision: '3', tab: 'external' },
    })
    expect(externalRevisionRoute(call, null)).toEqual({
      name: 'repository-document',
      query: { account: 'acct-a', graph: 'intake:acct-a', node: 'ds-files', doc: 'doc-1', tab: 'external' },
    })
  })
})

describe('buildRevisionNavigation', () => {
  it('reports AT_CURRENT_AND_SHOWN with no jump actions when viewing the current revision matching sourceRevision', () => {
    expect(
      buildRevisionNavigation(5n, { shownRevision: 5n, isPinnedRoute: false, currentRevision: 5n }),
    ).toEqual({
      alignment: 'AT_CURRENT_AND_SHOWN',
      statusLabel: 'Matches current (rev 5)',
      statusColor: 'success',
      openSourceRevision: null,
      openCurrentRevision: false,
      currentButtonLabel: null,
    })
  })

  it('reports BEHIND_SHOWN with one-click source jump when an external link lags the viewed current revision', () => {
    expect(
      buildRevisionNavigation(3n, { shownRevision: 5n, isPinnedRoute: false, currentRevision: 5n }),
    ).toEqual({
      alignment: 'BEHIND_SHOWN',
      statusLabel: 'Locked to rev 3 (2 behind current rev 5)',
      statusColor: 'warning',
      openSourceRevision: 3n,
      openCurrentRevision: false,
      currentButtonLabel: null,
    })
  })

  it('reports AT_SHOWN_HISTORICAL with one-click return to current when viewing the locked historical revision', () => {
    expect(
      buildRevisionNavigation(3n, { shownRevision: 3n, isPinnedRoute: true, currentRevision: 5n }),
    ).toEqual({
      alignment: 'AT_SHOWN_HISTORICAL',
      statusLabel: 'Viewing locked rev 3 (current is rev 5)',
      statusColor: 'info',
      openSourceRevision: null,
      openCurrentRevision: true,
      currentButtonLabel: 'Open current rev 5',
    })
    expect(
      buildRevisionNavigation(3n, { shownRevision: 3n, isPinnedRoute: true, currentRevision: null }),
    ).toMatchObject({
      alignment: 'AT_SHOWN_HISTORICAL',
      statusLabel: 'Viewing locked rev 3',
      openCurrentRevision: false,
    })
  })

  it('offers both source jump and current jump when viewing an intermediate pinned revision', () => {
    expect(
      buildRevisionNavigation(2n, { shownRevision: 4n, isPinnedRoute: true, currentRevision: 5n }),
    ).toEqual({
      alignment: 'BEHIND_SHOWN',
      statusLabel: 'Locked to rev 2 (viewing rev 4, current rev 5)',
      statusColor: 'warning',
      openSourceRevision: 2n,
      openCurrentRevision: true,
      currentButtonLabel: 'Open current rev 5',
    })
    expect(
      buildRevisionNavigation(4n, { shownRevision: 2n, isPinnedRoute: true, currentRevision: 5n }),
    ).toEqual({
      alignment: 'AHEAD_OF_SHOWN',
      statusLabel: 'Locked to rev 4 (viewing older rev 2, current rev 5)',
      statusColor: 'info',
      openSourceRevision: 4n,
      openCurrentRevision: true,
      currentButtonLabel: 'Open current rev 5',
    })
  })

  it('reports AT_CURRENT_NOT_SHOWN when viewing an older revision while the link matches current head', () => {
    expect(
      buildRevisionNavigation(5n, { shownRevision: 2n, isPinnedRoute: true, currentRevision: 5n }),
    ).toEqual({
      alignment: 'AT_CURRENT_NOT_SHOWN',
      statusLabel: 'Locked to current rev 5 (viewing rev 2)',
      statusColor: 'primary',
      openSourceRevision: null,
      openCurrentRevision: true,
      currentButtonLabel: 'Open current rev 5',
    })
  })
})

describe('buildExternalPublicationsView', () => {
  it('groups projections by binding, orders current ahead of historical, preserves rotated snapshots, and classifies guarded URLs', () => {
    const searchV1 = makeBinding('search-primary', { revision: 1n, namespace: 'prod-v1' })
    const searchV2 = makeBinding('search-primary', { revision: 2n, namespace: 'prod-v2' })
    const graphRetired = makeBinding('graph-entities', {
      revision: 1n,
      provider: 'neo4j',
      dataset: 'claims-graph',
      retired: true,
    })
    const unusedBinding = makeBinding('unused-sink', { revision: 1n, dataset: 'archive-sink' })

    const activeSearchLink = makeLink(searchV1, 3n, {
      externalVersion: 'epoch-9',
      displayUrl: 'https://console.example.org/search/claims-index/doc-1',
    })
    const historicalSearchLink1 = makeLink(searchV1, 1n, {
      externalVersion: 'epoch-3',
      lifecycle: ExternalProjectionLifecycle.SUPERSEDED,
      displayUrl: 'https://console.example.org/search/claims-index/doc-1?access_token=secret',
    })
    const historicalSearchLink2 = makeLink(searchV1, 2n, {
      externalVersion: 'epoch-5',
      lifecycle: ExternalProjectionLifecycle.SUPERSEDED,
    })
    const graphLink = makeLink(graphRetired, 5n, {
      withManagedSearch: false,
      displayUrl: 'javascript:alert(1)',
    })

    const pendingOp = create(ExternalPublicationOperationRecordSchema, {
      operationId: 'op-pending-5',
      intentSha256: 'd'.repeat(64),
      intent: create(ExternalPublicationIntentSchema, {
        encodingVersion: 1,
        accountId: 'acct-a',
        sourceAddress: testAddress({ docId: 'doc-1' }),
        sourceRevision: 5n,
        bindingId: 'search-primary',
        bindingRevision: 2n,
        action: ExternalPublicationAction.PUBLISH,
        externalObjectId: 'claims-index:doc-1',
      }),
      bindingSnapshot: searchV2,
      outcome: ExternalPublicationOutcome.PENDING,
      pendingPhase: ExternalPendingPhase.ACCEPTED_AWAITING_PUBLICATION,
      attempts: [
        create(ExternalPublicationAttemptSchema, {
          attemptNumber: 1,
          trigger: ExternalAttemptTrigger.INITIAL,
          outcome: ExternalPublicationOutcome.PENDING,
          pendingPhase: ExternalPendingPhase.ACCEPTED_AWAITING_PUBLICATION,
          startedAt: at('2026-10-04T00:00:00Z'),
        }),
      ],
      createdAt: at('2026-10-04T00:00:00Z'),
      updatedAt: at('2026-10-04T00:00:00Z'),
    })

    const ledgers = new Map([
      [
        'search-primary',
        create(GetExternalPublicationLedgerResponseSchema, {
          sourceAddress: testAddress({ docId: 'doc-1' }),
          bindingId: 'search-primary',
          currentLink: activeSearchLink,
          historicalLinks: [historicalSearchLink1, historicalSearchLink2],
          operations: [pendingOp],
          highestFencedSourceRevision: 5n,
        }),
      ],
      [
        'graph-entities',
        create(GetExternalPublicationLedgerResponseSchema, {
          sourceAddress: testAddress({ docId: 'doc-1' }),
          bindingId: 'graph-entities',
          currentLink: graphLink,
          highestFencedSourceRevision: 5n,
        }),
      ],
    ])

    const view = buildExternalPublicationsView([unusedBinding, searchV2, graphRetired], ledgers, {
      shownRevision: 5n,
      isPinnedRoute: false,
      currentRevision: 5n,
    })

    expect(view.activeProjectionCount).toBe(2)
    expect(view.totalProjectionCount).toBe(4)
    expect(view.groups.map((g) => g.binding.bindingId)).toEqual(['graph-entities', 'search-primary'])
    expect(view.unlinkedBindings.map((b) => b.bindingId)).toEqual(['unused-sink'])

    const graphGroup = view.groups[0]
    expect(graphGroup.binding.bindingLifecycle).toBe('RETIRED')
    expect(graphGroup.binding.retiredReason).toBe('decommissioned cluster')
    expect(graphGroup.projections[0].row.displayHref).toBeNull()
    expect(graphGroup.projections[0].displayUrlRefused).toBe(true)
    expect(graphGroup.projections[0].revisionNav.alignment).toBe('AT_CURRENT_AND_SHOWN')

    const searchGroup = view.groups[1]
    expect(searchGroup.binding.currentBindingRevision).toBe(2n)
    expect(searchGroup.projections.map((p) => p.row.sourceRevision)).toEqual([3n, 2n, 1n])
    expect(searchGroup.projections[0].isCurrentProjection).toBe(true)
    expect(searchGroup.projections[0].bindingRotatedSinceProjection).toBe(true)
    expect(searchGroup.projections[0].row.namespace).toBe('prod-v1')
    expect(searchGroup.projections[0].row.displayHref).toBe('https://console.example.org/search/claims-index/doc-1')
    expect(searchGroup.projections[0].displayUrlRefused).toBe(false)
    expect(searchGroup.projections[1].displayUrlRefused).toBe(false)
    expect(searchGroup.projections[2].displayUrlRefused).toBe(true)
    expect(searchGroup.nonConfirmedOperations).toEqual([
      {
        operationId: 'op-pending-5',
        action: 'PUBLISH',
        sourceRevision: 5n,
        externalObjectId: 'claims-index:doc-1',
        outcome: 'PENDING',
        pendingPhase: 'ACCEPTED_AWAITING_PUBLICATION',
        failureCode: null,
        updatedAt: '2026-10-04T00:00:00.000Z',
      },
    ])
  })

  it('classifies an empty-string displayUrl as ID-only rather than refused by the guard', () => {
    const binding = makeBinding('empty-url-sink')
    const link = makeLink(binding, 2n, { displayUrl: '' })
    const ledgers = new Map([
      [
        'empty-url-sink',
        create(GetExternalPublicationLedgerResponseSchema, {
          sourceAddress: testAddress({ docId: 'doc-1' }),
          bindingId: 'empty-url-sink',
          currentLink: link,
          highestFencedSourceRevision: 2n,
        }),
      ],
    ])

    const view = buildExternalPublicationsView([binding], ledgers, {
      shownRevision: 2n,
      isPinnedRoute: false,
      currentRevision: 2n,
    })

    expect(view.groups).toHaveLength(1)
    expect(view.groups[0].projections[0].row.displayHref).toBeNull()
    expect(view.groups[0].projections[0].displayUrlRefused).toBe(false)
  })
})
