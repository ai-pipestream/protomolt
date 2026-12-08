// @vitest-environment jsdom
import { create, type MessageInitShape } from '@bufbuild/protobuf'
import { DurationSchema } from '@bufbuild/protobuf/wkt'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, describe, expect, it } from 'vitest'
import { ConsoleSessionStatusSchema, type ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import {
  GetOutboxSummaryResponseSchema,
  InstallWriterGrantResponseSchema,
  IntakeGrantScopeSchema,
  ListRecentOperationOutcomesResponseSchema,
  ListWriterCredentialsResponseSchema,
  ListWriterGrantsResponseSchema,
  ListedOperationOutcomeSchema,
  ListedWriterCredentialSchema,
  ListedWriterGrantSchema,
  OperationOutcomeFilter,
  RegisterWriterCredentialResponseSchema,
  RepositoryAdminService,
  RevokeWriterCredentialResponseSchema,
  RevokeWriterGrantResponseSchema,
  RotateWriterCredentialResponseSchema,
  StepGrantScopeSchema,
  WriterCredentialRefSchema,
  WriterGrantSpecSchema,
  type ListedOperationOutcome,
  type ListedWriterCredential,
  type ListedWriterGrant,
} from '@/gen/ai/protomolt/proto/repo/admin/v1/repository_admin_service_pb'
import {
  DocumentService,
  GetOperationOutcomeResponseSchema,
  NoRecordedOutcomeSchema,
  RecordedOutcomeSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import { FieldViolationSchema, RejectionReason, SaveRejectionSchema } from '@/gen/ai/protomolt/proto/repo/v2/errors_pb'
import { AccessionSchema } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { REPOSITORY_SESSION } from '@/repository/clients'
import { at, testAddress } from '@/repository/repositoryTestKit'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'
import RepositoryAdminView from './RepositoryAdminView.vue'

const CRED_A = '018f4063-7d4b-7000-8000-000000000111'
const CRED_B = '018f4063-7d4b-7000-8000-000000000222'
const CRED_NEW = '018f4063-7d4b-7000-8000-000000000333'
const SHA_A = 'a'.repeat(64)
const SHA_B = 'b'.repeat(64)
const SHA_C = 'c'.repeat(64)

function adminSession(overrides: MessageInitShape<typeof ConsoleSessionStatusSchema> = {}): ConsoleSessionStatus {
  return create(ConsoleSessionStatusSchema, {
    authenticated: true,
    principal: 'ops-admin',
    accountIds: ['acct-a', 'acct-b'],
    adminAccountIds: ['acct-a'],
    adminCredentialIssuers: ['connectors.prod'],
    ...overrides,
  })
}

afterEach(() => {
  document.body.innerHTML = ''
})

describe('RepositoryAdminView', () => {
  it('renders zero-pending healthy outbox state and refreshes to lagged pending queue state', async () => {
    let summaryCalls = 0
    const { wrapper } = await mountRepositoryView(
      RepositoryAdminView,
      '/repository/admin',
      (routes) => {
        routes.service(RepositoryAdminService, {
          getOutboxSummary: (req) => {
            summaryCalls += 1
            if (summaryCalls === 1) {
              return create(GetOutboxSummaryResponseSchema, {
                accountId: req.accountId,
                pendingCount: 0n,
                observedAt: at('2026-12-08T04:00:00Z'),
                relayLag: create(DurationSchema, { seconds: 0n, nanos: 0 }),
              })
            }
            return create(GetOutboxSummaryResponseSchema, {
              accountId: req.accountId,
              pendingCount: 19n,
              oldestPendingAt: at('2026-12-08T03:57:05Z'),
              observedAt: at('2026-12-08T04:00:00Z'),
              relayLag: create(DurationSchema, { seconds: 175n, nanos: 0 }),
            })
          },
          listWriterGrants: () => create(ListWriterGrantsResponseSchema),
          listWriterCredentials: () => create(ListWriterCredentialsResponseSchema),
          listRecentOperationOutcomes: () => create(ListRecentOperationOutcomesResponseSchema),
        })
      },
      { [REPOSITORY_SESSION as symbol]: { status: async () => adminSession() } },
    )

    expect(wrapper.get('[data-testid="outbox-status-chip"]').text()).toContain('Relay caught up')
    expect(wrapper.get('[data-testid="outbox-pending-count"]').text()).toBe('0')
    expect(wrapper.get('[data-testid="outbox-relay-lag"]').text()).toBe('0s')
    expect(wrapper.get('[data-testid="outbox-oldest-pending"]').text()).toBe('None pending')

    await wrapper.get('[data-testid="outbox-refresh"]').trigger('click')
    await settle()

    expect(wrapper.get('[data-testid="outbox-status-chip"]').text()).toContain('Relay lagging')
    expect(wrapper.get('[data-testid="outbox-pending-count"]').text()).toBe('19')
    expect(wrapper.get('[data-testid="outbox-relay-lag"]').text()).toBe('2m 55s')
    expect(wrapper.get('[data-testid="outbox-oldest-pending"]').text()).toBe('2026-12-08T03:57:05.000Z')
    wrapper.unmount()
  })

  it('lists active and revoked WriterGrants with cursor pagination, installs a grant, and revokes a grant', async () => {
    const page1: ListedWriterGrant[] = [
      create(ListedWriterGrantSchema, {
        grant: create(WriterGrantSpecSchema, {
          grantId: 'grant-001',
          accountId: 'acct-a',
          credential: create(WriterCredentialRefSchema, { issuer: 'connectors.prod', credentialId: CRED_A }),
          scope: { case: 'intake', value: create(IntakeGrantScopeSchema, { datasourceId: 'ds-filings', connectorId: 's3-sync' }) },
          allowCreate: true,
        }),
        snapshotSha256: SHA_A,
        revoked: false,
      }),
    ]
    const page2: ListedWriterGrant[] = [
      create(ListedWriterGrantSchema, {
        grant: create(WriterGrantSpecSchema, {
          grantId: 'grant-002',
          accountId: 'acct-a',
          credential: create(WriterCredentialRefSchema, { issuer: 'steps.prod', credentialId: CRED_B }),
          scope: { case: 'step', value: create(StepGrantScopeSchema, { moduleId: 'grparse-ocr', nodeId: 'node-2' }) },
          allowCreate: false,
          opaqueTypeUrls: ['type.googleapis.com/example.OpaqueFrame'],
        }),
        snapshotSha256: SHA_B,
        revoked: true,
      }),
    ]

    const { wrapper } = await mountRepositoryView(
      RepositoryAdminView,
      '/repository/admin?account=acct-a&issuer=connectors.prod',
      (routes) => {
        routes.service(RepositoryAdminService, {
          getOutboxSummary: (r) =>
            create(GetOutboxSummaryResponseSchema, {
              accountId: r.accountId,
              pendingCount: 0n,
              observedAt: at('2026-12-08T04:00:00Z'),
              relayLag: create(DurationSchema, { seconds: 0n }),
            }),
          listWriterGrants: (r) =>
            r.pageToken === ''
              ? create(ListWriterGrantsResponseSchema, { grants: page1, nextPageToken: 'cursor-grants-2' })
              : create(ListWriterGrantsResponseSchema, { grants: page2, nextPageToken: '' }),
          installWriterGrant: (r) =>
            create(InstallWriterGrantResponseSchema, {
              grant: create(ListedWriterGrantSchema, {
                grant: r.grant,
                snapshotSha256: SHA_C,
                revoked: false,
              }),
            }),
          revokeWriterGrant: (r) => {
            const target = page1.find((g) => g.grant?.grantId === r.grantId) ?? page1[0]
            return create(RevokeWriterGrantResponseSchema, {
              grant: create(ListedWriterGrantSchema, {
                grant: target.grant,
                snapshotSha256: target.snapshotSha256,
                revoked: true,
              }),
            })
          },
          listWriterCredentials: () => create(ListWriterCredentialsResponseSchema),
          listRecentOperationOutcomes: () => create(ListRecentOperationOutcomesResponseSchema),
        })
      },
      { [REPOSITORY_SESSION as symbol]: { status: async () => adminSession() } },
    )

    expect(wrapper.get('[data-testid="grant-row-grant-001"]').text()).toContain('intake:acct-a / ds-filings')
    expect(wrapper.get('[data-testid="grant-status-grant-001"]').text()).toContain('Active')
    expect(wrapper.find('[data-testid="grant-row-grant-002"]').exists()).toBe(false)

    await wrapper.get('[data-testid="grants-load-more"]').trigger('click')
    await settle()

    expect(wrapper.get('[data-testid="grant-row-grant-002"]').text()).toContain('step:grparse-ocr')
    expect(wrapper.get('[data-testid="grant-row-grant-002"]').text()).toContain('1 opaque type')
    expect(wrapper.get('[data-testid="grant-status-grant-002"]').text()).toContain('Revoked')
    expect(wrapper.find('[data-testid="grants-load-more"]').exists()).toBe(false)

    // Install new grant (first trigger client-side validation, then submit valid payload)
    await wrapper.get('[data-testid="toggle-install-grant"]').trigger('click')
    await wrapper.get('[data-testid="install-grant-form"]').trigger('submit')
    expect(wrapper.get('[data-testid="install-grant-error"]').text()).toContain('Grant ID is required')

    await wrapper.get('[data-testid="grant-id-input"] input').setValue('grant-003')
    await wrapper.get('[data-testid="grant-issuer-input"] input').setValue('connectors.prod')
    await wrapper.get('[data-testid="grant-credential-id-input"] input').setValue(CRED_NEW)
    await wrapper.get('[data-testid="grant-datasource-input"] input').setValue('ds-contracts')
    await wrapper.get('[data-testid="install-grant-form"]').trigger('submit')
    await settle()

    expect(wrapper.get('[data-testid="grant-row-grant-003"]').text()).toContain('intake:acct-a / ds-contracts')
    expect(wrapper.get('[data-testid="grant-status-grant-003"]').text()).toContain('Active')

    // Revoke grant-001 via confirmation dialog
    await wrapper.get('[data-testid="revoke-grant-grant-001"]').trigger('click')
    await settle()
    const confirmBtn = document.body.querySelector('[data-testid="revoke-grant-confirm"]') as HTMLElement
    expect(confirmBtn).not.toBeNull()
    confirmBtn.click()
    await settle()

    expect(wrapper.get('[data-testid="grant-status-grant-001"]').text()).toContain('Revoked')
    expect(wrapper.find('[data-testid="revoke-grant-grant-001"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('lists M2M writer credentials by issuer, registers, rotates with generation bump, and revokes', async () => {
    const store = new Map<string, ListedWriterCredential>([
      [
        CRED_A,
        create(ListedWriterCredentialSchema, {
          issuer: 'connectors.prod',
          credentialId: CRED_A,
          principal: 'svc-s3-crawler',
          generation: 1n,
          revoked: false,
        }),
      ],
    ])

    const { wrapper } = await mountRepositoryView(
      RepositoryAdminView,
      '/repository/admin?account=acct-a&issuer=connectors.prod',
      (routes) => {
        routes.service(RepositoryAdminService, {
          getOutboxSummary: (r) =>
            create(GetOutboxSummaryResponseSchema, {
              accountId: r.accountId,
              pendingCount: 0n,
              observedAt: at('2026-12-08T04:00:00Z'),
              relayLag: create(DurationSchema, { seconds: 0n }),
            }),
          listWriterGrants: () => create(ListWriterGrantsResponseSchema),
          listRecentOperationOutcomes: () => create(ListRecentOperationOutcomesResponseSchema),
          listWriterCredentials: () =>
            create(ListWriterCredentialsResponseSchema, { credentials: [...store.values()] }),
          registerWriterCredential: (r) => {
            const created = create(ListedWriterCredentialSchema, {
              issuer: r.issuer,
              credentialId: r.credentialId,
              principal: r.principal,
              generation: 1n,
              revoked: false,
            })
            store.set(r.credentialId, created)
            return create(RegisterWriterCredentialResponseSchema, { credential: created })
          },
          rotateWriterCredential: (r) => {
            const prev = store.get(r.credentialId)!
            const next = create(ListedWriterCredentialSchema, {
              ...prev,
              generation: prev.generation + 1n,
            })
            store.set(r.credentialId, next)
            return create(RotateWriterCredentialResponseSchema, { credential: next })
          },
          revokeWriterCredential: (r) => {
            const prev = store.get(r.credentialId)!
            const revoked = create(ListedWriterCredentialSchema, {
              ...prev,
              revoked: true,
            })
            store.set(r.credentialId, revoked)
            return create(RevokeWriterCredentialResponseSchema, { credential: revoked })
          },
        })
      },
      { [REPOSITORY_SESSION as symbol]: { status: async () => adminSession() } },
    )

    expect(wrapper.get(`[data-testid="credential-generation-${CRED_A}"]`).text()).toBe('gen 1')

    // Register a second credential
    await wrapper.get('[data-testid="toggle-register-credential"]').trigger('click')
    await wrapper.get('[data-testid="register-cred-id-input"] input').setValue(CRED_NEW)
    await wrapper.get('[data-testid="register-cred-principal-input"] input').setValue('svc-kafka-bridge')
    await wrapper.get('[data-testid="register-credential-form"]').trigger('submit')
    await settle()

    expect(wrapper.get(`[data-testid="credential-row-${CRED_NEW}"]`).text()).toContain('svc-kafka-bridge')
    expect(wrapper.get(`[data-testid="credential-generation-${CRED_NEW}"]`).text()).toBe('gen 1')

    // Rotate CRED_A and verify generation advances to gen 2
    await wrapper.get(`[data-testid="rotate-credential-${CRED_A}"]`).trigger('click')
    await settle()
    ;(document.body.querySelector('[data-testid="credential-action-confirm"]') as HTMLElement).click()
    await settle()
    expect(wrapper.get(`[data-testid="credential-generation-${CRED_A}"]`).text()).toBe('gen 2')

    // Revoke CRED_NEW
    await wrapper.get(`[data-testid="revoke-credential-${CRED_NEW}"]`).trigger('click')
    await settle()
    ;(document.body.querySelector('[data-testid="credential-action-confirm"]') as HTMLElement).click()
    await settle()
    expect(wrapper.get(`[data-testid="credential-status-${CRED_NEW}"]`).text()).toContain('Revoked')
    expect(wrapper.find(`[data-testid="rotate-credential-${CRED_NEW}"]`).exists()).toBe(false)
    wrapper.unmount()
  })

  it('filters REJECTED vs ALL outcomes and drills down into OperationOutcomeInspector on one click', async () => {
    const outcomes: ListedOperationOutcome[] = [
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-ok-10',
        intentSha256: SHA_A,
        recordedAt: at('2026-12-08T04:20:00Z'),
        targetAddress: testAddress({ accountId: 'acct-a', docId: 'doc-10' }),
        targetCreate: true,
        outcome: create(RecordedOutcomeSchema, {
          recordedAt: at('2026-12-08T04:20:00Z'),
          result: {
            case: 'accession',
            value: create(AccessionSchema, {
              address: testAddress({ accountId: 'acct-a', docId: 'doc-10' }),
              revision: 1n,
              previousRevision: 0n,
            }),
          },
        }),
      }),
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-rej-schema',
        intentSha256: SHA_B,
        recordedAt: at('2026-12-08T04:19:00Z'),
        targetAddress: testAddress({ accountId: 'acct-a', docId: 'doc-bad-schema' }),
        targetCreate: true,
        outcome: create(RecordedOutcomeSchema, {
          recordedAt: at('2026-12-08T04:19:00Z'),
          result: {
            case: 'rejection',
            value: create(SaveRejectionSchema, {
              reason: RejectionReason.VALIDATION_FAILED,
              message: 'SCHEMA_INVALID: payload failed declared validation constraint',
              violations: [
                create(FieldViolationSchema, {
                  ruleId: 'doc.title.required',
                  fieldPath: 'search_metadata.title',
                  message: 'must be non-empty',
                }),
              ],
            }),
          },
        }),
      }),
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-rej-denied',
        intentSha256: SHA_C,
        recordedAt: at('2026-12-08T04:18:00Z'),
        targetAddress: testAddress({ accountId: 'acct-a', docId: 'doc-unauth' }),
        targetCreate: false,
        outcome: create(RecordedOutcomeSchema, {
          recordedAt: at('2026-12-08T04:18:00Z'),
          result: {
            case: 'rejection',
            value: create(SaveRejectionSchema, {
              reason: RejectionReason.WRITE_DENIED,
              message: 'caller holds no active grant covering datasource ds-files',
            }),
          },
        }),
      }),
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-rej-seg',
        intentSha256: SHA_C,
        recordedAt: at('2026-12-08T04:17:00Z'),
        targetAddress: testAddress({ accountId: 'acct-a', docId: 'doc-chunks' }),
        targetCreate: false,
        outcome: create(RecordedOutcomeSchema, {
          recordedAt: at('2026-12-08T04:17:00Z'),
          result: {
            case: 'rejection',
            value: create(SaveRejectionSchema, {
              reason: RejectionReason.SEGMENTATION_MISMATCH,
              message: 'embedding vector count does not match retained chunk segmentation',
            }),
          },
        }),
      }),
    ]

    const { wrapper } = await mountRepositoryView(
      RepositoryAdminView,
      '/repository/admin?account=acct-a&issuer=connectors.prod',
      (routes) => {
        routes.service(RepositoryAdminService, {
          getOutboxSummary: (r) =>
            create(GetOutboxSummaryResponseSchema, {
              accountId: r.accountId,
              pendingCount: 0n,
              observedAt: at('2026-12-08T04:20:00Z'),
              relayLag: create(DurationSchema, { seconds: 0n }),
            }),
          listWriterGrants: () => create(ListWriterGrantsResponseSchema),
          listWriterCredentials: () => create(ListWriterCredentialsResponseSchema),
          listRecentOperationOutcomes: (r) => {
            const filtered =
              r.filter === OperationOutcomeFilter.REJECTED
                ? outcomes.filter((o) => o.outcome?.result.case === 'rejection')
                : r.filter === OperationOutcomeFilter.SUCCEEDED
                  ? outcomes.filter((o) => o.outcome?.result.case !== 'rejection')
                  : outcomes
            return create(ListRecentOperationOutcomesResponseSchema, { outcomes: filtered })
          },
        })
        routes.service(DocumentService, {
          getOperationOutcome: (r) => {
            const match = outcomes.find((o) => o.accountId === r.accountId && o.operationId === r.operationId)
            return match?.outcome
              ? create(GetOperationOutcomeResponseSchema, { state: { case: 'committed', value: match.outcome } })
              : create(GetOperationOutcomeResponseSchema, { state: { case: 'none', value: create(NoRecordedOutcomeSchema) } })
          },
        })
      },
      { [REPOSITORY_SESSION as symbol]: { status: async () => adminSession() } },
    )

    // Initially ALL filter shows committed and rejected rows
    expect(wrapper.find('[data-testid="outcome-row-op-ok-10"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="outcome-row-op-rej-schema"]').exists()).toBe(true)

    // Filter to REJECTED
    await wrapper.get('[data-testid="outcomes-filter-REJECTED"]').trigger('click')
    await settle()

    expect(wrapper.find('[data-testid="outcome-row-op-ok-10"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="outcome-reason-op-rej-schema"]').text()).toBe('VALIDATION_FAILED')
    expect(wrapper.get('[data-testid="outcome-row-op-rej-schema"]').text()).toContain('SCHEMA_INVALID')
    expect(wrapper.get('[data-testid="outcome-reason-op-rej-denied"]').text()).toBe('WRITE_DENIED')
    expect(wrapper.get('[data-testid="outcome-reason-op-rej-seg"]').text()).toBe('SEGMENTATION_MISMATCH')

    // One-click drill-down into OperationOutcomeInspector.vue
    await wrapper.get('[data-testid="inspect-outcome-op-rej-schema"]').trigger('click')
    await settle()

    const inspector = wrapper.get('[data-testid="outcome-inspector"]')
    expect(inspector.get('[data-testid="outcome-rejected"]').text()).toContain('VALIDATION_FAILED')
    expect(inspector.get('[data-testid="outcome-rejected"]').text()).toContain(
      'doc.title.required search_metadata.title must be non-empty',
    )
    wrapper.unmount()
  })

  it('handles PERMISSION_DENIED gracefully for unprivileged sessions without leaking raw tokens', async () => {
    const leakedSecret = 'raw-secret-jwt-value-do-not-echo'
    const { wrapper } = await mountRepositoryView(
      RepositoryAdminView,
      '/repository/admin?account=acct-a&issuer=connectors.prod',
      (routes) => {
        const deny = () => {
          throw new ConnectError(
            `The caller holds no repository administration authority (header Bearer ${leakedSecret})`,
            Code.PermissionDenied,
          )
        }
        routes.service(RepositoryAdminService, {
          getOutboxSummary: deny,
          listWriterGrants: deny,
          listWriterCredentials: deny,
          listRecentOperationOutcomes: deny,
        })
      },
      {
        [REPOSITORY_SESSION as symbol]: {
          status: async () =>
            create(ConsoleSessionStatusSchema, {
              authenticated: true,
              principal: 'reader-only',
              accountIds: ['acct-a'],
            }),
        },
      },
    )

    expect(wrapper.get('[data-testid="admin-session-unprivileged"]').text()).toContain('reader-only')
    expect(wrapper.get('[data-testid="outbox-authz-note"]').text()).toContain('acct-a')
    expect(wrapper.get('[data-testid="credentials-authz-note"]').text()).toContain('connectors.prod')

    const fullHtml = wrapper.html()
    expect(fullHtml).toContain('PERMISSION_DENIED')
    expect(fullHtml).toContain('Bearer [REDACTED]')
    expect(fullHtml).not.toContain(leakedSecret)
    wrapper.unmount()
  })
})
