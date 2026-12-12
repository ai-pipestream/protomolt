/**
 * Chromium browser harness for RepositoryAdminView: mounts the real view with
 * Vuetify and in-memory binary Connect-ES routers answering RepositoryAdminService
 * and DocumentService.GetOperationOutcome.
 */
import 'vuetify/styles'
import '@mdi/font/css/materialdesignicons.css'
import '@/styles/console.css'
import { create } from '@bufbuild/protobuf'
import { DurationSchema } from '@bufbuild/protobuf/wkt'
import { createApp, h } from 'vue'
import { createVuetify } from 'vuetify'
import * as components from 'vuetify/components'
import * as directives from 'vuetify/directives'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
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
import { REPOSITORY_CLIENTS, REPOSITORY_SESSION, REPOSITORY_SIGN_IN } from '@/repository/clients'
import { at, routerClients, testAddress } from '@/repository/repositoryTestKit'
import { repositoryRouter } from '@/repository/repositoryViewKit'
import { moltDark } from '@/styles/theme'
import RepositoryAdminView from '@/views/repository/RepositoryAdminView.vue'

const CRED_EDGAR = '018f4063-7d4b-7000-8000-000000000401'
const CRED_STEP = '018f4063-7d4b-7000-8000-000000000402'
const SHA_1 = '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08'
const SHA_2 = '2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae'
const SHA_3 = '4e07408562bedb8b60ce05c1decfe3ad16b72230967de01f640b7e4729b49fce'

export async function mountRepositoryAdminHarness(): Promise<void> {
  const grants: ListedWriterGrant[] = [
    create(ListedWriterGrantSchema, {
      grant: create(WriterGrantSpecSchema, {
        grantId: 'grant-edgar-filings',
        accountId: 'acct-capital',
        credential: create(WriterCredentialRefSchema, { issuer: 'connectors.prod', credentialId: CRED_EDGAR }),
        scope: {
          case: 'intake',
          value: create(IntakeGrantScopeSchema, { datasourceId: 'ds-sec-filings', connectorId: 'edgar-poller' }),
        },
        allowCreate: true,
      }),
      snapshotSha256: SHA_1,
      revoked: false,
    }),
    create(ListedWriterGrantSchema, {
      grant: create(WriterGrantSpecSchema, {
        grantId: 'grant-legacy-chunker',
        accountId: 'acct-capital',
        credential: create(WriterCredentialRefSchema, { issuer: 'steps.prod', credentialId: CRED_STEP }),
        scope: {
          case: 'step',
          value: create(StepGrantScopeSchema, { moduleId: 'grparse-chunker', nodeId: 'worker-02' }),
        },
        allowCreate: false,
        opaqueTypeUrls: ['type.googleapis.com/ai.protomolt.parse.v1.RawSpan'],
      }),
      snapshotSha256: SHA_2,
      revoked: true,
    }),
  ]

  const credentials = new Map<string, ListedWriterCredential>([
    [
      CRED_EDGAR,
      create(ListedWriterCredentialSchema, {
        issuer: 'connectors.prod',
        credentialId: CRED_EDGAR,
        principal: 'svc-edgar-poller',
        generation: 2n,
        revoked: false,
      }),
    ],
    [
      CRED_STEP,
      create(ListedWriterCredentialSchema, {
        issuer: 'connectors.prod',
        credentialId: CRED_STEP,
        principal: 'svc-legacy-sync',
        generation: 1n,
        revoked: true,
      }),
    ],
  ])

  const outcomes: ListedOperationOutcome[] = [
    create(ListedOperationOutcomeSchema, {
      accountId: 'acct-capital',
      operationId: '018f4063-9100-7000-8000-000000000901',
      intentSha256: SHA_1,
      recordedAt: at('2026-12-08T04:28:12Z'),
      targetAddress: testAddress({
        accountId: 'acct-capital',
        graphId: 'intake:acct-capital',
        graphAddressId: 'ds-sec-filings',
        docId: '10k-2026-acme',
      }),
      targetCreate: true,
      outcome: create(RecordedOutcomeSchema, {
        recordedAt: at('2026-12-08T04:28:12Z'),
        result: {
          case: 'rejection',
          value: create(SaveRejectionSchema, {
            reason: RejectionReason.VALIDATION_FAILED,
            message: 'Candidate failed declared protobuf validation rules',
            violations: [
              create(FieldViolationSchema, {
                ruleId: 'filing.cik.format',
                fieldPath: 'structured_data.issuer_cik',
                message: 'must be a 10-digit zero-padded SEC CIK identifier',
              }),
            ],
          }),
        },
      }),
    }),
    create(ListedOperationOutcomeSchema, {
      accountId: 'acct-capital',
      operationId: '018f4063-9100-7000-8000-000000000902',
      intentSha256: SHA_2,
      recordedAt: at('2026-12-08T04:26:40Z'),
      targetAddress: testAddress({
        accountId: 'acct-capital',
        graphId: 'intake:acct-capital',
        graphAddressId: 'ds-sec-filings',
        docId: '8k-2026-globex',
      }),
      targetCreate: false,
      outcome: create(RecordedOutcomeSchema, {
        recordedAt: at('2026-12-08T04:26:40Z'),
        result: {
          case: 'rejection',
          value: create(SaveRejectionSchema, {
            reason: RejectionReason.WRITE_DENIED,
            message: 'Writer grant grant-legacy-chunker is revoked',
          }),
        },
      }),
    }),
    create(ListedOperationOutcomeSchema, {
      accountId: 'acct-capital',
      operationId: '018f4063-9100-7000-8000-000000000903',
      intentSha256: SHA_3,
      recordedAt: at('2026-12-08T04:25:05Z'),
      targetAddress: testAddress({
        accountId: 'acct-capital',
        graphId: 'intake:acct-capital',
        graphAddressId: 'ds-sec-filings',
        docId: '10q-2026-initech',
      }),
      targetCreate: false,
      outcome: create(RecordedOutcomeSchema, {
        recordedAt: at('2026-12-08T04:25:05Z'),
        result: {
          case: 'accession',
          value: create(AccessionSchema, {
            address: testAddress({
              accountId: 'acct-capital',
              graphId: 'intake:acct-capital',
              graphAddressId: 'ds-sec-filings',
              docId: '10q-2026-initech',
            }),
            revision: 5n,
            previousRevision: 4n,
          }),
        },
      }),
    }),
  ]

  const clients = routerClients((routes) => {
    routes.service(RepositoryAdminService, {
      getOutboxSummary: (r) =>
        create(GetOutboxSummaryResponseSchema, {
          accountId: r.accountId,
          pendingCount: 7n,
          oldestPendingAt: at('2026-12-08T04:27:48Z'),
          observedAt: at('2026-12-08T04:28:30Z'),
          relayLag: create(DurationSchema, { seconds: 42n, nanos: 0 }),
        }),
      listWriterGrants: () => create(ListWriterGrantsResponseSchema, { grants }),
      installWriterGrant: (r) =>
        create(InstallWriterGrantResponseSchema, {
          grant: create(ListedWriterGrantSchema, { grant: r.grant, snapshotSha256: SHA_3, revoked: false }),
        }),
      revokeWriterGrant: (r) => {
        const found = grants.find((g) => g.grant?.grantId === r.grantId) ?? grants[0]
        return create(RevokeWriterGrantResponseSchema, {
          grant: create(ListedWriterGrantSchema, { ...found, revoked: true }),
        })
      },
      listWriterCredentials: () =>
        create(ListWriterCredentialsResponseSchema, { credentials: [...credentials.values()] }),
      registerWriterCredential: (r) => {
        const row = create(ListedWriterCredentialSchema, {
          issuer: r.issuer,
          credentialId: r.credentialId,
          principal: r.principal,
          generation: 1n,
          revoked: false,
        })
        credentials.set(r.credentialId, row)
        return create(RegisterWriterCredentialResponseSchema, { credential: row })
      },
      rotateWriterCredential: (r) => {
        const cur = credentials.get(r.credentialId)!
        const next = create(ListedWriterCredentialSchema, { ...cur, generation: cur.generation + 1n })
        credentials.set(r.credentialId, next)
        return create(RotateWriterCredentialResponseSchema, { credential: next })
      },
      revokeWriterCredential: (r) => {
        const cur = credentials.get(r.credentialId)!
        const next = create(ListedWriterCredentialSchema, { ...cur, revoked: true })
        credentials.set(r.credentialId, next)
        return create(RevokeWriterCredentialResponseSchema, { credential: next })
      },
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
        const found = outcomes.find((o) => o.accountId === r.accountId && o.operationId === r.operationId)
        return found?.outcome
          ? create(GetOperationOutcomeResponseSchema, { state: { case: 'committed', value: found.outcome } })
          : create(GetOperationOutcomeResponseSchema, { state: { case: 'none', value: create(NoRecordedOutcomeSchema) } })
      },
    })
  })

  const router = repositoryRouter()
  await router.push({
    name: 'repository-admin',
    query: { account: 'acct-capital', issuer: 'connectors.prod' },
  })
  await router.isReady()

  const sessionApi = {
    status: async () =>
      create(ConsoleSessionStatusSchema, {
        authenticated: true,
        principal: 'ops-lead@rokkon.com',
        accountIds: ['acct-capital', 'acct-research'],
        adminAccountIds: ['acct-capital', 'acct-research'],
        adminCredentialIssuers: ['connectors.prod', 'steps.prod'],
      }),
  }

  const app = createApp({
    render: () =>
      h(components.VApp, {}, () =>
        h(components.VMain, { style: 'padding: 24px; max-width: 1360px; margin: auto;' }, () => [
          h(RepositoryAdminView),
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
