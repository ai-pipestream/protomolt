import { create } from '@bufbuild/protobuf'
import { DurationSchema } from '@bufbuild/protobuf/wkt'
import { describe, expect, it } from 'vitest'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import {
  GetOutboxSummaryResponseSchema,
  IntakeGrantScopeSchema,
  ListedOperationOutcomeSchema,
  ListedWriterCredentialSchema,
  ListedWriterGrantSchema,
  OperationOutcomeFilter,
  StepGrantScopeSchema,
  WriterCredentialRefSchema,
  WriterGrantSpecSchema,
} from '@/gen/ai/protomolt/proto/repo/admin/v1/repository_admin_service_pb'
import { RecordedOutcomeSchema } from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import { FieldViolationSchema, RejectionReason, SaveRejectionSchema } from '@/gen/ai/protomolt/proto/repo/v2/errors_pb'
import { AccessionSchema } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import {
  AdminInputError,
  buildInstallWriterGrantRequest,
  buildListRecentOutcomesRequest,
  buildRegisterWriterCredentialRequest,
  buildRevokeWriterCredentialRequest,
  buildRevokeWriterGrantRequest,
  buildRotateWriterCredentialRequest,
  describeListedOutcome,
  describeOutboxSummary,
  describeSessionAdminAuthority,
  describeWriterCredential,
  describeWriterGrant,
  emptyInstallGrantForm,
  formatRelayLag,
  generateCredentialUuid,
  isAuthorizationRefusal,
  isCanonicalUuid,
  parseOutcomeFilterChoice,
  requireCanonicalUuid,
  requireCleanAdminField,
  sanitizeDiagnosticText,
  sanitizeRpcFailure,
} from './adminCore'
import { at, testAddress } from './repositoryTestKit'

const VALID_UUID = '018f4063-7d4b-7000-8000-000000000778'
const VALID_SHA = 'a'.repeat(64)

describe('adminCore validation and secret hygiene', () => {
  it('redacts raw Bearer and Basic secret segments from diagnostic messages and RPC failures', () => {
    const raw = 'Authorization denied for header Bearer secret-token-xyz987 and Basic dXNlcjpwYXNz, retry rejected'
    const sanitized = sanitizeDiagnosticText(raw)
    expect(sanitized).not.toContain('secret-token-xyz987')
    expect(sanitized).not.toContain('dXNlcjpwYXNz')
    expect(sanitized).toContain('Bearer [REDACTED]')
    expect(sanitized).toContain('Basic [REDACTED]')

    const failure = sanitizeRpcFailure({
      code: 'PERMISSION_DENIED',
      codeNumber: 7,
      message: 'caller refused: Bearer super-secret-jwt-value',
    })
    expect(failure.message).toBe('caller refused: Bearer [REDACTED]')
    expect(isAuthorizationRefusal(failure)).toBe(true)
    expect(isAuthorizationRefusal({ code: 'INTERNAL', codeNumber: 13, message: 'db down' })).toBe(false)
  })

  it('redacts Bearer and Basic tokens across punctuation boundaries and tab separators without matching word suffixes', () => {
    const cases: Array<[string, string[]]> = [
      ['auth=Bearer sek1 x', ['sek1']],
      ['denied (Basic sek2) x', ['sek2']],
      ['h;Bearer sek3;Basic sek10', ['sek3', 'sek10']],
      ['a[Bearer sek4]', ['sek4']],
      ['a{Bearer sek5}', ['sek5']],
      ['Basic realm=x,Bearer sek6', ['sek6']],
      ['a/Bearer sek7/slash+base64==', ['sek7']],
      ['x Bearer\tsek8\ty', ['sek8']],
      ['a|bearer\t\tsek9|basic sek11', ['sek9', 'sek11']],
    ]
    for (const [input, secrets] of cases) {
      const sanitized = sanitizeDiagnosticText(input)
      for (const secret of secrets) {
        expect(sanitized, `expected ${secret} to be redacted from: ${input}`).not.toContain(secret)
      }
      expect(sanitized.toLowerCase()).toContain('[redacted]')
    }
    expect(sanitizeDiagnosticText('subbearer keep-visible and 9basic keep-visible-2')).toBe(
      'subbearer keep-visible and 9basic keep-visible-2',
    )
  })

  it('validates clean admin fields and UUIDs without echoing untrusted secret paste-ins', () => {
    expect(requireCleanAdminField('  acct-alpha  ', 'accountId', 'Account ID', 200)).toBe('acct-alpha')
    expect(() => requireCleanAdminField('   ', 'accountId', 'Account ID', 200)).toThrowError(AdminInputError)

    for (const paste of ['Bearer fake-secret-123', 'Basic\tfake-secret-456']) {
      expect(() => requireCleanAdminField(paste, 'grantId', 'Grant ID', 200)).toThrowError(
        /must not contain authorization header/,
      )
      try {
        requireCleanAdminField(paste, 'grantId', 'Grant ID', 200)
      } catch (err) {
        expect((err as Error).message).not.toContain('fake-secret')
      }
    }

    expect(isCanonicalUuid(VALID_UUID)).toBe(true)
    expect(isCanonicalUuid('not-a-uuid')).toBe(false)
    expect(requireCanonicalUuid(VALID_UUID.toUpperCase(), 'credentialId', 'Credential UUID')).toBe(VALID_UUID)
    expect(isCanonicalUuid(generateCredentialUuid())).toBe(true)
  })

  it('describes session administrative authority states accurately', () => {
    expect(describeSessionAdminAuthority(null).state).toBe('loading')
    expect(describeSessionAdminAuthority(create(ConsoleSessionStatusSchema, { authenticated: false })).state).toBe(
      'unauthenticated',
    )
    expect(
      describeSessionAdminAuthority(
        create(ConsoleSessionStatusSchema, { authenticated: true, principal: 'reader', accountIds: ['acct-a'] }),
      ).state,
    ).toBe('unprivileged')

    const admin = describeSessionAdminAuthority(
      create(ConsoleSessionStatusSchema, {
        authenticated: true,
        principal: 'ops-lead',
        accountIds: ['acct-a'],
        adminAccountIds: ['acct-a'],
        adminCredentialIssuers: ['connectors.prod'],
      }),
    )
    expect(admin).toEqual({
      state: 'authorized',
      principal: 'ops-lead',
      adminAccountIds: ['acct-a'],
      adminCredentialIssuers: ['connectors.prod'],
    })
  })
})

describe('adminCore outbox relay health descriptors', () => {
  it('formats zero, sub-second, multi-minute, and multi-hour relay lag durations', () => {
    expect(formatRelayLag(undefined)).toBe('0s')
    expect(formatRelayLag(create(DurationSchema, { seconds: 0n, nanos: 0 }))).toBe('0s')
    expect(formatRelayLag(create(DurationSchema, { seconds: 0n, nanos: 450_000_000 }))).toBe('450ms')
    expect(formatRelayLag(create(DurationSchema, { seconds: 0n, nanos: 200_000 }))).toBe('<1ms')
    expect(formatRelayLag(create(DurationSchema, { seconds: 14n, nanos: 500_000_000 }))).toBe('14.5s')
    expect(formatRelayLag(create(DurationSchema, { seconds: 135n, nanos: 0 }))).toBe('2m 15s')
    expect(formatRelayLag(create(DurationSchema, { seconds: 3849n, nanos: 0 }))).toBe('1h 4m 9s')
  })

  it('distinguishes healthy zero-pending queues from active and lagging queues', () => {
    const healthy = describeOutboxSummary(
      create(GetOutboxSummaryResponseSchema, {
        accountId: 'acct-a',
        pendingCount: 0n,
        observedAt: at('2026-12-08T04:00:00Z'),
        relayLag: create(DurationSchema, { seconds: 0n, nanos: 0 }),
      }),
    )
    expect(healthy.severity).toBe('healthy')
    expect(healthy.hasPending).toBe(false)
    expect(healthy.oldestPendingAt).toBeNull()
    expect(healthy.relayLagLabel).toBe('0s')

    const lagging = describeOutboxSummary(
      create(GetOutboxSummaryResponseSchema, {
        accountId: 'acct-a',
        pendingCount: 42n,
        oldestPendingAt: at('2026-12-08T03:56:30Z'),
        observedAt: at('2026-12-08T04:00:00Z'),
        relayLag: create(DurationSchema, { seconds: 210n, nanos: 0 }),
      }),
    )
    expect(lagging.severity).toBe('lagging')
    expect(lagging.pendingCount).toBe('42')
    expect(lagging.oldestPendingAt).toBe('2026-12-08T03:56:30.000Z')
    expect(lagging.relayLagLabel).toBe('3m 30s')
  })
})

describe('adminCore writer grants, credentials, and outcomes', () => {
  it('builds validated intake and step InstallWriterGrantRequests and refuses invalid opaque URLs', () => {
    const intakeForm = {
      ...emptyInstallGrantForm('acct-a', 'connectors.prod'),
      grantId: 'grant-intake-1',
      credentialId: VALID_UUID,
      datasourceId: 'ds-sec-filings',
      connectorId: 'edgar-poller',
      allowCreate: true,
    }
    const intakeReq = buildInstallWriterGrantRequest(intakeForm)
    expect(intakeReq.grant?.scope.case).toBe('intake')
    if (intakeReq.grant?.scope.case === 'intake') {
      expect(intakeReq.grant.scope.value.datasourceId).toBe('ds-sec-filings')
      expect(intakeReq.grant.scope.value.connectorId).toBe('edgar-poller')
    }

    expect(() =>
      buildInstallWriterGrantRequest({
        ...intakeForm,
        opaqueTypeUrlsText: 'type.googleapis.com/example.RawStep',
      }),
    ).toThrowError(/Only step writer grants/)

    const stepReq = buildInstallWriterGrantRequest({
      ...emptyInstallGrantForm('acct-a', 'steps.prod'),
      grantId: 'grant-step-1',
      credentialId: VALID_UUID,
      scopeKind: 'step',
      moduleId: 'grparse-chunker',
      nodeId: 'worker-01',
      allowCreate: false,
      opaqueTypeUrlsText: 'type.googleapis.com/example.One\ntype.googleapis.com/example.Two',
    })
    expect(stepReq.grant?.scope.case).toBe('step')
    expect(stepReq.grant?.opaqueTypeUrls).toEqual([
      'type.googleapis.com/example.One',
      'type.googleapis.com/example.Two',
    ])

    const row = describeWriterGrant(
      create(ListedWriterGrantSchema, {
        grant: stepReq.grant,
        snapshotSha256: VALID_SHA,
        revoked: true,
      }),
    )
    expect(row.scopeTarget).toBe('step:grparse-chunker')
    expect(row.scopeDetail).toBe('node worker-01')
    expect(row.writeModeLabel).toBe('Update only')
    expect(row.statusLabel).toBe('Revoked')

    expect(buildRevokeWriterGrantRequest('acct-a', 'grant-step-1')).toMatchObject({
      accountId: 'acct-a',
      grantId: 'grant-step-1',
    })
  })

  it('builds and describes writer credential lifecycle requests', () => {
    const reg = buildRegisterWriterCredentialRequest({
      issuer: 'connectors.prod',
      credentialId: VALID_UUID,
      principal: 'svc-edgar',
    })
    expect(reg).toMatchObject({ issuer: 'connectors.prod', credentialId: VALID_UUID, principal: 'svc-edgar' })
    expect(buildRotateWriterCredentialRequest('connectors.prod', VALID_UUID)).toMatchObject({
      issuer: 'connectors.prod',
      credentialId: VALID_UUID,
    })
    expect(buildRevokeWriterCredentialRequest('connectors.prod', VALID_UUID)).toMatchObject({
      issuer: 'connectors.prod',
      credentialId: VALID_UUID,
    })

    const described = describeWriterCredential(
      create(ListedWriterCredentialSchema, {
        issuer: 'connectors.prod',
        credentialId: VALID_UUID,
        principal: 'svc-edgar',
        generation: 3n,
        revoked: false,
      }),
    )
    expect(described.generation).toBe('3')
    expect(described.statusLabel).toBe('Active')
  })

  it('maps outcome status filters and formats committed, unchanged, and rejected outcomes', () => {
    expect(parseOutcomeFilterChoice('REJECTED')).toBe('REJECTED')
    expect(parseOutcomeFilterChoice('bogus')).toBe('ALL')
    expect(buildListRecentOutcomesRequest('acct-a', 'REJECTED', 'tok-1').filter).toBe(OperationOutcomeFilter.REJECTED)

    const rejected = describeListedOutcome(
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-rej-1',
        intentSha256: VALID_SHA,
        recordedAt: at('2026-12-08T04:10:00Z'),
        targetAddress: testAddress({ accountId: 'acct-a', docId: 'doc-99' }),
        targetCreate: true,
        outcome: create(RecordedOutcomeSchema, {
          recordedAt: at('2026-12-08T04:10:00Z'),
          result: {
            case: 'rejection',
            value: create(SaveRejectionSchema, {
              reason: RejectionReason.SEGMENTATION_MISMATCH,
              message: 'embedding chunk boundary drifted from source segmentation',
              violations: [create(FieldViolationSchema, { ruleId: 'seg.match', fieldPath: 'chunks[2]', message: 'mismatch' })],
            }),
          },
        }),
      }),
    )
    expect(rejected.statusKind).toBe('rejected')
    expect(rejected.rejectionReason).toBe('SEGMENTATION_MISMATCH')
    expect(rejected.violationCount).toBe(1)
    expect(rejected.targetModeLabel).toBe('Create')
    expect(rejected.targetAddressLabel).toBe('intake:acct-a / ds-files / doc-99')

    const committed = describeListedOutcome(
      create(ListedOperationOutcomeSchema, {
        accountId: 'acct-a',
        operationId: 'op-ok-1',
        intentSha256: VALID_SHA,
        recordedAt: at('2026-12-08T04:11:00Z'),
        targetCreate: false,
        outcome: create(RecordedOutcomeSchema, {
          result: {
            case: 'accession',
            value: create(AccessionSchema, {
              address: testAddress({ accountId: 'acct-a', docId: 'doc-1' }),
              revision: 4n,
              previousRevision: 3n,
            }),
          },
        }),
      }),
    )
    expect(committed.statusKind).toBe('committed')
    expect(committed.targetModeLabel).toBe('Update')
    expect(committed.documentRoute?.query.revision).toBe('4')
  })

  it('describes intake writer grants with optional connector scopes', () => {
    const intakeRow = describeWriterGrant(
      create(ListedWriterGrantSchema, {
        grant: create(WriterGrantSpecSchema, {
          grantId: 'g-1',
          accountId: 'acct-a',
          credential: create(WriterCredentialRefSchema, { issuer: 'iss', credentialId: VALID_UUID }),
          scope: { case: 'intake', value: create(IntakeGrantScopeSchema, { datasourceId: 'ds-1' }) },
          allowCreate: true,
        }),
        snapshotSha256: VALID_SHA,
        revoked: false,
      }),
    )
    expect(intakeRow.scopeTarget).toBe('intake:acct-a / ds-1')
    expect(intakeRow.scopeDetail).toBe('all connectors')
    expect(intakeRow.writeModeLabel).toBe('Create & update')

    const stepAllNodes = describeWriterGrant(
      create(ListedWriterGrantSchema, {
        grant: create(WriterGrantSpecSchema, {
          grantId: 'g-2',
          accountId: 'acct-a',
          credential: create(WriterCredentialRefSchema, { issuer: 'iss', credentialId: VALID_UUID }),
          scope: { case: 'step', value: create(StepGrantScopeSchema, { moduleId: 'mod-1' }) },
          allowCreate: false,
        }),
        snapshotSha256: VALID_SHA,
        revoked: false,
      }),
    )
    expect(stepAllNodes.scopeDetail).toBe('all nodes')
  })
})
