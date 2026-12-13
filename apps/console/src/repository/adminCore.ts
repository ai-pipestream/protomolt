/**
 * Pure request builders and display descriptors for RepositoryAdminService:
 * per-account outbox relay health, active and revoked writer grants,
 * issuer-scoped writer credential authorities, and recent operation outcomes.
 */
import { create } from '@bufbuild/protobuf'
import type { Duration } from '@bufbuild/protobuf/wkt'
import {
  GetOutboxSummaryRequestSchema,
  InstallWriterGrantRequestSchema,
  IntakeGrantScopeSchema,
  ListWriterCredentialsRequestSchema,
  ListWriterGrantsRequestSchema,
  RegisterWriterCredentialRequestSchema,
  RevokeWriterCredentialRequestSchema,
  RevokeWriterGrantRequestSchema,
  RotateWriterCredentialRequestSchema,
  StepGrantScopeSchema,
  WriterCredentialRefSchema,
  WriterGrantSpecSchema,
  type GetOutboxSummaryRequest,
  type GetOutboxSummaryResponse,
  type InstallWriterGrantRequest,
  type ListWriterCredentialsRequest,
  type ListWriterGrantsRequest,
  type ListedWriterCredential,
  type ListedWriterGrant,
  type RegisterWriterCredentialRequest,
  type RevokeWriterCredentialRequest,
  type RevokeWriterGrantRequest,
  type RotateWriterCredentialRequest,
} from '@/gen/ai/protomolt/proto/repo/admin/v1/repository_admin_service_pb'
import {
  AdminInputError,
  DEFAULT_ADMIN_PAGE_SIZE,
  MAX_ADMIN_ID_LENGTH,
  MAX_ADMIN_ISSUER_LENGTH,
  MAX_OPAQUE_TYPE_URLS,
  MAX_OPAQUE_TYPE_URL_LENGTH,
  requireCanonicalUuid,
  requireCleanAdminField,
} from './adminValidationCore'
import { instant } from './formatCore'

export * from './adminValidationCore'
export * from './adminOutcomesCore'

const SHORT_DIGEST_LENGTH = 12
const LAG_WARNING_MILLIS = 60_000

export type OutboxSeverity = 'healthy' | 'pending' | 'lagging'

export interface OutboxHealthView {
  accountId: string
  pendingCount: string
  hasPending: boolean
  oldestPendingAt: string | null
  observedAt: string | null
  relayLagLabel: string
  relayLagMillis: number
  severity: OutboxSeverity
}

export function durationToMillis(lag: Duration | undefined): number {
  if (lag === undefined) return 0
  const millis = Number(lag.seconds) * 1000 + Math.floor(lag.nanos / 1_000_000)
  return millis < 0 ? 0 : millis
}

/** Human-readable relay lag string derived from google.protobuf.Duration. */
export function formatRelayLag(lag: Duration | undefined): string {
  if (lag === undefined) return '0s'
  const secs = Number(lag.seconds)
  const nanos = lag.nanos
  if (secs <= 0 && nanos <= 0) return '0s'
  if (secs === 0) {
    const ms = Math.floor(nanos / 1_000_000)
    return ms === 0 ? '<1ms' : `${ms}ms`
  }
  if (secs < 60) {
    const tenths = Math.floor(nanos / 100_000_000)
    return tenths > 0 ? `${secs}.${tenths}s` : `${secs}s`
  }
  const hours = Math.floor(secs / 3600)
  const minutes = Math.floor((secs % 3600) / 60)
  const remSeconds = secs % 60
  return hours > 0 ? `${hours}h ${minutes}m ${remSeconds}s` : `${minutes}m ${remSeconds}s`
}

export function buildGetOutboxSummaryRequest(accountId: string): GetOutboxSummaryRequest {
  const cleanAccount = requireCleanAdminField(accountId, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH)
  return create(GetOutboxSummaryRequestSchema, { accountId: cleanAccount })
}

export function describeOutboxSummary(response: GetOutboxSummaryResponse): OutboxHealthView {
  const hasPending = response.pendingCount > 0n
  const relayLagMillis = durationToMillis(response.relayLag)
  let severity: OutboxSeverity = 'healthy'
  if (hasPending) {
    severity = relayLagMillis >= LAG_WARNING_MILLIS ? 'lagging' : 'pending'
  }
  return {
    accountId: response.accountId,
    pendingCount: response.pendingCount.toString(),
    hasPending,
    oldestPendingAt: hasPending ? instant(response.oldestPendingAt) : null,
    observedAt: instant(response.observedAt),
    relayLagLabel: formatRelayLag(response.relayLag),
    relayLagMillis,
    severity,
  }
}

export type GrantScopeKind = 'intake' | 'step'

export interface InstallGrantFormInput {
  grantId: string
  accountId: string
  issuer: string
  credentialId: string
  scopeKind: GrantScopeKind
  datasourceId: string
  connectorId: string
  moduleId: string
  nodeId: string
  allowCreate: boolean
  opaqueTypeUrlsText: string
}

export function emptyInstallGrantForm(accountId = '', issuer = ''): InstallGrantFormInput {
  return {
    grantId: '',
    accountId,
    issuer,
    credentialId: '',
    scopeKind: 'intake',
    datasourceId: '',
    connectorId: '',
    moduleId: '',
    nodeId: '',
    allowCreate: true,
    opaqueTypeUrlsText: '',
  }
}

function parseOpaqueTypeUrls(rawText: string): string[] {
  const tokens: string[] = []
  let start = 0
  for (let i = 0; i <= rawText.length; i++) {
    const ch = i < rawText.length ? rawText[i] : '\n'
    if (ch === '\n' || ch === '\r' || ch === ',') {
      const piece = rawText.slice(start, i).trim()
      if (piece !== '') tokens.push(piece)
      start = i + 1
    }
  }
  if (tokens.length > MAX_OPAQUE_TYPE_URLS) {
    throw new AdminInputError('opaqueTypeUrls', `Opaque type URLs cannot exceed ${MAX_OPAQUE_TYPE_URLS} entries.`)
  }
  const seen = new Set<string>()
  const checked: string[] = []
  for (const item of tokens) {
    const clean = requireCleanAdminField(item, 'opaqueTypeUrls', 'Opaque type URL', MAX_OPAQUE_TYPE_URL_LENGTH)
    if (seen.has(clean)) {
      throw new AdminInputError('opaqueTypeUrls', 'Opaque type URLs must not contain duplicate entries.')
    }
    seen.add(clean)
    checked.push(clean)
  }
  return checked
}

export function buildListWriterGrantsRequest(
  accountId: string,
  pageToken = '',
  pageSize = DEFAULT_ADMIN_PAGE_SIZE,
): ListWriterGrantsRequest {
  const cleanAccount = requireCleanAdminField(accountId, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH)
  return create(ListWriterGrantsRequestSchema, { accountId: cleanAccount, pageSize, pageToken })
}

export function buildInstallWriterGrantRequest(form: InstallGrantFormInput): InstallWriterGrantRequest {
  const accountId = requireCleanAdminField(form.accountId, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH)
  const grantId = requireCleanAdminField(form.grantId, 'grantId', 'Grant ID', MAX_ADMIN_ID_LENGTH)
  const issuer = requireCleanAdminField(form.issuer, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH)
  const credentialId = requireCanonicalUuid(form.credentialId, 'credentialId', 'Credential UUID')
  const opaqueUrls = parseOpaqueTypeUrls(form.opaqueTypeUrlsText)

  if (form.scopeKind === 'intake') {
    if (opaqueUrls.length > 0) {
      throw new AdminInputError('opaqueTypeUrls', 'Only step writer grants may authorize opaque type URLs.')
    }
    const datasourceId = requireCleanAdminField(form.datasourceId, 'datasourceId', 'Datasource ID', MAX_ADMIN_ID_LENGTH)
    const connectorTrimmed = form.connectorId.trim()
    const connectorId =
      connectorTrimmed === ''
        ? undefined
        : requireCleanAdminField(connectorTrimmed, 'connectorId', 'Connector ID', MAX_ADMIN_ID_LENGTH)
    return create(InstallWriterGrantRequestSchema, {
      grant: create(WriterGrantSpecSchema, {
        grantId,
        accountId,
        credential: create(WriterCredentialRefSchema, { issuer, credentialId }),
        scope: {
          case: 'intake',
          value: create(IntakeGrantScopeSchema, {
            datasourceId,
            ...(connectorId !== undefined ? { connectorId } : {}),
          }),
        },
        allowCreate: form.allowCreate,
      }),
    })
  }

  const moduleId = requireCleanAdminField(form.moduleId, 'moduleId', 'Module ID', MAX_ADMIN_ID_LENGTH)
  const nodeTrimmed = form.nodeId.trim()
  const nodeId =
    nodeTrimmed === '' ? undefined : requireCleanAdminField(nodeTrimmed, 'nodeId', 'Node ID', MAX_ADMIN_ID_LENGTH)
  return create(InstallWriterGrantRequestSchema, {
    grant: create(WriterGrantSpecSchema, {
      grantId,
      accountId,
      credential: create(WriterCredentialRefSchema, { issuer, credentialId }),
      scope: {
        case: 'step',
        value: create(StepGrantScopeSchema, {
          moduleId,
          ...(nodeId !== undefined ? { nodeId } : {}),
        }),
      },
      allowCreate: form.allowCreate,
      opaqueTypeUrls: opaqueUrls,
    }),
  })
}

export function buildRevokeWriterGrantRequest(accountId: string, grantId: string): RevokeWriterGrantRequest {
  return create(RevokeWriterGrantRequestSchema, {
    accountId: requireCleanAdminField(accountId, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH),
    grantId: requireCleanAdminField(grantId, 'grantId', 'Grant ID', MAX_ADMIN_ID_LENGTH),
  })
}

export interface WriterGrantRow {
  grantId: string
  accountId: string
  issuer: string
  credentialId: string
  scopeKind: 'intake' | 'step' | 'unknown'
  scopeTarget: string
  scopeDetail: string
  allowCreate: boolean
  writeModeLabel: string
  opaqueTypeUrls: string[]
  snapshotSha256: string
  shortSnapshotSha256: string
  revoked: boolean
  statusLabel: 'Active' | 'Revoked'
}

export function describeWriterGrant(item: ListedWriterGrant): WriterGrantRow {
  const spec = item.grant
  const accountId = spec?.accountId ?? ''
  const scope = spec?.scope
  let scopeKind: 'intake' | 'step' | 'unknown' = 'unknown'
  let scopeTarget = 'Unspecified scope'
  let scopeDetail = ''
  if (scope?.case === 'intake') {
    scopeKind = 'intake'
    scopeTarget = `intake:${accountId} / ${scope.value.datasourceId}`
    scopeDetail = scope.value.connectorId ? `connector ${scope.value.connectorId}` : 'all connectors'
  } else if (scope?.case === 'step') {
    scopeKind = 'step'
    scopeTarget = `step:${scope.value.moduleId}`
    scopeDetail = scope.value.nodeId ? `node ${scope.value.nodeId}` : 'all nodes'
  }
  const allowCreate = spec?.allowCreate === true
  return {
    grantId: spec?.grantId ?? '',
    accountId,
    issuer: spec?.credential?.issuer ?? '',
    credentialId: spec?.credential?.credentialId ?? '',
    scopeKind,
    scopeTarget,
    scopeDetail,
    allowCreate,
    writeModeLabel: allowCreate ? 'Create & update' : 'Update only',
    opaqueTypeUrls: [...(spec?.opaqueTypeUrls ?? [])],
    snapshotSha256: item.snapshotSha256,
    shortSnapshotSha256: item.snapshotSha256.slice(0, SHORT_DIGEST_LENGTH),
    revoked: item.revoked,
    statusLabel: item.revoked ? 'Revoked' : 'Active',
  }
}

export interface RegisterCredentialFormInput {
  issuer: string
  credentialId: string
  principal: string
}

export function buildListWriterCredentialsRequest(
  issuer: string,
  pageToken = '',
  pageSize = DEFAULT_ADMIN_PAGE_SIZE,
): ListWriterCredentialsRequest {
  const cleanIssuer = requireCleanAdminField(issuer, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH)
  return create(ListWriterCredentialsRequestSchema, { issuer: cleanIssuer, pageSize, pageToken })
}

export function buildRegisterWriterCredentialRequest(
  form: RegisterCredentialFormInput,
): RegisterWriterCredentialRequest {
  return create(RegisterWriterCredentialRequestSchema, {
    issuer: requireCleanAdminField(form.issuer, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH),
    credentialId: requireCanonicalUuid(form.credentialId, 'credentialId', 'Credential UUID'),
    principal: requireCleanAdminField(form.principal, 'principal', 'Principal', MAX_ADMIN_ID_LENGTH),
  })
}

export function buildRotateWriterCredentialRequest(issuer: string, credentialId: string): RotateWriterCredentialRequest {
  return create(RotateWriterCredentialRequestSchema, {
    issuer: requireCleanAdminField(issuer, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH),
    credentialId: requireCanonicalUuid(credentialId, 'credentialId', 'Credential UUID'),
  })
}

export function buildRevokeWriterCredentialRequest(issuer: string, credentialId: string): RevokeWriterCredentialRequest {
  return create(RevokeWriterCredentialRequestSchema, {
    issuer: requireCleanAdminField(issuer, 'issuer', 'Credential issuer', MAX_ADMIN_ISSUER_LENGTH),
    credentialId: requireCanonicalUuid(credentialId, 'credentialId', 'Credential UUID'),
  })
}

export interface WriterCredentialRow {
  issuer: string
  credentialId: string
  principal: string
  generation: string
  revoked: boolean
  statusLabel: 'Active' | 'Revoked'
}

export function describeWriterCredential(item: ListedWriterCredential): WriterCredentialRow {
  return {
    issuer: item.issuer,
    credentialId: item.credentialId,
    principal: item.principal,
    generation: item.generation.toString(),
    revoked: item.revoked,
    statusLabel: item.revoked ? 'Revoked' : 'Active',
  }
}
