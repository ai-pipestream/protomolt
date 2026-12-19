/**
 * Pure DTOs, binding grouping, and source-vs-current revision navigation for
 * the repository document external-publication panel. Spends `externalLinkRows`
 * from `linksCore.ts` over `ListExternalBindings` and
 * `GetExternalPublicationLedger` binary protobuf responses.
 */
import { create } from '@bufbuild/protobuf'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import {
  ExternalBindingLifecycleSchema,
  ExternalPendingPhase,
  ExternalPendingPhaseSchema,
  ExternalPublicationActionSchema,
  ExternalPublicationOutcome,
  ExternalPublicationOutcomeSchema,
  ExternalRetentionPolicySchema,
  type ExternalEndpointSummary,
  type ExternalLink,
  type ExternalPublicationOperationRecord,
  type ExternalSystemBinding,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_pb'
import {
  GetExternalPublicationLedgerRequestSchema,
  ListExternalBindingsRequestSchema,
  type GetExternalPublicationLedgerRequest,
  type GetExternalPublicationLedgerResponse,
  type ListExternalBindingsRequest,
} from '@/gen/ai/protomolt/proto/repo/external/v1/external_publication_service_pb'
import { enumLabel, instant } from './formatCore'
import { externalLinkRows, type ExternalLinkRow } from './linksCore'

/** Bindings requested per `ListExternalBindings` page. */
export const EXTERNAL_BINDING_PAGE_SIZE = 50

export function listExternalBindingsRequest(accountId: string, pageToken = ''): ListExternalBindingsRequest {
  return create(ListExternalBindingsRequestSchema, {
    accountId,
    pageSize: EXTERNAL_BINDING_PAGE_SIZE,
    pageToken,
  })
}

export function getExternalPublicationLedgerRequest(
  source: NodeAddress,
  bindingId: string,
): GetExternalPublicationLedgerRequest {
  return create(GetExternalPublicationLedgerRequestSchema, { source, bindingId })
}

/** Header metadata for one account-scoped external-system binding. */
export interface ExternalBindingHeaderDto {
  bindingId: string
  currentBindingRevision: bigint
  provider: string
  serviceProfileId: string
  serviceEndpointId: string
  dataset: string
  namespace: string
  contractVersion: string
  endpointSummary: string | null
  bindingLifecycle: string
  retentionPolicy: string
  retiredReason: string | null
}

export type ExternalRevisionAlignment =
  | 'AT_CURRENT_AND_SHOWN'
  | 'AT_SHOWN_HISTORICAL'
  | 'AT_CURRENT_NOT_SHOWN'
  | 'BEHIND_SHOWN'
  | 'AHEAD_OF_SHOWN'
  | 'NEWER_THAN_LOADED'

/** Revision comparison and one-click navigation targets for one ExternalLinkRow. */
export interface ExternalRevisionNavigationDto {
  alignment: ExternalRevisionAlignment
  statusLabel: string
  statusColor: 'success' | 'warning' | 'info' | 'primary'
  /** Non-null when clicking navigates to the link's locked `sourceRevision`. */
  openSourceRevision: bigint | null
  /** True when clicking navigates back to the unpinned current document revision. */
  openCurrentRevision: boolean
  currentButtonLabel: string | null
}

/** Context describing which document revision is shown and what the head revision is. */
export interface DocumentRevisionContext {
  shownRevision: bigint
  isPinnedRoute: boolean
  currentRevision: bigint | null
}

/** One commit-locked external projection row inside a binding group. */
export interface ExternalProjectionDto {
  row: ExternalLinkRow
  isCurrentProjection: boolean
  displayUrlRefused: boolean
  bindingRotatedSinceProjection: boolean
  revisionNav: ExternalRevisionNavigationDto
}

/** Summary of an in-flight or failed operation that has not produced an active link. */
export interface ExternalOperationSummaryDto {
  operationId: string
  action: string
  sourceRevision: bigint | null
  externalObjectId: string
  outcome: string
  pendingPhase: string | null
  failureCode: string | null
  updatedAt: string | null
}

/** All projections and ledger fences for one external-system binding on a document. */
export interface ExternalBindingGroupDto {
  binding: ExternalBindingHeaderDto
  projections: ExternalProjectionDto[]
  nonConfirmedOperations: ExternalOperationSummaryDto[]
  totalOperationCount: number
  highestFencedSourceRevision: bigint
  tombstonedAtSourceRevision: bigint | null
  sourcePurged: boolean
}

/** Complete grouped external-publication state for one document screen. */
export interface ExternalPublicationsViewDto {
  groups: ExternalBindingGroupDto[]
  unlinkedBindings: ExternalBindingHeaderDto[]
  totalProjectionCount: number
  activeProjectionCount: number
}

function formatEndpoint(endpoint: ExternalEndpointSummary | undefined): string | null {
  if (endpoint === undefined) return null
  return `${endpoint.tlsEnabled ? 'tls' : 'plaintext'}://${endpoint.host}:${endpoint.port}`
}

export function externalBindingHeaderDto(binding: ExternalSystemBinding): ExternalBindingHeaderDto {
  return {
    bindingId: binding.bindingId,
    currentBindingRevision: binding.bindingRevision,
    provider: binding.provider,
    serviceProfileId: binding.serviceProfileId,
    serviceEndpointId: binding.serviceEndpointId,
    dataset: binding.dataset,
    namespace: binding.namespace,
    contractVersion: binding.contractVersion,
    endpointSummary: formatEndpoint(binding.endpointSummary),
    bindingLifecycle: enumLabel(ExternalBindingLifecycleSchema, binding.lifecycle),
    retentionPolicy: enumLabel(ExternalRetentionPolicySchema, binding.retentionPolicy),
    retiredReason: binding.retiredReason ?? null,
  }
}

/**
 * Computes how an external link's locked `sourceRevision` compares to the
 * currently displayed document revision and the document's live current head,
 * plus the one-click navigation targets between them.
 */
export function buildRevisionNavigation(
  sourceRevision: bigint,
  context: DocumentRevisionContext,
): ExternalRevisionNavigationDto {
  const { shownRevision, isPinnedRoute, currentRevision } = context
  const effectiveCurrent = isPinnedRoute ? currentRevision : shownRevision
  const currentButtonLabel =
    effectiveCurrent !== null ? `Open current rev ${effectiveCurrent}` : 'Open current revision'

  if (sourceRevision === shownRevision) {
    if (!isPinnedRoute || effectiveCurrent === shownRevision) {
      return {
        alignment: 'AT_CURRENT_AND_SHOWN',
        statusLabel: `Matches current (rev ${sourceRevision})`,
        statusColor: 'success',
        openSourceRevision: null,
        openCurrentRevision: false,
        currentButtonLabel: null,
      }
    }
    return {
      alignment: 'AT_SHOWN_HISTORICAL',
      statusLabel:
        effectiveCurrent !== null
          ? `Viewing locked rev ${sourceRevision} (current is rev ${effectiveCurrent})`
          : `Viewing locked rev ${sourceRevision}`,
      statusColor: 'info',
      openSourceRevision: null,
      openCurrentRevision: effectiveCurrent !== null,
      currentButtonLabel: effectiveCurrent !== null ? currentButtonLabel : null,
    }
  }

  if (effectiveCurrent !== null && sourceRevision === effectiveCurrent) {
    return {
      alignment: 'AT_CURRENT_NOT_SHOWN',
      statusLabel: `Locked to current rev ${sourceRevision} (viewing rev ${shownRevision})`,
      statusColor: 'primary',
      openSourceRevision: null,
      openCurrentRevision: true,
      currentButtonLabel,
    }
  }

  const canJumpToCurrent = isPinnedRoute && effectiveCurrent !== null && effectiveCurrent !== shownRevision
  if (sourceRevision < shownRevision) {
    const delta = shownRevision - sourceRevision
    const statusLabel =
      !isPinnedRoute || effectiveCurrent === shownRevision
        ? `Locked to rev ${sourceRevision} (${delta} behind current rev ${shownRevision})`
        : `Locked to rev ${sourceRevision} (viewing rev ${shownRevision}${effectiveCurrent !== null ? `, current rev ${effectiveCurrent}` : ''})`
    return {
      alignment: 'BEHIND_SHOWN',
      statusLabel,
      statusColor: 'warning',
      openSourceRevision: sourceRevision,
      openCurrentRevision: canJumpToCurrent,
      currentButtonLabel: canJumpToCurrent ? currentButtonLabel : null,
    }
  }

  if (!isPinnedRoute) {
    // On an unpinned route "current" is the revision the document view loaded,
    // so a link locked to a later revision means the document moved on after
    // that load. Say so instead of calling the loaded revision both "older"
    // and "current".
    return {
      alignment: 'NEWER_THAN_LOADED',
      statusLabel: `Locked to rev ${sourceRevision}, newer than the loaded rev ${shownRevision} (reload the document)`,
      statusColor: 'warning',
      openSourceRevision: sourceRevision,
      openCurrentRevision: false,
      currentButtonLabel: null,
    }
  }

  return {
    alignment: 'AHEAD_OF_SHOWN',
    statusLabel: `Locked to rev ${sourceRevision} (viewing older rev ${shownRevision}${effectiveCurrent !== null ? `, current rev ${effectiveCurrent}` : ''})`,
    statusColor: 'info',
    openSourceRevision: sourceRevision,
    openCurrentRevision: canJumpToCurrent,
    currentButtonLabel: canJumpToCurrent ? currentButtonLabel : null,
  }
}

function summarizeNonConfirmedOperations(
  operations: readonly ExternalPublicationOperationRecord[],
): ExternalOperationSummaryDto[] {
  return operations
    .filter(
      (op) =>
        op.outcome !== ExternalPublicationOutcome.CONFIRMED &&
        op.outcome !== ExternalPublicationOutcome.DELETED,
    )
    .map((op) => ({
      operationId: op.operationId,
      action: op.intent ? enumLabel(ExternalPublicationActionSchema, op.intent.action) : 'UNKNOWN',
      sourceRevision: op.intent && op.intent.sourceRevision > 0n ? op.intent.sourceRevision : null,
      externalObjectId: op.intent?.externalObjectId ?? '',
      outcome: enumLabel(ExternalPublicationOutcomeSchema, op.outcome),
      pendingPhase:
        op.pendingPhase !== ExternalPendingPhase.UNSPECIFIED
          ? enumLabel(ExternalPendingPhaseSchema, op.pendingPhase)
          : null,
      failureCode: op.failureCode ?? null,
      updatedAt: instant(op.updatedAt),
    }))
}

function compareProjections(a: ExternalProjectionDto, b: ExternalProjectionDto): number {
  if (a.isCurrentProjection !== b.isCurrentProjection) {
    return a.isCurrentProjection ? -1 : 1
  }
  if (a.row.sourceRevision !== b.row.sourceRevision) {
    return a.row.sourceRevision > b.row.sourceRevision ? -1 : 1
  }
  if (a.row.bindingRevision !== b.row.bindingRevision) {
    return a.row.bindingRevision > b.row.bindingRevision ? -1 : 1
  }
  return a.row.key.localeCompare(b.row.key)
}

/**
 * Groups `GetExternalPublicationLedger` answers against `ListExternalBindings`
 * definitions, using `externalLinkRows` for every confirmed projection and
 * attaching source-vs-current revision navigation metadata.
 */
export function buildExternalPublicationsView(
  bindings: readonly ExternalSystemBinding[],
  ledgersByBindingId: ReadonlyMap<string, GetExternalPublicationLedgerResponse>,
  revisionContext: DocumentRevisionContext,
): ExternalPublicationsViewDto {
  const headersById = new Map<string, ExternalBindingHeaderDto>()
  for (const binding of bindings) {
    headersById.set(binding.bindingId, externalBindingHeaderDto(binding))
  }

  for (const [bindingId, ledger] of ledgersByBindingId) {
    if (!headersById.has(bindingId)) {
      const snapshot = ledger.currentLink?.bindingSnapshot ?? ledger.historicalLinks[0]?.bindingSnapshot
      if (snapshot !== undefined) {
        headersById.set(bindingId, externalBindingHeaderDto(snapshot))
      }
    }
  }

  const groups: ExternalBindingGroupDto[] = []
  const unlinkedBindings: ExternalBindingHeaderDto[] = []
  let totalProjectionCount = 0
  let activeProjectionCount = 0

  const sortedIds = [...headersById.keys()].sort((a, b) => a.localeCompare(b))
  for (const bindingId of sortedIds) {
    const header = headersById.get(bindingId)!
    const ledger = ledgersByBindingId.get(bindingId)
    if (ledger === undefined) {
      unlinkedBindings.push(header)
      continue
    }

    const entries: { link: ExternalLink; isCurrent: boolean }[] = []
    if (ledger.currentLink !== undefined) {
      entries.push({ link: ledger.currentLink, isCurrent: true })
    }
    for (const historical of ledger.historicalLinks) {
      entries.push({ link: historical, isCurrent: false })
    }

    const rows = externalLinkRows(entries.map((entry) => entry.link))
    const projections: ExternalProjectionDto[] = rows.map((row, index) => {
      const raw = entries[index]
      if (row.projectionLifecycle === 'ACTIVE') {
        activeProjectionCount += 1
      }
      return {
        row,
        isCurrentProjection: raw.isCurrent,
        displayUrlRefused:
          raw.link.displayUrl !== undefined && raw.link.displayUrl !== '' && row.displayHref === null,
        bindingRotatedSinceProjection: row.bindingRevision !== header.currentBindingRevision,
        revisionNav: buildRevisionNavigation(row.sourceRevision, revisionContext),
      }
    })
    projections.sort(compareProjections)
    totalProjectionCount += projections.length

    const nonConfirmedOperations = summarizeNonConfirmedOperations(ledger.operations)
    if (projections.length === 0 && nonConfirmedOperations.length === 0 && !ledger.sourcePurged) {
      unlinkedBindings.push(header)
      continue
    }

    groups.push({
      binding: header,
      projections,
      nonConfirmedOperations,
      totalOperationCount: ledger.operations.length,
      highestFencedSourceRevision: ledger.highestFencedSourceRevision,
      tombstonedAtSourceRevision: ledger.tombstonedAtSourceRevision ?? null,
      sourcePurged: ledger.sourcePurged,
    })
  }

  return {
    groups,
    unlinkedBindings,
    totalProjectionCount,
    activeProjectionCount,
  }
}
