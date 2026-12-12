/**
 * Request builder and display descriptor for recent recorded operation outcomes
 * listed through RepositoryAdminService.ListRecentOperationOutcomes.
 */
import { create } from '@bufbuild/protobuf'
import {
  ListRecentOperationOutcomesRequestSchema,
  OperationOutcomeFilter,
  type ListRecentOperationOutcomesRequest,
  type ListedOperationOutcome,
} from '@/gen/ai/protomolt/proto/repo/admin/v1/repository_admin_service_pb'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import { RejectionReasonSchema } from '@/gen/ai/protomolt/proto/repo/v2/errors_pb'
import { DEFAULT_ADMIN_PAGE_SIZE, MAX_ADMIN_ID_LENGTH, requireCleanAdminField } from './adminValidationCore'
import { enumLabel, instant } from './formatCore'
import type { DocumentRoute } from './outcomeCore'

const SHORT_DIGEST_LENGTH = 12

export type OutcomeStatusFilterChoice = 'ALL' | 'REJECTED' | 'SUCCEEDED'

export function parseOutcomeFilterChoice(raw: unknown): OutcomeStatusFilterChoice {
  if (raw === 'REJECTED' || raw === 'SUCCEEDED' || raw === 'ALL') return raw
  return 'ALL'
}

export function toProtoOutcomeFilter(choice: OutcomeStatusFilterChoice): OperationOutcomeFilter {
  switch (choice) {
    case 'REJECTED':
      return OperationOutcomeFilter.REJECTED
    case 'SUCCEEDED':
      return OperationOutcomeFilter.SUCCEEDED
    case 'ALL':
      return OperationOutcomeFilter.ALL
  }
}

export function buildListRecentOutcomesRequest(
  accountId: string,
  choice: OutcomeStatusFilterChoice,
  pageToken = '',
  pageSize = DEFAULT_ADMIN_PAGE_SIZE,
): ListRecentOperationOutcomesRequest {
  const cleanAccount = requireCleanAdminField(accountId, 'accountId', 'Account ID', MAX_ADMIN_ID_LENGTH)
  return create(ListRecentOperationOutcomesRequestSchema, {
    accountId: cleanAccount,
    filter: toProtoOutcomeFilter(choice),
    pageSize,
    pageToken,
  })
}

export interface RecentOutcomeRow {
  accountId: string
  operationId: string
  intentSha256: string
  shortIntentSha256: string
  recordedAt: string | null
  statusKind: 'committed' | 'unchanged' | 'rejected'
  statusLabel: string
  rejectionReason: string | null
  summaryText: string
  violationCount: number
  targetAddressLabel: string | null
  targetModeLabel: 'Create' | 'Update' | null
  documentRoute: DocumentRoute | null
}

function formatTargetAddress(address: NodeAddress | undefined): string | null {
  if (address === undefined) return null
  return `${address.graphId} / ${address.graphAddressId} / ${address.docId}`
}

export function describeListedOutcome(item: ListedOperationOutcome): RecentOutcomeRow {
  const recordedAt = instant(item.recordedAt) ?? instant(item.outcome?.recordedAt)
  const result = item.outcome?.result
  const targetModeLabel = item.targetCreate === undefined ? null : item.targetCreate ? 'Create' : 'Update'
  if (result?.case === 'rejection') {
    const reason = enumLabel(RejectionReasonSchema, result.value.reason)
    const violationCount = result.value.violations.length
    return {
      accountId: item.accountId,
      operationId: item.operationId,
      intentSha256: item.intentSha256,
      shortIntentSha256: item.intentSha256.slice(0, SHORT_DIGEST_LENGTH),
      recordedAt,
      statusKind: 'rejected',
      statusLabel: 'Rejected',
      rejectionReason: reason,
      summaryText: result.value.message,
      violationCount,
      targetAddressLabel: formatTargetAddress(item.targetAddress),
      targetModeLabel,
      documentRoute: null,
    }
  }
  const unchanged = result?.case === 'unchanged'
  const accession = result?.case === 'accession' || result?.case === 'unchanged' ? result.value : undefined
  const address = item.targetAddress ?? accession?.address
  const revision = accession?.revision.toString() ?? '0'
  return {
    accountId: item.accountId,
    operationId: item.operationId,
    intentSha256: item.intentSha256,
    shortIntentSha256: item.intentSha256.slice(0, SHORT_DIGEST_LENGTH),
    recordedAt,
    statusKind: unchanged ? 'unchanged' : 'committed',
    statusLabel: unchanged ? 'Unchanged' : 'Committed',
    rejectionReason: null,
    summaryText: unchanged ? `Matched revision ${revision}` : `Committed revision ${revision}`,
    violationCount: 0,
    targetAddressLabel: formatTargetAddress(address),
    targetModeLabel,
    documentRoute: address
      ? {
          name: 'repository-document',
          query: {
            account: address.accountId,
            graph: address.graphId,
            node: address.graphAddressId,
            doc: address.docId,
            revision,
          },
        }
      : null,
  }
}
