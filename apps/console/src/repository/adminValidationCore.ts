/**
 * Zero-regex input validation, canonical UUID verification, session authority
 * descriptors, and authorization-header redaction for RepositoryAdminService
 * console forms and error banners.
 */
import type { ConsoleSessionStatus } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import type { RpcFailure } from './rpcErrorCore'

export const DEFAULT_ADMIN_PAGE_SIZE = 25
export const MAX_ADMIN_PAGE_SIZE = 1000
export const MAX_ADMIN_ID_LENGTH = 200
export const MAX_ADMIN_ISSUER_LENGTH = 128
export const MAX_OPAQUE_TYPE_URL_LENGTH = 4096
export const MAX_OPAQUE_TYPE_URLS = 256
const UUID_LENGTH = 36

/** Refused before an administrative RPC is sent; never echoes untrusted input. */
export class AdminInputError extends Error {
  constructor(
    readonly field: string,
    reason: string,
  ) {
    super(reason)
    this.name = 'AdminInputError'
  }
}

function hasControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i)
    if (code <= 0x1f || (code >= 0x7f && code <= 0x9f)) return true
  }
  return false
}

function startsWithAuthScheme(trimmedValue: string): boolean {
  const lower = trimmedValue.toLowerCase()
  return lower.startsWith('bearer ') || lower.startsWith('basic ')
}

/** Redacts any Bearer or Basic authorization token segment from a message. */
export function sanitizeDiagnosticText(raw: string): string {
  if (raw === '') return ''
  const schemes = ['bearer ', 'basic ']
  let out = ''
  let index = 0
  const lower = raw.toLowerCase()
  while (index < raw.length) {
    let matchedScheme: string | null = null
    for (const scheme of schemes) {
      if (lower.startsWith(scheme, index)) {
        const prev = index === 0 ? ' ' : lower[index - 1]
        if (prev === ' ' || prev === '\t' || prev === '\n' || prev === ':' || prev === '=' || prev === '(' || prev === '"' || prev === "'") {
          matchedScheme = raw.slice(index, index + scheme.length)
          break
        }
      }
    }
    if (matchedScheme !== null) {
      out += `${matchedScheme}[REDACTED]`
      index += matchedScheme.length
      while (index < raw.length && raw[index] === ' ') index += 1
      while (index < raw.length) {
        const ch = raw[index]
        if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r' || ch === '"' || ch === "'" || ch === ',') break
        index += 1
      }
      continue
    }
    const code = raw.charCodeAt(index)
    out += code < 0x20 && code !== 0x0a && code !== 0x09 ? ' ' : raw[index]
    index += 1
  }
  return out
}

/** Ensures RPC failure text never echoes raw bearer or basic secret material. */
export function sanitizeRpcFailure(failure: RpcFailure): RpcFailure {
  return {
    code: failure.code,
    codeNumber: failure.codeNumber,
    message: sanitizeDiagnosticText(failure.message),
  }
}

export function isAuthorizationRefusal(failure: RpcFailure | null): boolean {
  return failure !== null && (failure.code === 'PERMISSION_DENIED' || failure.code === 'UNAUTHENTICATED')
}

export function requireCleanAdminField(raw: string, fieldKey: string, label: string, maxLength: number): string {
  const trimmed = raw.trim()
  if (trimmed === '') {
    throw new AdminInputError(fieldKey, `${label} is required.`)
  }
  if (startsWithAuthScheme(trimmed)) {
    throw new AdminInputError(fieldKey, `${label} must not contain authorization header or raw token material.`)
  }
  if (trimmed.length > maxLength) {
    throw new AdminInputError(fieldKey, `${label} must be at most ${maxLength} characters.`)
  }
  if (hasControlChar(trimmed)) {
    throw new AdminInputError(fieldKey, `${label} must not contain control characters.`)
  }
  return trimmed
}

/** Zero-regex canonical 36-character UUID check matching server validation. */
export function isCanonicalUuid(raw: string): boolean {
  if (raw.length !== UUID_LENGTH) return false
  for (let i = 0; i < UUID_LENGTH; i++) {
    const ch = raw.charCodeAt(i)
    const hyphenSpot = i === 8 || i === 13 || i === 18 || i === 23
    if (hyphenSpot) {
      if (ch !== 0x2d) return false
    } else {
      const digit = ch >= 0x30 && ch <= 0x39
      const lowerHex = ch >= 0x61 && ch <= 0x66
      const upperHex = ch >= 0x41 && ch <= 0x46
      if (!digit && !lowerHex && !upperHex) return false
    }
  }
  return true
}

export function requireCanonicalUuid(raw: string, fieldKey: string, label: string): string {
  const trimmed = raw.trim()
  if (trimmed === '') {
    throw new AdminInputError(fieldKey, `${label} is required.`)
  }
  if (startsWithAuthScheme(trimmed)) {
    throw new AdminInputError(fieldKey, `${label} must not contain authorization header or raw token material.`)
  }
  if (!isCanonicalUuid(trimmed)) {
    throw new AdminInputError(fieldKey, `${label} must be a canonical 36-character UUID.`)
  }
  return trimmed.toLowerCase()
}

export function generateCredentialUuid(): string {
  return globalThis.crypto.randomUUID()
}

export interface SessionAdminAuthority {
  state: 'loading' | 'unauthenticated' | 'authorized' | 'unprivileged'
  principal: string
  adminAccountIds: string[]
  adminCredentialIssuers: string[]
}

export function describeSessionAdminAuthority(session: ConsoleSessionStatus | null): SessionAdminAuthority {
  if (session === null) {
    return { state: 'loading', principal: '', adminAccountIds: [], adminCredentialIssuers: [] }
  }
  if (!session.authenticated) {
    return { state: 'unauthenticated', principal: '', adminAccountIds: [], adminCredentialIssuers: [] }
  }
  const hasAny = session.adminAccountIds.length > 0 || session.adminCredentialIssuers.length > 0
  return {
    state: hasAny ? 'authorized' : 'unprivileged',
    principal: session.principal,
    adminAccountIds: [...session.adminAccountIds],
    adminCredentialIssuers: [...session.adminCredentialIssuers],
  }
}
