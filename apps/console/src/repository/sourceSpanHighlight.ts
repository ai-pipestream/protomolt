/**
 * Offset-unit-exact source-span verification and highlighting.
 *
 * Enforces explicit OffsetUnit semantics (UTF-8 bytes, UTF-16 code units, and
 * Unicode code points), verifies SourceTextBinding (SHA-256 hex digest and
 * UTF-8 byte length) and revision equality fail-closed, refuses mid-character
 * UTF-8 continuation bytes and split UTF-16 surrogate pairs, and slices safe
 * context previews without corrupting multi-byte Unicode text.
 */
import { OffsetUnit } from '@/gen/ai/protomolt/proto/repo/semantic/v1/semantic_pb'
import { Sha256 } from './sha256'

const UTF8_ENCODER = new TextEncoder()
const DEFAULT_CONTEXT_CODE_UNITS = 120

export type OffsetUnitInput =
  | OffsetUnit
  | 'OFFSET_UNIT_UNSPECIFIED'
  | 'OFFSET_UNIT_UTF8_BYTE'
  | 'OFFSET_UNIT_UTF16_CODE_UNIT'
  | 'OFFSET_UNIT_CODE_POINT'
  | string
  | number

export interface SourceTextBindingInput {
  resolvedTextSha256: string
  utf8Length: bigint | number | string
}

export interface SpanHighlightRequest {
  startOffset: bigint | number | string
  endOffset: bigint | number | string
  offsetUnit: OffsetUnitInput
  /**
   * Required: a span is only highlighted against text whose SHA-256 and UTF-8
   * length match this binding. `null` (no binding available) fails closed with
   * `binding-missing` instead of highlighting unverified text.
   */
  sourceTextBinding: SourceTextBindingInput | null
  boundRevision?: bigint | null
  viewedRevision?: bigint | null
  expectedText?: string
  contextChars?: number
}

export type SpanHighlightFailureKind =
  | 'revision-mismatch'
  | 'binding-missing'
  | 'binding-mismatch'
  | 'invalid-link'
  | 'invalid-unit'
  | 'out-of-range'
  | 'invalid-boundary'
  | 'text-mismatch'

export interface SpanHighlightSuccess {
  ok: true
  before: string
  match: string
  after: string
  contextBefore: string
  contextAfter: string
  truncatedBefore: boolean
  truncatedAfter: boolean
  utf16Start: number
  utf16End: number
  startOffset: number
  endOffset: number
  offsetUnit: OffsetUnit
  unitLabel: string
  utf8Length: number
  resolvedTextSha256: string
}

export interface SpanHighlightFailure {
  ok: false
  kind: SpanHighlightFailureKind
  reason: string
  boundRevision?: bigint
  viewedRevision?: bigint
  expectedSha256?: string
  actualSha256?: string
  expectedUtf8Length?: number
  actualUtf8Length?: number
}

export type SpanHighlightResult = SpanHighlightSuccess | SpanHighlightFailure

/** Normalizes wire enum numbers or proto3 JSON names into a defined OffsetUnit. */
export function normalizeOffsetUnit(raw: OffsetUnitInput): OffsetUnit | null {
  if (raw === OffsetUnit.UTF8_BYTE || raw === 'OFFSET_UNIT_UTF8_BYTE' || raw === '1') {
    return OffsetUnit.UTF8_BYTE
  }
  if (raw === OffsetUnit.UTF16_CODE_UNIT || raw === 'OFFSET_UNIT_UTF16_CODE_UNIT' || raw === '2') {
    return OffsetUnit.UTF16_CODE_UNIT
  }
  if (raw === OffsetUnit.CODE_POINT || raw === 'OFFSET_UNIT_CODE_POINT' || raw === '3') {
    return OffsetUnit.CODE_POINT
  }
  return null
}

/** Human-readable label for a normalized OffsetUnit. */
export function offsetUnitLabel(unit: OffsetUnitInput): string {
  switch (normalizeOffsetUnit(unit)) {
    case OffsetUnit.UTF8_BYTE:
      return 'UTF-8 bytes'
    case OffsetUnit.UTF16_CODE_UNIT:
      return 'UTF-16 code units'
    case OffsetUnit.CODE_POINT:
      return 'Unicode code points'
    default:
      return 'unspecified unit'
  }
}

/** Canonical proto3 JSON name for a normalized OffsetUnit. */
export function offsetUnitWireName(unit: OffsetUnit): string {
  switch (unit) {
    case OffsetUnit.UTF8_BYTE:
      return 'OFFSET_UNIT_UTF8_BYTE'
    case OffsetUnit.UTF16_CODE_UNIT:
      return 'OFFSET_UNIT_UTF16_CODE_UNIT'
    case OffsetUnit.CODE_POINT:
      return 'OFFSET_UNIT_CODE_POINT'
    default:
      return 'OFFSET_UNIT_UNSPECIFIED'
  }
}

function parseNonNegativeSafeInt(raw: bigint | number | string): number | null {
  if (typeof raw === 'number') {
    return Number.isSafeInteger(raw) && raw >= 0 ? raw : null
  }
  if (typeof raw === 'bigint') {
    if (raw < 0n || raw > BigInt(Number.MAX_SAFE_INTEGER)) return null
    return Number(raw)
  }
  const trimmed = raw.trim()
  if (trimmed === '') return null
  try {
    const parsed = BigInt(trimmed)
    if (parsed < 0n || parsed > BigInt(Number.MAX_SAFE_INTEGER)) return null
    return Number(parsed)
  } catch {
    return null
  }
}

export function splitsUtf16SurrogatePair(text: string, index: number): boolean {
  if (index <= 0 || index >= text.length) return false
  const prev = text.charCodeAt(index - 1)
  const curr = text.charCodeAt(index)
  return prev >= 0xd800 && prev <= 0xdbff && curr >= 0xdc00 && curr <= 0xdfff
}

/**
 * Verifies revision lock, SourceTextBinding digest/length, and OffsetUnit
 * boundaries, then slices `sourceText` into exact `[before, match, after]` and
 * bounded context segments.
 */
export function resolveHighlightedSpan(
  sourceText: string,
  request: SpanHighlightRequest,
): SpanHighlightResult {
  if (
    request.boundRevision !== null
    && request.boundRevision !== undefined
    && request.viewedRevision !== null
    && request.viewedRevision !== undefined
    && request.boundRevision !== request.viewedRevision
  ) {
    return {
      ok: false,
      kind: 'revision-mismatch',
      boundRevision: request.boundRevision,
      viewedRevision: request.viewedRevision,
      reason: `Matched span is bound to revision ${request.boundRevision}, while revision ${request.viewedRevision} is shown. Offsets from an older or newer revision are not applied to mutated text.`,
    }
  }

  const unit = normalizeOffsetUnit(request.offsetUnit)
  if (unit === null) {
    return {
      ok: false,
      kind: 'invalid-unit',
      reason: `Unsupported or unspecified offset unit "${String(request.offsetUnit)}".`,
    }
  }

  const start = parseNonNegativeSafeInt(request.startOffset)
  const end = parseNonNegativeSafeInt(request.endOffset)
  if (start === null || end === null || end < start) {
    return {
      ok: false,
      kind: 'out-of-range',
      reason: `Invalid half-open offset range [${String(request.startOffset)}, ${String(request.endOffset)}).`,
    }
  }

  const utf8 = UTF8_ENCODER.encode(sourceText)
  const actualSha = new Sha256().update(utf8).hex()

  const binding = request.sourceTextBinding
  if (binding === null || binding === undefined) {
    return {
      ok: false,
      kind: 'binding-missing',
      actualSha256: actualSha,
      actualUtf8Length: utf8.length,
      reason:
        'No SourceTextBinding (SHA-256 and UTF-8 length) was supplied for this span, so the text it points at cannot be verified and is not highlighted.',
    }
  }
  const expectedLen = parseNonNegativeSafeInt(binding.utf8Length)
  const expectedSha = binding.resolvedTextSha256.trim().toLowerCase()
  if (expectedLen === null || utf8.length !== expectedLen || actualSha !== expectedSha) {
    return {
      ok: false,
      kind: 'binding-mismatch',
      expectedSha256: expectedSha,
      actualSha256: actualSha,
      expectedUtf8Length: expectedLen ?? -1,
      actualUtf8Length: utf8.length,
      reason:
        expectedLen !== utf8.length
          ? `Source text UTF-8 byte length is ${utf8.length}, but SourceTextBinding requires ${String(binding.utf8Length)}.`
          : `Source text SHA-256 (${actualSha.slice(0, 12)}...) does not match SourceTextBinding (${expectedSha.slice(0, 12)}...).`,
    }
  }

  const mapped = mapOffsetsToUtf16(sourceText, utf8.length, unit, start, end)
  if (!mapped.ok) {
    return mapped
  }

  const before = sourceText.slice(0, mapped.utf16Start)
  const match = sourceText.slice(mapped.utf16Start, mapped.utf16End)
  const after = sourceText.slice(mapped.utf16End)

  if (request.expectedText !== undefined && match !== request.expectedText) {
    return {
      ok: false,
      kind: 'text-mismatch',
      reason: `Resolved span [${start}, ${end}) text does not match the segment's recorded text.`,
    }
  }

  const contextRadius = Math.max(24, request.contextChars ?? DEFAULT_CONTEXT_CODE_UNITS)
  let windowStart = Math.max(0, mapped.utf16Start - contextRadius)
  if (splitsUtf16SurrogatePair(sourceText, windowStart)) {
    windowStart -= 1
  }
  let windowEnd = Math.min(sourceText.length, mapped.utf16End + contextRadius)
  if (splitsUtf16SurrogatePair(sourceText, windowEnd)) {
    windowEnd += 1
  }

  return {
    ok: true,
    before,
    match,
    after,
    contextBefore: sourceText.slice(windowStart, mapped.utf16Start),
    contextAfter: sourceText.slice(mapped.utf16End, windowEnd),
    truncatedBefore: windowStart > 0,
    truncatedAfter: windowEnd < sourceText.length,
    utf16Start: mapped.utf16Start,
    utf16End: mapped.utf16End,
    startOffset: start,
    endOffset: end,
    offsetUnit: unit,
    unitLabel: offsetUnitLabel(unit),
    utf8Length: utf8.length,
    resolvedTextSha256: actualSha,
  }
}

function mapOffsetsToUtf16(
  text: string,
  utf8Length: number,
  unit: OffsetUnit,
  start: number,
  end: number,
): { ok: true; utf16Start: number; utf16End: number } | SpanHighlightFailure {
  if (unit === OffsetUnit.UTF16_CODE_UNIT) {
    if (end > text.length) {
      return {
        ok: false,
        kind: 'out-of-range',
        reason: `UTF-16 span [${start}, ${end}) exceeds source length ${text.length} UTF-16 code units.`,
      }
    }
    if (splitsUtf16SurrogatePair(text, start) || splitsUtf16SurrogatePair(text, end)) {
      return {
        ok: false,
        kind: 'invalid-boundary',
        reason: `UTF-16 span [${start}, ${end}) splits a surrogate pair.`,
      }
    }
    return { ok: true, utf16Start: start, utf16End: end }
  }

  if (unit === OffsetUnit.UTF8_BYTE) {
    if (end > utf8Length) {
      return {
        ok: false,
        kind: 'out-of-range',
        reason: `UTF-8 byte span [${start}, ${end}) exceeds source length ${utf8Length} UTF-8 bytes.`,
      }
    }
    let bytePos = 0
    let u16Pos = 0
    let utf16Start = -1
    let utf16End = -1
    while (u16Pos <= text.length) {
      if (bytePos === start) utf16Start = u16Pos
      if (bytePos === end) {
        utf16End = u16Pos
        break
      }
      if (u16Pos === text.length) break
      const cp = text.codePointAt(u16Pos)!
      bytePos += cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4
      u16Pos += cp > 0xffff ? 2 : 1
    }
    if (utf16Start < 0 || utf16End < 0) {
      return {
        ok: false,
        kind: 'invalid-boundary',
        reason: `UTF-8 byte span [${start}, ${end}) lands on a mid-character UTF-8 continuation byte.`,
      }
    }
    return { ok: true, utf16Start, utf16End }
  }

  // OffsetUnit.CODE_POINT
  let cpPos = 0
  let u16Pos = 0
  let utf16Start = -1
  let utf16End = -1
  while (u16Pos <= text.length) {
    if (cpPos === start) utf16Start = u16Pos
    if (cpPos === end) {
      utf16End = u16Pos
      break
    }
    if (u16Pos === text.length) break
    const cp = text.codePointAt(u16Pos)!
    u16Pos += cp > 0xffff ? 2 : 1
    cpPos += 1
  }
  if (utf16Start < 0 || utf16End < 0) {
    return {
      ok: false,
      kind: 'out-of-range',
      reason: `Unicode code-point span [${start}, ${end}) exceeds source length ${cpPos} code points.`,
    }
  }
  return { ok: true, utf16Start, utf16End }
}
