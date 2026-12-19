/**
 * Deep-link query serialization/parsing and protobuf reflection extractors for
 * bound source-span highlighting on RepositoryDocumentView and DocumentParts.
 */
import { ScalarType, type DescMessage, type Message } from '@bufbuild/protobuf'
import { reflect, type ReflectList, type ReflectMessage } from '@bufbuild/protobuf/reflect'
import { OffsetUnit } from '@/gen/ai/protomolt/proto/repo/semantic/v1/semantic_pb'
import { DocumentPart } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import {
  normalizeOffsetUnit,
  offsetUnitWireName,
  type OffsetUnitInput,
} from './sourceSpanHighlight'

export interface HighlightLinkInput {
  startOffset: bigint | number | string
  endOffset: bigint | number | string
  offsetUnit: OffsetUnitInput
  resolvedTextSha256?: string
  utf8Length?: bigint | number | string
  boundRevision?: bigint | number | string | null
  sourceFieldPath?: string
  segmentationId?: string
  derivedTextId?: string
  chunkId?: string
}

export interface ParsedHighlightQuery {
  /**
   * Set when the link is malformed in a way that must not be read as "absent":
   * only one of `hlSha256` / `hlUtf8Len`, or an `hlRevision` that is not a
   * positive integer. The panel refuses such a link instead of highlighting.
   */
  error: string | null
  startOffset: string
  endOffset: string
  offsetUnit: string
  sourceTextBinding: { resolvedTextSha256: string; utf8Length: string } | null
  boundRevision: bigint | null
  sourceFieldPath: string | null
  segmentationId: string | null
  derivedTextId: string | null
  chunkId: string | null
}

export interface ReflectedSegmentItem {
  segmentId: string
  ordinal: number
  text: string
  start: bigint
  end: bigint
}

export interface ReflectedSegmentationView {
  segmentationId: string
  contentDigest: string
  offsetUnit: OffsetUnit
  fieldPath: string | null
  derivedText: { derivationId: string; text: string } | null
  binding: { resolvedTextSha256: string; utf8Length: bigint } | null
  segments: ReflectedSegmentItem[]
}

const HIGHLIGHT_QUERY_KEYS = [
  'hlStart',
  'hlEnd',
  'hlUnit',
  'hlSha256',
  'hlUtf8Len',
  'hlRevision',
  'hlPath',
  'hlSegmentation',
  'hlDerived',
  'hlChunk',
] as const

/** Builds route query entries describing a bound source-span highlight target. */
export function buildHighlightQuery(input: HighlightLinkInput): Record<string, string> {
  const unit = normalizeOffsetUnit(input.offsetUnit)
  const query: Record<string, string> = {
    hlStart: String(input.startOffset),
    hlEnd: String(input.endOffset),
    hlUnit: unit !== null ? offsetUnitWireName(unit) : String(input.offsetUnit),
  }
  if (input.resolvedTextSha256) query.hlSha256 = input.resolvedTextSha256
  if (input.utf8Length !== undefined) query.hlUtf8Len = String(input.utf8Length)
  if (input.boundRevision !== null && input.boundRevision !== undefined && String(input.boundRevision) !== '') {
    query.hlRevision = String(input.boundRevision)
  }
  if (input.sourceFieldPath) query.hlPath = input.sourceFieldPath
  if (input.segmentationId) query.hlSegmentation = input.segmentationId
  if (input.derivedTextId) query.hlDerived = input.derivedTextId
  if (input.chunkId) query.hlChunk = input.chunkId
  return query
}

/** A repository revision must fit the positive range of a protobuf int64. */
function parsePositiveRevision(raw: string): bigint | null {
  if (raw.length === 0) return null
  for (const ch of raw) {
    if (ch < '0' || ch > '9') return null
  }
  const parsed = BigInt(raw)
  return parsed > 0n && parsed <= 9223372036854775807n ? parsed : null
}

function singleString(raw: unknown): string {
  return typeof raw === 'string' ? raw.trim() : ''
}

/** Parses highlight deep-link query values from a Vue Router query object. */
export function parseHighlightQuery(query: Record<string, unknown>): ParsedHighlightQuery | null {
  const hlStart = singleString(query.hlStart)
  const hlEnd = singleString(query.hlEnd)
  const hlUnit = singleString(query.hlUnit)
  if (hlStart === '' && hlEnd === '' && hlUnit === '') return null

  const hlSha256 = singleString(query.hlSha256)
  const hlUtf8Len = singleString(query.hlUtf8Len)
  const hlRevRaw = singleString(query.hlRevision)
  const errors: string[] = []
  if ((hlSha256 === '') !== (hlUtf8Len === '')) {
    errors.push(
      `The link carries ${hlSha256 === '' ? 'hlUtf8Len without hlSha256' : 'hlSha256 without hlUtf8Len'}; a source-text binding needs both.`,
    )
  }
  let boundRevision: bigint | null = null
  if (query.hlRevision !== undefined && hlRevRaw === '') {
    errors.push('hlRevision must have exactly one non-empty value.')
  } else if (hlRevRaw !== '') {
    boundRevision = parsePositiveRevision(hlRevRaw)
    if (boundRevision === null) {
      errors.push(`hlRevision "${hlRevRaw}" is not a positive revision number.`)
    }
  }
  return {
    error: errors.length > 0 ? errors.join(' ') : null,
    startOffset: hlStart,
    endOffset: hlEnd,
    offsetUnit: hlUnit,
    sourceTextBinding:
      hlSha256 !== '' && hlUtf8Len !== ''
        ? { resolvedTextSha256: hlSha256, utf8Length: hlUtf8Len }
        : null,
    boundRevision,
    sourceFieldPath: singleString(query.hlPath) || null,
    segmentationId: singleString(query.hlSegmentation) || null,
    derivedTextId: singleString(query.hlDerived) || null,
    chunkId: singleString(query.hlChunk) || null,
  }
}

/** Returns a shallow copy of `query` with all highlight parameters removed. */
export function withoutHighlightQuery(query: Record<string, unknown>): Record<string, unknown> {
  const copy = { ...query }
  for (const key of HIGHLIGHT_QUERY_KEYS) {
    delete copy[key]
  }
  return copy
}

/**
 * Determines which non-semantic DocumentPart owns a dot-separated Document
 * `field_path` (matching DocumentSemanticAdmission.sourcePart).
 */
export function sourcePartForFieldPath(fieldPath: string): DocumentPart | null {
  const trimmed = fieldPath.trim()
  if (trimmed === '') return null
  if (
    trimmed.startsWith('search_metadata.segmentations')
    || trimmed.startsWith('search_metadata.embedding_sets')
    || trimmed.startsWith('search_metadata.semantic_results')
  ) {
    return null
  }
  if (trimmed === 'parser_results' || trimmed.startsWith('parser_results.')) {
    return DocumentPart.PARSED
  }
  if (trimmed === 'blob_bag' || trimmed.startsWith('blob_bag.')) {
    return DocumentPart.BLOBS
  }
  return DocumentPart.CORE
}

/**
 * Resolves a dot-separated string `field_path` (such as `search_metadata.body`
 * or `search_metadata.title`) over a decoded protobuf message via reflection.
 */
export function resolveReflectedFieldPath(
  desc: DescMessage,
  message: Message,
  fieldPath: string,
): { ok: true; text: string } | { ok: false; reason: string } {
  const segments = fieldPath.split('.').map((s) => s.trim())
  if (segments.length === 0 || segments.some((s) => s === '')) {
    return { ok: false, reason: `Invalid source field path "${fieldPath}".` }
  }
  let current: ReflectMessage = reflect(desc, message)
  for (let i = 0; i < segments.length; i++) {
    const name = segments[i]
    const field = current.fields.find((f) => f.name === name || f.localName === name)
    if (!field) {
      return {
        ok: false,
        reason: `Field "${name}" is not declared on ${current.desc.typeName} while resolving "${fieldPath}".`,
      }
    }
    const isLast = i === segments.length - 1
    if (!isLast) {
      if (field.fieldKind !== 'message') {
        return {
          ok: false,
          reason: `Intermediate segment "${name}" in "${fieldPath}" is not a singular message field.`,
        }
      }
      if (!current.isSet(field)) {
        return {
          ok: false,
          reason: `Field "${segments.slice(0, i + 1).join('.')}" is unset at this revision.`,
        }
      }
      current = current.get(field) as ReflectMessage
      continue
    }
    if (field.fieldKind !== 'scalar' || field.scalar !== ScalarType.STRING) {
      return { ok: false, reason: `Field "${fieldPath}" does not resolve to a string field.` }
    }
    if (!current.isSet(field)) {
      return { ok: false, reason: `Field "${fieldPath}" is unset at this revision.` }
    }
    return { ok: true, text: String(current.get(field)) }
  }
  return { ok: false, reason: `Could not resolve "${fieldPath}".` }
}

/**
 * Extracts a `Segmentation` summary from a decoded `CHUNKS/<subKey>` fragment
 * (`Document.search_metadata.segmentations[0]`) using protobuf reflection.
 */
export function extractSegmentationView(
  desc: DescMessage,
  message: Message,
): ReflectedSegmentationView | null {
  const root = reflect(desc, message)
  const smField = root.fields.find((f) => f.name === 'search_metadata')
  if (!smField || smField.fieldKind !== 'message' || !root.isSet(smField)) return null
  const sm = root.get(smField) as ReflectMessage
  const segsField = sm.fields.find((f) => f.name === 'segmentations')
  if (!segsField || segsField.fieldKind !== 'list') return null
  const segList = sm.get(segsField) as ReflectList
  if (segList.size === 0) return null
  const seg = segList.get(0) as ReflectMessage
  return readReflectedSegmentation(seg)
}

function readReflectedSegmentation(seg: ReflectMessage): ReflectedSegmentationView {
  const str = (m: ReflectMessage, name: string): string => {
    const f = m.fields.find((x) => x.name === name)
    return f && m.isSet(f) ? String(m.get(f)) : ''
  }
  const int64 = (m: ReflectMessage, name: string): bigint => {
    const f = m.fields.find((x) => x.name === name)
    if (!f || !m.isSet(f)) return 0n
    const v = m.get(f)
    return typeof v === 'bigint' ? v : BigInt(Number(v))
  }
  const int32 = (m: ReflectMessage, name: string): number => {
    const f = m.fields.find((x) => x.name === name)
    return f && m.isSet(f) ? Number(m.get(f)) : 0
  }

  const unitField = seg.fields.find((f) => f.name === 'offset_unit')
  const offsetUnit = (unitField ? Number(seg.get(unitField)) : 0) as OffsetUnit

  let fieldPath: string | null = null
  let derivedText: { derivationId: string; text: string } | null = null
  let binding: { resolvedTextSha256: string; utf8Length: bigint } | null = null

  const sourceField = seg.fields.find((f) => f.name === 'source')
  if (sourceField && sourceField.fieldKind === 'message' && seg.isSet(sourceField)) {
    const src = seg.get(sourceField) as ReflectMessage
    const fpField = src.fields.find((f) => f.name === 'field_path')
    if (fpField && src.isSet(fpField)) {
      fieldPath = String(src.get(fpField))
    }
    const derivedField = src.fields.find((f) => f.name === 'derived')
    if (derivedField && derivedField.fieldKind === 'message' && src.isSet(derivedField)) {
      const d = src.get(derivedField) as ReflectMessage
      derivedText = { derivationId: str(d, 'derivation_id'), text: str(d, 'text') }
    }
    const bindingField = src.fields.find((f) => f.name === 'binding')
    if (bindingField && bindingField.fieldKind === 'message' && src.isSet(bindingField)) {
      const b = src.get(bindingField) as ReflectMessage
      binding = {
        resolvedTextSha256: str(b, 'resolved_text_sha256'),
        utf8Length: int64(b, 'utf8_length'),
      }
    }
  }

  const segments: ReflectedSegmentItem[] = []
  const itemsField = seg.fields.find((f) => f.name === 'segments')
  if (itemsField && itemsField.fieldKind === 'list') {
    const list = seg.get(itemsField) as ReflectList
    for (let i = 0; i < list.size; i++) {
      const item = list.get(i) as ReflectMessage
      segments.push({
        segmentId: str(item, 'segment_id'),
        ordinal: int32(item, 'ordinal'),
        text: str(item, 'text'),
        start: int64(item, 'start'),
        end: int64(item, 'end'),
      })
    }
  }

  return {
    segmentationId: str(seg, 'segmentation_id'),
    contentDigest: str(seg, 'content_digest'),
    offsetUnit,
    fieldPath,
    derivedText,
    binding,
    segments,
  }
}
