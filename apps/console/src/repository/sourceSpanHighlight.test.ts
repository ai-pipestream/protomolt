import { createHash } from 'node:crypto'
import { create } from '@bufbuild/protobuf'
import { describe, expect, it } from 'vitest'
import {
  DerivedTextSchema,
  OffsetUnit,
  SegmentSchema,
  SegmentationKind,
  SegmentationSchema,
  SourceTextBindingSchema,
  TextSourceSchema,
} from '@/gen/ai/protomolt/proto/repo/semantic/v1/semantic_pb'
import { DocumentSchema, SearchMetadataSchema } from '@/gen/ai/protomolt/proto/repo/v1/document_pb'
import { DocumentPart } from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import { resolveHighlightedSpan } from './sourceSpanHighlight'
import {
  buildHighlightQuery,
  extractSegmentationView,
  parseHighlightQuery,
  resolveReflectedFieldPath,
  sourcePartForFieldPath,
  withoutHighlightQuery,
} from './sourceSpanQuery'

function bindingOf(text: string) {
  const utf8 = Buffer.from(text, 'utf8')
  return {
    resolvedTextSha256: createHash('sha256').update(utf8).digest('hex'),
    utf8Length: utf8.length,
  }
}

describe('resolveHighlightedSpan', () => {
  // Multi-byte fixture combining ASCII, combining accent (e + U+0301), CJK,
  // 4-byte surrogate-pair emoji (🧪), and 7-code-point ZWJ family emoji (👨‍👩‍👧‍👦).
  const richText = 'Cafe\u0301 中文 🧪 lab 👨‍👩‍👧‍👦結果 alpha-span omega'
  const richBinding = bindingOf(richText)
  const target = '👨‍👩‍👧‍👦結果 alpha-span'

  it('slices exact UTF-8 byte offsets across combining marks, CJK, and multi-byte emoji', () => {
    const utf8All = Buffer.from(richText, 'utf8')
    const prefixUtf8 = Buffer.from('Cafe\u0301 中文 🧪 lab ', 'utf8')
    const targetUtf8 = Buffer.from(target, 'utf8')
    const startByte = prefixUtf8.length
    const endByte = startByte + targetUtf8.length
    expect(utf8All.subarray(startByte, endByte).toString('utf8')).toBe(target)

    const res = resolveHighlightedSpan(richText, {
      startOffset: startByte,
      endOffset: endByte,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: richBinding,
      boundRevision: 4n,
      viewedRevision: 4n,
    })

    expect(res.ok).toBe(true)
    if (!res.ok) return
    expect(res.match).toBe(target)
    expect(res.before + res.match + res.after).toBe(richText)
    expect(res.unitLabel).toBe('UTF-8 bytes')
  })

  it('slices exact UTF-16 code-unit offsets and refuses split surrogate pairs', () => {
    const utf16Start = richText.indexOf(target)
    const utf16End = utf16Start + target.length

    const ok = resolveHighlightedSpan(richText, {
      startOffset: utf16Start,
      endOffset: utf16End,
      offsetUnit: 'OFFSET_UNIT_UTF16_CODE_UNIT',
      sourceTextBinding: richBinding,
    })
    expect(ok.ok).toBe(true)
    if (ok.ok) {
      expect(ok.match).toBe(target)
    }

    // 🧪 sits at richText.indexOf('🧪') and occupies 2 UTF-16 code units; index + 1 splits the pair.
    const emojiAt = richText.indexOf('🧪')
    const split = resolveHighlightedSpan(richText, {
      startOffset: emojiAt + 1,
      endOffset: utf16End,
      offsetUnit: OffsetUnit.UTF16_CODE_UNIT,
      sourceTextBinding: richBinding,
    })
    expect(split.ok).toBe(false)
    if (!split.ok) {
      expect(split.kind).toBe('invalid-boundary')
    }
  })

  it('slices exact Unicode code-point offsets across surrogate pairs and combining marks', () => {
    const codePoints = Array.from(richText)
    const prefixCodePoints = Array.from('Cafe\u0301 中文 🧪 lab ')
    const targetCodePoints = Array.from(target)
    const cpStart = prefixCodePoints.length
    const cpEnd = cpStart + targetCodePoints.length
    expect(codePoints.slice(cpStart, cpEnd).join('')).toBe(target)

    const res = resolveHighlightedSpan(richText, {
      startOffset: cpStart,
      endOffset: cpEnd,
      offsetUnit: 'OFFSET_UNIT_CODE_POINT',
      sourceTextBinding: richBinding,
    })
    expect(res.ok).toBe(true)
    if (res.ok) {
      expect(res.match).toBe(target)
      expect(res.unitLabel).toBe('Unicode code points')
    }
  })

  it('refuses UTF-8 continuation-byte boundaries without corrupting characters', () => {
    // '中' is 3 UTF-8 bytes after 'Cafe\u0301 ' (4 + 2 + 1 = 7 bytes); byte 8 lands mid-character.
    const prefixBytes = Buffer.from('Cafe\u0301 ', 'utf8').length
    const res = resolveHighlightedSpan(richText, {
      startOffset: prefixBytes + 1,
      endOffset: prefixBytes + 4,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: richBinding,
    })
    expect(res.ok).toBe(false)
    if (!res.ok) {
      expect(res.kind).toBe('invalid-boundary')
    }
  })

  it('refuses stale offsets when boundRevision disagrees with viewedRevision', () => {
    const res = resolveHighlightedSpan('mutated revision 5 body', {
      startOffset: 0,
      endOffset: 7,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: bindingOf('original revision 2 body'),
      boundRevision: 2n,
      viewedRevision: 5n,
    })
    expect(res.ok).toBe(false)
    if (!res.ok) {
      expect(res.kind).toBe('revision-mismatch')
      expect(res.boundRevision).toBe(2n)
      expect(res.viewedRevision).toBe(5n)
    }
  })

  it('refuses SourceTextBinding digest or UTF-8 length mismatches and out-of-range offsets', () => {
    const wrongSha = resolveHighlightedSpan(richText, {
      startOffset: 0,
      endOffset: 4,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: { resolvedTextSha256: '0'.repeat(64), utf8Length: richBinding.utf8Length },
    })
    expect(wrongSha.ok).toBe(false)
    if (!wrongSha.ok) expect(wrongSha.kind).toBe('binding-mismatch')

    const outOfRange = resolveHighlightedSpan(richText, {
      startOffset: 0,
      endOffset: richBinding.utf8Length + 1,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: richBinding,
    })
    expect(outOfRange.ok).toBe(false)
    if (!outOfRange.ok) expect(outOfRange.kind).toBe('out-of-range')

    const badUnit = resolveHighlightedSpan(richText, {
      startOffset: 0,
      endOffset: 4,
      offsetUnit: OffsetUnit.UNSPECIFIED,
      sourceTextBinding: richBinding,
    })
    expect(badUnit.ok).toBe(false)
    if (!badUnit.ok) expect(badUnit.kind).toBe('invalid-unit')
  })

  it('refuses to highlight when no SourceTextBinding is supplied, even for in-range offsets', () => {
    const res = resolveHighlightedSpan(richText, {
      startOffset: 0,
      endOffset: 4,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      sourceTextBinding: null,
    })
    expect(res.ok).toBe(false)
    if (!res.ok) {
      expect(res.kind).toBe('binding-missing')
      expect(res.actualSha256).toBe(richBinding.resolvedTextSha256)
      expect(res.actualUtf8Length).toBe(richBinding.utf8Length)
    }
  })

  it('keeps context-window boundaries off UTF-16 low surrogates', () => {
    const pad = '🧪'.repeat(30)
    const body = `${pad}MATCH${pad}`
    const start = body.indexOf('MATCH')
    const res = resolveHighlightedSpan(body, {
      startOffset: start,
      endOffset: start + 5,
      offsetUnit: OffsetUnit.UTF16_CODE_UNIT,
      sourceTextBinding: bindingOf(body),
      contextChars: 25,
    })
    expect(res.ok).toBe(true)
    if (!res.ok) return
    expect(res.truncatedBefore).toBe(true)
    expect(res.truncatedAfter).toBe(true)
    // Neither context edge may contain an lone surrogate (which Buffer utf8 turns into U+FFFD).
    expect(res.contextBefore.includes('\ufffd')).toBe(false)
    expect(Buffer.from(res.contextBefore, 'utf8').toString('utf8')).toBe(res.contextBefore)
    expect(Buffer.from(res.contextAfter, 'utf8').toString('utf8')).toBe(res.contextAfter)
  })
})

describe('sourceSpanQuery helpers', () => {
  it('round-trips highlight deep-link query params and strips them cleanly', () => {
    const query = buildHighlightQuery({
      startOffset: 12,
      endOffset: 42,
      offsetUnit: OffsetUnit.UTF8_BYTE,
      resolvedTextSha256: 'a'.repeat(64),
      utf8Length: 128,
      boundRevision: 7n,
      sourceFieldPath: 'search_metadata.body',
      segmentationId: 'seg-body',
      chunkId: 'doc-1#abcdef012345#0',
    })
    const parsed = parseHighlightQuery(query)
    expect(parsed).toEqual({
      error: null,
      startOffset: '12',
      endOffset: '42',
      offsetUnit: 'OFFSET_UNIT_UTF8_BYTE',
      sourceTextBinding: { resolvedTextSha256: 'a'.repeat(64), utf8Length: '128' },
      boundRevision: 7n,
      sourceFieldPath: 'search_metadata.body',
      segmentationId: 'seg-body',
      derivedTextId: null,
      chunkId: 'doc-1#abcdef012345#0',
    })
    const stripped = withoutHighlightQuery({ account: 'acct-a', ...query })
    expect(stripped).toEqual({ account: 'acct-a' })
  })

  it('distinguishes an omitted revision from malformed or out-of-range pins', () => {
    const link = { hlStart: '0', hlEnd: '4', hlUnit: 'OFFSET_UNIT_UTF8_BYTE', hlSha256: 'a'.repeat(64), hlUtf8Len: '4' }
    expect(parseHighlightQuery(link)?.error).toBeNull()
    expect(parseHighlightQuery({ ...link, hlRevision: '9223372036854775807' })?.boundRevision)
      .toBe(9223372036854775807n)
    for (const hlRevision of [null, '', '   ', ['2', '3'], '9223372036854775808']) {
      const parsed = parseHighlightQuery({ ...link, hlRevision })
      expect(parsed?.error).toContain('hlRevision')
      expect(parsed?.boundRevision).toBeNull()
    }
  })

  it('reports an incomplete binding pair or an invalid hlRevision as a link error, not as absent', () => {
    const base = { hlStart: '0', hlEnd: '40', hlUnit: 'OFFSET_UNIT_UTF16_CODE_UNIT', hlPath: 'search_metadata.body' }
    expect(parseHighlightQuery({ ...base, hlUtf8Len: '40', hlRevision: '3' })?.error).toBe(
      'The link carries hlUtf8Len without hlSha256; a source-text binding needs both.',
    )
    expect(parseHighlightQuery({ ...base, hlSha256: 'a'.repeat(64), hlRevision: '3' })?.error).toBe(
      'The link carries hlSha256 without hlUtf8Len; a source-text binding needs both.',
    )
    for (const bad of ['abc', 'x', '0', '-3', '1.5', '3 ']) {
      const parsed = parseHighlightQuery({ ...base, hlSha256: 'a'.repeat(64), hlUtf8Len: '40', hlRevision: bad })
      if (bad.trim() === '3') {
        expect(parsed?.error).toBeNull()
        continue
      }
      expect(parsed?.error, bad).toBe(`hlRevision "${bad.trim()}" is not a positive revision number.`)
      expect(parsed?.boundRevision).toBeNull()
    }
    const noBinding = parseHighlightQuery({ ...base, hlRevision: '3' })
    expect(noBinding?.error).toBeNull()
    expect(noBinding?.sourceTextBinding).toBeNull()
  })

  it('maps Document field paths to owning parts and extracts reflected field paths and segmentations', () => {
    expect(sourcePartForFieldPath('search_metadata.body')).toBe(DocumentPart.CORE)
    expect(sourcePartForFieldPath('search_metadata.title')).toBe(DocumentPart.CORE)
    expect(sourcePartForFieldPath('parser_results')).toBe(DocumentPart.PARSED)
    expect(sourcePartForFieldPath('search_metadata.segmentations')).toBeNull()

    const doc = create(DocumentSchema, {
      docId: 'doc-9',
      searchMetadata: create(SearchMetadataSchema, {
        title: ' Unicode title 🧪 ',
        body: 'Alpha e\u0301 beta',
        segmentations: [
          create(SegmentationSchema, {
            segmentationId: 'seg-derived',
            contentDigest: 'b'.repeat(64),
            kind: SegmentationKind.SENTENCE,
            offsetUnit: OffsetUnit.CODE_POINT,
            source: create(TextSourceSchema, {
              source: {
                case: 'derived',
                value: create(DerivedTextSchema, { derivationId: 'norm-1', text: 'Normalized 🧪 text' }),
              },
              binding: create(SourceTextBindingSchema, {
                resolvedTextSha256: 'c'.repeat(64),
                utf8Length: BigInt(Buffer.from('Normalized 🧪 text', 'utf8').length),
              }),
            }),
            segments: [
              create(SegmentSchema, {
                segmentId: 's0',
                ordinal: 0,
                text: '🧪 text',
                start: 11n,
                end: 17n,
              }),
            ],
          }),
        ],
      }),
    })

    expect(resolveReflectedFieldPath(DocumentSchema, doc, 'search_metadata.body')).toEqual({
      ok: true,
      text: 'Alpha e\u0301 beta',
    })
    const segView = extractSegmentationView(DocumentSchema, doc)
    expect(segView?.segmentationId).toBe('seg-derived')
    expect(segView?.derivedText).toEqual({ derivationId: 'norm-1', text: 'Normalized 🧪 text' })
    expect(segView?.segments[0]?.text).toBe('🧪 text')
  })
})
