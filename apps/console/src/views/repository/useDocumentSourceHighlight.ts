/**
 * Composable resolving bound source text at a pinned document revision for
 * matched-span highlighting, both when deep-linked from a search hit (`hl*`
 * query parameters) and when inspecting a `CHUNKS/<segmentation_id>` part.
 */
import { computed, ref, watch, type ComputedRef, type Ref, type ShallowRef } from 'vue'
import { create, equals, type DescMessage, type Message } from '@bufbuild/protobuf'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import {
  PartSelectorSchema,
  PartState,
  type DocumentManifest,
  type PartSelector,
  type RevisionValidation,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import type { LoadedPartView } from '@/components/repository/DocumentParts.vue'
import type { RepositoryClients } from '@/repository/clients'
import { partLabel } from '@/repository/documentCore'
import { decodePart, readPart } from '@/repository/partReadCore'
import { rpcFailure } from '@/repository/rpcErrorCore'
import {
  extractSegmentationView,
  resolveReflectedFieldPath,
  sourcePartForFieldPath,
  type ParsedHighlightQuery,
  type ReflectedSegmentationView,
} from '@/repository/sourceSpanQuery'
import { useCallScope } from '@/repository/useCallScope'

export interface DocumentSourceHighlightInput {
  documents: RepositoryClients['documents']
  address: ShallowRef<NodeAddress | null>
  pinned: Ref<bigint | null>
  manifest: ShallowRef<DocumentManifest | null>
  validation: ShallowRef<RevisionValidation | null>
  allowOpaque: Ref<boolean>
  partView: ShallowRef<LoadedPartView | null>
  queryHighlight: ComputedRef<ParsedHighlightQuery | null>
}

interface CachedDecodedPart {
  addressKey: string
  revision: bigint
  selector: PartSelector
  desc: DescMessage
  message: Message
}

export function useDocumentSourceHighlight(input: DocumentSourceHighlightInput) {
  const scope = useCallScope()
  const resolvedSourceText = ref<string | null>(null)
  const sourceBusy = ref(false)
  const sourceError = ref<string | null>(null)
  let cachedPart: CachedDecodedPart | null = null

  const segmentation = computed<ReflectedSegmentationView | null>(() => {
    const view = input.partView.value
    if (!view || view.selector.selector.case !== 'segmentationId' || view.decoded.kind !== 'decoded') {
      return null
    }
    return extractSegmentationView(view.decoded.desc, view.decoded.message)
  })

  function resetSourceHighlight() {
    scope.next()
    cachedPart = null
    resolvedSourceText.value = null
    sourceBusy.value = false
    sourceError.value = null
  }

  function addressKeyOf(addr: NodeAddress): string {
    return `${addr.accountId}\u0000${addr.graphId}\u0000${addr.graphAddressId}\u0000${addr.docId}`
  }

  async function loadDecodedSelector(
    addr: NodeAddress,
    rev: bigint,
    manifest: DocumentManifest,
    validation: RevisionValidation,
    selector: PartSelector,
    signal: AbortSignal,
  ): Promise<{ ok: true; desc: DescMessage; message: Message } | { ok: false; reason: string }> {
    const open = input.partView.value
    if (
      open
      && open.revision === rev
      && equals(PartSelectorSchema, open.selector, selector)
      && open.decoded.kind === 'decoded'
    ) {
      return { ok: true, desc: open.decoded.desc, message: open.decoded.message }
    }
    const addrKey = addressKeyOf(addr)
    if (
      cachedPart
      && cachedPart.addressKey === addrKey
      && cachedPart.revision === rev
      && equals(PartSelectorSchema, cachedPart.selector, selector)
    ) {
      return { ok: true, desc: cachedPart.desc, message: cachedPart.message }
    }
    const entry = manifest.parts.find(
      (p) => p.selector !== undefined && equals(PartSelectorSchema, p.selector, selector),
    )
    if (!entry || entry.state !== PartState.PRESENT) {
      return {
        ok: false,
        reason: `Part "${partLabel(selector)}" is not present at revision ${rev}.`,
      }
    }
    sourceBusy.value = true
    const part = await readPart(input.documents, addr, rev, selector, input.allowOpaque.value, signal)
    const decoded = await decodePart(
      input.documents,
      addr,
      part.revision,
      validation,
      selector,
      part.bytes,
      signal,
    )
    if (decoded.kind !== 'decoded') {
      return { ok: false, reason: decoded.reason }
    }
    cachedPart = {
      addressKey: addrKey,
      revision: rev,
      selector,
      desc: decoded.desc,
      message: decoded.message,
    }
    return { ok: true, desc: decoded.desc, message: decoded.message }
  }

  async function resolveFieldPathAtRevision(
    addr: NodeAddress,
    rev: bigint,
    manifest: DocumentManifest,
    validation: RevisionValidation,
    fieldPath: string,
    signal: AbortSignal,
  ): Promise<{ ok: true; text: string } | { ok: false; reason: string }> {
    const ownerPart = sourcePartForFieldPath(fieldPath)
    if (ownerPart === null) {
      return { ok: false, reason: `Unsupported source field path "${fieldPath}".` }
    }
    const selector = create(PartSelectorSchema, { selector: { case: 'part', value: ownerPart } })
    const loaded = await loadDecodedSelector(addr, rev, manifest, validation, selector, signal)
    if (!loaded.ok) return loaded
    return resolveReflectedFieldPath(loaded.desc, loaded.message, fieldPath)
  }

  async function refreshSourceText() {
    const signal = scope.next()
    resolvedSourceText.value = null
    sourceError.value = null
    sourceBusy.value = false

    const addr = input.address.value
    const rev = input.pinned.value
    const manifest = input.manifest.value
    const validation = input.validation.value
    const seg = segmentation.value
    const qh = input.queryHighlight.value

    if (!addr || rev === null || !manifest || !validation || manifest.tombstone) return
    if (qh?.error || (!seg && !qh)) return
    if (qh && qh.boundRevision !== null && qh.boundRevision !== rev) {
      // Fail closed on mismatched revision without reading bytes from the shown revision.
      return
    }

    try {
      if (seg) {
        if (seg.derivedText) {
          resolvedSourceText.value = seg.derivedText.text
          return
        }
        if (seg.fieldPath) {
          const resolved = await resolveFieldPathAtRevision(addr, rev, manifest, validation, seg.fieldPath, signal)
          if (signal.aborted) return
          if (resolved.ok) resolvedSourceText.value = resolved.text
          else sourceError.value = resolved.reason
          return
        }
        sourceError.value = 'Segmentation declares neither a source field_path nor derived text.'
        return
      }

      if (qh?.sourceFieldPath) {
        const resolved = await resolveFieldPathAtRevision(addr, rev, manifest, validation, qh.sourceFieldPath, signal)
        if (signal.aborted) return
        if (resolved.ok) resolvedSourceText.value = resolved.text
        else sourceError.value = resolved.reason
        return
      }

      if (qh?.segmentationId) {
        const segSelector = create(PartSelectorSchema, {
          selector: { case: 'segmentationId', value: qh.segmentationId },
        })
        const loaded = await loadDecodedSelector(addr, rev, manifest, validation, segSelector, signal)
        if (signal.aborted) return
        if (!loaded.ok) {
          sourceError.value = loaded.reason
          return
        }
        const extracted = extractSegmentationView(loaded.desc, loaded.message)
        if (!extracted) {
          sourceError.value = `Part "chunks ${qh.segmentationId}" holds no Segmentation record.`
          return
        }
        if (extracted.derivedText) {
          if (qh.derivedTextId && extracted.derivedText.derivationId !== qh.derivedTextId) {
            sourceError.value = `Derived text "${extracted.derivedText.derivationId}" does not match expected "${qh.derivedTextId}".`
            return
          }
          resolvedSourceText.value = extracted.derivedText.text
          return
        }
        if (extracted.fieldPath) {
          const resolved = await resolveFieldPathAtRevision(
            addr,
            rev,
            manifest,
            validation,
            extracted.fieldPath,
            signal,
          )
          if (signal.aborted) return
          if (resolved.ok) resolvedSourceText.value = resolved.text
          else sourceError.value = resolved.reason
          return
        }
        sourceError.value = 'Segmentation declares neither a source field_path nor derived text.'
        return
      }

      sourceError.value =
        'Highlight link does not name a source field path (hlPath) or segmentation part (hlSegmentation).'
    } catch (error) {
      if (signal.aborted) return
      const fail = rpcFailure(error)
      sourceError.value = `${fail.code}: ${fail.message}`
    } finally {
      if (!signal.aborted) sourceBusy.value = false
    }
  }

  watch(
    [
      input.address,
      input.pinned,
      input.manifest,
      input.validation,
      input.allowOpaque,
      input.partView,
      input.queryHighlight,
      segmentation,
    ],
    () => {
      void refreshSourceText()
    },
    { immediate: true },
  )

  return {
    segmentation,
    resolvedSourceText,
    sourceBusy,
    sourceError,
    resetSourceHighlight,
  }
}
