import { ref, shallowRef, type ComputedRef, type Ref, type ShallowRef } from 'vue'
import { equals, type DescMessage, type Message } from '@bufbuild/protobuf'
import {
  PartSelectorSchema,
  type DocumentManifest,
  type RevisionValidation,
} from '@/gen/ai/protomolt/proto/repo/v2/manifest_pb'
import type { NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import type { LoadedPartView } from '@/components/repository/DocumentParts.vue'
import { AnySchemas } from '@/repository/anySchemas'
import type { RepositoryClients } from '@/repository/clients'
import { decodedTree } from '@/repository/decodedTreeCore'
import type { PartRow } from '@/repository/documentCore'
import { hexDump } from '@/repository/formatCore'
import { PartPayloadError, decodePart, readPart, type DecodedPart } from '@/repository/partReadCore'
import { rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { listPartOccurrenceOptions } from '@/repository/saveAsProvenanceCore'
import { useCallScope } from '@/repository/useCallScope'

export type { LoadedPartView }

export interface DocumentPartReaderInput {
  documents: RepositoryClients['documents']
  address: ShallowRef<NodeAddress | null>
  pinned: Ref<bigint | null>
  manifest: ShallowRef<DocumentManifest | null>
  validation: ShallowRef<RevisionValidation | null>
  parts: ComputedRef<PartRow[]>
}

export function useDocumentPartReader(input: DocumentPartReaderInput) {
  const partScope = useCallScope()
  const allowOpaque = ref(false)
  const partBusy = ref<number | null>(null)
  const partFailure = ref<RpcFailure | null>(null)
  const partTreeFilter = ref<string | null>('')
  const partView = shallowRef<LoadedPartView | null>(null)

  function resetPartReader() {
    partScope.next()
    partBusy.value = null
    partFailure.value = null
    partView.value = null
  }

  async function readPartAt(index: number) {
    const entry = input.manifest.value?.parts[index]
    if (!entry?.selector || !input.address.value || input.pinned.value === null || !input.validation.value) return
    const currentAddress = input.address.value
    const currentPinned = input.pinned.value
    const currentValidation = input.validation.value
    const selector = entry.selector
    const signal = partScope.next()
    partBusy.value = index
    partFailure.value = null
    partView.value = null
    partTreeFilter.value = ''
    try {
      const part = await readPart(input.documents, currentAddress, currentPinned, selector, allowOpaque.value, signal)
      let decoded: DecodedPart
      let schemaFailure: RpcFailure | null = null
      try {
        decoded = await decodePart(input.documents, currentAddress, part.revision, currentValidation, selector, part.bytes, signal)
      } catch (error) {
        if (signal.aborted) return
        // Bytes that do not decode are not a schema that failed to load: only the latter is
        // reported as a schema failure.
        schemaFailure = error instanceof PartPayloadError ? null : rpcFailure(error)
        const boundSha = currentValidation.partSchemas.find(
          (b) => b.part !== undefined && equals(PartSelectorSchema, b.part, selector),
        )?.fragmentSchema?.descriptorSha256 ?? null
        decoded = {
          kind: 'raw',
          // Malformed bytes under a schema that loaded are not a schema-loading failure.
          reason: error instanceof PartPayloadError
            ? error.message
            : 'The retained fragment schema could not be loaded.',
          descriptorSha256: boundSha,
        }
      }
      // A retained schema that fails to load is distinct from a failed part read:
      // the part still shows its metadata, raw bytes and Download. When the root
      // fragment decodes, its occurrence record is kept so opaque payloads stay
      // opaque and resolved ones read as retained but not loaded.
      let schemas = AnySchemas.none()
      if (decoded.kind === 'decoded') {
        try {
          schemas = await AnySchemas.load(input.documents, currentAddress, part.revision, currentValidation, signal, selector)
        } catch (error) {
          if (signal.aborted) return
          schemaFailure = rpcFailure(error)
          schemas = AnySchemas.unloaded(currentValidation, selector)
        }
      }
      if (signal.aborted) return
      const occurrenceOptions = decoded.kind === 'decoded'
        ? listPartOccurrenceOptions(
            currentValidation,
            selector,
            decoded.desc as DescMessage,
            (occurrencePart, stepsBefore) => schemas.descAt(occurrencePart, stepsBefore),
          )
        : []
      partView.value = {
        label: input.parts.value[index].label,
        selector,
        revision: part.revision,
        size: BigInt(part.bytes.length),
        decoded,
        schemaFailure,
        bytes: part.bytes,
        previewUnavailable: entry.opaque || currentValidation.opaqueOccurrences.some((o) => o.occurrence?.part && equals(PartSelectorSchema, o.occurrence.part, selector))
          ? 'Custom previews are unavailable for parts containing opaque payloads.' : null,
        occurrenceOptions,
        tree: decoded.kind === 'decoded' ? decodedTree(decoded.desc as DescMessage, decoded.message as Message, { schemas, location: { part: selector, steps: [] } }) : [],
        hex: decoded.kind === 'raw' ? hexDump(part.bytes.subarray(0, 4096)) : [],
      }
    } catch (error) {
      if (!signal.aborted) partFailure.value = rpcFailure(error)
    } finally {
      if (!signal.aborted) partBusy.value = null
    }
  }

  return {
    allowOpaque,
    partBusy,
    partFailure,
    partTreeFilter,
    partView,
    resetPartReader,
    readPartAt,
  }
}
