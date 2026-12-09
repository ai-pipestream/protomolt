/**
 * Streaming rendition byte reader over ArchiveService.ReadRendition with
 * range bounds validation and whole-object SHA-256 verification.
 */
import { create } from '@bufbuild/protobuf'
import type { Client } from '@connectrpc/connect'
import {
  ReadRenditionRequestSchema,
  type ArchiveService,
  type RenditionReadHeader,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { EntryAddress } from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import { linkedController, type BlobRange } from './blobReadCore'
import { Sha256 } from './sha256'

/** The rendition read stream broke its contract. */
export class RenditionStreamError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'RenditionStreamError'
  }
}

export interface RenditionReadSpec {
  address: EntryAddress
  /** Null reads the current version. */
  version: bigint | null
  name: string
  subKey: string
  range: BlobRange
}

export type RenditionVerification =
  | { kind: 'verified'; sha256: string }
  | { kind: 'range-unverified'; wholeObjectSha256: string }

export interface RenditionReadResult {
  header: RenditionReadHeader
  receivedBytes: bigint
  verification: RenditionVerification
}

/**
 * Streams one rendition to `sink`, frame by frame; the next frame is not read
 * until the sink has taken this one. The header names the range the server
 * serves. A whole-object read is hashed as it arrives and must match the
 * header's SHA-256; a range read is reported unverified. With `stopAfter`, the
 * read keeps that many bytes and then ends the stream itself.
 */
export async function readRendition(
  client: Client<typeof ArchiveService>,
  spec: RenditionReadSpec,
  sink: (chunk: Uint8Array) => void | Promise<void>,
  signal: AbortSignal,
  onProgress?: (received: bigint, expected: bigint) => void,
  stopAfter?: bigint,
): Promise<RenditionReadResult> {
  const request = create(ReadRenditionRequestSchema, {
    address: spec.address,
    version: spec.version ?? 0n,
    rendition: spec.name,
    subKey: spec.subKey,
    offset: spec.range.offset,
    length: spec.range.length,
  })
  const call = linkedController(signal)
  let header: RenditionReadHeader | null = null
  let hash: Sha256 | null = null
  let expected = 0n
  let received = 0n
  let stopped = false
  try {
    for await (const frame of client.readRendition(request, { signal: call.controller.signal })) {
      switch (frame.frame.case) {
        case 'header': {
          if (header !== null) throw new RenditionStreamError('ReadRendition sent a second header frame.')
          const h = frame.frame.value
          if (spec.version !== null && h.version !== spec.version) {
            throw new RenditionStreamError(`ReadRendition answered for version ${h.version}; version ${spec.version} was requested.`)
          }
          if (h.offset !== spec.range.offset) {
            throw new RenditionStreamError(`ReadRendition serves bytes from ${h.offset}; the request starts at ${spec.range.offset}.`)
          }
          if (spec.range.length > 0n && h.length !== spec.range.length) {
            throw new RenditionStreamError(`ReadRendition serves ${h.length} bytes; the request names ${spec.range.length}.`)
          }
          if (h.offset + h.length > h.sizeBytes) {
            throw new RenditionStreamError(`ReadRendition serves [${h.offset}, +${h.length}) of a ${h.sizeBytes}-byte object.`)
          }
          header = h
          expected = stopAfter !== undefined && stopAfter < h.length ? stopAfter : h.length
          hash = h.wholeObject && expected === h.sizeBytes ? new Sha256() : null
          break
        }
        case 'data': {
          if (header === null) throw new RenditionStreamError('ReadRendition sent data before its header frame.')
          let chunk = frame.frame.value
          if (stopAfter !== undefined && hash === null && received + BigInt(chunk.length) > expected) {
            chunk = chunk.subarray(0, Number(expected - received))
            stopped = true
          }
          received += BigInt(chunk.length)
          if (received > expected) {
            throw new RenditionStreamError(`ReadRendition sent ${received} bytes; the header declares ${expected}.`)
          }
          hash?.update(chunk)
          await sink(chunk)
          onProgress?.(received, expected)
          break
        }
        case undefined:
          throw new RenditionStreamError('ReadRendition sent a frame with neither a header nor data.')
      }
      if (stopped || (stopAfter !== undefined && header !== null && received === expected && hash === null)) break
    }
  } finally {
    call.release()
  }
  if (header === null) throw new RenditionStreamError('ReadRendition ended without a header frame.')
  if (received !== expected) throw new RenditionStreamError(`ReadRendition ended after ${received} of ${expected} bytes.`)
  if (hash === null) {
    return { header, receivedBytes: received, verification: { kind: 'range-unverified', wholeObjectSha256: header.sha256 } }
  }
  const actual = hash.hex()
  if (actual !== header.sha256) {
    throw new RenditionStreamError(`The received bytes hash to ${actual}, but the manifest attests ${header.sha256}.`)
  }
  return { header, receivedBytes: received, verification: { kind: 'verified', sha256: actual } }
}
