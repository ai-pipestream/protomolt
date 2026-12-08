/**
 * Archive screens view-models and operations: entry addresses, entry and
 * version rows, version manifest renditions and diffs, rendition HTTP uploads,
 * DocumentService address mappings, and Drive inspector views. Classification
 * and bridge helpers live in `archiveClassifyBridgeCore`, archive creation and
 * PutEntry builders in `archiveWriteCore`, and streaming rendition reads in
 * `archiveRenditionReadCore`.
 */
import { create, fromBinary } from '@bufbuild/protobuf'
import { Code } from '@connectrpc/connect'
import { ContentClass, ContentClassSchema, type ContentProfile } from '@/gen/ai/protomolt/proto/asset/v1/content_pb'
import {
  UploadRenditionResponseSchema,
  type UploadRenditionResponse,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  EntryAddressSchema,
  RenditionStateSchema,
  type EntryAddress,
  type EntryInfo,
  type RenditionDescriptor,
  type VersionManifest,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import { NodeAddressSchema, type NodeAddress } from '@/gen/ai/protomolt/proto/repo/v1/address_pb'
import { DriveStatusSchema, DriveTypeSchema, type Drive } from '@/gen/ai/protomolt/proto/repo/v1/drive_pb'
import { StatusSchema } from '@/gen/google/rpc/status_pb'
import { classificationLabel } from './archiveClassifyBridgeCore'
import type { CallNumber } from './documentCore'
import { enumLabel, instant } from './formatCore'
import { codeName, type RpcFailure } from './rpcErrorCore'
import { UploadInputError, type UploadRequest } from './uploadCore'

export {
  BRIDGE_KIND_ITEMS,
  DECLARED_FORMAT_ITEMS,
  bridgeOutcomeRows,
  buildBridgeEntryRequest,
  buildClassifyEntryRequest,
  buildDeclaredFormatFact,
  classificationEvidenceRows,
  classificationLabel,
} from './archiveClassifyBridgeCore'
export type { BridgeOutcomeRow, ClassifyEntryForm, DeclaredFormatCase } from './archiveClassifyBridgeCore'

export { RenditionStreamError, readRendition } from './archiveRenditionReadCore'
export type { RenditionReadResult, RenditionReadSpec, RenditionVerification } from './archiveRenditionReadCore'

export {
  buildCreateArchiveRequest,
  buildPutEntryRequest,
  describePutEntryOutcome,
  suggestEntryIdFromFilename,
} from './archiveWriteCore'
export type {
  CreateArchiveForm,
  InlineRenditionDraft,
  PutEntryForm,
  PutEntryOutcomeSummary,
} from './archiveWriteCore'

/** An entry address from route values; every part is required. */
export function entryAddress(accountId: string, archive: string, entryId: string): EntryAddress {
  for (const [label, value] of [
    ['Account ID', accountId],
    ['Archive', archive],
    ['Entry ID', entryId],
  ] as const) {
    if (value.trim() === '') throw new Error(`${label} is blank: an entry address needs the account, archive and entry IDs.`)
  }
  return create(EntryAddressSchema, { accountId, archive, entryId })
}

/** Parses a version from a route query; null means current (version 0 on the wire). */
export function parseVersion(raw: string | null | undefined): bigint | null {
  if (raw === null || raw === undefined || raw === '') return null
  let value: bigint
  try {
    value = BigInt(raw)
  } catch {
    throw new Error(`Version "${raw}" is not a whole number.`)
  }
  if (value <= 0n) throw new Error(`Version "${raw}" must be greater than zero.`)
  return value
}

/** One row of the entries table. */
export interface EntryRow {
  entryId: string
  currentVersion: string
  title: string
  filename: string
  contentType: string
  updatedAt: string | null
  classification: string
}

export function entryRow(info: EntryInfo): EntryRow {
  if (info.address === undefined) throw new Error('ListEntries returned an entry without an address.')
  return {
    entryId: info.address.entryId,
    currentVersion: info.currentVersion.toString(),
    title: info.title,
    filename: info.filename,
    contentType: info.contentType,
    updatedAt: instant(info.updatedAt),
    classification: classificationLabel(info.classification),
  }
}

/** A rendition's name and sub-key as one label. */
export function renditionLabel(rendition: RenditionDescriptor | undefined): string {
  if (rendition === undefined) return '(no descriptor)'
  return rendition.subKey === '' ? rendition.name : `${rendition.name} / ${rendition.subKey}`
}

/** Formats a rendition's ContentProfile (structural class and quality score/dimensions). */
export function contentProfileLabel(profile: ContentProfile | undefined): string | null {
  if (profile === undefined || profile.contentClass === ContentClass.UNSPECIFIED) return null
  const cls = enumLabel(ContentClassSchema, profile.contentClass)
  if (profile.quality === undefined) return cls
  const score = profile.quality.score.toFixed(2)
  if (profile.quality.dimensions.length === 0) return `${cls} · quality ${score}`
  const dims = profile.quality.dimensions.map((d) => `${d.name}: ${d.score.toFixed(2)}`).join(', ')
  return `${cls} · quality ${score} (${dims})`
}

/** One rendition of a version's manifest. */
export interface RenditionRow {
  key: string
  label: string
  name: string
  subKey: string
  mediaType: string
  state: string
  sizeBytes: bigint
  sha256: string
  writtenAt: string | null
  writtenBy: string
  deletedReason: string
  contentProfile: string | null
  readable: boolean
}

export function renditionRows(manifest: VersionManifest): RenditionRow[] {
  return manifest.renditions.map((entry) => {
    const state = enumLabel(RenditionStateSchema, entry.state)
    const by = entry.writtenBy
    return {
      key: `${entry.rendition?.name ?? ''}\u0000${entry.rendition?.subKey ?? ''}`,
      label: renditionLabel(entry.rendition),
      name: entry.rendition?.name ?? '',
      subKey: entry.rendition?.subKey ?? '',
      mediaType: entry.rendition?.mediaType ?? '',
      state,
      sizeBytes: entry.sizeBytes,
      sha256: entry.sha256,
      writtenAt: instant(entry.writtenAt),
      writtenBy: by === undefined ? '' : [by.module, by.actor].filter((x) => x !== '').join(' by '),
      deletedReason: entry.deletedReason,
      contentProfile: contentProfileLabel(entry.contentProfile),
      readable: state === 'PRESENT',
    }
  })
}

export type RenditionChange = 'added' | 'removed' | 'changed' | 'unchanged'

const RENDITION_DIFF_FIELDS = [
  'state',
  'mediaType',
  'sizeBytes',
  'sha256',
  'writtenBy',
  'contentProfile',
  'deletedReason',
] as const

export type RenditionDiffField = (typeof RENDITION_DIFF_FIELDS)[number]

export interface RenditionDiffRow {
  key: string
  label: string
  change: RenditionChange
  base: RenditionRow | null
  target: RenditionRow | null
  differs: RenditionDiffField[]
}

/**
 * Compares the renditions of two VersionManifests matched by rendition key (name + subKey).
 */
export function renditionDiff(base: VersionManifest, target: VersionManifest): RenditionDiffRow[] {
  const before = new Map(renditionRows(base).map((r) => [r.key, r]))
  const after = renditionRows(target)
  const out: RenditionDiffRow[] = []
  for (const row of after) {
    const old = before.get(row.key) ?? null
    before.delete(row.key)
    if (old === null) {
      out.push({ key: row.key, label: row.label, change: 'added', base: null, target: row, differs: [] })
      continue
    }
    const differs = RENDITION_DIFF_FIELDS.filter((f) => old[f] !== row[f])
    out.push({
      key: row.key,
      label: row.label,
      change: differs.length === 0 ? 'unchanged' : 'changed',
      base: old,
      target: row,
      differs,
    })
  }
  for (const row of before.values()) {
    out.push({ key: row.key, label: row.label, change: 'removed', base: row, target: null, differs: [] })
  }
  return out
}

export const ARCHIVE_UPLOAD_PATH = '/v1/archive:upload'

export interface RenditionUploadForm {
  accountId: string
  archive: string
  entryId: string
  rendition: string
  subKey: string
  contentType: string
  module: string
  expectedVersion: string
}

export interface RenditionUploadPlan {
  operationId: string
  url: string
  contentType: string
  file: Blob
  sizeBytes: number
  sha256: string
}

export type RenditionUploadResult =
  | { kind: 'saved'; response: UploadRenditionResponse }
  | { kind: 'failed'; httpStatus: number | null; failure: RpcFailure }

export function planRenditionUpload(
  form: RenditionUploadForm,
  file: File,
  operationId: string,
  sha256: string,
): RenditionUploadPlan {
  const addr = entryAddress(form.accountId, form.archive, form.entryId)
  const rendition = form.rendition.trim()
  if (rendition === '') throw new UploadInputError('Rendition', 'is blank')
  const params = new URLSearchParams({
    account_id: addr.accountId,
    archive: addr.archive,
    entry_id: addr.entryId,
    rendition,
    operation_id: operationId,
    expected_sha256: sha256,
  })
  if (form.subKey.trim() !== '') params.set('sub_key', form.subKey.trim())
  if (form.module.trim() !== '') params.set('module', form.module.trim())
  const contentType = form.contentType.trim() || file.type || 'application/octet-stream'
  params.set('content_type', contentType)
  const expectedRaw = form.expectedVersion.trim()
  if (expectedRaw !== '') {
    let ver: bigint
    try {
      ver = BigInt(expectedRaw)
    } catch {
      throw new UploadInputError('Expected version', `"${expectedRaw}" is not a whole number`)
    }
    if (ver < 0n) throw new UploadInputError('Expected version', 'must not be negative')
    params.set('expected_version', ver.toString())
  }
  return {
    operationId,
    url: `${ARCHIVE_UPLOAD_PATH}?${params.toString()}`,
    contentType,
    file,
    sizeBytes: file.size,
    sha256,
  }
}

export function sendRenditionUpload(
  plan: RenditionUploadPlan,
  newRequest: () => UploadRequest,
  onProgress: (sent: number, total: number) => void,
  signal: AbortSignal,
): Promise<RenditionUploadResult> {
  return new Promise((resolve) => {
    const request = newRequest()
    request.open('POST', plan.url)
    request.withCredentials = true
    request.responseType = 'arraybuffer'
    request.setRequestHeader('Accept', 'application/protobuf')
    request.setRequestHeader('Content-Type', plan.contentType)
    request.setRequestHeader('X-Content-Sha256', plan.sha256)
    request.upload.onprogress = (event) => onProgress(event.loaded, plan.sizeBytes)
    const onAbort = () => request.abort()
    signal.addEventListener('abort', onAbort, { once: true })
    const done = (result: RenditionUploadResult) => {
      signal.removeEventListener('abort', onAbort)
      resolve(result)
    }
    request.onload = () => {
      const type = request.getResponseHeader('content-type') ?? ''
      if (request.status === 200 && type.startsWith('application/proto')) {
        try {
          const response = fromBinary(UploadRenditionResponseSchema, new Uint8Array(request.response as ArrayBuffer))
          done({ kind: 'saved', response })
          return
        } catch (error) {
          done({
            kind: 'failed',
            httpStatus: 200,
            failure: { code: 'INTERNAL', codeNumber: Code.Internal, message: (error as Error).message },
          })
          return
        }
      }
      // The archive route writes its refusals as google.rpc.Status (not the
      // documents route's ItemError): code, message and any details entries.
      if (type.startsWith('application/proto')) {
        try {
          const err = fromBinary(StatusSchema, new Uint8Array(request.response as ArrayBuffer))
          done({
            kind: 'failed',
            httpStatus: request.status,
            failure: {
              code: err.code >= 1 && err.code <= 16 ? codeName(err.code as Code) : `HTTP ${request.status}`,
              codeNumber: err.code || null,
              message: err.message || `Archive upload failed with HTTP ${request.status}`,
            },
          })
          return
        } catch {
          // Fall through to generic HTTP status reporting
        }
      }
      done({
        kind: 'failed',
        httpStatus: request.status,
        failure: {
          code: `HTTP ${request.status}`,
          codeNumber: null,
          message: `The archive upload route answered HTTP ${request.status} (${type || 'no content type'}).`,
        },
      })
    }
    request.onerror = () =>
      done({
        kind: 'failed',
        httpStatus: null,
        failure: { code: 'UNAVAILABLE', codeNumber: Code.Unavailable, message: 'The connection failed before the upload route answered.' },
      })
    request.onabort = () =>
      done({
        kind: 'failed',
        httpStatus: null,
        failure: { code: 'CANCELED', codeNumber: Code.Canceled, message: 'The rendition upload was cancelled.' },
      })
    request.send(plan.file)
  })
}

/** One row of the version history. */
export interface VersionRow {
  version: bigint
  createdAt: string | null
  totalBytes: bigint
  renditions: number
  rootChecksum: string
}

export function versionRow(manifest: VersionManifest): VersionRow {
  return {
    version: manifest.version,
    createdAt: instant(manifest.createdAt),
    totalBytes: manifest.totalBytes,
    renditions: manifest.renditions.length,
    rootChecksum: manifest.rootChecksum,
  }
}

/** Maps an archive EntryAddress to its underlying v2 DocumentService CallNumber. */
export function entryCallNumber(address: EntryAddress): CallNumber {
  return {
    accountId: address.accountId,
    graphId: `archive:${address.accountId}`,
    graphAddressId: address.archive,
    docId: address.entryId,
  }
}

/** Maps an archive EntryAddress to its underlying v2 DocumentService NodeAddress. */
export function entryNodeAddress(address: EntryAddress): NodeAddress {
  const call = entryCallNumber(address)
  return create(NodeAddressSchema, call)
}

/** Detailed view of a Drive returned by DriveService.GetDrive. */
export interface DriveDetailsView {
  driveId: string
  name: string
  accountId: string
  driveType: string
  status: string
  provider: string
  bucket: string
  prefix: string
  location: string
  region: string
  credentialsRef: string
  createdAt: string | null
  providerSummary: string
  providerOptions: { key: string; value: string }[]
  metadata: { key: string; value: string }[]
}

/** Formats a Drive message into a structured inspector view. */
export function describeDriveDetails(drive: Drive): DriveDetailsView {
  const location = drive.prefix === '' ? drive.bucket : `${drive.bucket}/${drive.prefix}`
  let providerSummary = 'Default provider settings'
  const cfg = drive.providerConfig?.config
  if (cfg?.case === 's3') {
    const parts: string[] = ['S3']
    if (cfg.value.endpointOverride !== '') parts.push(`endpoint ${cfg.value.endpointOverride}`)
    parts.push(cfg.value.forcePathStyle ? 'path-style=true' : 'path-style=false')
    providerSummary = parts.join(' · ')
  } else if (cfg?.case === 'redis') {
    const parts: string[] = [`Redis (${cfg.value.uri || 'default URI'})`]
    if (cfg.value.keyPrefix !== '') parts.push(`keyPrefix=${cfg.value.keyPrefix}`)
    if (cfg.value.ttlSeconds > 0) parts.push(`ttl=${cfg.value.ttlSeconds}s`)
    providerSummary = parts.join(' · ')
  } else if (cfg?.case === 'remote') {
    providerSummary = `Remote (${cfg.value.target} / drive ${cfg.value.driveName})`
  }
  const providerOptions = Object.entries(drive.providerConfig?.options ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([key, value]) => ({ key, value }))
  const metadata = Object.entries(drive.metadata)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([key, value]) => ({ key, value }))
  return {
    driveId: drive.driveId,
    name: drive.name,
    accountId: drive.accountId,
    driveType: enumLabel(DriveTypeSchema, drive.driveType),
    status: enumLabel(DriveStatusSchema, drive.status),
    provider: drive.provider,
    bucket: drive.bucket,
    prefix: drive.prefix,
    location,
    region: drive.region || '(default)',
    credentialsRef: drive.credentialsRef || '(service default chain)',
    createdAt: instant(drive.createdAt),
    providerSummary,
    providerOptions,
    metadata,
  }
}
