/**
 * Archive creation, filename-to-entry-ID suggestions, and atomic PutEntry
 * metadata and inline rendition request builders and outcome summaries.
 */
import { create } from '@bufbuild/protobuf'
import { ArchiveSchema, VersioningPolicy } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  CreateArchiveRequestSchema,
  PutEntryRequestSchema,
  type CreateArchiveRequest,
  type PutEntryRequest,
  type PutEntryResponse,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  RenditionContentSchema,
  RenditionDescriptorSchema,
  WriteAttributionSchema,
  type EntryAddress,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import { UploadInputError } from './uploadCore'

export interface CreateArchiveForm {
  accountId: string
  name: string
  driveName: string
  versioning: VersioningPolicy
  description: string
}

export function buildCreateArchiveRequest(form: CreateArchiveForm): CreateArchiveRequest {
  const accountId = form.accountId.trim()
  if (accountId === '') throw new UploadInputError('Account ID', 'is blank')
  const name = form.name.trim()
  if (name === '') throw new UploadInputError('Archive name', 'is blank')
  const driveName = form.driveName.trim()
  if (driveName === '') throw new UploadInputError('Drive name', 'is blank')
  const versioning = form.versioning === VersioningPolicy.UNSPECIFIED ? VersioningPolicy.RETAINED : form.versioning
  return create(CreateArchiveRequestSchema, {
    archive: create(ArchiveSchema, {
      accountId,
      name,
      driveName,
      versioning,
      description: form.description.trim(),
    }),
  })
}

export function suggestEntryIdFromFilename(filename: string): string {
  const base = filename.split(/[/\\]/).pop()?.trim() ?? ''
  if (base === '') return ''
  const dot = base.lastIndexOf('.')
  const stem = dot > 0 ? base.slice(0, dot) : base
  return stem
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, '-')
    .replace(/^-+|-+$/g, '')
}

const PATH_SAFE_SLUG = /^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$/

/** One inline rendition draft in the PutEntry workbench. */
export interface InlineRenditionDraft {
  name: string
  subKey: string
  mediaType: string
  schemaSubject: string
  text: string
}

/** Form state for atomic PutEntry metadata and inline renditions commit. */
export interface PutEntryForm {
  title: string
  filename: string
  contentType: string
  sourceUri: string
  expectedVersion: bigint
  producingModule: string
  metadata: { key: string; value: string }[]
  renditions: InlineRenditionDraft[]
}

/** Builds a validated PutEntryRequest from the console workbench form. */
export function buildPutEntryRequest(address: EntryAddress, form: PutEntryForm, operationId = ''): PutEntryRequest {
  if (form.expectedVersion < 0n) {
    throw new UploadInputError('Expected version', 'must be zero or a positive version number')
  }
  const metadata: Record<string, string> = {}
  for (let i = 0; i < form.metadata.length; i++) {
    const rawKey = form.metadata[i].key
    const rawVal = form.metadata[i].value
    if (rawKey.trim() === '' && rawVal.trim() === '') continue
    const key = rawKey.trim()
    if (key === '') throw new UploadInputError(`Metadata key ${i + 1}`, 'is blank')
    if (key.startsWith('archive.')) {
      throw new UploadInputError(`Metadata key "${key}"`, 'keys starting with "archive." are reserved by the archive service')
    }
    if (Object.prototype.hasOwnProperty.call(metadata, key)) {
      throw new UploadInputError(`Metadata key "${key}"`, 'is listed more than once')
    }
    metadata[key] = rawVal
  }
  const encoder = new TextEncoder()
  const seenSlots = new Set<string>()
  const renditions = form.renditions.map((draft, idx) => {
    const name = draft.name.trim()
    if (name === '') throw new UploadInputError(`Rendition ${idx + 1} name`, 'is blank')
    if (!PATH_SAFE_SLUG.test(name)) {
      throw new UploadInputError(`Rendition "${name}"`, 'must start with a letter or digit and contain at most 200 letters, digits, dots, underscores, or hyphens')
    }
    const subKey = draft.subKey.trim()
    if (subKey !== '' && !PATH_SAFE_SLUG.test(subKey)) {
      throw new UploadInputError(`Rendition "${name}" sub-key`, 'must start with a letter or digit and contain at most 200 letters, digits, dots, underscores, or hyphens')
    }
    if (name === 'parsed') {
      throw new UploadInputError('Rendition "parsed"', 'requires an encoded PARSED protobuf fragment, not inline text')
    }
    const slot = `${name}\u0000${subKey}`
    if (seenSlots.has(slot)) {
      throw new UploadInputError(`Rendition "${subKey === '' ? name : `${name}/${subKey}`}"`, 'is listed more than once')
    }
    seenSlots.add(slot)
    const mediaType = draft.mediaType.trim() || 'text/plain; charset=utf-8'
    return create(RenditionContentSchema, {
      rendition: create(RenditionDescriptorSchema, {
        name,
        subKey,
        mediaType,
        schemaSubject: draft.schemaSubject.trim(),
      }),
      data: encoder.encode(draft.text),
    })
  })
  const module = form.producingModule.trim()
  return create(PutEntryRequestSchema, {
    address,
    title: form.title.trim(),
    filename: form.filename.trim(),
    contentType: form.contentType.trim(),
    sourceUri: form.sourceUri.trim(),
    expectedVersion: form.expectedVersion,
    writtenBy: module === '' ? undefined : create(WriteAttributionSchema, { module }),
    operationId: operationId.trim(),
    metadata,
    renditions,
  })
}

export interface PutEntryOutcomeSummary {
  version: bigint
  rootChecksum: string
  totalBytes: bigint
  deduplicated: boolean
  replayed: boolean
  operationId: string
  statusLabel: 'CREATED' | 'DEDUPLICATED' | 'REPLAYED'
  headline: string
}

/** Summarizes a PutEntryResponse for operator display. */
export function describePutEntryOutcome(response: PutEntryResponse): PutEntryOutcomeSummary {
  const statusLabel: PutEntryOutcomeSummary['statusLabel'] = response.replayed
    ? 'REPLAYED'
    : response.deduplicated
      ? 'DEDUPLICATED'
      : 'CREATED'
  const headline = response.replayed
    ? `Replayed existing outcome at version ${response.version} (no new write).`
    : response.deduplicated
      ? `Unchanged: root checksum matched version ${response.version} (deduplicated).`
      : `Committed new version ${response.version}.`
  return {
    version: response.version,
    rootChecksum: response.rootChecksum,
    totalBytes: response.totalBytes,
    deduplicated: response.deduplicated,
    replayed: response.replayed,
    operationId: response.operationId,
    statusLabel,
    headline,
  }
}
