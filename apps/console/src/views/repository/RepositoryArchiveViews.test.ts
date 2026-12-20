// @vitest-environment jsdom
import { createHash } from 'node:crypto'
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError, createRouterTransport, type ConnectRouter } from '@connectrpc/connect'
import { mount } from '@vue/test-utils'
import { defineComponent, h } from 'vue'
import { createMemoryHistory, createRouter, RouterView } from 'vue-router'
import { afterEach, describe, expect, it } from 'vitest'
import { installDomStubs, vuetifyForTests } from '@/componentTestKit'
import ArchiveDeleteReceiptBanner from '@/components/repository/ArchiveDeleteReceiptBanner.vue'
import { CharacterizationEvidenceSchema, ClassificationSchema, ClassificationState } from '@/gen/ai/protomolt/proto/asset/v1/classification_pb'
import { BridgeKind, BridgeStatus } from '@/gen/ai/protomolt/proto/asset/v1/bridge_pb'
import { ContentClass, ContentProfileSchema, QualityScoreSchema } from '@/gen/ai/protomolt/proto/asset/v1/content_pb'
import { FormatFactSchema, PdfDocumentSchema } from '@/gen/ai/protomolt/proto/asset/v1/format_pb'
import { ArchiveSchema, ArchiveStatsSchema, RenditionStatsSchema, VersioningPolicy } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  ArchiveService,
  BridgeEntryResponseSchema,
  BridgeOutcomeSchema,
  ClassifyEntryResponseSchema,
  GetArchiveResponseSchema,
  GetArchiveStatsResponseSchema,
  GetEntryManifestResponseSchema,
  ListEntriesResponseSchema,
  ListVersionsResponseSchema,
  PutEntryResponseSchema,
  ReadRenditionResponseSchema,
  RenditionReadHeaderSchema,
  type GetEntryManifestRequest,
  type ListEntriesRequest,
  type PutEntryRequest,
  type ReadRenditionRequest,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  EntryAddressSchema,
  EntryInfoSchema,
  RenditionDescriptorSchema,
  RenditionManifestEntrySchema,
  RenditionState,
  VersionManifestSchema,
  VersionSummarySchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  DocumentService,
  PurgeDocumentResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import { ArchiveMutationService, ArchiveMutationResponseSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_mutation_service_pb'
import { ArchiveMutationReceiptSchema, ArchiveMutationKind, ArchiveMutationState, type ArchiveMutationRequest } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_mutation_pb'
import { archiveDeleteDigest } from '@/repository/archiveDeleteCore'
import { useArchiveDeleteReceiptHost } from '@/repository/archiveDeleteReceipts'
import { REPOSITORY_CLIENTS, REPOSITORY_SIGN_IN, repositoryClients } from '@/repository/clients'
import { at } from '@/repository/repositoryTestKit'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'
import RepositoryArchiveEntryView from './RepositoryArchiveEntryView.vue'
import RepositoryArchiveView from './RepositoryArchiveView.vue'

const PDF = new Uint8Array(150_000).map((_, i) => (i * 3) & 0xff)
const PDF_SHA = createHash('sha256').update(PDF).digest('hex')
const address = (entryId: string) => create(EntryAddressSchema, { accountId: 'acct-a', archive: 'papers', entryId })
const original = create(RenditionDescriptorSchema, { name: 'original', mediaType: 'application/pdf' })

function manifest(version: bigint) {
  return create(VersionManifestSchema, {
    address: address('e-1'),
    version,
    totalBytes: BigInt(PDF.length),
    createdAt: at(`2026-10-0${version}T00:00:00Z`),
    renditions: [
      create(RenditionManifestEntrySchema, {
        rendition: original,
        state: RenditionState.PRESENT,
        sizeBytes: BigInt(PDF.length),
        sha256: PDF_SHA,
        contentProfile: create(ContentProfileSchema, {
          contentClass: ContentClass.OCR_TEXT,
          quality: create(QualityScoreSchema, { score: 0.91 }),
        }),
      }),
      create(RenditionManifestEntrySchema, {
        rendition: create(RenditionDescriptorSchema, { name: 'ocr' }),
        state: version === 1n ? RenditionState.PRESENT : RenditionState.DELETED,
        sizeBytes: version === 1n ? 512n : 0n,
        sha256: version === 1n ? 'f'.repeat(64) : '',
        deletedReason: version === 1n ? '' : 'RETENTION',
      }),
    ],
  })
}

interface Seen {
  entries: ListEntriesRequest[]
  manifests: GetEntryManifestRequest[]
  reads: ReadRenditionRequest[]
}

function createListVersions() {
  return create(ListVersionsResponseSchema, { versions: [manifest(3n), manifest(2n), manifest(1n)] })
}

function archives(seen: Seen, listVersions?: () => ReturnType<typeof createListVersions>) {
  return (router: ConnectRouter) =>
    router.service(ArchiveService, {
      getArchive: (r) =>
        create(GetArchiveResponseSchema, {
          archive: create(ArchiveSchema, { name: r.archive, accountId: r.accountId, driveName: 'pipeline', versioning: VersioningPolicy.NONE, description: 'Scanned papers' }),
        }),
      getArchiveStats: (r) =>
        create(GetArchiveStatsResponseSchema, {
          stats: create(ArchiveStatsSchema, {
            archive: r.archive,
            entries: 2n,
            versions: 5n,
            currentBytes: 2048n,
            retainedBytes: 4096n,
            renditions: [create(RenditionStatsSchema, { renditionName: 'original', objectCount: 5n, totalBytes: 4096n })],
          }),
        }),
      listEntries(request) {
        seen.entries.push(request)
        const page = request.continuationToken === '' ? 1 : 2
        return create(ListEntriesResponseSchema, {
          entries: [create(EntryInfoSchema, { address: address(`e-${page}`), currentVersion: 3n, title: `Paper ${page}`, filename: `p${page}.pdf` })],
          nextContinuationToken: page === 1 ? 'c2' : '',
          totalCount: 2n,
        })
      },
      getEntryManifest(request) {
        seen.manifests.push(request)
        const version = request.version === 0n ? 3n : request.version
        if (version > 3n) throw new ConnectError(`e-1 has no version ${version}`, Code.NotFound)
        return create(GetEntryManifestResponseSchema, {
          info: create(EntryInfoSchema, { address: address('e-1'), currentVersion: 3n, title: 'Paper 1', filename: 'p1.pdf', contentType: 'application/pdf' }),
          manifest: manifest(version),
        })
      },
      listVersions: listVersions ?? createListVersions,
      async *readRendition(request) {
        seen.reads.push(request)
        const size = BigInt(PDF.length)
        const length = request.length === 0n ? size - request.offset : request.length
        yield create(ReadRenditionResponseSchema, {
          frame: {
            case: 'header',
            value: create(RenditionReadHeaderSchema, { version: request.version, rendition: original, sizeBytes: size, sha256: PDF_SHA, offset: request.offset, length, wholeObject: request.offset === 0n && length === size }),
          },
        })
        const end = Number(request.offset + length)
        for (let i = Number(request.offset); i < end; i += 65536) {
          yield create(ReadRenditionResponseSchema, { frame: { case: 'data', value: PDF.subarray(i, Math.min(end, i + 65536)) } })
        }
      },
    })
}

const seen = (): Seen => ({ entries: [], manifests: [], reads: [] })

afterEach(() => {
  delete (globalThis as Record<string, unknown>).showSaveFilePicker
})

describe('RepositoryArchiveView, review cases', () => {
  it('offers every classification state the descriptor defines, VERIFIED and CONFLICTED included', async () => {
    const s = seen()
    const { wrapper } = await mountRepositoryView(RepositoryArchiveView, { name: 'repository-archive', query: { account: 'acct-a', archive: 'papers' } }, archives(s))
    const items = (wrapper.vm as unknown as { classificationItems: { title: string; value: number }[] }).classificationItems
    expect(items.map((i) => i.title)).toEqual(['Any classification', 'UNCLASSIFIED', 'DECLARED', 'IDENTIFIED', 'VERIFIED', 'CONFLICTED'])
    ;(wrapper.vm as unknown as { classification: ClassificationState }).classification = ClassificationState.CONFLICTED
    await settle()
    expect(s.entries[s.entries.length - 1].classificationState).toBe(ClassificationState.CONFLICTED)
    expect(wrapper.text()).toContain('live entries in the archive, before the filter')
    wrapper.unmount()
  })

  it('drops the previous archive rows as soon as another archive opens', async () => {
    let hold: (() => void) | null = null
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveView, { name: 'repository-archive', query: { account: 'acct-a', archive: 'papers' } }, (router) => {
      archives(seen())(router)
      router.service(ArchiveService, {
        getArchive: (r) => create(GetArchiveResponseSchema, { archive: create(ArchiveSchema, { name: r.archive, accountId: r.accountId }) }),
        getArchiveStats: (r) => create(GetArchiveStatsResponseSchema, { stats: create(ArchiveStatsSchema, { archive: r.archive }) }),
        async listEntries(request) {
          if (request.archive === 'letters') await new Promise<void>((resolve) => (hold = resolve))
          return create(ListEntriesResponseSchema, {
            entries: [create(EntryInfoSchema, { address: create(EntryAddressSchema, { accountId: 'acct-a', archive: request.archive, entryId: `${request.archive}-1` }) })],
          })
        },
      })
    })
    expect(wrapper.find('[data-testid="entry-papers-1"]').exists()).toBe(true)
    await router.push({ name: 'repository-archive', query: { account: 'acct-a', archive: 'letters' } })
    await settle()
    expect(wrapper.find('[data-testid="entry-papers-1"]').exists()).toBe(false)
    hold!()
    await settle()
    expect(wrapper.find('[data-testid="entry-letters-1"]').exists()).toBe(true)
    wrapper.unmount()
  })
})

describe('RepositoryArchiveView', () => {
  it('shows the archive, its stats and its entries, filtering by classification and paging', async () => {
    const s = seen()
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveView, { name: 'repository-archive', query: { account: 'acct-a', archive: 'papers' } }, archives(s))
    expect(wrapper.get('[data-testid="archive-info"]').text()).toContain('Scanned papers')
    const stats = wrapper.get('[data-testid="archive-stats"]').text()
    expect(stats).toContain('5')
    expect(stats).toContain('4.0 KiB')
    expect(wrapper.get('[data-testid="entry-table"]').text()).toContain('Paper 1')
    expect(s.entries[0]).toMatchObject({ accountId: 'acct-a', archive: 'papers', classificationState: ClassificationState.UNSPECIFIED, continuationToken: '' })

    ;(wrapper.vm as unknown as { classification: ClassificationState }).classification = ClassificationState.IDENTIFIED
    await settle()
    expect(s.entries[s.entries.length - 1]).toMatchObject({ classificationState: ClassificationState.IDENTIFIED, continuationToken: '' })
    await wrapper.get('[data-testid="entries-next"]').trigger('click')
    await settle()
    expect(s.entries[s.entries.length - 1]).toMatchObject({ classificationState: ClassificationState.IDENTIFIED, continuationToken: 'c2' })
    expect(wrapper.text()).toContain('Paper 2')

    await wrapper.get('[data-testid="entry-e-2"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toEqual({ account: 'acct-a', archive: 'papers', entry: 'e-2' })
    wrapper.unmount()
  })

  it("shows a scoped caller's refusal for another account's archive by its code", async () => {
    const { wrapper } = await mountRepositoryView(RepositoryArchiveView, { name: 'repository-archive', query: { account: 'acct-b', archive: 'papers' } }, (router) =>
      router.service(ArchiveService, {
        getArchive() {
          throw new ConnectError('account acct-b is not bound to this caller', Code.PermissionDenied)
        },
        getArchiveStats() {
          throw new ConnectError('account acct-b is not bound to this caller', Code.PermissionDenied)
        },
        listEntries() {
          throw new ConnectError('account acct-b is not bound to this caller', Code.PermissionDenied)
        },
      }),
    )
    const failures = wrapper.findAll('[data-testid="rpc-failure"]').map((f) => f.text())
    expect(failures).toHaveLength(3)
    for (const f of failures) expect(f).toContain('PERMISSION_DENIED')
    expect(wrapper.find('[data-testid="entry-table"]').exists()).toBe(false)
    wrapper.unmount()
  })
})

const ENTRY = { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-1' } }

describe('RepositoryArchiveEntryView', () => {
  it("shows the current version's renditions, readable only when present, and its versions", async () => {
    const s = seen()
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, archives(s))
    expect(s.manifests[0].version).toBe(0n)
    expect(wrapper.get('[data-testid="version-chip"]').text()).toBe('version 3 (current)')
    const table = wrapper.get('[data-testid="rendition-table"]').text()
    expect(table).toContain(PDF_SHA)
    expect(table).toContain('RETENTION')
    expect(wrapper.find('[data-testid="select-rendition-original"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="select-rendition-ocr"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="versions"]').text()).toContain('shown')
    wrapper.unmount()
  })

  it('lists v2 version summaries when ListVersions returns summaries in place of manifests', async () => {
    const s = seen()
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, archives(s, () =>
      create(ListVersionsResponseSchema, {
        summaries: [
          create(VersionSummarySchema, { version: 3n }),
          create(VersionSummarySchema, { version: 2n }),
        ],
      })))
    expect(wrapper.get('[data-testid="version-3"]').text()).toContain('shown')
    expect(wrapper.find('[data-testid="open-version-2"]').exists()).toBe(true)
    wrapper.unmount()
  })

  it('streams a whole rendition of the pinned version to disk and verifies its SHA-256', async () => {
    const written: Uint8Array[] = []
    ;(globalThis as Record<string, unknown>).showSaveFilePicker = async () => ({
      createWritable: async () => ({ write: async (c: Uint8Array) => void written.push(c.slice()), close: async () => {}, abort: async () => {} }),
    })
    const s = seen()
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, archives(s))
    await wrapper.get('[data-testid="select-rendition-original"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="download"]').trigger('click')
    await settle()
    expect(s.reads[0]).toMatchObject({ version: 3n, rendition: 'original', offset: 0n, length: 0n })
    expect(wrapper.get('[data-testid="verification"]').text()).toContain(`hash to the stored SHA-256 ${PDF_SHA}`)
    expect(written.length).toBe(Math.ceil(PDF.length / 65536))
    expect(new Uint8Array(await new Blob(written as Uint8Array<ArrayBuffer>[]).arrayBuffer())).toEqual(PDF)
    wrapper.unmount()
  })

  it('opens an older version and reads its renditions at that version', async () => {
    const s = seen()
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, archives(s))
    await wrapper.get('[data-testid="open-version-1"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query.version).toBe('1')
    expect(s.manifests[s.manifests.length - 1].version).toBe(1n)
    expect(wrapper.get('[data-testid="version-chip"]').text()).toBe('version 1')
    await wrapper.get('[data-testid="select-rendition-original"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="range-length"] input').setValue('100')
    await wrapper.get('[data-testid="preview"]').trigger('click')
    await settle()
    expect(s.reads[s.reads.length - 1]).toMatchObject({ version: 1n, length: 100n })
    expect(wrapper.get('[data-testid="preview-hex"]').text()).toContain('00000000')
    wrapper.unmount()
  })

  it('shows NOT_FOUND for a version that does not exist', async () => {
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, { ...ENTRY, query: { ...ENTRY.query, version: '9' } }, archives(seen()))
    expect(wrapper.get('[data-testid="rpc-failure"]').text()).toContain('NOT_FOUND')
    expect(wrapper.find('[data-testid="rendition-table"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('displays rendition content profiles, compares two versions side by side, and toggles the upload panel', async () => {
    const s = seen()
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, archives(s))
    expect(wrapper.get('[data-testid="rendition-profile-original"]').text()).toContain('OCR_TEXT · quality 0.91')

    await wrapper.get('[data-testid="compare-version-1"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="version-compare"]').exists()).toBe(true)
    const compareText = wrapper.get('[data-testid="version-compare-table"]').text()
    expect(compareText).toContain('ocr')
    expect(compareText).toContain('original')

    await wrapper.get('[data-testid="version-compare-changed-only"] input').setValue(true)
    await settle()
    expect(wrapper.get('[data-testid="version-compare-table"]').text()).toContain('ocr')
    expect(wrapper.get('[data-testid="version-compare-table"]').text()).not.toContain('unchanged')

    await wrapper.get('[data-testid="version-compare-close"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="version-compare"]').exists()).toBe(false)

    await wrapper.get('[data-testid="toggle-rendition-upload"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="rendition-upload-panel"]').exists()).toBe(true)
    wrapper.unmount()
  })

  it.each(['settled', 'pending'])('clears %s classification results on entry navigation', async (timing) => {
    let release!: () => void
    let entered = false
    const held = new Promise<void>((resolve) => { release = resolve })
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, (r) => {
      archives(seen())(r)
      r.service(ArchiveService, {
        getEntryManifest(request) {
          return create(GetEntryManifestResponseSchema, {
            info: create(EntryInfoSchema, {
              address: request.address, currentVersion: 3n,
              classification: create(ClassificationSchema, { state: ClassificationState.UNCLASSIFIED }),
            }),
            manifest: manifest(3n),
          })
        },
        async classifyEntry() {
          entered = true
          if (timing === 'pending') await held
          return create(ClassifyEntryResponseSchema, {
            classification: create(ClassificationSchema, {
              state: ClassificationState.VERIFIED,
              evidence: [create(CharacterizationEvidenceSchema, { signal: 'old-entry', observation: 'only e-1' })],
            }),
          })
        },
      })
    })
    await wrapper.get('[data-testid="toggle-classify-bridge"]').trigger('click')
    await wrapper.get('[data-testid="classify-submit"]').trigger('click')
    await settle()
    expect(entered).toBe(true)
    if (timing === 'settled') expect(wrapper.text()).toContain('only e-1')
    await router.push({ ...ENTRY, query: { ...ENTRY.query, entry: 'e-2' } })
    await settle()
    release()
    await settle()
    expect(wrapper.text()).not.toContain('only e-1')
    expect(wrapper.find('[data-testid="classify-result"]').exists()).toBe(false)
    expect((wrapper.vm as unknown as { classifyBusy: boolean }).classifyBusy).toBe(false)
    expect((wrapper.vm as unknown as { classification: string }).classification).toBe('UNCLASSIFIED')
    wrapper.unmount()
  })

  it('invokes ClassifyEntry and BridgeEntry from the characterization workbench and inspects produced renditions', async () => {
    const s = seen()
    let classifiedDeclared: string | undefined
    let bridgedKinds: BridgeKind[] = []
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, (router) => {
      archives(s)(router)
      router.service(ArchiveService, {
        getEntryManifest: (r) =>
          create(GetEntryManifestResponseSchema, {
            info: create(EntryInfoSchema, { address: address('e-1'), currentVersion: 3n, title: 'Paper 1', filename: 'p1.pdf', contentType: 'application/pdf' }),
            manifest: manifest(r.version === 0n ? 3n : r.version),
          }),
        listVersions: () => create(ListVersionsResponseSchema, { versions: [manifest(3n)] }),
        classifyEntry(request) {
          classifiedDeclared = request.declared?.format.case
          return create(ClassifyEntryResponseSchema, {
            classification: create(ClassificationSchema, {
              state: ClassificationState.VERIFIED,
              declared: request.declared,
              identified: create(FormatFactSchema, { format: { case: 'pdf', value: create(PdfDocumentSchema, { filename: 'p1.pdf' }) } }),
              evidence: [create(CharacterizationEvidenceSchema, { signal: 'magic-bytes', observation: '%PDF-1.7 header' })],
            }),
          })
        },
        bridgeEntry(request) {
          bridgedKinds = [...request.bridges]
          return create(BridgeEntryResponseSchema, {
            version: 3n,
            outcomes: [
              create(BridgeOutcomeSchema, {
                bridge: BridgeKind.DOCUMENT_TEXT,
                status: BridgeStatus.PRODUCED,
                rendition: 'original',
                detail: 'extracted 8 pages',
              }),
            ],
          })
        },
      })
    })

    await wrapper.get('[data-testid="toggle-classify-bridge"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="classify-bridge-panel"]').exists()).toBe(true)

    ;(wrapper.vm as unknown as { classifyForm: { formatCase: string; filename: string } }).classifyForm.formatCase = 'pdf'
    ;(wrapper.vm as unknown as { classifyForm: { formatCase: string; filename: string } }).classifyForm.filename = 'p1.pdf'
    await settle()
    await wrapper.get('[data-testid="classify-submit"]').trigger('click')
    await settle()
    expect(classifiedDeclared).toBe('pdf')
    expect(wrapper.get('[data-testid="classify-result"]').text()).toContain('VERIFIED')
    expect(wrapper.get('[data-testid="classify-result"]').text()).toContain('%PDF-1.7 header')

    ;(wrapper.vm as unknown as { selectedBridges: BridgeKind[] }).selectedBridges = [BridgeKind.DOCUMENT_TEXT]
    await settle()
    await wrapper.get('[data-testid="bridge-submit"]').trigger('click')
    await settle()
    expect(bridgedKinds).toEqual([BridgeKind.DOCUMENT_TEXT])
    expect(wrapper.get('[data-testid="bridge-outcomes-table"]').text()).toContain('DOCUMENT_TEXT')
    expect(wrapper.get('[data-testid="bridge-outcomes-table"]').text()).toContain('PRODUCED')
    await wrapper.get('[data-testid="bridge-inspect-original"]').trigger('click')
    await settle()
    expect((wrapper.vm as unknown as { selected: { name: string } | null }).selected?.name).toBe('original')
    wrapper.unmount()
  })

  it.each(['historical', 'current'])('inspects the bridge result at its exact version from %s and clears it on entry navigation', async (mode) => {
    const requests: bigint[] = []
    let head = 2n
    const { wrapper, router } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { ...ENTRY, query: { ...ENTRY.query, ...(mode === 'historical' ? { version: '1' } : {}) } },
      (r) => {
        archives(seen())(r)
        r.service(ArchiveService, {
          getEntryManifest(request) {
            requests.push(request.version)
            return create(GetEntryManifestResponseSchema, {
              info: create(EntryInfoSchema, { address: request.address, currentVersion: head }),
              manifest: manifest(request.version || head),
            })
          },
          bridgeEntry() {
            head = 4n // Another writer advances current before inspection.
            return create(BridgeEntryResponseSchema, {
              version: 3n,
              outcomes: [create(BridgeOutcomeSchema, {
                bridge: BridgeKind.DOCUMENT_TEXT, status: BridgeStatus.PRODUCED, rendition: 'original',
              })],
            })
          },
        })
      },
    )
    try {
      await wrapper.get('[data-testid="toggle-classify-bridge"]').trigger('click')
      ;(wrapper.vm as unknown as { selectedBridges: BridgeKind[] }).selectedBridges = [BridgeKind.DOCUMENT_TEXT]
      await settle()
      await wrapper.get('[data-testid="bridge-submit"]').trigger('click')
      await settle()
      await wrapper.get('[data-testid="bridge-inspect-original"]').trigger('click')
      await settle()
      expect(router.currentRoute.value.query.version).toBe('3')
      expect(requests.at(-1)).toBe(3n)
      const state = wrapper.vm as unknown as { selected: { name: string } | null; pinned: bigint | null }
      expect(state.pinned).toBe(3n)
      expect(state.selected?.name).toBe('original')
      await router.push({ ...ENTRY, query: { ...ENTRY.query, entry: 'e-2', version: '3' } })
      await settle()
      expect(state.selected).toBeNull()
      expect(wrapper.find('[data-testid="bridge-inspect-original"]').exists()).toBe(false)
    } finally {
      wrapper.unmount()
    }
  })

  it('syncs archive classification and text filters with the URL query and clears them via active filter chips', async () => {
    const s = seen()
    const { wrapper, router } = await mountRepositoryView(
      RepositoryArchiveView,
      { name: 'repository-archive', query: { account: 'acct-a', archive: 'papers', classification: 'VERIFIED', q: 'Paper 1' } },
      archives(s),
    )
    expect(s.entries[0].classificationState).toBe(ClassificationState.VERIFIED)
    expect(wrapper.find('[data-testid="archive-active-filters"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="archive-filter-classification"]').text()).toContain('VERIFIED')
    expect(wrapper.get('[data-testid="archive-filter-q"]').text()).toContain('Paper 1')

    await wrapper.get('[data-testid="archive-clear-filters"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toEqual({ account: 'acct-a', archive: 'papers' })
    expect(wrapper.find('[data-testid="archive-active-filters"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it.each([false, true])('metadata edits preserve markdown unless an empty replacement is explicitly added (%s)', async (replace) => {
    const calls: PutEntryRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, (r) => {
      archives(seen())(r)
      r.service(ArchiveService, {
        getEntryManifest: () => {
          const stored = manifest(3n)
          stored.renditions.push(create(RenditionManifestEntrySchema, {
            rendition: create(RenditionDescriptorSchema, { name: 'markdown', mediaType: 'text/markdown' }),
            state: RenditionState.PRESENT, sizeBytes: 42n, sha256: 'a'.repeat(64),
          }))
          return create(GetEntryManifestResponseSchema, {
            info: create(EntryInfoSchema, { address: address('e-1'), currentVersion: 3n, title: 'Original' }),
            manifest: stored,
          })
        },
        putEntry: (request) => {
          calls.push(request)
          return create(PutEntryResponseSchema, { version: 4n, operationId: request.operationId })
        },
      })
    })
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-title"] input').setValue('Updated title')
      if (replace) {
        await wrapper.get('[data-testid="put-entry-add-rendition"]').trigger('click')
        await wrapper.get('[data-testid="put-rendition-name-0"] input').setValue('markdown')
      }
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(1)
      expect(calls[0].title).toBe('Updated title')
      expect(calls[0].renditions).toHaveLength(replace ? 1 : 0)
      if (replace) {
        expect(calls[0].renditions[0].rendition?.name).toBe('markdown')
        expect(calls[0].renditions[0].data).toEqual(new Uint8Array())
      }
    } finally {
      wrapper.unmount()
    }
  })

  it('commits atomic metadata and inline renditions via ArchiveService.PutEntry and bridges to the v2 document view (#694, #696)', async () => {
    const s = seen()
    const putCalls: PutEntryRequest[] = []
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, (r) => {
      archives(s)(r)
      r.service(ArchiveService, {
        getEntryManifest: (req) =>
          create(GetEntryManifestResponseSchema, {
            info: create(EntryInfoSchema, { address: address('e-1'), currentVersion: 3n, title: 'Paper 1', filename: 'p1.pdf', contentType: 'application/pdf' }),
            manifest: manifest(req.version === 0n ? 3n : req.version),
          }),
        listVersions: () => create(ListVersionsResponseSchema, { versions: [manifest(3n)] }),
        putEntry(request) {
          putCalls.push(request)
          return create(PutEntryResponseSchema, {
            version: 4n,
            rootChecksum: 'd4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5',
            totalBytes: 150_512n,
            deduplicated: false,
            replayed: false,
            operationId: request.operationId || '018f4063-7d4b-7000-8000-000000000111',
          })
        },
      })
    })

    await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="put-entry-panel"]').exists()).toBe(true)

    await wrapper.get('[data-testid="put-entry-title"] input').setValue('Paper 1 — Annotated')
    await wrapper.get('[data-testid="put-entry-add-meta"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="put-entry-meta-key-0"] input').setValue('reviewer')
    await wrapper.get('[data-testid="put-entry-meta-val-0"] input').setValue('ada')

    await wrapper.get('[data-testid="put-entry-add-rendition"]').trigger('click')
    await wrapper.get('[data-testid="put-rendition-name-0"] input').setValue('notes')
    await wrapper.get('[data-testid="put-rendition-subkey-0"] input').setValue('v1')
    await wrapper.get('[data-testid="put-rendition-text-0"] textarea').setValue('Verified inline notes')

    await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
    await settle()

    expect(putCalls).toHaveLength(1)
    expect(putCalls[0].title).toBe('Paper 1 — Annotated')
    expect(putCalls[0].metadata).toEqual({ reviewer: 'ada' })
    expect(putCalls[0].renditions).toHaveLength(1)
    expect(putCalls[0].renditions[0].rendition?.name).toBe('notes')
    expect(wrapper.get('[data-testid="put-entry-outcome"]').text()).toContain('Committed new version 4')
    expect(wrapper.get('[data-testid="put-entry-status-chip"]').text()).toBe('CREATED')

    await wrapper.get('[data-testid="open-entry-v2-document"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toEqual({
      account: 'acct-a',
      graph: 'archive:acct-a',
      node: 'papers',
      doc: 'e-1',
      revision: '3',
    })
    wrapper.unmount()
  })

  it('deletes through ArchiveMutation with the observed version and displays its receipt, never direct document deletion', async () => {
    const deletes: ArchiveMutationRequest[] = []
    let shortcuts = 0
    const { wrapper, router } = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, (r) => {
      archives(seen())(r)
      r.service(DocumentService, {
        deleteDocument() { shortcuts++; throw new Error('No direct document delete') },
        purgeDocument() { shortcuts++; return create(PurgeDocumentResponseSchema) },
      })
      r.service(ArchiveMutationService, {
        archiveMutation(request) {
          deletes.push(request)
          return create(ArchiveMutationResponseSchema, { receipt: create(ArchiveMutationReceiptSchema, {
            operationId: request.operationId, address: address('e-1'), kind: ArchiveMutationKind.DELETE_ENTRY,
            state: ArchiveMutationState.COMPLETED, entryDeleted: true,
            commandSha256: '8f98947ff1ae6a17435d9e48c584364593181ff83f1667d3af525067b9a081fe',
          }) })
        },
      })
    })
    await wrapper.get('[data-testid="delete-archive-entry"]').trigger('click')
    await settle()
    expect(document.body.querySelector('[data-testid="delete-archive-address"]')!.textContent).toBe('acct-a / papers / e-1')
    expect(document.body.querySelector('[data-testid="delete-archive-version"]')!.textContent).toBe('3')
    ;(document.body.querySelector('[data-testid="delete-archive-confirm"]') as HTMLElement).click()
    await settle()
    expect(deletes).toHaveLength(1)
    expect(deletes[0].mutation).toMatchObject({ case: 'deleteEntry', value: { address: address('e-1'), expectedVersion: 3n } })
    expect(shortcuts).toBe(0)
    expect(document.body.querySelector('[data-testid="delete-archive-receipt"]')!.textContent).toContain(deletes[0].operationId)
    ;(document.body.querySelector('[data-testid="delete-archive-close"]') as HTMLElement).click()
    await settle()
    expect(router.currentRoute.value.name).toBe('repository-archive')
    expect(router.currentRoute.value.query).toEqual({ account: 'acct-a', archive: 'papers' })
    wrapper.unmount()
  })

  it('offers Delete entry only on the current version', async () => {
    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-1', version: '2' } },
      archives(seen()),
    )
    await settle()
    expect(wrapper.find('[data-testid="version-chip"]').text()).toContain('version 2')
    expect(wrapper.find('[data-testid="delete-archive-entry"]').exists()).toBe(false)
    wrapper.unmount()
  })
})


describe('PutEntry draft and retry identity', () => {
  async function putView(failures: Code[] = [], held?: Promise<void>) {
    const calls: PutEntryRequest[] = []
    const mounted = await mountRepositoryView(RepositoryArchiveEntryView, ENTRY, r => {
      archives(seen())(r)
      r.service(ArchiveService, {
        getEntryManifest: req => create(GetEntryManifestResponseSchema, {
          info: create(EntryInfoSchema, { address: req.address, currentVersion: 3n, title: `Title ${req.address?.entryId}` }),
          manifest: create(VersionManifestSchema, { ...manifest(3n), address: req.address }),
        }),
        listVersions: () => create(ListVersionsResponseSchema),
        async putEntry(req) {
          calls.push(req)
          if (held) await held
          const failure = failures.shift()
          if (failure !== undefined) throw new ConnectError('Save did not return success', failure)
          return create(PutEntryResponseSchema, { version: 4n, operationId: req.operationId })
        },
      })
    })
    return { ...mounted, calls }
  }

  it('metadata-only edit sends no rendition replacement', async () => {
    const { wrapper, calls } = await putView()
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-title"] input').setValue('Title edited only')
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(1)
      expect(calls[0].renditions).toHaveLength(0)
    } finally { wrapper.unmount() }
  })

  it('navigating to a different entry cannot submit the old entry draft there', async () => {
    const { wrapper, router, calls } = await putView()
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-title"] input').setValue('Draft for e-1')
      await wrapper.get('[data-testid="put-entry-add-rendition"]').trigger('click')
      await wrapper.get('[data-testid="put-rendition-name-0"] input').setValue('notes')
      await wrapper.get('[data-testid="put-rendition-text-0"] textarea').setValue('Only for e-1')
      await router.push({ name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-2' } })
      await settle()
      expect(wrapper.text()).toContain('Title e-2')
      expect(wrapper.find('[data-testid="put-entry-panel"]').exists()).toBe(false)
      expect(calls).toHaveLength(0)
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(1)
      expect(calls[0]).toMatchObject({ address: { entryId: 'e-2' }, title: 'Title e-2', renditions: [] })
    } finally { wrapper.unmount() }
  })

  it('retry of an unsettled unchanged PutEntry retains its operation ID', async () => {
    const { wrapper, calls } = await putView([Code.Unavailable])
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-expected-version"] input').setValue('0')
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(2)
      expect(calls[0].operationId).not.toBe('')
      expect(calls[1].operationId).toBe(calls[0].operationId)
    } finally { wrapper.unmount() }
  })

  it.each([Code.Unavailable, Code.DeadlineExceeded, Code.Internal, Code.ResourceExhausted])(
    'keeps the exact bytes and expected revision through an uncertain %s answer and panel reopen', async code => {
      const { wrapper, calls } = await putView([code])
      try {
        await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
        await wrapper.get('[data-testid="put-entry-title"] input').setValue('Original intent')
        await wrapper.get('[data-testid="put-entry-add-rendition"]').trigger('click')
        await wrapper.get('[data-testid="put-rendition-name-0"] input').setValue('notes')
        await wrapper.get('[data-testid="put-rendition-text-0"] textarea').setValue('Exact bytes π')
        await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
        await settle()
        expect(wrapper.get('[data-testid="put-entry-unsettled"]').text()).toContain(calls[0].operationId)
        expect(wrapper.get('fieldset').attributes('disabled')).toBeDefined()
        await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
        await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
        await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
        await settle()
        expect(calls).toHaveLength(2)
        expect(calls[1]).toEqual(calls[0])
        expect(calls[1].expectedVersion).toBe(3n)
        expect(new TextDecoder().decode(calls[1].renditions[0].data)).toBe('Exact bytes π')
        expect(wrapper.find('[data-testid="put-entry-unsettled"]').exists()).toBe(false)
        expect(wrapper.get('fieldset').attributes('disabled')).toBeUndefined()
      } finally { wrapper.unmount() }
    },
  )

  it.each([Code.InvalidArgument, Code.Aborted, Code.PermissionDenied])(
    'allows a corrected fresh intent after a definite %s refusal', async code => {
      const { wrapper, calls } = await putView([code])
      try {
        await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
        await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
        await settle()
        expect(wrapper.find('[data-testid="put-entry-unsettled"]').exists()).toBe(false)
        expect(wrapper.get('fieldset').attributes('disabled')).toBeUndefined()
        await wrapper.get('[data-testid="put-entry-title"] input').setValue('Corrected intent')
        await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
        await settle()
        expect(calls).toHaveLength(2)
        expect(calls[1].operationId).not.toBe(calls[0].operationId)
        expect(calls[1].title).toBe('Corrected intent')
      } finally { wrapper.unmount() }
    },
  )

  it('restores an uncertain attempt only for its original entry after navigating away and back', async () => {
    const { wrapper, router, calls } = await putView([Code.Unavailable])
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-title"] input').setValue('Unsettled e-1')
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      await router.push({ name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-2' } })
      await settle()
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      expect(wrapper.find('[data-testid="put-entry-unsettled"]').exists()).toBe(false)
      expect((wrapper.get('[data-testid="put-entry-title"] input').element as HTMLInputElement).value).toBe('Title e-2')
      await router.push(ENTRY)
      await settle()
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      expect(wrapper.get('[data-testid="put-entry-unsettled"]').text()).toContain(calls[0].operationId)
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(2)
      expect(calls[1]).toEqual(calls[0])
    } finally { wrapper.unmount() }
  })

  it('ignores a late save answer after navigating to another entry', async () => {
    let release!: () => void
    const held = new Promise<void>(resolve => { release = resolve })
    const { wrapper, router, calls } = await putView([], held)
    try {
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      await wrapper.get('[data-testid="put-entry-submit"]').trigger('click')
      await settle()
      expect(calls).toHaveLength(1)
      await router.push({ name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-2' } })
      await settle()
      await wrapper.get('[data-testid="toggle-put-entry"]').trigger('click')
      release()
      await settle()
      expect(wrapper.find('[data-testid="put-entry-outcome"]').exists()).toBe(false)
      expect((wrapper.get('[data-testid="put-entry-expected-version"] input').element as HTMLInputElement).value).toBe('3')
      expect(wrapper.text()).toContain('Title e-2')
    } finally { release(); wrapper.unmount() }
  })

})

describe('Archive delete receipt survival across navigation', () => {
  const HarnessShell = defineComponent({
    setup() {
      const { showBanner } = useArchiveDeleteReceiptHost()
      return () => h('div', [showBanner.value ? h(ArchiveDeleteReceiptBanner) : null, h(RouterView)])
    },
  })

  async function mountArchiveNavigation(
    routes: (router: ConnectRouter) => void,
    onMutationResponse?: () => void,
  ) {
    installDomStubs()
    const stub = { template: '<div />' }
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [
        {
          path: '/repository',
          component: HarnessShell,
          children: [
            { path: '', name: 'repository', component: stub },
            { path: 'accounts/:accountId', name: 'repository-account', component: stub },
            { path: 'document', name: 'repository-document', component: stub },
            { path: 'upload', name: 'repository-upload', component: stub },
            { path: 'archive', name: 'repository-archive', component: RepositoryArchiveView },
            { path: 'archive-entry', name: 'repository-archive-entry', component: RepositoryArchiveEntryView },
            { path: 'lookup', name: 'repository-lookup', component: { template: '<div data-testid="lookup-stub">Lookup</div>' } },
          ],
        },
      ],
    })
    await router.push(ENTRY)
    await router.isReady()
    const transport = createRouterTransport(routes, {
      transport: {
        interceptors: onMutationResponse
          ? [
              (next) => async (req) => {
                const res = await next(req)
                if (req.method.name === 'ArchiveMutation') onMutationResponse()
                return res
              },
            ]
          : [],
      },
    })
    const wrapper = mount({ template: '<router-view />' }, {
      global: {
        plugins: [vuetifyForTests(), router],
        provide: {
          [REPOSITORY_CLIENTS as symbol]: repositoryClients(transport),
          [REPOSITORY_SIGN_IN as symbol]: () => {},
        },
      },
      attachTo: document.body,
    })
    await settle()
    return { wrapper, router }
  }

  it('retains and shows a COMPLETED receipt across entry navigation without hijacking the new route', async () => {
    installDomStubs()
    let navigateOnResponse = () => {}
    let sentOperationId = ''
    let expectedDigest = ''
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [
        { path: '/repository/archive', name: 'repository-archive', component: { template: '<div />' } },
        { path: '/repository/archive-entry', name: 'repository-archive-entry', component: RepositoryArchiveEntryView },
        { path: '/repository/lookup', name: 'repository-lookup', component: { template: '<div />' } },
      ],
    })
    await router.push(ENTRY)
    await router.isReady()
    const transport = createRouterTransport(
      (r) => {
        archives(seen())(r)
        r.service(ArchiveService, {
          getEntryManifest(req) {
            const id = req.address?.entryId ?? 'e-1'
            return create(GetEntryManifestResponseSchema, {
              info: create(EntryInfoSchema, { address: address(id), currentVersion: 3n, title: `Title ${id}` }),
              manifest: create(VersionManifestSchema, { ...manifest(3n), address: address(id) }),
            })
          },
          listVersions: () => create(ListVersionsResponseSchema, { versions: [manifest(3n)] }),
        })
        r.service(ArchiveMutationService, {
          archiveMutation(request) {
            sentOperationId = request.operationId
            expectedDigest = archiveDeleteDigest(request)
            return create(ArchiveMutationResponseSchema, {
              receipt: create(ArchiveMutationReceiptSchema, {
                operationId: request.operationId,
                address: address('e-1'),
                kind: ArchiveMutationKind.DELETE_ENTRY,
                state: ArchiveMutationState.COMPLETED,
                entryDeleted: true,
                commandSha256: expectedDigest,
              }),
            })
          },
        })
      },
      {
        transport: {
          interceptors: [
            (next) => async (req) => {
              const res = await next(req)
              if (req.method.name === 'ArchiveMutation') navigateOnResponse()
              return res
            },
          ],
        },
      },
    )
    const wrapper = mount(RepositoryArchiveEntryView, {
      global: {
        plugins: [vuetifyForTests(), router],
        provide: {
          [REPOSITORY_CLIENTS as symbol]: repositoryClients(transport),
          [REPOSITORY_SIGN_IN as symbol]: () => {},
        },
      },
      attachTo: document.body,
    })
    try {
      await settle()
      await wrapper.get('[data-testid="delete-archive-entry"]').trigger('click')
      await settle()
      navigateOnResponse = () => {
        void router.push({ name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'papers', entry: 'e-2' } })
      }
      ;(document.body.querySelector('[data-testid="delete-archive-confirm"]') as HTMLElement).click()
      await settle()

      expect(router.currentRoute.value.name).toBe('repository-archive-entry')
      expect(router.currentRoute.value.query.entry).toBe('e-2')
      expect(wrapper.get('[data-testid="entry-id"]').text()).toBe('e-2')
      const banner = wrapper.get('[data-testid="archive-delete-receipt-banner"]')
      expect(banner.text()).toContain('acct-a / papers / e-1')
      expect(banner.text()).toContain(sentOperationId)
      expect(banner.text()).toContain('COMPLETED')
      expect(banner.text()).toContain(expectedDigest)

      await banner.get('button[aria-label]').trigger('click')
      await settle()
      expect(wrapper.find('[data-testid="archive-delete-receipt-banner"]').exists()).toBe(false)
    } finally {
      wrapper.unmount()
      document.body.innerHTML = ''
    }
  })

  it('shows a COMPLETED receipt on the archive and subsequent routes when navigating away as the RPC resolves', async () => {
    let deleted = false
    let sentOperationId = ''
    let triggerNav = () => {}
    const { wrapper, router } = await mountArchiveNavigation(
      (r) => {
        archives(seen())(r)
        r.service(ArchiveService, {
          getArchive: (req) =>
            create(GetArchiveResponseSchema, {
              archive: create(ArchiveSchema, { name: req.archive, accountId: req.accountId, driveName: 'pipeline' }),
            }),
          getArchiveStats: (req) =>
            create(GetArchiveStatsResponseSchema, { stats: create(ArchiveStatsSchema, { archive: req.archive }) }),
          listEntries() {
            const remaining = deleted ? ['e-2'] : ['e-1', 'e-2']
            return create(ListEntriesResponseSchema, {
              entries: remaining.map((id) => create(EntryInfoSchema, { address: address(id), currentVersion: 3n, title: `Paper ${id}` })),
              totalCount: BigInt(remaining.length),
            })
          },
          getEntryManifest: () =>
            create(GetEntryManifestResponseSchema, {
              info: create(EntryInfoSchema, { address: address('e-1'), currentVersion: 3n, title: 'Paper e-1' }),
              manifest: manifest(3n),
            }),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [manifest(3n)] }),
        })
        r.service(ArchiveMutationService, {
          archiveMutation(request) {
            deleted = true
            sentOperationId = request.operationId
            return create(ArchiveMutationResponseSchema, {
              receipt: create(ArchiveMutationReceiptSchema, {
                operationId: request.operationId,
                address: address('e-1'),
                kind: ArchiveMutationKind.DELETE_ENTRY,
                state: ArchiveMutationState.COMPLETED,
                entryDeleted: true,
                commandSha256: archiveDeleteDigest(request),
              }),
            })
          },
        })
      },
      () => triggerNav(),
    )
    try {
      await wrapper.get('[data-testid="delete-archive-entry"]').trigger('click')
      await settle()
      triggerNav = () => {
        void router.push({ name: 'repository-archive', query: { account: 'acct-a', archive: 'papers' } })
      }
      ;(document.body.querySelector('[data-testid="delete-archive-confirm"]') as HTMLElement).click()
      await settle()

      expect(router.currentRoute.value.name).toBe('repository-archive')
      const banners = wrapper.findAll('[data-testid="archive-delete-receipt-banner"]')
      expect(banners).toHaveLength(1)
      expect(banners[0].text()).toContain('acct-a / papers / e-1')
      expect(banners[0].text()).toContain(sentOperationId)
      expect(banners[0].text()).toContain('COMPLETED')
      expect(wrapper.find('[data-testid="entry-e-1"]').exists()).toBe(false)
      expect(wrapper.find('[data-testid="entry-e-2"]').exists()).toBe(true)

      await router.push({ name: 'repository-lookup' })
      await settle()
      expect(wrapper.get('[data-testid="lookup-stub"]').text()).toBe('Lookup')
      expect(wrapper.get('[data-testid="archive-delete-receipt-banner"]').text()).toContain(sentOperationId)
    } finally {
      wrapper.unmount()
      document.body.innerHTML = ''
    }
  })

  it('aborts an incomplete delete call on navigation without displaying a receipt or error', async () => {
    let release!: () => void
    const pending = new Promise<void>((resolve) => {
      release = resolve
    })
    let entered!: () => void
    const started = new Promise<void>((resolve) => {
      entered = resolve
    })
    let serverSignal: AbortSignal | undefined
    const { wrapper, router } = await mountArchiveNavigation((r) => {
      archives(seen())(r)
      r.service(ArchiveMutationService, {
        async archiveMutation(request, context) {
          serverSignal = context.signal
          entered()
          await pending
          return create(ArchiveMutationResponseSchema, {
            receipt: create(ArchiveMutationReceiptSchema, {
              operationId: request.operationId,
              address: address('e-1'),
              kind: ArchiveMutationKind.DELETE_ENTRY,
              state: ArchiveMutationState.COMPLETED,
              entryDeleted: true,
              commandSha256: archiveDeleteDigest(request),
            }),
          })
        },
      })
    })
    try {
      await wrapper.get('[data-testid="delete-archive-entry"]').trigger('click')
      await settle()
      ;(document.body.querySelector('[data-testid="delete-archive-confirm"]') as HTMLElement).click()
      await started
      await router.push({ name: 'repository-archive', query: { account: 'acct-a', archive: 'papers' } })
      await settle()
      release()
      await settle()

      expect(serverSignal?.aborted).toBe(true)
      expect(wrapper.find('[data-testid="archive-delete-receipt-banner"]').exists()).toBe(false)
      expect(wrapper.find('[data-testid="rpc-failure"]').exists()).toBe(false)
    } finally {
      release()
      wrapper.unmount()
      document.body.innerHTML = ''
    }
  })
})
