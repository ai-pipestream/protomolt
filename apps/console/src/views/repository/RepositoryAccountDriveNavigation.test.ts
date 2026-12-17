// @vitest-environment jsdom
import { create } from '@bufbuild/protobuf'
import { describe, expect, it } from 'vitest'
import { ArchiveSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import { ArchiveService, ListArchivesResponseSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  DriveSchema,
  DriveService,
  GetDriveResponseSchema,
  ListDrivesResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v1/drive_pb'
import {
  DocumentService,
  ListDocumentsResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import RepositoryAccountView from '@/views/repository/RepositoryAccountView.vue'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'

describe('Drive inspection navigation', () => {
  it('a late drive inspection cannot appear under another account', async () => {
    let release: (() => void) | undefined
    const { wrapper, router } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', r => {
      r.service(DriveService, {
        listDrives: req => create(ListDrivesResponseSchema, { drives: [create(DriveSchema, { name: 'intake', accountId: req.accountId, provider: 's3' })] }),
        async getDrive(req) {
          await new Promise<void>(resolve => { release = resolve })
          return create(GetDriveResponseSchema, { drive: create(DriveSchema, { name: 'intake', accountId: req.accountId, bucket: 'acct-a-only-bucket', provider: 's3' }) })
        },
      })
      r.service(ArchiveService, { listArchives: () => create(ListArchivesResponseSchema) })
      r.service(DocumentService, { listDocuments: () => create(ListDocumentsResponseSchema) })
    })
    try {
      await wrapper.get('[data-testid="inspect-drive-intake"]').trigger('click')
      await settle()
      expect(release).toBeDefined()
      await router.push('/repository/accounts/acct-b')
      await settle()
      expect(wrapper.find('[data-testid="drive-inspector-panel"]').exists()).toBe(false)
      release!()
      await settle()
      expect(router.currentRoute.value.params.accountId).toBe('acct-b')
      expect(wrapper.find('[data-testid="drive-inspector-panel"]').exists()).toBe(false)
    } finally { release?.(); wrapper.unmount() }
  })

  it('aborts superseded ListDrives and ListArchives calls without leaking stale pages, clearing loading, or leaking DOM attrs', async () => {
    const driveReleases = new Map<string, () => void>()
    const archiveReleases = new Map<string, () => void>()
    const driveSignals = new Map<string, AbortSignal>()
    const archiveSignals = new Map<string, AbortSignal>()
    const { wrapper, router } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', r => {
      r.service(DriveService, {
        async listDrives(req, ctx) {
          driveSignals.set(req.accountId, ctx.signal)
          await new Promise<void>(resolve => { driveReleases.set(req.accountId, resolve) })
          return create(ListDrivesResponseSchema, { drives: [create(DriveSchema, { driveId: `drv-${req.accountId}`, name: `drive-${req.accountId}`, accountId: req.accountId, provider: 's3' })] })
        },
      })
      r.service(ArchiveService, {
        async listArchives(req, ctx) {
          archiveSignals.set(req.accountId, ctx.signal)
          await new Promise<void>(resolve => { archiveReleases.set(req.accountId, resolve) })
          return create(ListArchivesResponseSchema, { archives: [create(ArchiveSchema, { name: `arch-${req.accountId}`, accountId: req.accountId, driveName: `drive-${req.accountId}` })] })
        },
      })
      r.service(DocumentService, { listDocuments: () => create(ListDocumentsResponseSchema) })
    })
    try {
      expect(driveSignals.get('acct-a')?.aborted).toBe(false)
      expect(archiveSignals.get('acct-a')?.aborted).toBe(false)
      await router.push('/repository/accounts/acct-b')
      await settle()
      expect(driveSignals.get('acct-a')?.aborted).toBe(true)
      expect(archiveSignals.get('acct-a')?.aborted).toBe(true)
      driveReleases.get('acct-a')?.()
      archiveReleases.get('acct-a')?.()
      await settle()
      expect(wrapper.text()).not.toContain('drive-acct-a')
      expect(wrapper.text()).not.toContain('arch-acct-a')
      expect(wrapper.find('[data-testid="no-drives"]').exists()).toBe(false)
      expect(wrapper.find('[data-testid="no-archives"]').exists()).toBe(false)
      driveReleases.get('acct-b')?.()
      archiveReleases.get('acct-b')?.()
      await settle()
      expect(wrapper.get('[data-testid="drive-table"]').text()).toContain('drive-acct-b')
      expect(wrapper.get('[data-testid="archive-list"]').text()).toContain('arch-acct-b')
      expect(wrapper.find('[drives]').exists()).toBe(false)
      expect(wrapper.find('[archives]').exists()).toBe(false)
    } finally {
      driveReleases.forEach(fn => fn())
      archiveReleases.forEach(fn => fn())
      wrapper.unmount()
    }
  })

  it('clears drive and archive loading when the in-flight list is cancelled and nothing replaces it', async () => {
    const created: AbortController[] = []
    const listenCount = new WeakMap<AbortSignal, number>()
    const RealAbortController = globalThis.AbortController
    const realAddEventListener = AbortSignal.prototype.addEventListener
    globalThis.AbortController = class extends RealAbortController {
      constructor() {
        super()
        created.push(this)
      }
    }
    AbortSignal.prototype.addEventListener = function (
      type: string,
      listener: EventListenerOrEventListenerObject,
      options?: boolean | AddEventListenerOptions,
    ) {
      if (type === 'abort' && this instanceof AbortSignal) {
        listenCount.set(this, (listenCount.get(this) ?? 0) + 1)
      }
      return realAddEventListener.call(this, type, listener, options)
    }
    const abortOwnedCall = (handlerSignal: AbortSignal) => {
      for (const controller of created) {
        if (controller.signal === handlerSignal || controller.signal.aborted) continue
        if ((listenCount.get(controller.signal) ?? 0) < 2) continue
        controller.abort()
        if (handlerSignal.aborted) return
      }
      throw new Error('in-flight call signal was not aborted')
    }
    let releaseDrives: () => void = () => {}
    let releaseArchives: () => void = () => {}
    let driveSignal: AbortSignal | undefined
    let archiveSignal: AbortSignal | undefined
    let wrapper: Awaited<ReturnType<typeof mountRepositoryView>>['wrapper'] | undefined
    try {
      ;({ wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (r) => {
        r.service(DriveService, {
          async listDrives(_req, ctx) {
            driveSignal = ctx.signal
            await new Promise<void>((resolve) => { releaseDrives = resolve })
            return create(ListDrivesResponseSchema, {
              drives: [create(DriveSchema, { driveId: 'late', name: 'should-not-appear', accountId: 'acct-a', provider: 's3' })],
            })
          },
        })
        r.service(ArchiveService, {
          async listArchives(_req, ctx) {
            archiveSignal = ctx.signal
            await new Promise<void>((resolve) => { releaseArchives = resolve })
            return create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { name: 'should-not-appear', accountId: 'acct-a', driveName: 'late' })],
            })
          },
        })
        r.service(DocumentService, { listDocuments: () => create(ListDocumentsResponseSchema) })
      }))
      expect(driveSignal).toBeDefined()
      expect(archiveSignal).toBeDefined()
      abortOwnedCall(driveSignal!)
      abortOwnedCall(archiveSignal!)
      releaseDrives()
      releaseArchives()
      await settle()
      expect(wrapper!.find('[data-testid="no-drives"]').exists()).toBe(true)
      expect(wrapper!.find('[data-testid="no-archives"]').exists()).toBe(true)
      expect(wrapper!.text()).not.toContain('should-not-appear')
    } finally {
      globalThis.AbortController = RealAbortController
      AbortSignal.prototype.addEventListener = realAddEventListener
      releaseDrives()
      releaseArchives()
      wrapper?.unmount()
    }
  })
})
