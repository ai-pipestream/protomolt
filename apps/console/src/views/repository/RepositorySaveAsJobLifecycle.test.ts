// @vitest-environment jsdom
import { create, fromBinary } from '@bufbuild/protobuf'
import { Code, ConnectError, type ConnectRouter } from '@connectrpc/connect'
import { mount } from '@vue/test-utils'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { vuetifyForTests } from '@/componentTestKit'
import SaveAsJobBanner from '@/components/repository/SaveAsJobBanner.vue'
import { IntakeWriterScopeSchema } from '@/gen/ai/protomolt/proto/authz/v1/account_bindings_pb'
import { ConsoleSessionStatusSchema } from '@/gen/ai/protomolt/proto/authz/v1/console_session_pb'
import {
  ParquetMaskStrategy,
  ParquetRendererOptionsSchema,
} from '@/gen/ai/protomolt/proto/emit/parquet/v1/parquet_renderer_pb'
import { RendererCapabilitySchema } from '@/gen/ai/protomolt/proto/emit/v1/renderer_pb'
import { ArchiveSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  ArchiveService,
  GetEntryManifestResponseSchema,
  ListArchivesResponseSchema,
  ListVersionsResponseSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  EntryInfoSchema,
  RenditionDescriptorSchema,
  RenditionManifestEntrySchema,
  RenditionState,
  VersionManifestSchema,
} from '@/gen/ai/protomolt/proto/repo/archive/v1/entry_pb'
import {
  CancelRepositorySinkJobResponseSchema,
  GetRepositorySinkJobResponseSchema,
  ListRenditionProvenanceResponseSchema,
  ListSaveAsCapabilitiesResponseSchema,
  PublishRepositorySinkResponseSchema,
  RepositorySinkJobSchema,
  RepositorySinkJobState,
  RepositorySinkService,
  SaveAsCapabilitySchema,
  SaveAsCompatibilityStatus,
  type CancelRepositorySinkJobRequest,
  type GetRepositorySinkJobRequest,
  type PublishRepositorySinkRequest,
} from '@/gen/ai/protomolt/proto/repo/sink/v1/repository_sink_pb'
import { DocumentSchema } from '@/gen/ai/protomolt/proto/repo/v1/document_pb'
import { REPOSITORY_SESSION } from '@/repository/clients'
import { settle } from '@/repository/repositoryViewKit'
import { createSaveAsJobStore, SAVE_AS_JOBS } from '@/repository/saveAsJobs'
import RepositoryArchiveEntryView from './RepositoryArchiveEntryView.vue'
import {
  compatibleParquet,
  entryAddr,
  metricsEntry,
  mountArchiveBackedDocumentAtRevision,
  mountRepositoryView,
  PARQUET_BYTES,
  parquetCap,
  PROTO_BYTES,
  PROTO_SHA,
} from './repositorySaveAsTestKit'

afterEach(() => {
  vi.restoreAllMocks()
  delete (globalThis as Record<string, unknown>).showSaveFilePicker
  document.body.innerHTML = ''
})

describe('Repository Save-as job lifecycle, session gates, and destination preconditions', () => {
  it('submits binary ParquetRendererOptions, supports async job cancellation, and reconciles lost responses with identical operationId', async () => {
    const publishCalls: PublishRepositorySinkRequest[] = []
    const getJobCalls: GetRepositorySinkJobRequest[] = []
    const cancelCalls: CancelRepositorySinkJobRequest[] = []
    let publishBehavior: 'drop-network' | 'queued' = 'drop-network'
    let jobStateToReturn: RepositorySinkJobState = RepositorySinkJobState.UNRESOLVED

    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })],
            }),
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(2n, 2n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () =>
            create(ListSaveAsCapabilitiesResponseSchema, {
              resolvedSourceRevision: 2n,
              sourceSchemaType: DocumentSchema.typeName,
              sourceSizeBytes: BigInt(PROTO_BYTES.length),
              capabilities: [
                create(SaveAsCapabilitySchema, {
                  capability: parquetCap,
                  status: SaveAsCompatibilityStatus.COMPATIBLE,
                }),
                create(SaveAsCapabilitySchema, {
                  capability: create(RendererCapabilitySchema, {
                    providerId: 'strict-avro',
                    providerVersion: '2.0.0',
                    sourceProfile: 'flat-only',
                    mediaType: 'application/vnd.apache.avro',
                    extension: 'avro',
                  }),
                  status: SaveAsCompatibilityStatus.INCOMPATIBLE,
                  incompatibilityReason: 'Nested Timestamp is unsupported by strict-avro.',
                }),
              ],
            }),
          publishRepositorySink: (req) => {
            publishCalls.push(req)
            if (publishBehavior === 'drop-network') {
              throw new ConnectError('upstream transport closed mid-commit', Code.Unavailable)
            }
            return create(PublishRepositorySinkResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: 'acct-a',
                state: RepositorySinkJobState.RUNNING,
                frozenSourceRevision: 2n,
                destinationAddress: req.destination?.address,
                destinationRendition: req.destination?.rendition,
              }),
            })
          },
          getRepositorySinkJob: (req) => {
            getJobCalls.push(req)
            return create(GetRepositorySinkJobResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: req.accountId,
                state: jobStateToReturn,
                frozenSourceRevision: 2n,
                destinationAddress: entryAddr(),
                destinationRendition: create(RenditionDescriptorSchema, {
                  name: 'parquet',
                  mediaType: 'application/vnd.apache.parquet',
                }),
                destinationVersion: jobStateToReturn === RepositorySinkJobState.SUCCEEDED ? 3n : 0n,
                bytesCommitted: jobStateToReturn === RepositorySinkJobState.SUCCEEDED ? BigInt(PARQUET_BYTES.length) : 0n,
                replayed: jobStateToReturn === RepositorySinkJobState.SUCCEEDED,
              }),
            })
          },
          cancelRepositorySinkJob: (req) => {
            cancelCalls.push(req)
            return create(CancelRepositorySinkJobResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: req.accountId,
                state: RepositorySinkJobState.CANCELLED,
                frozenSourceRevision: 2n,
              }),
            })
          },
        })
      },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()

    const body = document.body
    expect(body.querySelector('[data-testid="save-as-capability-parquet-v1"]')).not.toBeNull()
    expect(body.querySelector('[data-testid="save-as-incompatible-strict-avro"]')?.textContent).toContain(
      'Nested Timestamp is unsupported by strict-avro.',
    )

    const colInput = body.querySelector('[data-testid="parquet-columns-input"] input') as HTMLInputElement
    colInput.value = 'doc_id, title'
    colInput.dispatchEvent(new Event('input', { bubbles: true }))

    const mappingInput = body.querySelector('[data-testid="parquet-mapping-id-input"] input') as HTMLInputElement
    mappingInput.value = 'map-sales'
    mappingInput.dispatchEvent(new Event('input', { bubbles: true }))
    await settle()

    const submitBtn = body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement
    submitBtn.click()
    await settle()

    expect(publishCalls).toHaveLength(1)
    const firstReq = publishCalls[0]!
    expect(firstReq.destination?.expectedDestinationVersion).toBe(2n)
    const decodedOpts = fromBinary(ParquetRendererOptionsSchema, firstReq.conversion!.options)
    expect(decodedOpts.columns).toEqual(['doc_id', 'title'])
    expect(decodedOpts.mappingId).toBe('map-sales')
    expect(decodedOpts.maskStrategy).toBe(ParquetMaskStrategy.UNSPECIFIED)

    const errorAlert = body.querySelector('[data-testid="save-as-rpc-error"]')!
    expect(errorAlert.textContent).toContain('Outcome unresolved')
    expect(body.querySelector('[data-testid="save-as-job-receipt"]')).toBeNull()

    const reconcileBtn = body.querySelector('[data-testid="save-as-reconcile-btn"]') as HTMLButtonElement
    reconcileBtn.click()
    await settle()
    expect(getJobCalls).toHaveLength(1)
    expect(getJobCalls[0]!.operationId).toBe(firstReq.operationId)
    expect(body.querySelector('[data-testid="save-as-job-status"]')?.getAttribute('data-job-phase')).toBe('unresolved')
    expect(body.querySelector('[data-testid="save-as-job-receipt"]')).toBeNull()

    publishBehavior = 'queued'
    const retryBtn = body.querySelector('[data-testid="save-as-retry-job-btn"]') as HTMLButtonElement
    retryBtn.click()
    await settle()
    expect(publishCalls).toHaveLength(2)
    expect(publishCalls[1]!.operationId).toBe(firstReq.operationId)
    expect(body.querySelector('[data-testid="save-as-job-status"]')?.getAttribute('data-job-phase')).toBe('running')

    const cancelBtn = body.querySelector('[data-testid="save-as-cancel-job-btn"]') as HTMLButtonElement
    cancelBtn.click()
    await settle()
    expect(cancelCalls).toHaveLength(1)
    expect(cancelCalls[0]!.operationId).toBe(firstReq.operationId)
    expect(body.querySelector('[data-testid="save-as-job-status"]')?.getAttribute('data-job-phase')).toBe('cancelled')

    ;(body.querySelector('[data-testid="save-as-close-btn"]') as HTMLButtonElement).click()
    await settle()
    publishBehavior = 'drop-network'
    jobStateToReturn = RepositorySinkJobState.SUCCEEDED
    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()
    ;(body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
    await settle()
    ;(body.querySelector('[data-testid="save-as-reconcile-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(body.querySelector('[data-testid="save-as-job-status"]')?.getAttribute('data-job-phase')).toBe('succeeded')
    expect(body.querySelector('[data-testid="save-as-job-receipt"]')?.textContent).toContain('v3')
    wrapper.unmount()
  })

  it('keeps the operation ID and the committed job when the view unmounts while publish is in flight', async () => {
    const jobs = createSaveAsJobStore()
    const publishCalls: PublishRepositorySinkRequest[] = []
    const getJobCalls: GetRepositorySinkJobRequest[] = []
    let releasePublish = () => {}
    const publishGate = new Promise<void>((resolve) => {
      releasePublish = resolve
    })

    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })],
            }),
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(2n, 2n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () => compatibleParquet(2n),
          publishRepositorySink: async (req) => {
            publishCalls.push(req)
            await publishGate
            return create(PublishRepositorySinkResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: 'acct-a',
                state: RepositorySinkJobState.RUNNING,
                frozenSourceRevision: 2n,
                destinationAddress: req.destination?.address,
                destinationRendition: req.destination?.rendition,
              }),
            })
          },
          getRepositorySinkJob: (req) => {
            getJobCalls.push(req)
            return create(GetRepositorySinkJobResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: req.accountId,
                state: RepositorySinkJobState.SUCCEEDED,
                frozenSourceRevision: 2n,
                destinationAddress: entryAddr(),
                destinationRendition: create(RenditionDescriptorSchema, {
                  name: 'parquet',
                  mediaType: 'application/vnd.apache.parquet',
                }),
                destinationVersion: 3n,
                bytesCommitted: BigInt(PARQUET_BYTES.length),
              }),
            })
          },
        })
      },
      { [SAVE_AS_JOBS as symbol]: jobs },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()
    ;(document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(publishCalls).toHaveLength(1)
    const operationId = publishCalls[0]!.operationId

    wrapper.unmount()
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    try {
      releasePublish()
      await vi.advanceTimersByTimeAsync(0)
      const entry = jobs.find(operationId)!
      expect(entry.dialogOpen).toBe(false)
      expect(entry.summary?.phase).toBe('running')

      await vi.advanceTimersByTimeAsync(5000)
      expect(getJobCalls.map((r) => r.operationId)).toEqual([operationId])
      expect(entry.summary?.phase).toBe('succeeded')
      expect(entry.summary?.destinationVersion).toBe(3n)

      await vi.advanceTimersByTimeAsync(20000)
      expect(getJobCalls).toHaveLength(1)
    } finally {
      vi.useRealTimers()
    }

    const banner = mount(SaveAsJobBanner, {
      global: { plugins: [vuetifyForTests()], provide: { [SAVE_AS_JOBS as symbol]: jobs } },
      attachTo: document.body,
    })
    const shown = banner.get('[data-testid="save-as-job-banner"]')
    expect(shown.attributes('data-job-phase')).toBe('succeeded')
    expect(shown.text()).toContain(operationId)
    expect(shown.text()).toContain('v3')
    banner.unmount()
    jobs.dispose()
  })

  it('keeps a SUCCEEDED publish response that lands while the view is unmounting', async () => {
    const jobs = createSaveAsJobStore()
    const publishCalls: PublishRepositorySinkRequest[] = []
    const getJobCalls: GetRepositorySinkJobRequest[] = []
    let releasePublish = () => {}
    const publishGate = new Promise<void>((resolve) => {
      releasePublish = resolve
    })

    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () =>
            create(ListArchivesResponseSchema, {
              archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })],
            }),
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(2n, 2n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () => compatibleParquet(2n),
          publishRepositorySink: async (req) => {
            publishCalls.push(req)
            await publishGate
            return create(PublishRepositorySinkResponseSchema, {
              job: create(RepositorySinkJobSchema, {
                operationId: req.operationId,
                accountId: 'acct-a',
                state: RepositorySinkJobState.SUCCEEDED,
                frozenSourceRevision: 2n,
                destinationAddress: req.destination?.address,
                destinationRendition: req.destination?.rendition,
                destinationVersion: 4n,
                bytesCommitted: BigInt(PARQUET_BYTES.length),
              }),
            })
          },
          getRepositorySinkJob: (req) => {
            getJobCalls.push(req)
            return create(GetRepositorySinkJobResponseSchema)
          },
        })
      },
      { [SAVE_AS_JOBS as symbol]: jobs },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()
    ;(document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(publishCalls).toHaveLength(1)
    const operationId = publishCalls[0]!.operationId

    releasePublish()
    wrapper.unmount()
    await settle()
    const entry = jobs.find(operationId)!
    expect(entry.dialogOpen).toBe(false)
    expect(entry.error).toBeNull()
    expect(entry.summary?.phase).toBe('succeeded')
    expect(entry.summary?.destinationVersion).toBe(4n)
    expect(getJobCalls).toHaveLength(0)

    const banner = mount(SaveAsJobBanner, {
      global: { plugins: [vuetifyForTests()], provide: { [SAVE_AS_JOBS as symbol]: jobs } },
      attachTo: document.body,
    })
    const shown = banner.get('[data-testid="save-as-job-banner"]')
    expect(shown.attributes('data-job-phase')).toBe('succeeded')
    expect(shown.text()).toContain(operationId)
    expect(shown.text()).toContain('v4')
    banner.unmount()
    jobs.dispose()
  })

  it('disables Save-as actions when read-only or when session status settles late as failed', async () => {
    const readOnlySession = {
      status: async () =>
        create(ConsoleSessionStatusSchema, {
          authenticated: true,
          principal: 'auditor@example.com',
          accountIds: ['acct-a'],
          intakeWriters: [
            create(IntakeWriterScopeSchema, { accountId: 'acct-other', datasourceId: 'ds-other' }),
          ],
        }),
    }

    const { wrapper: roWrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(1n, 1n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
      },
      { [REPOSITORY_SESSION as symbol]: readOnlySession },
    )

    expect(roWrapper.get('[data-testid="save-as-readonly-notice"]').text()).toContain('auditor@example.com')
    expect(roWrapper.get('[data-testid="save-as-rendition-parsed"]').attributes('disabled')).toBeDefined()
    roWrapper.unmount()

    let failSession: (error: unknown) => void = () => {
      throw new Error('session status was never requested')
    }
    const lateSession = {
      status: () =>
        new Promise<never>((_, reject) => {
          failSession = reject
        }),
    }
    const publishes: PublishRepositorySinkRequest[] = []
    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () => create(ListArchivesResponseSchema, { archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })] }),
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(1n, 1n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () => compatibleParquet(1n),
          publishRepositorySink: (req) => {
            publishes.push(req)
            throw new ConnectError('publish must not be reached', Code.Internal)
          },
        })
      },
      { [REPOSITORY_SESSION as symbol]: lateSession },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()
    const submit = () => document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement
    expect(submit().disabled).toBe(false)

    failSession(new ConnectError('session store offline', Code.Unavailable))
    await settle()

    expect(document.body.querySelector('[data-testid="save-as-dialog-readonly-notice"]')!.textContent)
      .toContain('session store offline')
    expect(submit().disabled).toBe(true)
    submit().click()
    await settle()
    expect(publishes).toHaveLength(0)
    wrapper.unmount()
  })

  it('shows why the destination archive list is missing when listing archives is refused', async () => {
    let archiveListCalls = 0
    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () => {
            archiveListCalls += 1
            throw new ConnectError('archive listing is not granted', Code.PermissionDenied)
          },
          getEntryManifest: () => create(GetEntryManifestResponseSchema, metricsEntry(2n, 2n)),
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () => compatibleParquet(2n),
        })
      },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()

    expect(archiveListCalls).toBeGreaterThan(0)
    const failure = document.body.querySelector('[data-testid="save-as-archives-failure"]')
    expect(failure).not.toBeNull()
    expect(failure!.textContent).toContain('archive listing is not granted')
    expect(document.body.querySelector('[data-testid="save-as-archive-input"] input')).not.toBeNull()
    wrapper.unmount()
  })

  it.each([
    [Code.FailedPrecondition, 'Renderer capability is not supported'],
    [Code.FailedPrecondition, 'Retained schema is missing'],
    [Code.FailedPrecondition, 'Source media type does not match the renderer'],
    [Code.AlreadyExists, 'operation_id is bound to a different publication intent'],
  ])('shows rejection %s without a misleading reload action: %s', async (code, message) => {
    const { wrapper } = await mountArchiveBackedDocumentAtRevision(1n, {
      getEntryManifest: () => create(GetEntryManifestResponseSchema, { info: { currentVersion: 2n } }),
      publish: () => { throw new ConnectError(message, code) },
    })
    try {
      await wrapper.get('[data-testid="save-as-part-0"]').trigger('click')
      await settle()
      ;(document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
      await settle()
      const alert = document.body.querySelector('[data-testid="save-as-rpc-error"]')!
      expect(alert.textContent).toContain(`Save-as failed (${Code[code]})`)
      expect(alert.textContent).toContain(message)
      expect(alert.textContent).not.toContain('Version conflict')
      expect(document.body.querySelector('[data-testid="save-as-reload-source-btn"]')).toBeNull()
      expect(document.body.querySelector('[data-testid="save-as-retry-same-btn"]')).toBeNull()
    } finally { wrapper.unmount() }
  })

  it.each([false, true])('offers reload for a FailedPrecondition job only with conflict=%s', async (conflict) => {
    const { wrapper } = await mountArchiveBackedDocumentAtRevision(1n, {
      getEntryManifest: () => create(GetEntryManifestResponseSchema, { info: { currentVersion: 2n } }),
      publish: (request) => create(PublishRepositorySinkResponseSchema, {
        job: {
          accountId: 'acct-a', operationId: request.operationId, state: RepositorySinkJobState.FAILED,
          failure: { grpcCode: Code.FailedPrecondition, conflict, message: 'Structured server rejection' },
        },
      }),
    })
    try {
      await wrapper.get('[data-testid="save-as-part-0"]').trigger('click')
      await settle()
      ;(document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
      await settle()
      expect(document.body.querySelector('[data-testid="save-as-job-panel"]')!.textContent)
        .toContain('Structured server rejection')
      expect(document.body.querySelector('[data-testid="save-as-conflict-reload-btn"]') !== null).toBe(conflict)
    } finally { wrapper.unmount() }
  })

  it('surfaces version conflicts (Code.Aborted) and preconditions historical archive-backed revisions', async () => {
    let manifestCalls = 0
    const { wrapper } = await mountRepositoryView(
      RepositoryArchiveEntryView,
      { name: 'repository-archive-entry', query: { account: 'acct-a', archive: 'datasets', entry: 'e-metrics' } },
      (router: ConnectRouter) => {
        router.service(ArchiveService, {
          listArchives: () => create(ListArchivesResponseSchema, { archives: [create(ArchiveSchema, { accountId: 'acct-a', name: 'datasets' })] }),
          getEntryManifest: () => {
            manifestCalls += 1
            return create(GetEntryManifestResponseSchema, {
              info: create(EntryInfoSchema, { address: entryAddr(), currentVersion: BigInt(manifestCalls), title: 'Metrics' }),
              manifest: create(VersionManifestSchema, {
                address: entryAddr(),
                version: BigInt(manifestCalls),
                renditions: [
                  create(RenditionManifestEntrySchema, {
                    rendition: create(RenditionDescriptorSchema, { name: 'parsed', mediaType: 'application/x-protobuf' }),
                    state: RenditionState.PRESENT,
                    sizeBytes: BigInt(PROTO_BYTES.length),
                    sha256: PROTO_SHA,
                  }),
                ],
              }),
            })
          },
          listVersions: () => create(ListVersionsResponseSchema, { versions: [] }),
        })
        router.service(RepositorySinkService, {
          listRenditionProvenance: () => create(ListRenditionProvenanceResponseSchema),
          listSaveAsCapabilities: () => compatibleParquet(1n),
          publishRepositorySink: () => {
            throw new ConnectError('Expected destination version 1 does not match current version 2', Code.Aborted)
          },
        })
      },
    )

    await wrapper.get('[data-testid="save-as-rendition-parsed"]').trigger('click')
    await settle()
    ;(document.body.querySelector('[data-testid="save-as-submit-btn"]') as HTMLButtonElement).click()
    await settle()

    const conflictAlert = document.body.querySelector('[data-testid="save-as-rpc-error"]')!
    expect(conflictAlert.textContent).toContain('Version conflict')
    ;(document.body.querySelector('[data-testid="save-as-reload-source-btn"]') as HTMLButtonElement).click()
    await settle()
    expect(manifestCalls).toBe(2)
    expect(wrapper.get('[data-testid="version-chip"]').text()).toBe('version 2 (current)')
    wrapper.unmount()

    const entryLookups: bigint[] = []
    const { wrapper: histWrapper } = await mountArchiveBackedDocumentAtRevision(1n, {
      getEntryManifest: (version) => {
        entryLookups.push(version)
        return create(GetEntryManifestResponseSchema, metricsEntry(3n, 3n))
      },
      publish: () => create(PublishRepositorySinkResponseSchema),
    })
    await histWrapper.get('[data-testid="save-as-part-0"]').trigger('click')
    await settle()
    expect(entryLookups).toEqual([0n])
    const expected = document.body.querySelector('[data-testid="save-as-expected-version-input"] input') as HTMLInputElement
    expect(expected.value).toBe('3')
    histWrapper.unmount()

    const { wrapper: failWrapper } = await mountArchiveBackedDocumentAtRevision(1n, {
      getEntryManifest: () => { throw new ConnectError('archive store offline', Code.Unavailable) },
      publish: () => { throw new ConnectError('publish must not be reached', Code.Internal) },
    })
    await failWrapper.get('[data-testid="save-as-part-0"]').trigger('click')
    await settle()
    expect(failWrapper.get('[data-testid="save-as-destination-failure"]').text()).toContain('archive store offline')
    expect(document.body.querySelector('[data-testid="save-as-dialog"]')).toBeNull()
    failWrapper.unmount()
  })
})
