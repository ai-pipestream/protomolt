// @vitest-environment jsdom
import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { describe, expect, it } from 'vitest'
import { ArchiveSchema, VersioningPolicy } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import { ArchiveService, CreateArchiveResponseSchema, ListArchivesResponseSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import {
  CreateDriveResponseSchema,
  DriveProviderConfigSchema,
  DriveSchema,
  DriveService,
  DriveStatus,
  DriveType,
  GetDriveResponseSchema,
  ListDrivesResponseSchema,
  S3DriveConfigSchema,
} from '@/gen/ai/protomolt/proto/repo/v1/drive_pb'
import { ConceptRefSchema } from '@/gen/ai/protomolt/proto/types/v1/concepts_pb'
import {
  ConceptFilterEvidenceSchema,
  DocumentLookupSchema,
  MountedConceptSchemeSchema,
  UnresolvedConceptMappingSchema,
  DocumentService,
  DocumentSortField,
  DocumentSummarySchema,
  GetOperationOutcomeResponseSchema,
  ListDocumentsResponseSchema,
  NoRecordedOutcomeSchema,
  type GetOperationOutcomeRequest,
  type ListDocumentsRequest,
} from '@/gen/ai/protomolt/proto/repo/v2/document_service_pb'
import RepositoryAccountView from '@/views/repository/RepositoryAccountView.vue'
import { at, testAddress } from '@/repository/repositoryTestKit'
import { mountRepositoryView, settle } from '@/repository/repositoryViewKit'

function summary(docId: string, title?: string) {
  return create(DocumentSummarySchema, {
    address: testAddress({ docId }),
    revision: 2n,
    committedAt: at('2026-10-01T00:00:00Z'),
    lookup: create(DocumentLookupSchema, { title, datasourceId: 'ds-files' }),
  })
}

function drives() {
  return (router: Parameters<Parameters<typeof mountRepositoryView>[2]>[0]) =>
    router.service(DriveService, {
      listDrives(request) {
        return create(ListDrivesResponseSchema, {
          drives: [
            create(DriveSchema, {
              driveId: 'drv-1',
              name: 'intake',
              accountId: request.accountId,
              driveType: DriveType.INTAKE,
              status: DriveStatus.ACTIVE,
              provider: 's3',
              bucket: 'docs',
              prefix: 'acct-a',
            }),
          ],
        })
      },
    })
}

describe('RepositoryAccountView', () => {
  it('looks up a changed operation id and keeps it when the listing is applied', async () => {
    const seen: GetOperationOutcomeRequest[] = []
    const { wrapper, router } = await mountRepositoryView(
      RepositoryAccountView,
      '/repository/accounts/acct-a?operationId=op-1',
      (connect) => {
        drives()(connect)
        connect.service(DocumentService, {
          listDocuments() {
            return create(ListDocumentsResponseSchema, { documents: [summary('doc-1', 'Report')] })
          },
          getOperationOutcome(request) {
            seen.push(request)
            return create(GetOperationOutcomeResponseSchema, {
              state: { case: 'none', value: create(NoRecordedOutcomeSchema) },
            })
          },
        })
      },
    )
    expect(seen.map((request) => request.operationId)).toEqual(['op-1'])
    await router.push('/repository/accounts/acct-a?operationId=op-2')
    await settle()
    expect(seen.map((request) => request.operationId)).toEqual(['op-1', 'op-2'])
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query.operationId).toBe('op-2')
    expect(seen).toHaveLength(2)
    wrapper.unmount()
  })

  it('shows the drives and the first page of documents for the account', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          return create(ListDocumentsResponseSchema, { documents: [summary('doc-1', 'Report'), summary('doc-2')] })
        },
      })
    })
    expect(wrapper.get('[data-testid="drive-table"]').text()).toContain('INTAKE')
    expect(wrapper.get('[data-testid="drive-table"]').text()).toContain('docs/acct-a')
    const table = wrapper.get('[data-testid="document-table"]')
    expect(table.text()).toContain('Report')
    expect(wrapper.get('[data-testid="doc-row-doc-2"]').text()).toContain('(no title)')
    expect(seen[0]).toMatchObject({ accountId: 'acct-a', pageSize: 50, pageToken: '' })
    expect(seen[0].filter).toBeUndefined()
    wrapper.unmount()
  })

  it('sends the typed filter and sort, and pages forward and back with the issued tokens', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          const page = request.pageToken === '' ? 1 : Number(request.pageToken.slice(1))
          return create(ListDocumentsResponseSchema, {
            documents: [summary(`doc-p${page}`)],
            nextPageToken: page < 2 ? `p${page + 1}` : '',
          })
        },
      })
    })
    await wrapper.get('[data-testid="filter-panel"] button').trigger('click')
    await settle()
    await wrapper.get('[data-testid="filter-title"] input').setValue('Report')
    ;(wrapper.vm as unknown as { query: { sortField: DocumentSortField } }).query.sortField = DocumentSortField.TITLE
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    const filtered = seen[seen.length - 1]
    expect(filtered.filter?.title).toBe('Report')
    expect(filtered.filter?.author).toBeUndefined()
    expect(filtered.sort?.field).toBe(DocumentSortField.TITLE)

    await wrapper.get('[data-testid="page-next"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].pageToken).toBe('p2')
    expect(seen[seen.length - 1].filter?.title).toBe('Report')
    expect(wrapper.text()).toContain('doc-p2')
    expect(wrapper.get('[data-testid="page-next"]').attributes('disabled')).toBeDefined()
    await wrapper.get('[data-testid="page-previous"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].pageToken).toBe('')
    wrapper.unmount()
  })

  it('refuses a contradictory filter by name without calling the server', async () => {
    let calls = 0
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments() {
          calls++
          return create(ListDocumentsResponseSchema)
        },
      })
    })
    const before = calls
    const vm = wrapper.vm as unknown as { query: { filter: { metadata: { key: string; value: string }[] } } }
    vm.query.filter.metadata.push({ key: 'team', value: 'a' }, { key: 'team', value: 'b' })
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    expect(calls).toBe(before)
    expect(wrapper.get('[data-testid="input-error"]').text()).toContain('"team" is already required to equal "a"')
    wrapper.unmount()
  })

  it('shows each failing call with its code and message, independently', async () => {
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-b', (router) => {
      router.service(DriveService, {
        listDrives() {
          throw new ConnectError('account acct-b is not bound to this caller', Code.PermissionDenied)
        },
      })
      router.service(DocumentService, {
        listDocuments() {
          throw new ConnectError('catalog unavailable', Code.Unavailable)
        },
      })
      router.service(ArchiveService, {
        listArchives() {
          throw new ConnectError('archive store unreachable', Code.Unavailable)
        },
      })
    })
    const failures = wrapper.findAll('[data-testid="rpc-failure"]').map((f) => f.text())
    expect(failures).toEqual([
      expect.stringContaining('PERMISSION_DENIED'),
      expect.stringContaining('archive store unreachable'),
      expect.stringContaining('UNAVAILABLE'),
    ])
    expect(failures[0]).toContain('account acct-b is not bound to this caller')
    expect(wrapper.find('[data-testid="no-documents"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('aborts an in-flight listing when the screen unmounts', async () => {
    let serverSignal: AbortSignal | null = null
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(_request, context) {
          serverSignal = context.signal
          return new Promise(() => {})
        },
      })
    })
    expect(serverSignal!.aborted).toBe(false)
    wrapper.unmount()
    expect(serverSignal!.aborted).toBe(true)
  })

  it('opens a tombstoned row at its tombstone revision, which a current read refuses', async () => {
    const { wrapper, router } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments: () =>
          create(ListDocumentsResponseSchema, {
            documents: [
              create(DocumentSummarySchema, { address: testAddress({ docId: 'gone' }), revision: 4n, committedAt: at('2026-10-01T00:00:00Z'), tombstone: true }),
              summary('live'),
            ],
          }),
      })
    })
    await wrapper.get('[data-testid="doc-row-gone"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query).toMatchObject({ doc: 'gone', revision: '4' })
    await router.push('/repository/accounts/acct-a')
    await settle()
    await wrapper.get('[data-testid="doc-row-live"]').trigger('click')
    await settle()
    expect(router.currentRoute.value.query.revision).toBeUndefined()
    wrapper.unmount()
  })

  it('pages with the query the tokens were issued for, not with unsent form edits', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          return create(ListDocumentsResponseSchema, { documents: [summary('d')], nextPageToken: request.pageToken === '' ? 'p2' : '' })
        },
      })
    })
    const vm = wrapper.vm as unknown as { query: { includeTombstoned: boolean; filter: { text: { title: string } } } }
    vm.query.includeTombstoned = true
    vm.query.filter.text.title = 'unsent'
    await wrapper.get('[data-testid="page-next"]').trigger('click')
    await settle()
    const paged = seen[seen.length - 1]
    expect(paged.pageToken).toBe('p2')
    expect(paged.includeTombstoned).toBe(false)
    expect(paged.filter).toBeUndefined()
    await wrapper.get('[data-testid="page-previous"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].filter).toBeUndefined()
    wrapper.unmount()
  })

  it('clears Descending when the sort returns to call number order', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          return create(ListDocumentsResponseSchema)
        },
      })
    })
    const vm = wrapper.vm as unknown as { query: { sortField: DocumentSortField; descending: boolean } }
    vm.query.sortField = DocumentSortField.TITLE
    vm.query.descending = true
    await settle()
    vm.query.sortField = DocumentSortField.UNSPECIFIED
    await settle()
    expect(vm.query.descending).toBe(false)
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="input-error"]').exists()).toBe(false)
    expect(seen[seen.length - 1].sort).toBeUndefined()
    wrapper.unmount()
  })

  it('lists by SKOS concept with both expansion steps, shows the evidence and keeps the query in the route', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper, router } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          if (request.filter?.concept === undefined) {
            return create(ListDocumentsResponseSchema, { documents: [summary('d1')], nextPageToken: 'p2' })
          }
          return create(ListDocumentsResponseSchema, {
            documents: [summary('solar', 'Solar')],
            nextPageToken: request.pageToken === '' ? 'c2' : '',
            conceptEvidence: create(ConceptFilterEvidenceSchema, {
              expandedConcepts: 5,
              mountedSchemes: [create(MountedConceptSchemeSchema, { schemeId: 'topics', version: 'v9' })],
              unresolvedMappings: [
                create(UnresolvedConceptMappingSchema, {
                  from: create(ConceptRefSchema, { schemeId: 'topics', conceptId: 'energy' }),
                  relation: 'close_match',
                  target: create(ConceptRefSchema, { schemeId: 'agrovoc', conceptId: 'c_2599' }),
                  reason: 'scheme agrovoc is not mounted',
                }),
              ],
            }),
          })
        },
      })
    })
    // Page 2 of the unfiltered listing: a changed query must start over at page 1.
    await wrapper.get('[data-testid="page-next"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].pageToken).toBe('p2')

    await wrapper.get('[data-testid="concept-scheme"] input').setValue('topics')
    await wrapper.get('[data-testid="concept-id"] input').setValue('energy')
    await wrapper.get('[data-testid="concept-narrower"] input').setValue(true)
    await wrapper.get('[data-testid="concept-close-match"] input').setValue(true)
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    const listed = seen[seen.length - 1]
    expect(listed.pageToken).toBe('')
    expect(listed.filter?.concept?.concept).toMatchObject({ schemeId: 'topics', conceptId: 'energy' })
    expect(listed.filter?.concept?.expansion).toMatchObject({ narrower: true, closeMatch: true })
    expect(router.currentRoute.value.query).toEqual({ scheme: 'topics', concept: 'energy', narrower: '1', closeMatch: '1' })
    expect(wrapper.get('[data-testid="concept-evidence"]').text()).toContain('Matched against 5 concepts')
    expect(wrapper.get('[data-testid="evidence-scheme-topics"]').text()).toContain('v9')
    expect(wrapper.get('[data-testid="evidence-unresolved"]').text()).toContain('agrovoc/c_2599: scheme agrovoc is not mounted')

    await wrapper.get('[data-testid="page-next"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].pageToken).toBe('c2')
    expect(seen[seen.length - 1].filter?.concept?.expansion).toMatchObject({ narrower: true, closeMatch: true })

    // Unchecking a step and listing again goes back to page 1 with the new expansion.
    await wrapper.get('[data-testid="concept-close-match"] input').setValue(false)
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    expect(seen[seen.length - 1].pageToken).toBe('')
    expect(seen[seen.length - 1].filter?.concept?.expansion).toMatchObject({ narrower: true, closeMatch: false })
    expect(router.currentRoute.value.query).toEqual({ scheme: 'topics', concept: 'energy', narrower: '1' })

    // The back button restores the earlier query and lists it from page 1.
    router.back()
    await settle()
    expect(seen[seen.length - 1].filter?.concept?.expansion).toMatchObject({ narrower: true, closeMatch: true })
    expect(seen[seen.length - 1].pageToken).toBe('')
    const vm = wrapper.vm as unknown as { query: { filter: { concept: { closeMatch: boolean } } } }
    expect(vm.query.filter.concept.closeMatch).toBe(true)
    wrapper.unmount()
  })

  it('opens a shared link on its listing query', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(
      RepositoryAccountView,
      '/repository/accounts/acct-a?scheme=topics&concept=energy&f.datasourceId=ds-files&tombstoned=1&sort=title',
      (router) => {
        drives()(router)
        router.service(DocumentService, {
          listDocuments(request) {
            seen.push(request)
            return create(ListDocumentsResponseSchema)
          },
        })
      },
    )
    expect(seen).toHaveLength(1)
    expect(seen[0]).toMatchObject({ includeTombstoned: true, pageToken: '' })
    expect(seen[0].filter?.datasourceId).toBe('ds-files')
    expect(seen[0].filter?.concept?.concept).toMatchObject({ schemeId: 'topics', conceptId: 'energy' })
    expect(seen[0].filter?.concept?.expansion).toMatchObject({ narrower: false, closeMatch: false })
    expect(seen[0].sort?.field).toBe(DocumentSortField.TITLE)
    expect((wrapper.get('[data-testid="concept-scheme"] input').element as HTMLInputElement).value).toBe('topics')
    wrapper.unmount()
  })

  it('refuses a half-named concept and an unreadable link by name without calling the server', async () => {
    let calls = 0
    const { wrapper, router } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a?sort=size', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments() {
          calls++
          return create(ListDocumentsResponseSchema)
        },
      })
    })
    expect(calls).toBe(0)
    expect(wrapper.get('[data-testid="input-error"]').text()).toContain('Sort by: "size" is not committed_at or title')
    await wrapper.get('[data-testid="concept-scheme"] input').setValue('topics')
    await wrapper.get('[data-testid="apply-query"]').trigger('click')
    await settle()
    expect(calls).toBe(0)
    expect(wrapper.get('[data-testid="input-error"]').text()).toContain('Concept ID: is blank; a scheme alone names no concept')
    expect(router.currentRoute.value.query).toEqual({ sort: 'size' })
    wrapper.unmount()
  })

  it('populates scope quick-picks and toggles the inline SKOS concept picker', async () => {
    const seen: ListDocumentsRequest[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (router) => {
      drives()(router)
      router.service(DocumentService, {
        listDocuments(request) {
          seen.push(request)
          return create(ListDocumentsResponseSchema, {
            documents: [summary('doc-1', 'Doc 1')],
          })
        },
      })
    })
    await wrapper.get('[data-testid="quick-scope-intake"]').trigger('click')
    await settle()
    expect((wrapper.get('[data-testid="scope-graph-id"] input').element as HTMLInputElement).value).toBe('intake:acct-a')

    await wrapper.get('[data-testid="quick-scope-pair-intake:acct-a-ds-files"]').trigger('click')
    await settle()
    expect((wrapper.get('[data-testid="scope-node-id"] input').element as HTMLInputElement).value).toBe('ds-files')

    expect(wrapper.find('[data-testid="inline-concept-browser"]').exists()).toBe(false)
    await wrapper.get('[data-testid="toggle-inline-concept-browser"]').trigger('click')
    await settle()
    expect(wrapper.find('[data-testid="inline-concept-browser"]').exists()).toBe(true)
    wrapper.unmount()
  })

  it('provisions a drive, creates an archive, and shows active URL filter chips', async () => {
    let createdDriveName = ''
    let createdArchiveName = ''
    const { wrapper } = await mountRepositoryView(
      RepositoryAccountView,
      '/repository/accounts/acct-a?f.title=Report&sort=title',
      (r) => {
        r.service(DriveService, {
          listDrives(request) {
            return create(ListDrivesResponseSchema, {
              drives: [
                create(DriveSchema, {
                  driveId: 'drv-1',
                  name: 'intake',
                  accountId: request.accountId,
                  driveType: DriveType.INTAKE,
                  status: DriveStatus.ACTIVE,
                }),
                ...(createdDriveName
                  ? [
                      create(DriveSchema, {
                        driveId: 'drv-2',
                        name: createdDriveName,
                        accountId: request.accountId,
                        driveType: DriveType.INTAKE,
                        status: DriveStatus.ACTIVE,
                      }),
                    ]
                  : []),
              ],
            })
          },
          createDrive(request) {
            createdDriveName = request.name
            return create(CreateDriveResponseSchema, {
              drive: create(DriveSchema, {
                driveId: 'drv-2',
                name: request.name,
                accountId: request.accountId,
                driveType: request.driveType,
                status: DriveStatus.ACTIVE,
              }),
            })
          },
        })
        r.service(ArchiveService, {
          listArchives() {
            return create(ListArchivesResponseSchema, {
              archives: createdArchiveName
                ? [create(ArchiveSchema, { name: createdArchiveName, accountId: 'acct-a', driveName: 'intake' })]
                : [],
            })
          },
          createArchive(request) {
            createdArchiveName = request.archive?.name ?? ''
            return create(CreateArchiveResponseSchema, {
              archive: create(ArchiveSchema, {
                name: createdArchiveName,
                accountId: 'acct-a',
                driveName: request.archive?.driveName ?? 'intake',
                versioning: request.archive?.versioning ?? VersioningPolicy.RETAINED,
              }),
            })
          },
        })
        r.service(DocumentService, {
          listDocuments() {
            return create(ListDocumentsResponseSchema, { documents: [summary('doc-1', 'Report')] })
          },
        })
      },
    )

    expect(wrapper.find('[data-testid="account-active-filters"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="active-filter-title"]').text()).toContain('Report')
    expect(wrapper.get('[data-testid="active-filter-sort"]').text()).toContain('Title')

    await wrapper.get('[data-testid="toggle-create-drive"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="create-drive-name"] input').setValue('archive-store')
    await wrapper.get('[data-testid="create-drive-submit"]').trigger('click')
    await settle()
    expect(createdDriveName).toBe('archive-store')
    expect(wrapper.get('[data-testid="drive-table"]').text()).toContain('archive-store')

    await wrapper.get('[data-testid="toggle-create-archive"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="create-archive-name"] input').setValue('papers-2026')
    await wrapper.get('[data-testid="pick-archive-drive-intake"]').trigger('click')
    await settle()
    await wrapper.get('[data-testid="create-archive-submit"]').trigger('click')
    await settle()
    expect(createdArchiveName).toBe('papers-2026')
    expect(wrapper.get('[data-testid="archive-list"]').text()).toContain('papers-2026')
    wrapper.unmount()
  })

  it('inspects a drive via DriveService.GetDrive and displays its provider config, metadata, and archives (#696)', async () => {
    const inspectedNames: string[] = []
    const { wrapper } = await mountRepositoryView(RepositoryAccountView, '/repository/accounts/acct-a', (r) => {
      r.service(DriveService, {
        listDrives(request) {
          return create(ListDrivesResponseSchema, {
            drives: [
              create(DriveSchema, {
                driveId: 'drv-1',
                name: 'intake',
                accountId: request.accountId,
                driveType: DriveType.INTAKE,
                status: DriveStatus.ACTIVE,
                provider: 's3',
                bucket: 'corpus-bucket',
                prefix: 'acct-a',
              }),
            ],
          })
        },
        getDrive(request) {
          const name = request.coordinate.case === 'name' ? request.coordinate.value : 'intake'
          inspectedNames.push(name)
          return create(GetDriveResponseSchema, {
            drive: create(DriveSchema, {
              driveId: 'drv-1',
              name,
              accountId: request.accountId,
              driveType: DriveType.INTAKE,
              status: DriveStatus.ACTIVE,
              provider: 's3',
              bucket: 'corpus-bucket',
              prefix: 'acct-a',
              region: 'us-east-1',
              credentialsRef: 'vault:s3/intake',
              providerConfig: create(DriveProviderConfigSchema, {
                config: {
                  case: 's3',
                  value: create(S3DriveConfigSchema, {
                    endpointOverride: 'http://minio:9000',
                    forcePathStyle: true,
                  }),
                },
                options: { 'multipart.threshold': '16MB' },
              }),
              metadata: { retention: '7y' },
            }),
          })
        },
      })
      r.service(ArchiveService, {
        listArchives() {
          return create(ListArchivesResponseSchema, {
            archives: [create(ArchiveSchema, { name: 'contracts', accountId: 'acct-a', driveName: 'intake' })],
          })
        },
      })
      r.service(DocumentService, {
        listDocuments() {
          return create(ListDocumentsResponseSchema, { documents: [] })
        },
      })
    })

    await wrapper.get('[data-testid="inspect-drive-intake"]').trigger('click')
    await settle()
    expect(inspectedNames).toEqual(['intake'])
    expect(wrapper.find('[data-testid="drive-inspector-panel"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="drive-inspector-name"]').text()).toBe('intake')
    expect(wrapper.get('[data-testid="drive-inspector-provider-summary"]').text()).toContain('http://minio:9000')
    expect(wrapper.get('[data-testid="drive-inspector-metadata"]').text()).toContain('retention=7y')
    expect(wrapper.get('[data-testid="drive-inspector-archives"]').text()).toContain('contracts')
    wrapper.unmount()
  })
})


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
      listener: EventListenerOrEventListenerObject | null,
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
      expect(wrapper!.get('[data-testid="no-drives"]').exists()).toBe(true)
      expect(wrapper!.get('[data-testid="no-archives"]').exists()).toBe(true)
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
