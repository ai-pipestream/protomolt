// @vitest-environment jsdom
import { createHash } from 'node:crypto'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import SearchView from './SearchView.vue'
import * as searchApi from '../services/search'
import { installDomStubs, routerForTests, vuetifyForTests } from '../componentTestKit'

vi.mock('../services/search', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../services/search')>()
  return {
    ...actual,
    findSearchProfile: vi.fn(),
    listSubjects: vi.fn(),
    search: vi.fn(),
  }
})

const api = searchApi as unknown as {
  findSearchProfile: ReturnType<typeof vi.fn>
  listSubjects: ReturnType<typeof vi.fn>
  search: ReturnType<typeof vi.fn>
}

installDomStubs()

async function mountView() {
  const router = routerForTests()
  await router.push('/search')
  await router.isReady()
  const wrapper = mount(SearchView, {
    global: { plugins: [vuetifyForTests(), router] },
  })
  await flushPromises()
  return Object.assign(wrapper, { testRouter: router })
}

beforeEach(() => {
  vi.clearAllMocks()
})

describe('SearchView', () => {
  it('says how to connect a search node when no profile has the contract', async () => {
    api.findSearchProfile.mockResolvedValue(null)
    const wrapper = await mountView()
    expect(wrapper.text()).toContain('No registered service exposes the search contract')
    expect(wrapper.text()).toContain('Register a service')
  })

  it('loads subjects and renders hits with their typed stored fields', async () => {
    api.findSearchProfile.mockResolvedValue('westcoast-node')
    api.listSubjects.mockResolvedValue([
      { subject: 'people', textFields: ['name'], hasVectorLane: false },
    ])
    api.search.mockResolvedValue([
      {
        docId: 'person-7',
        score: 1.25,
        stored: { name: { stringValue: 'Ada Lovelace' }, age: { int64Value: '36' } },
      },
    ])
    const wrapper = await mountView()
    expect(wrapper.text()).toContain('via westcoast-node')
    expect(wrapper.text()).toContain('no vector lane')

    const query = wrapper.findAll('input').find((i) =>
      i.attributes('type') !== 'number' && (i.element as HTMLInputElement).value === '')
    await query!.setValue('ada')
    await wrapper.findAll('button').find((b) => b.text() === 'Search')!.trigger('click')
    await flushPromises()

    expect(api.search).toHaveBeenCalledWith('westcoast-node', expect.objectContaining({
      mappingSubject: 'people', query: 'ada', lane: 'SEARCH_LANE_LEXICAL',
    }))
    const text = wrapper.text()
    expect(text).toContain('person-7')
    expect(text).toContain('Ada Lovelace')
    expect(text).toContain('36')
    expect(text).toContain('score 1.2500')
  })

  it('states an empty result instead of showing nothing', async () => {
    api.findSearchProfile.mockResolvedValue('node')
    api.listSubjects.mockResolvedValue([{ subject: 'people' }])
    api.search.mockResolvedValue([])
    const wrapper = await mountView()
    const query = wrapper.findAll('input').find((i) =>
      i.attributes('type') !== 'number' && (i.element as HTMLInputElement).value === '')
    await query!.setValue('nobody')
    await wrapper.findAll('button').find((b) => b.text() === 'Search')!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('Nothing matched')
  })

  it('renders chunk retrieval evidence, multi-byte inline <mark> highlight, scores, and deep-links to bound revision', async () => {
    const bodyText = 'Header Cafe\u0301 🧪 prefix :: matched 👨‍👩‍👧‍👦 evidence :: suffix'
    const bodyUtf8 = Buffer.from(bodyText, 'utf8')
    const bodySha = createHash('sha256').update(bodyUtf8).digest('hex')
    const matchStr = 'matched 👨‍👩‍👧‍👦 evidence'
    const startByte = Buffer.from('Header Cafe\u0301 🧪 prefix :: ', 'utf8').length
    const endByte = startByte + Buffer.from(matchStr, 'utf8').length

    api.findSearchProfile.mockResolvedValue('search-node')
    api.listSubjects.mockResolvedValue([
      { subject: 'docs', textFields: ['body'], hasVectorLane: true },
    ])
    api.search.mockResolvedValue([
      {
        docId: 'doc-42',
        chunkId: 'doc-42#abcdef012345#1',
        score: 0.9123,
        engineScore: 0.745,
        rerankScore: 0.9123,
        stored: { body: { stringValue: bodyText } },
        chunkEvidence: {
          startOffset: startByte,
          endOffset: endByte,
          offsetUnit: 'OFFSET_UNIT_UTF8_BYTE',
          sourceField: 'body',
          sourceFieldPath: 'search_metadata.body',
          sourceTextBinding: { resolvedTextSha256: bodySha, utf8Length: bodyUtf8.length },
          lineage: { producerId: 'sentence-v2', producerVersion: '1' },
          sourceUri: 's3://bucket/doc-42.md',
          revision: '5',
          schemaVersion: 'fedcba9876543210'.repeat(4),
          segmentationId: 'seg-main',
          address: {
            accountId: 'acct-a',
            graphId: 'intake:acct-a',
            graphAddressId: 'ds-docs',
            docId: 'doc-42',
          },
        },
      },
    ])

    const wrapper = await mountView()
    const query = wrapper.findAll('input').find((i) =>
      i.attributes('type') !== 'number' && (i.element as HTMLInputElement).value === '')
    await query!.setValue('evidence')
    await wrapper.findAll('button').find((b) => b.text() === 'Search')!.trigger('click')
    await flushPromises()

    expect(wrapper.find('[data-testid="hit-engine-score"]').text()).toBe('engine 0.7450')
    expect(wrapper.find('[data-testid="hit-rerank-score"]').text()).toBe('rerank 0.9123')
    expect(wrapper.find('[data-testid="hit-score"]').text()).toBe('score 0.9123')
    expect(wrapper.find('[data-testid="hit-chunk-evidence"]').text()).toContain('UTF-8 bytes')
    expect(wrapper.find('[data-testid="hit-chunk-evidence"]').text()).toContain('rev 5')
    expect(wrapper.find('[data-testid="hit-chunk-evidence"]').text()).toContain('sentence-v2@1')
    expect(wrapper.find('[data-testid="search-hit-mark"]').text()).toBe(matchStr)

    const link = wrapper.find('[data-testid="open-highlighted-document"]')
    const href = link.attributes('href') ?? ''
    expect(href).toContain('/repository/document?')
    const resolved = wrapper.testRouter.resolve(href)
    expect(resolved.name).toBe('repository-document')
    expect(resolved.query).toMatchObject({
      account: 'acct-a',
      graph: 'intake:acct-a',
      node: 'ds-docs',
      doc: 'doc-42',
      revision: '5',
      hlStart: String(startByte),
      hlEnd: String(endByte),
      hlUnit: 'OFFSET_UNIT_UTF8_BYTE',
      hlSha256: bodySha,
      hlUtf8Len: String(bodyUtf8.length),
      hlRevision: '5',
      hlPath: 'search_metadata.body',
      hlSegmentation: 'seg-main',
      hlChunk: 'doc-42#abcdef012345#1',
    })
  })

  it('shows a warning instead of a highlighted preview when chunk evidence has no source-text binding', async () => {
    const bodyText = 'unbound body text with a span'
    api.findSearchProfile.mockResolvedValue('search-node')
    api.listSubjects.mockResolvedValue([{ subject: 'docs', textFields: ['body'], hasVectorLane: false }])
    api.search.mockResolvedValue([
      {
        docId: 'doc-7',
        chunkId: 'doc-7#abcdef012345#0',
        score: 0.5,
        stored: { body: { stringValue: bodyText } },
        chunkEvidence: {
          startOffset: 0,
          endOffset: 7,
          offsetUnit: 'OFFSET_UNIT_UTF8_BYTE',
          sourceField: 'body',
          revision: '2',
        },
      },
    ])

    const wrapper = await mountView()
    const query = wrapper.findAll('input').find((i) =>
      i.attributes('type') !== 'number' && (i.element as HTMLInputElement).value === '')
    await query!.setValue('span')
    await wrapper.findAll('button').find((b) => b.text() === 'Search')!.trigger('click')
    await flushPromises()

    expect(wrapper.find('[data-testid="search-hit-mark"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="search-hit-span-warning"]').text()).toContain('No SourceTextBinding')
  })

  it('shows no inline preview but keeps the highlight link for a Lucene chunk hit that stores only chunk_text', async () => {
    const bodyText = 'lucene body text with the chunk inside'
    const bodyUtf8 = Buffer.from(bodyText, 'utf8')
    const bodySha = createHash('sha256').update(bodyUtf8).digest('hex')
    api.findSearchProfile.mockResolvedValue('search-node')
    api.listSubjects.mockResolvedValue([{ subject: 'docs', textFields: ['body'], hasVectorLane: true }])
    api.search.mockResolvedValue([
      {
        docId: 'doc-9',
        chunkId: 'doc-9#abcdef012345#0',
        score: 0.7,
        stored: { chunk_text: { stringValue: 'the chunk' } },
        chunkEvidence: {
          startOffset: 21,
          endOffset: 30,
          offsetUnit: 'OFFSET_UNIT_UTF16_CODE_UNIT',
          sourceField: 'body',
          sourceFieldPath: 'search_metadata.body',
          sourceTextBinding: { resolvedTextSha256: bodySha, utf8Length: bodyUtf8.length },
          revision: '3',
          address: { accountId: 'acct-a', graphId: 'intake:acct-a', graphAddressId: 'ds-docs', docId: 'doc-9' },
        },
      },
    ])

    const wrapper = await mountView()
    const query = wrapper.findAll('input').find((i) =>
      i.attributes('type') !== 'number' && (i.element as HTMLInputElement).value === '')
    await query!.setValue('chunk')
    await wrapper.findAll('button').find((b) => b.text() === 'Search')!.trigger('click')
    await flushPromises()

    expect(wrapper.find('[data-testid="search-hit-mark"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="search-hit-span-warning"]').exists()).toBe(false)
    const href = wrapper.get('[data-testid="open-highlighted-document"]').attributes('href') ?? ''
    expect(wrapper.testRouter.resolve(href).query).toMatchObject({
      doc: 'doc-9',
      hlStart: '21',
      hlEnd: '30',
      hlSha256: bodySha,
      hlRevision: '3',
    })
  })
})
