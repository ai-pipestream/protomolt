// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import SubjectsView from './SubjectsView.vue'
import { registryApi } from '../services/api'
import { installDomStubs, routerForTests, vuetifyForTests } from '../componentTestKit'

vi.mock('../services/api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../services/api')>()
  return {
    ...actual,
    registryApi: {
      health: vi.fn(),
      globalConfig: vi.fn(),
      listSubjects: vi.fn(),
      listVersions: vi.fn(),
      documentationScore: vi.fn(),
    },
  }
})

const api = registryApi as unknown as {
  health: ReturnType<typeof vi.fn>
  globalConfig: ReturnType<typeof vi.fn>
  listSubjects: ReturnType<typeof vi.fn>
  listVersions: ReturnType<typeof vi.fn>
  documentationScore: ReturnType<typeof vi.fn>
}

installDomStubs()

async function mountView() {
  const router = routerForTests()
  await router.push('/schema-registry')
  await router.isReady()
  const wrapper = mount(SubjectsView, {
    global: { plugins: [vuetifyForTests(), router] },
  })
  await flushPromises()
  return wrapper
}

beforeEach(() => {
  vi.clearAllMocks()
  api.documentationScore.mockResolvedValue(undefined)
  api.health.mockResolvedValue(true)
  api.globalConfig.mockResolvedValue('BACKWARD')
})

describe('SubjectsView', () => {
  it('lists subjects with version counts and latest version', async () => {
    api.listSubjects.mockResolvedValue(['example/person.proto', 'orders/order.proto'])
    api.listVersions.mockImplementation(async (subject: string) =>
      subject === 'example/person.proto' ? [1, 2, 3] : [1],
    )

    const wrapper = await mountView()

    expect(wrapper.text()).toContain('example/person.proto')
    expect(wrapper.text()).toContain('orders/order.proto')
    const rows = wrapper.findAll('tbody tr')
    expect(rows).toHaveLength(2)
    expect(rows[0].text()).toContain('3') // version count
    expect(rows[0].text()).toContain('v3') // latest
    // Subject links carry the percent-encoded subject as a single segment.
    const link = rows[0].find('a')
    expect(link.attributes('href')).toContain('/schema-registry/subjects/example%2Fperson.proto')
  })

  it('shows the latest breakdown per row and retries unavailable scores without opening the subject', async () => {
    api.listSubjects.mockResolvedValue(['a', 'b', 'c'])
    api.listVersions.mockResolvedValue([1, 2])
    api.documentationScore.mockResolvedValueOnce({
      total: 47, coveragePoints: 17, metadataPoints: 20, reusePoints: 10,
    }).mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error('Failed to read score'))
    const wrapper = await mountView()
    const rows = wrapper.findAll('tbody tr')
    expect(api.documentationScore).toHaveBeenCalledWith('a', 2, expect.any(AbortSignal))
    expect(rows[0].text()).toContain('47/100')
    expect(rows[0].text()).toContain('Coverage 17/60 · Metadata 20/30 · Reuse 10/10')
    expect(rows[1].text()).toContain('No score recorded')
    expect(rows[2].text()).toContain('Score unavailable')
    api.documentationScore.mockResolvedValueOnce({
      total: 0, coveragePoints: 0, metadataPoints: 0, reusePoints: 0,
    })
    await rows[2].get('button').trigger('click')
    await flushPromises()
    expect(rows[2].text()).toContain('0/100')
    expect(rows[2].text()).not.toContain('Score unavailable')
    expect(wrapper.vm.$route.path).toBe('/schema-registry')
    wrapper.unmount()
  })

  it('retries only the failed version lookup and then reads the confirmed score', async () => {
    api.listSubjects.mockResolvedValue(['slow', 'healthy', 'empty'])
    api.listVersions.mockRejectedValueOnce(new Error('Service unavailable'))
      .mockResolvedValueOnce([1]).mockResolvedValueOnce([]).mockResolvedValueOnce([2, 4])
    const wrapper = await mountView()
    const rows = wrapper.findAll('tbody tr')
    expect(rows[0].text()).toContain('Versions unavailable')
    expect(rows[0].find('.v-skeleton-loader').exists()).toBe(false)
    expect(rows[1].text()).toContain('v1')
    expect(rows[2].text()).toContain('No versions')
    expect(api.documentationScore).toHaveBeenCalledTimes(1)
    expect(api.documentationScore).toHaveBeenCalledWith('healthy', 1, expect.any(AbortSignal))
    await rows[0].get('button').trigger('click')
    await flushPromises()
    expect(rows[0].text()).toContain('v4')
    expect(rows[0].text()).not.toContain('Versions unavailable')
    expect(api.documentationScore).toHaveBeenLastCalledWith('slow', 4, expect.any(AbortSignal))
    expect(api.listVersions).toHaveBeenCalledTimes(4)
    expect(wrapper.vm.$route.path).toBe('/schema-registry')
    wrapper.unmount()
  })

  it('queues manual retries behind active reads and gives them the next free slot', async () => {
    api.listSubjects.mockResolvedValue(Array.from({ length: 10 }, (_, i) => 'subject-' + i))
    api.listVersions.mockRejectedValueOnce(new Error('Unavailable')).mockResolvedValue([1])
    let release!: () => void
    let finish!: () => void
    api.documentationScore.mockReturnValueOnce(new Promise<void>((resolve) => { release = resolve }))
      .mockReturnValue(new Promise<void>((resolve) => { finish = resolve }))
    const wrapper = await mountView()
    expect(api.documentationScore).toHaveBeenCalledTimes(8)
    await wrapper.get('tbody tr button').trigger('click')
    await flushPromises()
    expect(api.listVersions).toHaveBeenCalledTimes(9)
    expect(api.documentationScore).toHaveBeenCalledTimes(8)
    release()
    await flushPromises()
    expect(api.documentationScore).toHaveBeenCalledTimes(9)
    expect(api.documentationScore).toHaveBeenLastCalledWith('subject-0', 1, expect.any(AbortSignal))
    finish()
    await flushPromises()
    expect(api.documentationScore).toHaveBeenCalledTimes(10)
    expect(api.documentationScore).toHaveBeenLastCalledWith('subject-9', 1, expect.any(AbortSignal))
    wrapper.unmount()
  })

  it('bounds in-flight reads and keeps completed scores across filters until reload', async () => {
    api.listSubjects.mockResolvedValue(Array.from({ length: 12 }, (_, i) => 'subject-' + i))
    api.listVersions.mockResolvedValue([1])
    let release!: () => void
    const gate = new Promise<void>((resolve) => { release = resolve })
    api.documentationScore.mockReturnValue(gate)
    const wrapper = await mountView()
    expect(api.documentationScore).toHaveBeenCalledTimes(8)
    expect(api.listVersions).toHaveBeenCalledTimes(8)
    release()
    await flushPromises()
    expect(api.documentationScore).toHaveBeenCalledTimes(12)
    const search = wrapper.get('input[type="text"]')
    await search.setValue('nothing')
    await search.setValue('')
    await flushPromises()
    expect(wrapper.findAll('tbody tr')).toHaveLength(12)
    expect(api.documentationScore).toHaveBeenCalledTimes(12)
    await wrapper.get('button[aria-label="Reload subjects"]').trigger('click')
    await flushPromises()
    expect(api.documentationScore).toHaveBeenCalledTimes(24)
    wrapper.unmount()
  })

  it('shows the registry health and global mode in the header', async () => {
    api.listSubjects.mockResolvedValue([])
    const wrapper = await mountView()
    expect(wrapper.text()).toContain('Registry up')
    expect(wrapper.text()).toContain('BACKWARD')
  })

  it('filters subjects by search text', async () => {
    api.listSubjects.mockResolvedValue(['example/person.proto', 'orders/order.proto'])
    api.listVersions.mockResolvedValue([1])
    const wrapper = await mountView()

    const search = wrapper.find('input[type="text"]')
    await search.setValue('orders')
    await flushPromises()

    expect(wrapper.text()).toContain('orders/order.proto')
    expect(wrapper.text()).not.toContain('example/person.proto')
  })

  it('shows a no-match empty state with a clear action', async () => {
    api.listSubjects.mockResolvedValue(['example/person.proto'])
    api.listVersions.mockResolvedValue([1])
    const wrapper = await mountView()

    await wrapper.find('input[type="text"]').setValue('zzz-no-such-subject')
    await flushPromises()

    expect(wrapper.text()).toContain('No subjects match')
    expect(wrapper.text()).toContain('Clear search')
  })

  it('shows an empty-registry state when there are no subjects', async () => {
    api.listSubjects.mockResolvedValue([])
    const wrapper = await mountView()
    expect(wrapper.text()).toContain('No subjects yet')
  })

  it('renders the error envelope message when the listing fails', async () => {
    api.listSubjects.mockRejectedValue(
      Object.assign(new Error('Error in the backend datastore: boom'), { errorCode: 50001 }),
    )
    const wrapper = await mountView()
    expect(wrapper.text()).toContain('Could not load subjects')
    expect(wrapper.text()).toContain('Error in the backend datastore: boom')
    expect(wrapper.text()).toContain('Retry')
  })
})
