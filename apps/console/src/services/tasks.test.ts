import { beforeEach, describe, expect, it, vi } from 'vitest'
import { TaskApi, TaskApiError, frameText } from './tasks'

type FetchLike = (input: string, init?: RequestInit) => Promise<Response>

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

describe('TaskApi', () => {
  let fetchMock: ReturnType<typeof vi.fn<FetchLike>>
  let api: TaskApi

  beforeEach(() => {
    fetchMock = vi.fn<FetchLike>()
    api = new TaskApi('/api/tasks', '/api/task-session', fetchMock)
  })

  it('treats an unauthenticated session status as data, not an exception', async () => {
    fetchMock.mockResolvedValue(json({ authenticated: false, loginRequired: true }, 401))
    await expect(api.sessionStatus()).resolves.toEqual({
      authenticated: false,
      loginRequired: true,
    })
    expect(fetchMock).toHaveBeenCalledWith('/api/task-session', {
      method: 'GET',
      credentials: 'same-origin',
    })
  })

  it('logs in through a same-origin cookie flow without retaining the token', async () => {
    fetchMock.mockResolvedValue(json({ authenticated: true, loginRequired: true }))
    await api.login('browser-secret')
    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/task-session')
    expect(fetchMock.mock.calls[0]?.[1]).toMatchObject({
      method: 'POST',
      credentials: 'same-origin',
      body: JSON.stringify({ token: 'browser-secret' }),
    })
  })

  it('builds a cursor-resumable long poll', async () => {
    fetchMock.mockResolvedValue(json({ events: [], cursor: 71, truncated: false }))
    const controller = new AbortController()
    await api.watchEvents(71, 'task/id', 12_000, 32, controller.signal)
    const [path, init] = fetchMock.mock.calls[0] ?? []
    expect(path).toContain('/api/tasks/events?')
    const url = new URL(path as string, 'http://example.test')
    expect(url.searchParams.get('after')).toBe('71')
    expect(url.searchParams.get('taskId')).toBe('task/id')
    expect(url.searchParams.get('timeoutMs')).toBe('12000')
    expect(url.searchParams.get('maxEvents')).toBe('32')
    expect(init).toMatchObject({ credentials: 'same-origin', signal: controller.signal })
  })

  it('sends only the structured task-message fields', async () => {
    fetchMock.mockResolvedValue(json({ message: { messageId: 'm1' } }, 201))
    await api.sendMessage('t1', 'kimi-worker', 'guidance', 'run the focused test', 'm0')
    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/tasks/t1/messages')
    expect(JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))).toEqual({
      recipient: 'kimi-worker',
      kind: 'guidance',
      text: 'run the focused test',
      replyTo: 'm0',
    })
  })

  it('binds review decisions to the candidate attempt and revision the reviewer saw', async () => {
    fetchMock.mockResolvedValue(json({ decision: 'accept', phase: 'accepted' }))

    await api.reviewAccept('t1', 4, 7, 'done to my satisfaction')

    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/tasks/t1/review')
    expect(JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))).toEqual({
      decision: 'accept',
      attempt: 4,
      revision: 7,
      verdict: 'done to my satisfaction',
    })
  })

  it('binds revision requests to the candidate attempt and revision the reviewer saw', async () => {
    fetchMock.mockResolvedValue(json({ decision: 'revise', phase: 'working' }))

    await api.reviewRevise('t1', 4, 7, 'lint still complains', ['lint-clean'])

    expect(JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))).toEqual({
      decision: 'revise',
      attempt: 4,
      revision: 7,
      feedback: 'lint still complains',
      failedChecks: ['lint-clean'],
    })
  })

  it('retries the exact failed review invocation with a stable retry key', async () => {
    fetchMock.mockResolvedValue(json({
      request: {
        taskId: 't1', attempt: 4, revision: 7,
        expectedInvocationId: '11111111-1111-4111-8111-111111111111',
        retryId: '22222222-2222-4222-8222-222222222222',
      },
      identity: {
        taskId: 't1', attempt: 4, revision: 7,
        invocationId: '33333333-3333-4333-8333-333333333333',
      },
    }))

    await api.retryReview('t1', 4, 7,
      '11111111-1111-4111-8111-111111111111',
      '22222222-2222-4222-8222-222222222222')

    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/tasks/t1/review-retry')
    expect(fetchMock.mock.calls[0]?.[1]).toMatchObject({
      method: 'POST', credentials: 'same-origin',
      body: JSON.stringify({
        attempt: 4, revision: 7,
        expectedInvocationId: '11111111-1111-4111-8111-111111111111',
        retryId: '22222222-2222-4222-8222-222222222222',
      }),
    })
  })

  it('surfaces bounded server errors with their status', async () => {
    fetchMock.mockResolvedValue(json({ error: 'authentication required' }, 401))
    const failure = await api.listTasks().catch((error) => error)
    expect(failure).toBeInstanceOf(TaskApiError)
    expect(failure).toMatchObject({ status: 401, message: 'authentication required' })
  })
})

import { latestCheckpoint, latestCandidate, taskRecovery, type TaskSummary } from './tasks'

describe('coordination recovery', () => {
  const task: TaskSummary = { taskId: 'task', phase: 'leased', attempt: 2,
    workerId: 'worker-a', objective: 'Report', candidateRevision: 0,
    lastProgressSeq: 0, lastCheckpointSeq: 0, lastCursor: 5 }

  it('distinguishes running, failed and deferred review without offering a new task attempt', () => {
    const candidate = { ...task, phase: 'candidate' }
    expect(taskRecovery({ ...candidate, review: { status: 'running' } }).reason).toContain('is running')
    const failed = taskRecovery({ ...candidate, review: { status: 'failed', failureCode: 'deadline' } })
    expect(failed.reason).toContain('deadline')
    expect(failed.retry).toBe(false)
    expect(failed.action).toContain('manual decision')
    expect(taskRecovery({ ...candidate, review: { status: 'deferred' } }).reason).toContain('manual decision')
    expect(taskRecovery(candidate).reason).toContain('waiting for review')
  })

  it('renders review infrastructure failures separately from candidate rejection', () => {
    const event = { cursor: 8, taskId: 'task', workerId: 'worker-a', lane: 'LANE_COORDINATOR',
      entry: { coordinatorFrame: { reviewFailed: { code: 'REVIEW_FAILURE_CODE_INTERRUPTED' } } } }
    expect(frameText(event)).toBe('Review was interrupted by coordinator recovery')
    expect(frameText({ ...event, entry: { coordinatorFrame: { reviewStarted: {} } } }))
      .toBe('Independent review started')
    expect(frameText({ ...event, entry: { coordinatorFrame: { reviewDeferred: {} } } }))
      .toContain('manual decision')
  })

  it('names the actor and a next action when accepted work has no candidate', () => {
    expect(taskRecovery(task)).toMatchObject({ actor: 'worker-a', retry: false, cancel: true })
    expect(taskRecovery(task).reason).toContain('has not submitted')
    expect(taskRecovery(task).action).toContain('Send guidance')
  })

  it('offers a new attempt only for recoverable terminal states', () => {
    for (const phase of ['rejected', 'blocked', 'failed', 'cancelled']) {
      expect(taskRecovery({ ...task, phase })).toMatchObject({ actor: 'Coordinator', retry: true, cancel: false })
    }
    const expired = taskRecovery({ ...task, phase: 'expired' })
    expect(expired).toMatchObject({ actor: 'Coordinator', retry: true, cancel: true })
    expect(expired.action).toContain('automatic re-offer')
    expect(expired.action).toContain('an eligible worker can resume from a saved checkpoint')
    expect(expired.action).toContain('within the time and attempt limits')
    expect(expired.action).toContain('Cancel to prevent automatic recovery')
    expect(taskRecovery({ ...task, phase: 'accepted' })).toMatchObject({ retry: false, cancel: false })
    expect(taskRecovery({ ...task, phase: 'accepted' }).action).toContain('new task')
  })

  it('retains a checkpoint attempt identity and drops the old candidate on reoffer', () => {
    const events = [
      { cursor: 1, taskId: 'task', workerId: 'worker-a', lane: 'LANE_WORKER', entry: {
        workerFrame: { checkpoint: { attempt: 1, checkpointSeq: 2, resumeToken: 'saved' } },
      } },
      { cursor: 2, taskId: 'task', workerId: 'worker-a', lane: 'LANE_WORKER', entry: {
        workerFrame: { completion: { attempt: 1, revision: 1, result: { headline: 'old' } } },
      } },
    ]
    expect(latestCheckpoint(events)).toEqual({ attempt: 1, checkpointSeq: 2, resumeToken: 'saved' })
    expect(latestCandidate(events)?.result).toEqual({ headline: 'old' })
    expect(latestCandidate([...events, { cursor: 3, taskId: 'task', workerId: 'worker-a',
      lane: 'LANE_COORDINATOR', entry: { coordinatorFrame: { offer: { attempt: 2 } } } }])).toBeNull()
  })
})
