<template>
  <div class="task-console py-4">
    <v-card v-if="initializing" class="mx-auto pa-8" max-width="520" rounded="lg">
      <v-progress-linear indeterminate color="primary" />
      <div class="text-medium-emphasis mt-4">Connecting to the coordinator…</div>
    </v-card>

    <v-card v-else-if="!authenticated" class="mx-auto pa-8" max-width="520" rounded="lg">
      <v-icon icon="mdi-account-network" color="primary" size="44" />
      <h1 class="text-h4 mt-4">Agent task console</h1>
      <p class="text-medium-emphasis mt-2 mb-6">
        Sign in to inspect durable work, follow worker updates, and guide active tasks.
      </p>
      <v-form @submit.prevent="login">
        <v-text-field
          v-model="loginToken"
          label="Task console token"
          type="password"
          autocomplete="current-password"
          :error-messages="loginError"
          autofocus
        />
        <v-btn type="submit" color="primary" block :loading="loggingIn">Connect</v-btn>
      </v-form>
    </v-card>

    <template v-else>
      <div class="d-flex flex-wrap align-center ga-3 mb-5">
        <div>
          <div class="text-overline text-primary">Coordinator workspace</div>
          <h1 class="text-h4">Agent tasks</h1>
          <div class="text-medium-emphasis">
            Durable task context and structured updates from every connected worker.
          </div>
        </div>
        <v-spacer />
        <v-btn variant="tonal" prepend-icon="mdi-creation" class="mr-1"
               :disabled="!principal" @click="authoringOpen = true">Author a workflow</v-btn>
        <v-btn color="primary" prepend-icon="mdi-briefcase-plus-outline" class="mr-1"
               :disabled="!workers.length" @click="newOffer">Offer a task</v-btn>
        <v-btn icon="mdi-refresh" variant="text" aria-label="Refresh tasks" @click="refresh" />
        <v-btn prepend-icon="mdi-logout" variant="outlined" @click="logout">Sign out</v-btn>
      </div>

      <v-dialog v-model="authoringOpen" max-width="640">
        <v-card rounded="lg">
          <v-card-title>Start workflow authoring</v-card-title>
          <WorkflowAuthoringPanel v-if="authoringOpen && principal" :key="principal"
                                  :workers="workers" :principal="principal"
                                  @started="onAuthoringStarted" />
          <v-card-actions><v-spacer /><v-btn variant="text" @click="authoringOpen = false">Close</v-btn></v-card-actions>
        </v-card>
      </v-dialog>

      <TaskOfferDialog
        v-model="offerOpen"
        :workers="workers"
        :seed="offerSeed"
        @offered="onTaskOffered"
      />

      <v-alert v-if="error" type="error" variant="tonal" closable class="mb-4" @click:close="error = ''">
        {{ error }}
      </v-alert>

      <TaskWorkerStrip :workers="workers" />

      <v-row>
        <v-col cols="12" md="4">
          <v-card rounded="lg" height="100%">
            <v-card-title class="d-flex align-center">
              Tasks
              <v-chip size="small" class="ml-2">{{ tasks.length }}</v-chip>
            </v-card-title>
            <v-divider />
            <v-list lines="three" class="task-list">
              <v-list-item
                v-for="task in tasks"
                :key="task.taskId"
                :active="selected?.taskId === task.taskId"
                color="primary"
                @click="selectTask(task)"
              >
                <template #prepend>
                  <v-avatar :color="phaseColor(task.phase)" size="32">
                    <v-icon :icon="phaseIcon(task.phase)" size="18" />
                  </v-avatar>
                </template>
                <v-list-item-title>{{ task.objective || task.taskId }}</v-list-item-title>
                <v-list-item-subtitle>
                  {{ task.workerId || 'unassigned' }} · {{ task.phase }} · attempt {{ task.attempt }}
                </v-list-item-subtitle>
                <v-list-item-subtitle class="text-mono">{{ shortId(task.taskId) }}</v-list-item-subtitle>
              </v-list-item>
              <v-list-item v-if="tasks.length === 0" title="No durable tasks yet" subtitle="New offers will appear here." />
            </v-list>
          </v-card>
        </v-col>

        <v-col cols="12" md="8">
          <v-card v-if="!selected" rounded="lg" class="pa-8 text-center text-medium-emphasis">
            <v-icon icon="mdi-timeline-clock-outline" size="48" class="mb-3" />
            <div>Select a task to follow its durable timeline.</div>
          </v-card>

          <v-card v-else rounded="lg">
            <v-card-title class="d-flex flex-wrap align-center ga-2">
              <span class="text-truncate">{{ selected.objective }}</span>
              <v-chip :color="phaseColor(selected.phase)" size="small">{{ selected.phase }}</v-chip>
              <v-spacer />
              <v-chip size="small" variant="outlined">cursor {{ cursor }}</v-chip>
            </v-card-title>
            <v-card-subtitle class="pb-3">
              {{ selected.workerId }} · attempt {{ selected.attempt }} · checkpoint {{ selected.lastCheckpointSeq }}
            </v-card-subtitle>
            <v-alert v-if="recovery" variant="tonal" type="info" class="mx-4 mb-3">
              <div>{{ recovery.reason }}</div>
              <div class="text-caption mt-1">Responsible: {{ recovery.actor }}. {{ recovery.action }}</div>
              <v-btn v-if="recovery.retry" size="small" class="mt-2" @click="reoffer">Offer a new attempt</v-btn>
              <v-btn v-if="retryableReview" size="small" class="mt-2" :loading="retryingReview"
                :disabled="retryingReview" @click="retryReview">Retry review</v-btn>
              <details v-if="recovery.cancel" class="mt-2">
                <summary>Stop this attempt</summary>
                <v-text-field v-model="cancelReason" label="Reason to cancel" density="compact" class="mt-2" />
                <v-btn size="small" :loading="cancelling" :disabled="!cancelReason.trim()"
                       @click="cancelTask">Cancel attempt</v-btn>
              </details>
            </v-alert>
            <div v-if="candidate?.result" class="px-4 pb-3">
              <div class="text-subtitle-2">Typed result · attempt {{ candidate.attempt }} · revision {{ candidate.revision }}</div>
              <pre class="typed-result text-caption">{{ JSON.stringify(candidate.result, null, 2) }}</pre>
            </div>
            <WorkflowLaunchPanel v-if="selected.phase === 'accepted'"
                                 :key="selected.taskId" :task-id="selected.taskId" />
            <div v-if="contract.length" class="px-4 pb-3 d-flex flex-wrap align-center ga-2">
              <span class="text-caption text-medium-emphasis">Contract of done</span>
              <v-tooltip v-for="check in contract" :key="check.name" location="bottom">
                <template #activator="{ props: activator }">
                  <v-chip
                    v-bind="activator"
                    size="small"
                    variant="tonal"
                    :color="check.status === 'passed' ? 'success'
                        : check.status === 'failed' ? 'error' : undefined"
                    :prepend-icon="check.status === 'passed' ? 'mdi-check-circle-outline'
                        : check.status === 'failed' ? 'mdi-close-circle-outline'
                        : 'mdi-circle-outline'"
                  >
                    {{ check.name }}
                  </v-chip>
                </template>
                <div>
                  <div v-if="check.description">{{ check.description }}</div>
                  <div>{{ check.status === 'unproven'
                      ? 'No evidence recorded yet.' : check.detail || check.status }}</div>
                </div>
              </v-tooltip>
              <v-spacer />
              <v-btn
                size="x-small"
                variant="text"
                prepend-icon="mdi-download"
                @click="exportTranscript"
              >Transcript</v-btn>
              <v-btn
                v-if="terminalPhase"
                size="x-small"
                variant="text"
                prepend-icon="mdi-file-certificate-outline"
                :loading="exportingRecord"
                @click="exportSignedRecord"
              >Signed record</v-btn>
            </div>
            <v-divider />

            <TaskTimelinePanel :events="events" :findings="findings" />

            <v-divider />
            <template v-if="selected.phase === 'candidate' && candidate">
              <TaskCandidateReviewPanel
                :task-id="selected.taskId"
                :candidate="candidate"
                :contract="contract"
                :refresh="refreshSummaries"
                @error="error = $event"
              />
              <v-divider />
            </template>
            <v-form class="pa-4" @submit.prevent="sendGuidance">
              <div class="d-flex flex-wrap ga-3">
                <v-select
                  v-model="messageKind"
                  :items="messageKinds"
                  label="Message kind"
                  density="compact"
                  style="max-width: 180px"
                />
                <v-select
                  v-model="recipient"
                  :items="workers.map((worker) => worker.workerId)"
                  label="Recipient"
                  density="compact"
                  style="min-width: 220px"
                />
              </div>
              <v-textarea
                v-model="messageText"
                label="Guide the worker"
                rows="2"
                auto-grow
                counter="16384"
                :maxlength="16384"
              />
              <div class="d-flex justify-end">
                <v-btn
                  type="submit"
                  color="primary"
                  prepend-icon="mdi-send"
                  :loading="sending"
                  :disabled="!recipient || !messageText.trim()"
                >
                  Send durable message
                </v-btn>
              </div>
            </v-form>
          </v-card>
        </v-col>
      </v-row>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import TaskCandidateReviewPanel from '../components/TaskCandidateReviewPanel.vue'
import TaskOfferDialog, { type TaskOfferSeed } from '../components/TaskOfferDialog.vue'
import TaskTimelinePanel from '../components/TaskTimelinePanel.vue'
import TaskWorkerStrip from '../components/TaskWorkerStrip.vue'
import WorkflowAuthoringPanel from '../components/WorkflowAuthoringPanel.vue'
import WorkflowLaunchPanel from '../components/WorkflowLaunchPanel.vue'
import {
  checkStatuses,
  latestCandidate,
  latestCheckpoint,
  latestOffer,
  taskApi,
  TaskApiError,
  taskRecovery,
  transcriptText,
  type TaskEvent,
  type TaskFinding,
  type TaskMessageKind,
  type TaskSummary,
  type WorkerSummary,
} from '../services/tasks'

const initializing = ref(true)
const authenticated = ref(false)
const principal = ref('')
const loginToken = ref('')
const loginError = ref('')
const loggingIn = ref(false)
const error = ref('')
const workers = ref<WorkerSummary[]>([])
const tasks = ref<TaskSummary[]>([])
const selected = ref<TaskSummary | null>(null)
const events = ref<TaskEvent[]>([])
const findings = ref<TaskFinding[]>([])
const cursor = ref(0)
const recipient = ref('')
const messageKind = ref<TaskMessageKind>('guidance')
const messageText = ref('')
const sending = ref(false)
const messageKinds: TaskMessageKind[] = ['guidance', 'question', 'answer', 'note']
const offerOpen = ref(false)
const offerSeed = ref<TaskOfferSeed | null>(null)
const authoringOpen = ref(false)
const cancelReason = ref('')
const cancelling = ref(false)
const exportingRecord = ref(false)
const retryingReview = ref(false)
const reviewRetryIds = new Map<string, string>()
let watchController: AbortController | null = null
let selectionGeneration = 0

const contract = computed(() => checkStatuses(events.value))
const candidate = computed(() => latestCandidate(events.value))
const recovery = computed(() => selected.value ? taskRecovery(selected.value) : null)
const retryableReview = computed(() => selected.value?.phase === 'candidate'
  && selected.value.review?.status === 'failed' && !!selected.value.review.invocationId
  && !!selected.value.review.attempt && !!selected.value.review.revision)
const terminalPhase = computed(() =>
  ['accepted', 'rejected', 'blocked', 'failed', 'cancelled', 'expired'].includes(selected.value?.phase ?? ''))

onMounted(async () => {
  try {
    const status = await taskApi.sessionStatus()
    authenticated.value = status.authenticated
    principal.value = status.authenticated ? status.principal ?? '' : ''
    if (authenticated.value) await refresh()
  } catch (failure) {
    error.value = message(failure)
  } finally {
    initializing.value = false
  }
})

onBeforeUnmount(() => {
  selectionGeneration++
  watchController?.abort()
})

async function login() {
  loginError.value = ''
  loggingIn.value = true
  try {
    const status = await taskApi.login(loginToken.value)
    authenticated.value = status.authenticated
    principal.value = status.authenticated ? status.principal ?? '' : ''
    loginToken.value = ''
    await refresh()
  } catch (failure) {
    loginError.value = message(failure)
  } finally {
    loggingIn.value = false
  }
}

async function logout() {
  selectionGeneration++
  watchController?.abort()
  authoringOpen.value = false
  principal.value = ''
  await taskApi.logout()
  authenticated.value = false
  workers.value = []
  tasks.value = []
  selected.value = null
  events.value = []
  findings.value = []
}

async function refresh() {
  try {
    const [taskList, workerList] = await Promise.all([taskApi.listTasks(), taskApi.listWorkers()])
    tasks.value = taskList.tasks.sort((left, right) => right.lastCursor - left.lastCursor)
    workers.value = workerList
    if (selected.value) {
      const updated = tasks.value.find((task) => task.taskId === selected.value?.taskId)
      if (updated) selected.value = updated
    } else if (tasks.value[0]) {
      await selectTask(tasks.value[0])
    }
  } catch (failure) {
    if (failure instanceof TaskApiError && failure.status === 401) {
      authenticated.value = false
      principal.value = ''
      authoringOpen.value = false
    }
    else error.value = message(failure)
  }
}

async function selectTask(task: TaskSummary) {
  const generation = ++selectionGeneration
  watchController?.abort()
  selected.value = task
  recipient.value = task.workerId
  events.value = []
  findings.value = []
  cursor.value = 0
  try {
    const detail = await taskApi.task(task.taskId)
    if (generation !== selectionGeneration || selected.value?.taskId !== task.taskId) return
    selected.value = detail.task
    events.value = uniqueEvents(detail.events)
    findings.value = detail.findings
    cursor.value = Math.max(0, ...events.value.map((event) => event.cursor))
    watchTask(task.taskId)
  } catch (failure) {
    if (generation !== selectionGeneration) return
    error.value = message(failure)
  }
}

async function watchTask(taskId: string) {
  const controller = new AbortController()
  watchController = controller
  while (!controller.signal.aborted && selected.value?.taskId === taskId) {
    try {
      const update = await taskApi.watchEvents(cursor.value, taskId, 25_000, 128, controller.signal)
      if (controller.signal.aborted || selected.value?.taskId !== taskId) return
      events.value = uniqueEvents([...events.value, ...update.events])
      cursor.value = Math.max(cursor.value, update.cursor)
      if (update.events.length) await refreshSummaries()
    } catch (failure) {
      if (controller.signal.aborted) return
      if (failure instanceof TaskApiError && failure.status === 401) {
        authenticated.value = false
        principal.value = ''
        authoringOpen.value = false
        return
      }
      error.value = message(failure)
      return
    }
  }
}

async function refreshSummaries() {
  const list = await taskApi.listTasks()
  tasks.value = list.tasks.sort((left, right) => right.lastCursor - left.lastCursor)
  const updated = tasks.value.find((task) => task.taskId === selected.value?.taskId)
  if (updated) selected.value = updated
}

async function sendGuidance() {
  if (!selected.value || !recipient.value || !messageText.value.trim()) return
  sending.value = true
  try {
    await taskApi.sendMessage(
      selected.value.taskId,
      recipient.value,
      messageKind.value,
      messageText.value.trim(),
    )
    messageText.value = ''
  } catch (failure) {
    error.value = message(failure)
  } finally {
    sending.value = false
  }
}

async function onTaskOffered(taskId: string) {
  await refresh()
  const created = tasks.value.find((task) => task.taskId === taskId)
  if (created) await selectTask(created)
}

async function onAuthoringStarted(taskId: string) {
  const startedPrincipal = principal.value
  if (!authenticated.value || !startedPrincipal) return
  authoringOpen.value = false
  const selectionBefore = selectionGeneration
  await refresh()
  if (!authenticated.value || principal.value !== startedPrincipal) return
  if (selectionGeneration !== selectionBefore) return
  const created = tasks.value.find((task) => task.taskId === taskId)
  if (created) await selectTask(created)
}

function newOffer() {
  offerSeed.value = null
  offerOpen.value = true
}

function reoffer() {
  if (!selected.value || !recovery.value?.retry) return
  const offer = latestOffer(events.value)
  if (!offer) return
  offerSeed.value = {
    taskId: selected.value.taskId,
    workerId: selected.value.workerId,
    objective: offer.spec.objective,
    scopes: (offer.spec.allowedScope ?? []).join(', '),
    checks: (offer.spec.requiredChecks ?? []).map((check: { name: string; description?: string }) => ({
      name: check.name, description: check.description ?? '',
    })),
    ...(offer.spec.contract ? {
      contract: {
        descriptorSet: offer.spec.contract.descriptorSet,
        typeName: offer.spec.contract.typeName,
      },
    } : {}),
    resumeFrom: latestCheckpoint(events.value),
  }
  offerOpen.value = true
}

async function cancelTask() {
  if (!selected.value || !cancelReason.value.trim()) return
  cancelling.value = true
  try {
    await taskApi.cancelTask(selected.value.taskId, cancelReason.value.trim())
    cancelReason.value = ''
    await refreshSummaries()
  } catch (failure) {
    error.value = message(failure)
  } finally {
    cancelling.value = false
  }
}

/** Downloads the task's transcript projected into a signed work record. */
async function exportSignedRecord() {
  if (!selected.value) return
  exportingRecord.value = true
  try {
    const exported = await taskApi.exportRecord(selected.value.taskId)
    const bytes = Uint8Array.from(atob(exported.recordBase64), (c) => c.charCodeAt(0))
    const blob = new Blob([bytes], { type: 'application/octet-stream' })
    const link = document.createElement('a')
    link.href = URL.createObjectURL(blob)
    link.download = `${exported.recordId}.pb`
    link.click()
    URL.revokeObjectURL(link.href)
  } catch (failure) {
    error.value = message(failure)
  } finally {
    exportingRecord.value = false
  }
}

async function retryReview() {
  const task = selected.value
  const review = task?.review
  if (!task || !retryableReview.value || !review?.invocationId || !review.attempt || !review.revision
      || retryingReview.value) return
  const key = `${task.taskId}:${review.attempt}:${review.revision}:${review.invocationId}`
  const retryId = reviewRetryIds.get(key) ?? crypto.randomUUID()
  reviewRetryIds.set(key, retryId)
  retryingReview.value = true
  try {
    await taskApi.retryReview(task.taskId, review.attempt, review.revision, review.invocationId, retryId)
    await refreshSummaries()
  } catch (failure) {
    error.value = message(failure)
  } finally {
    retryingReview.value = false
  }
}

/** Saves the recorded transcript as a plain-text file, cursor-ordered. */
function exportTranscript() {
  if (!selected.value) return
  const blob = new Blob([transcriptText(selected.value, events.value)],
    { type: 'text/plain;charset=utf-8' })
  const link = document.createElement('a')
  link.href = URL.createObjectURL(blob)
  link.download = `task-${selected.value.taskId.slice(0, 8)}-transcript.txt`
  link.click()
  URL.revokeObjectURL(link.href)
}

function uniqueEvents(input: TaskEvent[]): TaskEvent[] {
  return [...new Map(input.map((event) => [event.cursor, event])).values()].sort(
    (left, right) => left.cursor - right.cursor,
  )
}

function phaseColor(phase: string): string {
  if (phase === 'accepted') return 'success'
  if (['failed', 'blocked', 'cancelled', 'expired'].includes(phase)) return 'error'
  if (phase === 'candidate') return 'secondary'
  return 'primary'
}

function phaseIcon(phase: string): string {
  if (phase === 'accepted') return 'mdi-check'
  if (['failed', 'blocked', 'cancelled', 'expired'].includes(phase)) return 'mdi-alert'
  if (phase === 'candidate') return 'mdi-file-check-outline'
  return 'mdi-progress-clock'
}

function shortId(id: string): string {
  return id.length > 12 ? `${id.slice(0, 8)}…` : id
}

function message(failure: unknown): string {
  return (failure as { message?: string })?.message ?? String(failure)
}
</script>

<style scoped>
.typed-result {
  max-height: 24rem;
  overflow: auto;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}

summary {
  cursor: pointer;
}

.task-list {
  max-height: 670px;
  overflow-y: auto;
}
</style>
