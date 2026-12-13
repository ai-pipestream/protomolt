<template>
  <v-card class="mb-4">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <span>Archives</span>
      <v-spacer />
      <v-btn
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-plus"
        data-testid="toggle-create-archive"
        @click="toggleCreateArchive"
      >
        {{ showCreateArchive ? 'Hide new archive' : 'New archive' }}
      </v-btn>
    </v-card-title>
    <v-card-text>
      <div v-if="showCreateArchive" class="mb-3 pa-3 rounded border" data-testid="create-archive-panel">
        <div class="text-caption font-weight-medium mb-2">Create archive (ArchiveService.CreateArchive)</div>
        <v-row density="compact">
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="archiveForm.name"
              label="Archive name"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-archive-name"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="archiveForm.driveName"
              label="Bound drive name"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-archive-drive"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-select
              v-model="archiveForm.versioning"
              :items="versioningItems"
              label="Versioning policy"
              density="compact"
              hide-details
              data-testid="create-archive-versioning"
            />
          </v-col>
          <v-col cols="12" class="mt-1">
            <v-text-field
              v-model="archiveForm.description"
              label="Description (optional)"
              density="compact"
              hide-details
              data-testid="create-archive-description"
            />
          </v-col>
        </v-row>
        <div v-if="drives.length > 0" class="d-flex align-center flex-wrap ga-1 mt-2">
          <span class="text-caption text-medium-emphasis mr-1">Pick drive:</span>
          <v-chip
            v-for="d in drives"
            :key="d.driveId || d.name"
            size="x-small"
            variant="tonal"
            class="text-mono"
            :data-testid="`pick-archive-drive-${d.name}`"
            @click="archiveForm.driveName = d.name"
          >
            {{ d.name }}
          </v-chip>
        </div>
        <v-alert v-if="createArchiveInputError" type="warning" variant="tonal" density="compact" class="mt-2" data-testid="create-archive-input-error">
          {{ createArchiveInputError }}
        </v-alert>
        <RpcFailureAlert v-if="createArchiveFailure" :failure="createArchiveFailure" title="Creating archive" class="mt-2" />
        <div class="d-flex align-center ga-2 mt-2">
          <v-btn size="small" color="primary" :loading="creatingArchive" data-testid="create-archive-submit" @click="submitCreateArchive">
            Create archive
          </v-btn>
        </div>
      </div>

      <RpcFailureAlert v-if="archivesFailure" :failure="archivesFailure" title="Listing archives" />
      <v-list v-if="archives.length > 0" density="compact" data-testid="archive-list">
        <v-list-item
          v-for="a in archives"
          :key="a.name"
          :to="{ name: 'repository-archive', query: { account: accountId, archive: a.name } }"
          :title="a.name"
          :subtitle="a.description || `drive ${a.driveName}`"
          prepend-icon="mdi-archive-outline"
        />
      </v-list>
      <div v-else-if="!archivesLoading && !archivesFailure" class="text-body-2 text-medium-emphasis" data-testid="no-archives">This account has no archives.</div>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
/**
 * Lists and creates archives for one repository account through ArchiveService,
 * offering quick drive selection from the account's provisioned drives.
 */
import { onMounted, reactive, ref, shallowRef, watch } from 'vue'
import { create } from '@bufbuild/protobuf'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import { VersioningPolicy, type Archive } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import { ListArchivesRequestSchema } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_service_pb'
import type { Drive } from '@/gen/ai/protomolt/proto/repo/v1/drive_pb'
import { buildCreateArchiveRequest } from '@/repository/archiveWriteCore'
import { useRepositoryClients } from '@/repository/clients'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { UploadInputError } from '@/repository/uploadCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{
  accountId: string
  drives: readonly Drive[]
}>()

const emit = defineEmits<{
  'update:archives': [archives: Archive[]]
}>()

const clients = useRepositoryClients()
const archivesScope = useCallScope()
const createArchiveScope = useCallScope()
const archives = shallowRef<Archive[]>([])
const archivesLoading = ref(false)
const archivesFailure = ref<RpcFailure | null>(null)
const showCreateArchive = ref(false)
const creatingArchive = ref(false)
const createArchiveInputError = ref<string | null>(null)
const createArchiveFailure = ref<RpcFailure | null>(null)

const versioningItems = [
  { title: 'RETAINED (keep every version)', value: VersioningPolicy.RETAINED },
  { title: 'NONE (single retained state)', value: VersioningPolicy.NONE },
]

const archiveForm = reactive({
  name: '',
  driveName: '',
  versioning: VersioningPolicy.RETAINED,
  description: '',
})

function toggleCreateArchive() {
  showCreateArchive.value = !showCreateArchive.value
  if (showCreateArchive.value && archiveForm.driveName.trim() === '' && props.drives.length > 0) {
    archiveForm.driveName = props.drives[0].name
  }
}

async function submitCreateArchive() {
  createArchiveInputError.value = null
  createArchiveFailure.value = null
  let req
  try {
    req = buildCreateArchiveRequest({
      accountId: props.accountId,
      name: archiveForm.name,
      driveName: archiveForm.driveName,
      versioning: archiveForm.versioning,
      description: archiveForm.description,
    })
  } catch (error) {
    if (error instanceof UploadInputError) {
      createArchiveInputError.value = error.message
      return
    }
    throw error
  }
  const signal = createArchiveScope.next()
  creatingArchive.value = true
  try {
    await clients.archives.createArchive(req, { signal })
    if (signal.aborted) return
    archiveForm.name = ''
    archiveForm.description = ''
    showCreateArchive.value = false
    await loadArchives()
  } catch (error) {
    if (!isOwnCancellation(error, signal)) createArchiveFailure.value = rpcFailure(error)
  } finally {
    if (!signal.aborted) creatingArchive.value = false
  }
}

let currentArchiveLoad: AbortSignal | null = null

async function loadArchives() {
  const signal = archivesScope.next()
  currentArchiveLoad = signal
  archivesLoading.value = true
  archivesFailure.value = null
  archives.value = []
  emit('update:archives', [])
  try {
    const all: Archive[] = []
    let token = ''
    do {
      const page = await clients.archives.listArchives(
        create(ListArchivesRequestSchema, { accountId: props.accountId, limit: 100, continuationToken: token }),
        { signal },
      )
      all.push(...page.archives)
      token = page.nextContinuationToken
    } while (token !== '')
    if (!signal.aborted) {
      archives.value = all
      emit('update:archives', all)
    }
  } catch (error) {
    if (!isOwnCancellation(error, signal) && !signal.aborted) archivesFailure.value = rpcFailure(error)
  } finally {
    if (currentArchiveLoad === signal) archivesLoading.value = false
  }
}

onMounted(() => {
  void loadArchives()
})

watch(
  () => props.accountId,
  () => {
    createArchiveScope.next()
    creatingArchive.value = false
    createArchiveInputError.value = null
    createArchiveFailure.value = null
    void loadArchives()
  },
)
</script>
