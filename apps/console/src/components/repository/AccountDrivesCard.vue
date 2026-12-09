<template>
  <v-card class="mb-4">
    <v-card-title class="text-subtitle-2 d-flex align-center flex-wrap ga-2">
      <span>Drives</span>
      <v-spacer />
      <v-btn
        size="x-small"
        variant="tonal"
        prepend-icon="mdi-plus"
        data-testid="toggle-create-drive"
        @click="showCreateDrive = !showCreateDrive"
      >
        {{ showCreateDrive ? 'Hide new drive' : 'New drive' }}
      </v-btn>
    </v-card-title>
    <v-card-text>
      <div v-if="showCreateDrive" class="mb-3 pa-3 rounded border" data-testid="create-drive-panel">
        <div class="text-caption font-weight-medium mb-2">Provision drive (DriveService.CreateDrive)</div>
        <v-row density="compact">
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="driveForm.name"
              label="Drive name"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-drive-name"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-select
              v-model="driveForm.driveType"
              :items="driveTypeItems"
              label="Drive type"
              density="compact"
              hide-details
              data-testid="create-drive-type"
            />
          </v-col>
          <v-col cols="12" sm="4">
            <v-text-field
              v-model="driveForm.provider"
              label="Provider (default s3)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-drive-provider"
            />
          </v-col>
          <v-col cols="12" sm="6" class="mt-1">
            <v-text-field
              v-model="driveForm.bucket"
              label="Bucket (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-drive-bucket"
            />
          </v-col>
          <v-col cols="12" sm="6" class="mt-1">
            <v-text-field
              v-model="driveForm.prefix"
              label="Prefix (optional)"
              density="compact"
              hide-details
              autocorrect="off"
              autocapitalize="off"
              spellcheck="false"
              data-testid="create-drive-prefix"
            />
          </v-col>
        </v-row>
        <v-alert v-if="createDriveInputError" type="warning" variant="tonal" density="compact" class="mt-2" data-testid="create-drive-input-error">
          {{ createDriveInputError }}
        </v-alert>
        <RpcFailureAlert v-if="createDriveFailure" :failure="createDriveFailure" title="Provisioning drive" class="mt-2" />
        <div class="d-flex align-center ga-2 mt-2">
          <v-btn size="small" color="primary" :loading="creatingDrive" data-testid="create-drive-submit" @click="submitCreateDrive">
            Create drive
          </v-btn>
        </div>
      </div>

      <RpcFailureAlert v-if="drivesFailure" :failure="drivesFailure" title="Listing drives" />
      <v-table v-if="drives.length > 0" density="compact" data-testid="drive-table">
        <thead>
          <tr>
            <th scope="col">Name</th>
            <th scope="col">Type</th>
            <th scope="col">Status</th>
            <th scope="col">Provider</th>
            <th scope="col">Location</th>
            <th scope="col"><span class="d-sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="drive in drives" :key="drive.driveId">
            <td>
              <div>{{ drive.name }}</div>
              <div class="text-caption text-medium-emphasis text-mono">{{ drive.driveId }}</div>
            </td>
            <td>{{ driveType(drive.driveType) }}</td>
            <td>{{ driveStatus(drive.status) }}</td>
            <td>{{ drive.provider }}</td>
            <td class="text-mono text-caption">{{ drive.bucket }}{{ drive.prefix ? `/${drive.prefix}` : '' }}</td>
            <td class="text-right">
              <v-btn
                size="x-small"
                variant="tonal"
                :loading="inspectingDriveName === drive.name && driveInspectorLoading"
                :data-testid="`inspect-drive-${drive.name}`"
                @click="inspectDrive(drive.name)"
              >
                {{ inspectedDrive?.name === drive.name ? 'Hide inspector' : 'Inspect' }}
              </v-btn>
            </td>
          </tr>
        </tbody>
      </v-table>
      <div v-else-if="!drivesLoading && !drivesFailure" class="text-body-2 text-medium-emphasis" data-testid="no-drives">This account has no drives.</div>

      <RpcFailureAlert v-if="driveInspectorFailure" :failure="driveInspectorFailure" title="Inspecting drive" class="mt-2" />
      <div v-if="inspectedDrive" class="mt-3 pa-3 rounded border" data-testid="drive-inspector-panel">
        <div class="d-flex align-center flex-wrap ga-2 mb-2">
          <span class="text-subtitle-2 text-mono" data-testid="drive-inspector-name">{{ inspectedDrive.name }}</span>
          <v-chip size="x-small" variant="tonal" class="text-mono">{{ inspectedDrive.driveType }}</v-chip>
          <v-chip size="x-small" variant="tonal" class="text-mono">{{ inspectedDrive.status }}</v-chip>
          <span class="text-caption text-medium-emphasis text-mono">ID {{ inspectedDrive.driveId }}</span>
          <v-spacer />
          <v-btn size="x-small" variant="text" data-testid="drive-inspector-close" @click="inspectedDrive = null">
            Close
          </v-btn>
        </div>
        <div class="text-caption text-mono mb-1" data-testid="drive-inspector-coords">
          provider {{ inspectedDrive.provider }} · location {{ inspectedDrive.location }} · region {{ inspectedDrive.region }} · credentials {{ inspectedDrive.credentialsRef }}
          <span v-if="inspectedDrive.createdAt"> · created {{ inspectedDrive.createdAt }}</span>
        </div>
        <div class="text-caption text-medium-emphasis mb-2" data-testid="drive-inspector-provider-summary">
          {{ inspectedDrive.providerSummary }}
        </div>
        <div v-if="inspectedDrive.providerOptions.length > 0" class="d-flex flex-wrap ga-1 mb-2" data-testid="drive-inspector-options">
          <v-chip
            v-for="opt in inspectedDrive.providerOptions"
            :key="opt.key"
            size="x-small"
            variant="outlined"
            class="text-mono"
          >
            opt {{ opt.key }}={{ opt.value }}
          </v-chip>
        </div>
        <div v-if="inspectedDrive.metadata.length > 0" class="d-flex flex-wrap ga-1 mb-2" data-testid="drive-inspector-metadata">
          <v-chip
            v-for="m in inspectedDrive.metadata"
            :key="m.key"
            size="x-small"
            variant="tonal"
            color="info"
            class="text-mono"
            :data-testid="`drive-meta-${m.key}`"
          >
            {{ m.key }}={{ m.value }}
          </v-chip>
        </div>
        <div class="d-flex align-center flex-wrap ga-1" data-testid="drive-inspector-archives">
          <span class="text-caption text-medium-emphasis">Bound archives:</span>
          <template v-if="archivesForInspectedDrive.length > 0">
            <v-chip
              v-for="arch in archivesForInspectedDrive"
              :key="arch.name"
              size="x-small"
              variant="tonal"
              color="primary"
              class="text-mono"
              :to="{ name: 'repository-archive', query: { account: accountId, archive: arch.name } }"
              :data-testid="`drive-bound-archive-${arch.name}`"
            >
              {{ arch.name }}
            </v-chip>
          </template>
          <span v-else class="text-caption text-medium-emphasis">none</span>
        </div>
      </div>
      <v-btn v-if="drivesNext" size="small" variant="text" class="mt-2" :loading="drivesLoading" @click="loadDrives(false)">
        More drives
      </v-btn>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
/**
 * Lists, provisions, and inspects drives for one repository account through
 * DriveService, showing provider configuration, metadata, and bound archives.
 */
import { computed, onMounted, reactive, ref, shallowRef, watch } from 'vue'
import { create } from '@bufbuild/protobuf'
import RpcFailureAlert from '@/components/repository/RpcFailureAlert.vue'
import type { Archive } from '@/gen/ai/protomolt/proto/repo/archive/v1/archive_pb'
import {
  CreateDriveRequestSchema,
  DriveStatusSchema,
  DriveType,
  DriveTypeSchema,
  GetDriveRequestSchema,
  ListDrivesRequestSchema,
  type Drive,
} from '@/gen/ai/protomolt/proto/repo/v1/drive_pb'
import { describeDriveDetails, type DriveDetailsView } from '@/repository/archiveCore'
import { useRepositoryClients } from '@/repository/clients'
import { enumLabel } from '@/repository/formatCore'
import { isOwnCancellation, rpcFailure, type RpcFailure } from '@/repository/rpcErrorCore'
import { useCallScope } from '@/repository/useCallScope'

const props = defineProps<{
  accountId: string
  archives: readonly Archive[]
}>()

const emit = defineEmits<{
  'update:drives': [drives: Drive[]]
}>()

const clients = useRepositoryClients()
const drivesScope = useCallScope()
const createDriveScope = useCallScope()
const inspectDriveScope = useCallScope()
const drives = shallowRef<Drive[]>([])
const drivesNext = ref('')
const drivesLoading = ref(false)
const drivesFailure = ref<RpcFailure | null>(null)
const showCreateDrive = ref(false)
const creatingDrive = ref(false)
const createDriveInputError = ref<string | null>(null)
const createDriveFailure = ref<RpcFailure | null>(null)
const inspectedDrive = shallowRef<DriveDetailsView | null>(null)
const inspectingDriveName = ref('')
const driveInspectorLoading = ref(false)
const driveInspectorFailure = ref<RpcFailure | null>(null)

const archivesForInspectedDrive = computed(() =>
  inspectedDrive.value ? props.archives.filter((a) => a.driveName === inspectedDrive.value!.name) : [],
)

const driveTypeItems = [
  { title: 'INTAKE (staged source material)', value: DriveType.INTAKE },
  { title: 'PIPELINE (claim-check bodies)', value: DriveType.PIPELINE },
  { title: 'CUSTOM (account-defined)', value: DriveType.CUSTOM },
]

const driveForm = reactive({
  name: '',
  driveType: DriveType.INTAKE,
  provider: 's3',
  bucket: '',
  prefix: '',
})

function driveType(value: number) {
  return enumLabel(DriveTypeSchema, value)
}

function driveStatus(value: number) {
  return enumLabel(DriveStatusSchema, value)
}

async function inspectDrive(name: string) {
  if (inspectedDrive.value?.name === name) {
    inspectedDrive.value = null
    return
  }
  const signal = inspectDriveScope.next()
  const inspectedAccount = props.accountId
  inspectingDriveName.value = name
  driveInspectorLoading.value = true
  driveInspectorFailure.value = null
  try {
    const answer = await clients.drives.getDrive(
      create(GetDriveRequestSchema, {
        accountId: inspectedAccount,
        coordinate: { case: 'name', value: name },
      }),
      { signal },
    )
    if (signal.aborted || props.accountId !== inspectedAccount) return
    if (!answer.drive) throw new Error('GetDrive answered without a drive.')
    inspectedDrive.value = describeDriveDetails(answer.drive)
  } catch (error) {
    if (!isOwnCancellation(error, signal)) driveInspectorFailure.value = rpcFailure(error)
  } finally {
    if (!signal.aborted) driveInspectorLoading.value = false
  }
}

async function submitCreateDrive() {
  createDriveInputError.value = null
  createDriveFailure.value = null
  const name = driveForm.name.trim()
  if (name === '') {
    createDriveInputError.value = 'Drive name: is blank'
    return
  }
  const signal = createDriveScope.next()
  creatingDrive.value = true
  try {
    await clients.drives.createDrive(
      create(CreateDriveRequestSchema, {
        accountId: props.accountId,
        name,
        driveType: driveForm.driveType,
        provider: driveForm.provider.trim(),
        bucket: driveForm.bucket.trim(),
        prefix: driveForm.prefix.trim(),
      }),
      { signal },
    )
    if (signal.aborted) return
    driveForm.name = ''
    driveForm.bucket = ''
    driveForm.prefix = ''
    showCreateDrive.value = false
    await loadDrives(true)
  } catch (error) {
    if (!isOwnCancellation(error, signal)) createDriveFailure.value = rpcFailure(error)
  } finally {
    if (!signal.aborted) creatingDrive.value = false
  }
}

let currentDriveLoad: AbortSignal | null = null

async function loadDrives(first: boolean) {
  const signal = drivesScope.next()
  currentDriveLoad = signal
  drivesLoading.value = true
  drivesFailure.value = null
  try {
    const page = await clients.drives.listDrives(
      create(ListDrivesRequestSchema, { accountId: props.accountId, limit: 100, continuationToken: first ? '' : drivesNext.value }),
      { signal },
    )
    if (signal.aborted) return
    drives.value = first ? page.drives : [...drives.value, ...page.drives]
    drivesNext.value = page.nextContinuationToken
    emit('update:drives', drives.value)
  } catch (error) {
    if (!isOwnCancellation(error, signal) && !signal.aborted) drivesFailure.value = rpcFailure(error)
  } finally {
    if (currentDriveLoad === signal) drivesLoading.value = false
  }
}

onMounted(() => {
  void loadDrives(true)
})

watch(
  () => props.accountId,
  () => {
    drives.value = []
    drivesNext.value = ''
    drivesFailure.value = null
    emit('update:drives', [])
    createDriveScope.next()
    creatingDrive.value = false
    createDriveInputError.value = null
    createDriveFailure.value = null
    inspectDriveScope.next()
    inspectingDriveName.value = ''
    driveInspectorLoading.value = false
    inspectedDrive.value = null
    driveInspectorFailure.value = null
    void loadDrives(true)
  },
)
</script>
