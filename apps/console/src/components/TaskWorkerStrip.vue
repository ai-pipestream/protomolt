<template>
  <div class="worker-strip mb-5">
    <v-card
      v-for="worker in workers"
      :key="worker.workerId"
      class="worker-card pa-4"
      variant="tonal"
      rounded="lg"
    >
      <div class="d-flex align-center ga-2">
        <span class="presence-dot" :class="{ online: worker.connected && worker.admitted }" />
        <strong>{{ worker.workerId }}</strong>
        <v-chip size="x-small" :color="worker.connected ? 'success' : 'warning'" variant="flat">
          {{ worker.connected ? 'online' : 'away' }}
        </v-chip>
      </div>
      <div class="text-caption text-medium-emphasis mt-2">
        {{ [worker.provider, worker.model].filter(Boolean).join(' · ') || 'deterministic worker' }}
      </div>
      <div class="d-flex flex-wrap ga-1 mt-2">
        <v-chip v-for="capability in worker.capabilities" :key="capability" size="x-small">
          {{ capability }}
        </v-chip>
      </div>
    </v-card>
    <v-card v-if="workers.length === 0" class="pa-4 text-medium-emphasis" variant="outlined">
      No workers are registered yet.
    </v-card>
  </div>
</template>

<script setup lang="ts">
import type { WorkerSummary } from '../services/tasks'

defineProps<{
  workers: WorkerSummary[]
}>()
</script>

<style scoped>
.worker-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 12px;
}

.worker-card {
  min-height: 112px;
}

.presence-dot {
  width: 9px;
  height: 9px;
  border-radius: 50%;
  background: rgb(var(--v-theme-warning));
  box-shadow: 0 0 0 4px rgba(var(--v-theme-warning), 0.14);
}

.presence-dot.online {
  background: rgb(var(--v-theme-success));
  box-shadow: 0 0 0 4px rgba(var(--v-theme-success), 0.14);
}
</style>
