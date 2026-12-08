<template>
  <details class="pa-4">
    <summary>Recorded updates · {{ events.length }} frames</summary>
    <div class="timeline pt-4">
      <v-alert
        v-for="finding in findings"
        :key="`${finding.frameId}:${finding.kind}`"
        type="warning"
        variant="tonal"
        density="compact"
        class="mb-3"
      >
        {{ finding.kind }}: {{ finding.error }}
      </v-alert>
      <div v-for="event in events" :key="event.cursor" class="timeline-row">
        <div class="timeline-rail">
          <span class="timeline-dot" :class="event.lane === 'LANE_WORKER' ? 'worker' : 'coordinator'" />
        </div>
        <div class="timeline-content pb-5">
          <div class="d-flex flex-wrap align-center ga-2">
            <v-chip size="x-small" variant="tonal">{{ eventTitle(event) }}</v-chip>
            <strong class="text-body-2">{{ eventActor(event) }}</strong>
            <span class="text-caption text-medium-emphasis">cursor {{ event.cursor }}</span>
          </div>
          <div class="mt-2 text-body-2 preserve-lines">{{ eventText(event) }}</div>
          <div v-if="eventFacts(event).length" class="mt-2 d-flex flex-column ga-1">
            <div
              v-for="fact in eventFacts(event)"
              :key="fact"
              class="event-fact text-caption text-mono"
            >
              {{ fact }}
            </div>
          </div>
        </div>
      </div>
      <div v-if="events.length === 0" class="text-medium-emphasis">No task frames recorded.</div>
    </div>
  </details>
</template>

<script setup lang="ts">
import {
  frameFacts,
  frameKind,
  frameText,
  type TaskEvent,
  type TaskFinding,
} from '../services/tasks'

defineProps<{
  events: TaskEvent[]
  findings: TaskFinding[]
}>()

function eventTitle(event: TaskEvent): string {
  return frameKind(event).replace(/([A-Z])/g, ' $1').toLowerCase()
}

function eventActor(event: TaskEvent): string {
  return event.lane === 'LANE_WORKER' ? event.workerId : 'coordinator'
}

const eventText = frameText
const eventFacts = frameFacts
</script>

<style scoped>
summary {
  cursor: pointer;
}

.timeline {
  max-height: 540px;
  overflow-y: auto;
}

.timeline-row {
  display: grid;
  grid-template-columns: 26px minmax(0, 1fr);
}

.timeline-rail {
  position: relative;
}

.timeline-rail::after {
  position: absolute;
  top: 15px;
  bottom: -4px;
  left: 6px;
  width: 1px;
  content: '';
  background: rgba(var(--v-theme-on-surface), 0.16);
}

.timeline-row:last-child .timeline-rail::after {
  display: none;
}

.timeline-dot {
  position: absolute;
  top: 5px;
  left: 2px;
  width: 9px;
  height: 9px;
  border-radius: 50%;
  background: rgb(var(--v-theme-secondary));
}

.timeline-dot.worker {
  background: rgb(var(--v-theme-primary));
}

.preserve-lines {
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}

.event-fact {
  padding: 6px 8px;
  border-radius: 6px;
  background: rgba(var(--v-theme-on-surface), 0.05);
  overflow-wrap: anywhere;
}
</style>
