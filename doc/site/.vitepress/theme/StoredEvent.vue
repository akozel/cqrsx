<script setup lang="ts">
// One event as the event store keeps it: one row of the PostgreSQL table `events`, the booking of A1 by Dino from the
// history of the example (db/postgres/20-history.sql). The row is drawn as a table, a column per line: its name and its
// value. The lines stand in two groups: the event itself (its name, its version, its JSON) and what the event store
// keeps with it, which a full upcast reads (An event changes). The line under the figure says what the row is, and,
// while the pointer rests on a column (a tap on a phone), what that column is; the line deepens its colour as the hint.
import { computed, ref } from 'vue'

type Column = { name: string; value: string; note: string }
const GROUPS: { kind: 'event' | 'kept'; title: string; columns: Column[] }[] = [
  {
    kind: 'event',
    title: 'The event',
    columns: [
      {
        name: 'event_type',
        value: 'SeatBooked',
        note: 'The name of the event, from <code>#[event(name = …)]</code>.',
      },
      {
        name: 'event_version',
        value: '1',
        note: 'The version of the event, from <code>#[event(version = …)]</code>. With the name it tells which struct reads the JSON.',
      },
      {
        name: 'payload',
        value: '{"seat":"A1","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","price":120}',
        note: 'The fields of the event as JSON, with their names.',
      },
    ],
  },
  {
    kind: 'kept',
    title: 'Kept with it',
    columns: [
      { name: 'aggregate_type', value: 'Concert', note: 'The type of the aggregate whose history the event belongs to.' },
      { name: 'aggregate_id', value: 'metallica', note: 'The aggregate itself: one concert.' },
      { name: 'sequence', value: '10', note: 'The number of the event in the history of its aggregate, from 1.' },
      { name: 'recorded_at', value: '2026-12-06 02:09:34.824626+00', note: 'When the event was written.' },
      {
        name: 'command_id',
        value: '01a2491d-1e64-70b7-a53e-006a78143a15',
        note: 'The command that wrote the event. A command repeated with the same id writes nothing.',
      },
      {
        name: 'correlation_id',
        value: '01a2491d-1e64-70b7-a53e-006a78143a15',
        note: 'The first command of the chain the event belongs to. For a command sent from outside it equals <code>command_id</code>; a command a task ran keeps the id of the command that started the chain.',
      },
      {
        name: 'metadata',
        value: '{}',
        note: 'The application’s own data about the command, such as a trace id. The framework does not read it.',
      },
    ],
  },
]

const ABOUT =
  '<strong>One row of the table is one event.</strong> Its first columns are the event itself; the others are what the event store keeps with it. Point at a column, or tap it, to read what it is.'

const hovered = ref('')
const tapped = ref('')
const told = computed(() => hovered.value || tapped.value)
const note = computed(() => {
  for (const group of GROUPS) {
    const column = group.columns.find((c) => c.name === told.value)
    if (column) return `<strong>${column.name}</strong>: ${column.note}`
  }
  return ABOUT
})
const tap = (name: string) => (tapped.value = tapped.value === name ? '' : name)
</script>

<template>
  <figure class="stored">
    <div class="stored__table" role="table" aria-label="A row of the table events">
      <div class="stored__caption">
        <span class="stored__database">Postgres</span>
        <span class="stored__dot" aria-hidden="true">·</span>
        <span class="stored__table-name">events</span>
      </div>
      <div class="stored__head" role="row">
        <span role="columnheader">column</span>
        <span role="columnheader">value</span>
      </div>
      <template v-for="group in GROUPS" :key="group.kind">
        <div class="stored__group" :class="`stored__group--${group.kind}`" role="row">
          <span role="cell">{{ group.title }}</span>
        </div>
        <button
          v-for="column in group.columns"
          :key="column.name"
          type="button"
          role="row"
          class="stored__row"
          :class="[`stored__row--${group.kind}`, { 'stored__row--told': told === column.name }]"
          @mouseenter="hovered = column.name"
          @mouseleave="hovered = ''"
          @click="tap(column.name)"
        >
          <span class="stored__name" role="cell">{{ column.name }}</span>
          <span class="stored__value" role="cell">{{ column.value }}</span>
        </button>
      </template>
    </div>
    <figcaption class="stored__note" v-html="note" />
  </figure>
</template>

<style scoped>
.stored {
  container-type: inline-size;
  margin: 24px 0;
  --event: #16a34a;
  --store: #64748b;
}
.stored__table {
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  overflow: hidden;
  background: var(--vp-c-bg);
}
.stored__caption {
  display: flex;
  align-items: baseline;
  gap: 8px;
  padding: 8px 12px;
  border-bottom: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg-soft);
}
.stored__database {
  font-size: 14px;
  font-weight: 600;
  color: var(--vp-c-text-1);
}
.stored__dot {
  color: var(--vp-c-text-3);
}
.stored__table-name {
  font-family: var(--vp-font-family-mono);
  font-size: 14px;
  font-weight: 600;
  color: var(--vp-c-text-1);
}
.stored__head,
.stored__row {
  display: grid;
  grid-template-columns: 11em 1fr;
  gap: 12px;
  padding: 3px 12px;
}
.stored__head {
  border-bottom: 1px solid var(--vp-c-divider);
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-3);
}
.stored__group {
  padding: 6px 12px 2px;
  font-size: 12.5px;
  font-weight: 600;
  color: var(--tone);
}
.stored__group--event,
.stored__row--event {
  --tone: var(--event);
}
.stored__group--kept,
.stored__row--kept {
  --tone: var(--store);
}
.stored__row {
  width: 100%;
  border-top: 1px solid color-mix(in srgb, var(--vp-c-divider) 60%, transparent);
  box-shadow: inset 3px 0 0 var(--tone);
  background: color-mix(in srgb, var(--tone) 6%, var(--vp-c-bg));
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  line-height: 1.7;
  text-align: left;
  color: var(--vp-c-text-1);
  cursor: pointer;
  transition: background 0.2s;
}
.stored__row:hover,
.stored__row--told {
  background: color-mix(in srgb, var(--tone) 22%, var(--vp-c-bg));
}
.stored__name {
  color: var(--vp-c-text-2);
}
.stored__value {
  overflow-wrap: anywhere;
}
.stored__note {
  min-height: 3.2em;
  max-width: 720px;
  margin-top: 10px;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 13.5px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.stored__note :deep(strong) {
  color: var(--vp-c-text-1);
}
/* A phone: the column name above its value. */
@container (max-width: 440px) {
  .stored__head {
    display: none;
  }
  .stored__row {
    grid-template-columns: 1fr;
    gap: 0;
  }
}
</style>
