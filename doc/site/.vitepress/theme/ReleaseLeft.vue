<script setup lang="ts">
// What release 1 of the box office leaves in the database, and what release 2 does with it. The code stands above,
// the four places that hold what the code wrote stand below, and nothing moves: a slide changes the code that runs and
// the line under each place. The values are those of the example's history of `metallica` (tests/release.rs).
import { ref } from 'vue'
import OperationBar from './OperationBar.vue'

const SLIDES = ['RELEASE 1 RUNS', 'RELEASE 1 IS STOPPED', 'RELEASE 2 STARTS']

const CODE = [
  { name: 'release 1', does: 'counts prices in whole euros' },
  { name: 'no code runs', does: 'the nodes of release 1 are stopped' },
  { name: 'release 2', does: 'counts prices in euro cents' },
]

type Store = { name: string; holds: string; format: string; json: string; tone: string; lines: [string, string, string] }
const STAYS = 'stays as it was written'
const STORES: Store[] = [
  {
    name: 'Event store',
    holds: '11 events of metallica',
    format: '#11 SeatBooked · 1',
    json: '{"seat":"E2",…,"price":50}',
    tone: '#16a34a',
    lines: ['written by release 1, one per accepted command', STAYS, 'read as version 2, never rewritten'],
  },
  {
    name: 'Snapshot',
    holds: 'the state of metallica after event #10',
    format: 'state version 1',
    json: '{"E1":{…,"price":50}}',
    tone: '#6366f1',
    lines: ['saved by release 1 every 10 events', STAYS, 'not used: computed again from the events'],
  },
  {
    name: 'View',
    holds: 'the hall of metallica',
    format: 'concert_halls',
    json: '{"sold":2,"revenue":100}',
    tone: '#0284c7',
    lines: ['kept up to date by release 1', STAYS, 'moves to cents when an event touches it'],
  },
  {
    name: 'Queue',
    holds: 'a task that waits',
    format: 'record_ticket · 1',
    json: '{"seat":"E2",…,"price":50}',
    tone: '#a3366f',
    lines: ['planned by release 1, not run yet', STAYS, 'run by the handler of version 1'],
  },
]

const NOTES = [
  '<b>Release 1 runs.</b> Its code writes everything the database holds, with the prices in whole euros.',
  '<b>Release 1 is stopped.</b> The code is gone. What the code wrote stays: the events, a snapshot, a document of a view, a task that waits.',
  '<b>Release 2 starts</b> over the same database. No script converts what release 1 wrote: each kind of thing has a way of its own.',
]

const slide = ref(0)
</script>

<template>
  <figure class="left">
    <OperationBar v-model="slide" :operations="SLIDES" label="Release" />

    <div class="left__code" :class="{ 'is-off': slide === 1, 'is-new': slide === 2 }">
      <span class="left__label">The code</span>
      <b>{{ CODE[slide].name }}</b>
      <span>{{ CODE[slide].does }}</span>
    </div>

    <span class="left__label left__label--base">The database</span>
    <div class="left__stores">
      <div v-for="store in STORES" :key="store.name" class="left__store" :style="{ '--tone': store.tone }">
        <b class="left__name">{{ store.name }}</b>
        <span class="left__holds">{{ store.holds }}</span>
        <span class="left__value"
          ><span>{{ store.format }}</span
          >{{ store.json }}</span
        >
        <span class="left__line" :class="`left__line--${slide}`">{{ store.lines[slide] }}</span>
      </div>
    </div>

    <p class="left__note" v-html="NOTES[slide]" />
  </figure>
</template>

<style scoped>
.left {
  container-type: inline-size;
  margin: 24px 0;
}
.left__label {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.left__label--base {
  display: block;
  margin: 14px 0 6px;
}
.left__code {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 12px;
  align-items: baseline;
  margin-top: 12px;
  padding: 10px 14px;
  border: 1.5px solid var(--vp-c-text-3);
  border-radius: 6px;
  font-size: 14px;
  color: var(--vp-c-text-2);
  background: var(--vp-c-bg-soft);
  transition:
    border-color 0.2s,
    background-color 0.2s;
}
.left__code b {
  font-size: 15px;
  color: var(--vp-c-text-1);
}
.left__code.is-off {
  border-style: dashed;
  border-color: var(--vp-c-divider);
  background: none;
}
.left__code.is-off b {
  color: var(--vp-c-text-3);
}
.left__code.is-new {
  border-color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
}
.left__stores {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 8px;
}
.left__store {
  display: flex;
  flex-direction: column;
  padding: 8px 10px 9px;
  border: 1.5px solid var(--vp-c-divider);
  border-top: 4px solid var(--tone);
  border-radius: 6px;
  line-height: 1.4;
  background: var(--vp-c-bg-soft);
}
.left__name {
  font-size: 14px;
  color: var(--tone);
}
.left__holds {
  min-height: 2.8em;
  font-size: 12.5px;
  color: var(--vp-c-text-2);
}
.left__value {
  margin-top: 6px;
  padding: 5px 7px;
  border-radius: 4px;
  font-family: var(--vp-font-family-mono);
  font-size: 12px;
  line-height: 1.5;
  overflow-wrap: anywhere;
  color: var(--vp-c-text-1);
  background: color-mix(in srgb, var(--tone) 12%, var(--vp-c-bg));
}
.left__value span {
  display: block;
  font-weight: 600;
}
.left__line {
  min-height: 2.9em;
  margin-top: 8px;
  font-size: 12.5px;
  color: var(--vp-c-text-2);
}
.left__line--1 {
  font-weight: 600;
  color: var(--vp-c-text-1);
}
.left__line--2 {
  font-weight: 600;
  color: var(--tone);
}
.left__note {
  min-height: 3.2em;
  margin: 10px 0 0;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 14px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.left__note :deep(b) {
  color: var(--vp-c-text-1);
}
@container (max-width: 760px) {
  .left__stores {
    grid-template-columns: repeat(2, 1fr);
  }
}
@container (max-width: 420px) {
  .left__stores {
    grid-template-columns: 1fr;
  }
  .left__holds,
  .left__line {
    min-height: 0;
  }
}
</style>
