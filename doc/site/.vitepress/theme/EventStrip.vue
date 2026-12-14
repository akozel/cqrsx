<script setup lang="ts">
// The events of one concert in the order they were written, with the start of release 2 as a dashed line between them:
// what release 1 wrote stands on the left, what release 2 writes on the right. Over and under the events stand the
// things that belong to them: a snapshot, the load of a command, the tasks, the rules that decided. The events never
// move: a slide changes which of them are written and what stands around them. The events are those of `metallica`
// in the example's history (tests/release.rs) and of its walk-through (README).
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

type Tone = 'grey' | 'green' | 'indigo' | 'plum' | 'amber' | 'red'
type Cell = { id: string; sub: string }
// A band spans the events `from..=to`, by their place in `cells`.
// `off` says why the code does not use the thing: its text is crossed out, the reason is not.
type Band = { from: number; to: number; text: string; tone: Tone; off?: string }
type Slide = {
  button: string
  written: number
  above?: Band[]
  below?: Band[]
  outcome?: { ok: boolean; text: string; detail?: string }
  note: string
}
type Scene = { cells: Cell[]; release2: number; aboveLabel?: string; belowLabel?: string; slides: Slide[] }

const TONES: Record<Tone, string> = {
  grey: '#64748b',
  green: '#16a34a',
  indigo: '#6366f1',
  plum: '#a3366f',
  amber: '#d97706',
  red: '#dc2626',
}

const SCENES: Record<string, Scene> = {
  // Aggregates: a snapshot of another state version is not used, and the first load reads the whole history.
  snapshot: {
    cells: [
      { id: '#1', sub: 'v1' },
      { id: '…', sub: '#2–#9' },
      { id: '#10', sub: 'v1' },
      { id: '#11', sub: 'v1' },
      { id: '#12', sub: 'v2' },
      { id: '#13', sub: 'v2' },
    ],
    release2: 4,
    aboveLabel: 'the snapshot',
    belowLabel: 'the events a command reads to load the concert',
    slides: [
      {
        button: 'RELEASE 1',
        written: 4,
        above: [{ from: 0, to: 2, text: 'state version 1', tone: 'indigo' }],
        below: [{ from: 3, to: 3, text: '1 event', tone: 'grey' }],
        note: '<b>A load of release 1</b> takes the snapshot saved after event #10 and reads the one event after it.',
      },
      {
        button: 'RELEASE 2: THE FIRST COMMAND',
        written: 5,
        above: [{ from: 0, to: 2, text: 'state version 1', tone: 'indigo', off: 'not used' }],
        below: [{ from: 0, to: 3, text: '11 events', tone: 'grey' }],
        note: '<b>The first command of a concert after the release</b> reads the whole history, 11 events: other code computed the snapshot. The command writes event #12 and, with it, a snapshot of release 2.',
      },
      {
        button: 'RELEASE 2: THE NEXT COMMAND',
        written: 6,
        above: [{ from: 0, to: 4, text: 'state version 2', tone: 'indigo' }],
        note: '<b>The next command</b> takes the new snapshot and reads no event at all. The change cost one full load per concert.',
      },
    ],
  },
  // Commands: a new rule holds for the commands after the release; an accepted event stays a fact.
  rule: {
    cells: [
      { id: '#2', sub: 'E5 at €50' },
      { id: '…', sub: '#3–#9' },
      { id: '#10', sub: 'E1 at €50' },
      { id: '#11', sub: 'E2 at €50' },
      { id: '#12', sub: 'D1 at €50.90' },
    ],
    release2: 4,
    aboveLabel: 'the prices the bookings were decided at',
    slides: [
      {
        button: 'RELEASE 1',
        written: 4,
        above: [{ from: 0, to: 3, text: 'the prices of release 1', tone: 'amber' }],
        note: '<b>Release 1</b> sells a seat of row E at €50. A booking is an event that holds the price its command was decided at.',
      },
      {
        button: 'RELEASE 2',
        written: 5,
        above: [
          { from: 0, to: 3, text: 'the prices of release 1', tone: 'amber' },
          { from: 4, to: 4, text: 'of release 2', tone: 'amber' },
        ],
        below: [{ from: 0, to: 3, text: 'facts: not decided again', tone: 'green' }],
        note: '<b>Release 2</b> sells rows D and E at €50.90. The new price holds for the commands that come after the release. Event #10 still says €50: Dino paid €50 for E1, and a refund returns what the event says.',
      },
    ],
  },
  // Tasks: a reaction runs once, when its event is written.
  reaction: {
    cells: [
      { id: '#10', sub: 'E1 · v1' },
      { id: '#11', sub: 'E2 · v1' },
      { id: '#12', sub: 'D1 · v2' },
      { id: '#13', sub: 'D2 · v2' },
    ],
    release2: 2,
    belowLabel: 'the tasks record_ticket, planned with their events',
    slides: [
      {
        button: 'RELEASE 1',
        written: 2,
        below: [
          { from: 0, to: 0, text: 'version 1 · done', tone: 'plum' },
          { from: 1, to: 1, text: 'version 1 · waits', tone: 'plum' },
        ],
        note: '<b>A reaction runs once</b>, when its event is written, and the task is stored with the event. Release 1 planned a task of version 1 for each booking; the task of #11 still waits.',
      },
      {
        button: 'RELEASE 2',
        written: 4,
        below: [
          { from: 0, to: 0, text: 'version 1 · done', tone: 'plum' },
          { from: 1, to: 1, text: 'version 1 · waits', tone: 'plum' },
          { from: 2, to: 2, text: 'version 2', tone: 'plum' },
          { from: 3, to: 3, text: 'version 2', tone: 'plum' },
        ],
        note: '<b>The reaction of release 2</b> plans tasks of version 2, for the events release 2 writes. The events of release 1 keep the tasks they have: no event is reacted to again.',
      },
    ],
  },
  // Releasing: the first event of a new version closes the way back.
  rollback: {
    cells: [
      { id: '#1', sub: 'v1' },
      { id: '…', sub: '#2–#10' },
      { id: '#11', sub: 'v1' },
      { id: '#12', sub: 'v2' },
    ],
    release2: 3,
    belowLabel: 'the formats the build of release 1 finds when it starts again',
    slides: [
      {
        button: 'BEFORE THE FIRST NEW EVENT',
        written: 3,
        below: [{ from: 0, to: 2, text: 'version 1 only', tone: 'grey' }],
        outcome: { ok: true, text: 'the build of release 1 starts' },
        note: '<b>The way back is open</b> while release 2 has written no event of a new version or of a new type: the event store holds nothing that release 1 does not read.',
      },
      {
        button: 'AFTER IT',
        written: 4,
        below: [
          { from: 0, to: 2, text: 'version 1', tone: 'grey' },
          { from: 3, to: 3, text: 'SeatBooked v2', tone: 'red' },
        ],
        outcome: {
          ok: false,
          text: 'the build of release 1 does not start · exit code 70',
          detail: 'the journal of `Concert` holds formats this build does not read: SeatBooked v2',
        },
        note: '<b>The way back is closed</b> by the first event of version 2. From here the way is forward: the next release corrects the mistake.',
      },
    ],
  },
}

const props = defineProps<{ scene: string }>()
const scene = computed(() => SCENES[props.scene])
const index = ref(0)
const slide = computed(() => scene.value.slides[index.value])
const count = computed(() => scene.value.cells.length)

const span = (from: number, to: number) => `${from + 1} / ${to + 2}`
const band = (b: Band) => ({ gridColumn: span(b.from, b.to), '--tone': TONES[b.tone] })
</script>

<template>
  <figure class="strip">
    <OperationBar v-model="index" :operations="scene.slides.map((s) => s.button)" label="Release" />

    <div class="strip__box">
      <div class="strip__grid" :style="{ '--n': count }">
        <i class="strip__line" :style="{ left: `${(scene.release2 / count) * 100}%` }" />

        <span class="strip__group" :style="{ gridColumn: span(0, scene.release2 - 1) }">written by release 1</span>
        <span class="strip__group strip__group--2" :style="{ gridColumn: span(scene.release2, count - 1) }">by release 2</span>

        <span v-if="scene.aboveLabel" class="strip__label strip__label--above">{{ scene.aboveLabel }}</span>
        <div v-if="scene.aboveLabel" class="strip__bands strip__bands--above">
          <span v-for="b in slide.above ?? []" :key="b.text" class="strip__band" :class="{ 'is-off': b.off }" :style="band(b)"
            ><s v-if="b.off">{{ b.text }}</s><template v-else>{{ b.text }}</template><template v-if="b.off"> · {{ b.off }}</template></span
          >
        </div>

        <span
          v-for="(cell, i) in scene.cells"
          :key="cell.id"
          class="strip__cell"
          :class="{ 'is-new': i >= scene.release2, 'is-gap': cell.id === '…', 'is-unwritten': i >= slide.written }"
          :style="{ gridColumn: span(i, i) }"
        >
          <b>{{ cell.id }}</b>
          <span>{{ cell.sub }}</span>
        </span>

        <span v-if="scene.belowLabel" class="strip__label strip__label--below">{{ scene.belowLabel }}</span>
        <div v-if="scene.belowLabel || scene.slides.some((s) => s.below)" class="strip__bands strip__bands--below">
          <span v-for="b in slide.below ?? []" :key="b.text + b.from" class="strip__band" :style="band(b)">{{ b.text }}</span>
        </div>
      </div>

      <div v-if="slide.outcome" class="strip__outcome" :class="slide.outcome.ok ? 'is-ok' : 'is-bad'">
        <b>{{ slide.outcome.text }}</b>
        <code v-if="slide.outcome.detail">{{ slide.outcome.detail }}</code>
      </div>
    </div>

    <p class="strip__note" v-html="slide.note" />
  </figure>
</template>

<style scoped>
.strip {
  container-type: inline-size;
  margin: 24px 0;
  --event: #16a34a;
}
.strip__box {
  margin-top: 12px;
  padding: 10px 12px 12px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  background: var(--vp-c-bg-soft);
}
.strip__grid {
  position: relative;
  display: grid;
  grid-template-columns: repeat(var(--n), minmax(0, 1fr));
  row-gap: 5px;
}
/* The start of release 2: one dashed line through the whole figure. */
.strip__line {
  position: absolute;
  top: 0;
  bottom: 0;
  border-left: 1.5px dashed var(--vp-c-text-3);
}
.strip__group,
.strip__label {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.strip__group {
  grid-row: 1;
  padding: 0 4px 2px;
}
.strip__group--2 {
  padding-left: 9px;
  color: var(--event);
}
/* A caption of a row stands over the line of the release, not under it. */
.strip__label {
  position: relative;
  z-index: 1;
  grid-column: 1 / -1;
  justify-self: start;
  padding: 0 4px;
  background: var(--vp-c-bg-soft);
  font-weight: 500;
  letter-spacing: 0.02em;
  text-transform: none;
  color: var(--vp-c-text-3);
}
.strip__label--above {
  grid-row: 2;
}
.strip__label--below {
  grid-row: 5;
  margin-top: 4px;
}
.strip__bands {
  display: grid;
  grid-column: 1 / -1;
  grid-template-columns: subgrid;
  min-height: 26px;
}
.strip__bands--above {
  grid-row: 3;
}
.strip__bands--below {
  grid-row: 6;
}
.strip__band {
  margin: 0 3px;
  padding: 3px 6px;
  border-radius: 4px;
  font-size: 12px;
  font-weight: 600;
  line-height: 1.5;
  text-align: center;
  color: #fff;
  background: var(--tone);
}
/* A thing the code does not use: it is still there, crossed out. */
.strip__band.is-off {
  border: 1.5px dashed var(--tone);
  padding: 1.5px 6px;
  color: var(--tone);
  background: none;
}
.strip__cell {
  grid-row: 4;
  display: flex;
  flex-direction: column;
  align-items: center;
  margin: 0 3px;
  padding: 5px 2px;
  border: 1.5px solid color-mix(in srgb, var(--vp-c-text-3) 55%, transparent);
  border-radius: 5px;
  font-family: var(--vp-font-family-mono);
  line-height: 1.35;
  text-align: center;
  color: var(--vp-c-text-1);
  background: color-mix(in srgb, var(--vp-c-text-3) 14%, var(--vp-c-bg));
  transition:
    opacity 0.2s,
    background-color 0.2s;
}
.strip__cell b {
  font-size: 13px;
}
.strip__cell span {
  font-size: 11px;
  color: var(--vp-c-text-2);
}
.strip__cell.is-new {
  border-color: var(--event);
  background: color-mix(in srgb, var(--event) 16%, var(--vp-c-bg));
}
.strip__cell.is-gap {
  border-style: dotted;
  background: none;
}
/* An event that is not written yet keeps its place, empty. */
.strip__cell.is-unwritten {
  border-style: dashed;
  border-color: var(--vp-c-divider);
  background: none;
  opacity: 0.45;
}
.strip__outcome {
  display: flex;
  flex-direction: column;
  gap: 2px;
  margin-top: 10px;
  padding: 7px 10px;
  border: 1.5px solid var(--tone);
  border-radius: 5px;
  background: color-mix(in srgb, var(--tone) 10%, var(--vp-c-bg));
}
.strip__outcome.is-ok {
  --tone: #16a34a;
}
.strip__outcome.is-bad {
  --tone: #dc2626;
}
.strip__outcome b {
  font-size: 12px;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--tone);
}
.strip__outcome code {
  padding: 0;
  font-size: 12px;
  overflow-wrap: anywhere;
  color: var(--vp-c-text-1);
  background: none;
}
.strip__note {
  min-height: 4.8em;
  margin: 10px 0 0;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 14px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.strip__note :deep(b) {
  color: var(--vp-c-text-1);
}
@container (max-width: 480px) {
  .strip__cell b {
    font-size: 12px;
  }
  .strip__cell span,
  .strip__band {
    font-size: 10.5px;
  }
  .strip__band {
    padding: 3px 2px;
  }
  .strip__group {
    font-size: 10px;
    letter-spacing: 0.03em;
  }
}
</style>
