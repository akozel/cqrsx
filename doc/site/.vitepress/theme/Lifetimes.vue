<script setup lang="ts">
// How long each thing an application holds lives, drawn over the releases of its code. Time goes to the right; a
// dashed line is the start of a release, where the code is replaced. A command lives for one call and never crosses a
// line; a task may cross one; a snapshot and a document of a view end soon after a line and are computed again; an
// event crosses every line. The figure stands still: a button (or `lit`, on the page of one part) lights one lifetime.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

type LifeId = 'call' | 'done' | 'computed' | 'ever'
type Mark = { from: number; to?: number; lane: number; tone: string; text?: string; open?: boolean }
type Row = { id: LifeId; button: string; name: string; parts: string; lanes: number; marks: Mark[]; note: string }

const props = defineProps<{ lit?: LifeId }>()

// The starts of releases 2 and 3, in percent of the track.
const LINES = [34, 68]
const AMBER = '#d97706'
const PLUM = '#a3366f'
const INDIGO = '#6366f1'
const SKY = '#0284c7'
const GREEN = '#16a34a'

const dot = (from: number): Mark => ({ from, lane: 0, tone: AMBER })
const task = (from: number, to: number): Mark => ({ from, to, lane: 0, tone: PLUM })

const ROWS: Row[] = [
  {
    id: 'call',
    button: 'ONE CALL',
    name: 'One call',
    parts: 'a command, a rule, a query',
    lanes: 1,
    marks: [5, 12, 21, 29, 40, 47, 56, 63, 74, 83, 92].map(dot),
    note: '<b>One call.</b> A command, its rules and a query live while the call runs. Nothing stores them, so they change as any code does.',
  },
  {
    id: 'done',
    button: 'UNTIL DONE',
    name: 'Until it is done',
    parts: 'a task in the queue',
    lanes: 1,
    marks: [task(3, 8), task(14, 19), task(29, 39), task(46, 51), task(57, 62), task(76, 81), task(88, 93)],
    note: '<b>Until it is done.</b> A task waits in the queue from its event until its handler finishes. A task written by release 1 may run in release 2, so the handler of its version stays until no such task is left.',
  },
  {
    id: 'computed',
    button: 'UNTIL COMPUTED AGAIN',
    name: 'Until it is computed again',
    parts: 'a snapshot, a document of a view',
    lanes: 2,
    marks: [
      { from: 8, to: 36.5, lane: 0, tone: INDIGO, text: 'snapshot' },
      { from: 37.5, lane: 0, tone: INDIGO, text: 'computed again', open: true },
      { from: 5, to: 43, lane: 1, tone: SKY, text: 'document' },
      { from: 44, lane: 1, tone: SKY, text: 'computed again', open: true },
    ],
    note: '<b>Until it is computed again.</b> A snapshot and a document of a view are copies made from the events. The copy of an old release is dropped, and the new code computes its own.',
  },
  {
    id: 'ever',
    button: 'FOR EVER',
    name: 'For ever',
    parts: 'an event',
    lanes: 3,
    marks: [
      { from: 6, lane: 0, tone: GREEN, text: 'event', open: true },
      { from: 22, lane: 1, tone: GREEN, text: 'event', open: true },
      { from: 48, lane: 2, tone: GREEN, text: 'event', open: true },
    ],
    note: '<b>For ever.</b> An event is never rewritten and never deleted. Every later release reads it, as its current version.',
  },
]

const chosen = ref(0)
const lit = computed<LifeId>(() => props.lit ?? ROWS[chosen.value].id)
const note = computed(() => ROWS.find((row) => row.id === lit.value)?.note ?? '')

function place(mark: Mark) {
  const style: Record<string, string> = { left: `${mark.from}%`, top: `${mark.lane * 22}px`, '--tone': mark.tone }
  if (mark.to !== undefined) style.width = `${mark.to - mark.from}%`
  else if (mark.open) style.right = '0'
  return style
}
</script>

<template>
  <figure class="life">
    <OperationBar v-if="!props.lit" v-model="chosen" :operations="ROWS.map((row) => row.button)" label="Lifetime" />

    <div class="life__rows">
      <div class="life__row life__row--head">
        <span class="life__caption">the code that runs</span>
        <div class="life__track life__track--head">
          <span v-for="(release, i) in ['release 1', 'release 2', 'release 3']" :key="release" class="life__release" :style="{ left: `${[0, ...LINES][i]}%` }">{{ release }}</span>
        </div>
      </div>

      <div v-for="row in ROWS" :key="row.id" class="life__row" :class="{ 'is-lit': row.id === lit }">
        <div class="life__name">
          <b>{{ row.name }}</b>
          <span>{{ row.parts }}</span>
        </div>
        <div class="life__track" :style="{ height: `${row.lanes * 22 - 4}px` }">
          <i v-for="line in LINES" :key="line" class="life__line" :style="{ left: `${line}%` }" />
          <span
            v-for="(mark, i) in row.marks"
            :key="i"
            class="life__mark"
            :class="{ 'life__mark--dot': mark.to === undefined && !mark.open, 'life__mark--open': mark.open }"
            :style="place(mark)"
            >{{ mark.text }}</span
          >
        </div>
      </div>
    </div>

    <p class="life__note" v-html="note" />
  </figure>
</template>

<style scoped>
.life {
  container-type: inline-size;
  margin: 24px 0;
}
.life__rows {
  margin-top: 12px;
  padding: 10px 14px 12px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  background: var(--vp-c-bg-soft);
}
.life__row {
  display: grid;
  grid-template-columns: 210px 1fr;
  gap: 14px;
  align-items: center;
  padding: 9px 0;
  border-top: 1px solid var(--vp-c-divider);
  opacity: 0.34;
  transition: opacity 0.2s;
}
.life__row--head {
  padding: 0 0 6px;
  border-top: 0;
  opacity: 1;
}
.life__row.is-lit {
  opacity: 1;
}
.life__caption,
.life__release {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.life__name {
  line-height: 1.35;
}
.life__name b {
  display: block;
  font-size: 14px;
  color: var(--vp-c-text-1);
}
.life__name span {
  font-size: 13px;
  color: var(--vp-c-text-2);
}
.life__track {
  position: relative;
}
.life__track--head {
  height: 18px;
}
.life__release {
  position: absolute;
  top: 0;
  padding-left: 6px;
  white-space: nowrap;
}
/* The start of a release: the line runs through the gaps between the rows, so it reads as one line of the figure. */
.life__line {
  position: absolute;
  top: -10px;
  bottom: -10px;
  border-left: 1.5px dashed var(--vp-c-text-3);
}
.life__mark {
  position: absolute;
  height: 18px;
  padding: 0 7px;
  overflow: hidden;
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
  line-height: 18px;
  white-space: nowrap;
  text-overflow: ellipsis;
  color: #fff;
  background: var(--tone);
}
.life__mark--dot {
  width: 10px;
  height: 10px;
  margin: 4px 0 0 -5px;
  padding: 0;
  border-radius: 50%;
}
/* A mark that never ends: an arrow at the edge of the figure. */
.life__mark--open {
  padding-right: 14px;
  border-radius: 4px 0 0 4px;
  clip-path: polygon(0 0, calc(100% - 9px) 0, 100% 50%, calc(100% - 9px) 100%, 0 100%);
}
.life__note {
  min-height: 3.2em;
  margin: 10px 0 0;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 14px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.life__note :deep(b) {
  color: var(--vp-c-text-1);
}
/* A phone: the name of a lifetime stands over its track. */
@container (max-width: 600px) {
  .life__row {
    grid-template-columns: 1fr;
    gap: 6px;
  }
  .life__caption {
    display: none;
  }
  .life__name span {
    margin-left: 6px;
  }
  .life__name b {
    display: inline;
  }
  .life__line {
    top: -6px;
    bottom: -6px;
  }
}
</style>
