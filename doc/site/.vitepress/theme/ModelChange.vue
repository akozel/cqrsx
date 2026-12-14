<script setup lang="ts">
// What release 2 of the box office (prices in cents) means for every part of its model. The figure shows the model
// of Getting started in the same bands, columns and colours as `BoxOfficeModel`, so that the reader meets the picture
// again. A button lights the parts of one kind of work, each with a line that says what the change means for it, and
// the rest steps back: first where the price lives, then what is never rewritten, the old code that stays, the stored
// data that is moved, the code that simply changes.
//
// Inside every part that stores something stands a tile per shape release 2 declares for it. An outlined tile is a
// shape of release 1 the code still reads, a filled tile is new in release 2, a struck one is a shape of release 1 the
// code reads no more. An event and a task have versions, the state of an aggregate has its version, a view has the
// fields of its document; a command stores nothing and has no tile. A slide lights a tile too: where the work is
// about the old version, the new one steps back.
//
// The names are those of `BoxOfficeModel`: a part added to the model there is added here.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'
import { PARTS, type PartId } from './parts'

type Shape = { label: string; state: 'kept' | 'new' | 'gone' }
type Item = { name: string; shapes?: Shape[] }
type Column = { part: PartId; heading: string }
type Band = { aggregate: string; cells: Item[][] }
// What a slide says of a part: the line under its tiles, and the tiles it lights (all of them when not given).
type Mark = { text: string; lit?: string[] }
type Slide = { button: string; lead: string; says: string; marks: Record<string, Mark> }

const COLUMNS: Column[] = [
  { part: 'command', heading: 'Commands' },
  { part: 'aggregate', heading: 'Aggregate' },
  { part: 'event', heading: 'Events' },
  { part: 'task', heading: 'Tasks' },
  { part: 'view', heading: 'Views' },
]

const V1: Shape = { label: 'v1', state: 'kept' }
const V2: Shape = { label: 'v2', state: 'new' }
const STATE: Shape[] = [
  { label: 'state v1', state: 'gone' },
  { label: 'state v2', state: 'new' },
]
const fields = (old: string): Shape[] => [
  { label: old, state: 'kept' },
  { label: `${old}_cents`, state: 'new' },
]

const BANDS: Band[] = [
  {
    aggregate: 'Concert',
    cells: [
      [{ name: 'AnnounceConcert' }, { name: 'BookSeat' }, { name: 'CancelBooking' }],
      [{ name: 'Concert', shapes: STATE }],
      [
        { name: 'ConcertAnnounced', shapes: [V1] },
        { name: 'SeatBooked', shapes: [V1, V2] },
        { name: 'BookingCancelled', shapes: [V1, V2] },
      ],
      [
        { name: 'record_ticket', shapes: [V1, V2] },
        { name: 'record_cancellation', shapes: [V1, V2] },
      ],
      [{ name: 'Hall', shapes: fields('revenue') }],
    ],
  },
  {
    aggregate: 'Fan',
    cells: [
      [{ name: 'RecordTicket' }, { name: 'RecordCancellation' }],
      [{ name: 'Fan', shapes: STATE }],
      [
        { name: 'TicketRecorded', shapes: [V1, V2] },
        { name: 'TicketCancelled', shapes: [V1, V2] },
      ],
      [
        { name: 'send_e_ticket', shapes: [V1] },
        { name: 'issue_refund', shapes: [V1, V2] },
      ],
      [{ name: 'Wallet', shapes: fields('spent') }],
    ],
  },
]

const EVENTS = ['SeatBooked', 'BookingCancelled', 'TicketRecorded', 'TicketCancelled']
const OLD_TASKS = ['record_ticket', 'record_cancellation', 'issue_refund']
const each = (names: string[], mark: Mark) => Object.fromEntries(names.map((name) => [name, mark]))
const say = (marks: Record<string, string>) => Object.fromEntries(Object.entries(marks).map(([name, text]) => [name, { text }]))

const SLIDES: Slide[] = [
  {
    button: 'THE PRICE',
    lead: 'One number, the whole model.',
    says: 'A command takes the price, the aggregate keeps it, an event records it, a task carries it, a view totals it. Where a part stores the price, release 2 declares a new shape of it: a filled tile. The next four buttons are the four kinds of work.',
    marks: say({
      BookSeat: 'takes the price of the row',
      CancelBooking: 'gives back the price paid',
      Concert: 'keeps the price paid',
      SeatBooked: 'records the price',
      BookingCancelled: 'records the refund',
      record_ticket: 'carries the price',
      record_cancellation: 'carries the refund',
      Hall: 'totals the takings',
      RecordTicket: 'brings the price',
      RecordCancellation: 'brings the refund',
      Fan: 'keeps the price paid',
      TicketRecorded: 'records the price',
      TicketCancelled: 'records the refund',
      issue_refund: 'mails the refund',
      Wallet: 'totals what was spent',
    }),
  },
  {
    button: 'NEVER REWRITTEN',
    lead: 'An event is never changed.',
    says: 'A seat sold at €50 was sold at €50. The events of release 1 stay in the event store as version 1, for ever, and release 2 has to read them. The price in cents is version 2 of the event, for what happens from now on.',
    marks: each(EVENTS, { text: 'stays as written, for ever', lit: ['v1'] }),
  },
  {
    button: 'OLD CODE KEPT',
    lead: 'Some old code is maintained beside the new.',
    says: 'Version 1 of an event stays in the code for ever, with a step to version 2: every event of release 1 is read through it. The handler of version 1 of a task stays until the queue holds no task of that version.',
    marks: {
      ...each(EVENTS, { text: 'v1 kept, read as v2', lit: ['v1'] }),
      ...each(OLD_TASKS, { text: 'handler of v1 kept', lit: ['v1'] }),
    },
  },
  {
    button: 'MOVED TO CENTS',
    lead: 'Some stored data is brought to the new shape.',
    says: 'A snapshot and a document of a view are copies computed from the events, so they can be made again. A snapshot of state version 1 is dropped and computed again; a document moves to the field in cents with its next event, or its view is rebuilt.',
    marks: say({
      Concert: 'snapshot computed again',
      Fan: 'snapshot computed again',
      Hall: 'documents move to cents',
      Wallet: 'documents move to cents',
    }),
  },
  {
    button: 'JUST CHANGED',
    lead: 'The rest is plain code.',
    says: 'A command and its rules live for one call and store nothing, so they have no version. They change as any code does, and the new price list works from the first command after the release.',
    marks: say({ BookSeat: 'code only', CancelBooking: 'code only', RecordTicket: 'code only', RecordCancellation: 'code only' }),
  },
]

// The tiles of the legend: one of each state.
const LEGEND: { shape: Shape; text: string }[] = [
  { shape: { label: 'v1', state: 'kept' }, text: 'of release 1, still read' },
  { shape: { label: 'v2', state: 'new' }, text: 'new in release 2' },
  { shape: { label: 'v1', state: 'gone' }, text: 'of release 1, read no more' },
]

const chosen = ref(0)
const slide = computed(() => SLIDES[chosen.value])
const mark = (name: string) => slide.value.marks[name]
const shapeOff = (name: string, shape: Shape) => {
  const lit = mark(name)?.lit
  return Boolean(lit) && !lit?.includes(shape.label)
}
</script>

<template>
  <figure class="model-change">
    <OperationBar v-model="chosen" :operations="SLIDES.map((each) => each.button)" label="Kind of work" />
    <div class="model-change__heads">
      <template v-for="(column, c) in COLUMNS" :key="column.part">
        <span v-if="c > 0" />
        <span class="model-change__heading" :style="{ '--tone': PARTS[column.part].tone }">{{ column.heading }}</span>
      </template>
    </div>
    <section v-for="band in BANDS" :key="band.aggregate" class="model-change__band">
      <template v-for="(cell, c) in band.cells" :key="c">
        <span v-if="c > 0" class="model-change__arrow" aria-hidden="true">→</span>
        <div class="model-change__cell">
          <span class="model-change__label" :style="{ '--tone': PARTS[COLUMNS[c].part].tone }">{{ COLUMNS[c].heading }}</span>
          <div
            v-for="item in cell"
            :key="item.name"
            class="model-change__item"
            :class="{
              'model-change__item--aggregate': COLUMNS[c].part === 'aggregate',
              'model-change__item--tall': COLUMNS[c].part === 'aggregate' || COLUMNS[c].part === 'view',
              'model-change__item--lit': mark(item.name),
              'model-change__item--off': !mark(item.name),
            }"
            :style="{ '--tone': PARTS[COLUMNS[c].part].tone }"
          >
            <span class="model-change__top">
              <span class="model-change__name">{{ item.name }}</span>
              <span v-if="item.shapes" class="model-change__shapes">
                <span
                  v-for="shape in item.shapes"
                  :key="shape.label"
                  class="model-change__shape"
                  :class="[`model-change__shape--${shape.state}`, { 'model-change__shape--off': shapeOff(item.name, shape) }]"
                  >{{ shape.label }}</span
                >
              </span>
            </span>
            <span class="model-change__mark">{{ mark(item.name)?.text }}</span>
          </div>
        </div>
      </template>
    </section>
    <p class="model-change__legend">
      <span v-for="entry in LEGEND" :key="entry.text" class="model-change__key">
        <span class="model-change__shape" :class="`model-change__shape--${entry.shape.state}`">{{ entry.shape.label }}</span>
        {{ entry.text }}
      </span>
    </p>
    <figcaption class="model-change__told">
      <strong>{{ slide.lead }}</strong> {{ slide.says }}
    </figcaption>
  </figure>
</template>

<style scoped>
.model-change {
  margin: 16px 0 24px;
  container-type: inline-size;
}
/* Narrow: a band is a column of its cells, each under its own heading; the shared headings and arrows are hidden. */
.model-change__heads,
.model-change__arrow {
  display: none;
}
.model-change__band {
  display: flex;
  flex-direction: column;
  gap: 10px;
  margin-top: 10px;
  padding: 12px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.model-change__cell {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.model-change__label,
.model-change__heading {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--tone);
}
/* A part: its name with its tiles, and under them what the slide says of it. */
.model-change__item {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 5px 9px 6px;
  border: 1.5px solid var(--tone);
  border-radius: 7px;
  background: linear-gradient(color-mix(in srgb, var(--tone) 12%, transparent), color-mix(in srgb, var(--tone) 12%, transparent)),
    var(--vp-c-bg);
  transition:
    opacity 0.2s,
    box-shadow 0.2s;
}
.model-change__item--aggregate {
  border-width: 2px;
}
.model-change__item--lit {
  box-shadow: 0 0 0 1px var(--tone);
  background: linear-gradient(color-mix(in srgb, var(--tone) 24%, transparent), color-mix(in srgb, var(--tone) 24%, transparent)),
    var(--vp-c-bg);
}
.model-change__item--lit .model-change__name {
  font-weight: 600;
}
.model-change__item--off {
  opacity: 0.4;
}
/* Narrow: the name on the left, its tiles on the right. */
.model-change__top {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 4px 8px;
}
.model-change__name {
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  line-height: 1.35;
  color: var(--vp-c-text-1);
}
.model-change__item--aggregate .model-change__name {
  font-size: 15px;
  font-weight: 600;
}
.model-change__shapes {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}
/* A tile: one shape the code declares for what the part stores. */
.model-change__shape {
  padding: 0 6px;
  border: 1px solid var(--tone, var(--vp-c-text-2));
  border-radius: 4px;
  font-family: var(--vp-font-family-mono);
  font-size: 11px;
  line-height: 1.6;
  white-space: nowrap;
  color: var(--vp-c-text-1);
  background: var(--vp-c-bg);
  transition: opacity 0.2s;
}
.model-change__shape--new {
  font-weight: 700;
  color: var(--vp-c-white);
  background: var(--tone, var(--vp-c-text-2));
}
.model-change__shape--gone {
  border-style: dashed;
  border-color: var(--vp-c-text-3);
  text-decoration: line-through;
  color: var(--vp-c-text-3);
}
.model-change__shape--off {
  opacity: 0.35;
}
/* The line of the slide is kept on every part, so that nothing moves from slide to slide. */
.model-change__mark {
  min-height: 1.35em;
  font-size: 11.5px;
  line-height: 1.35;
  color: var(--vp-c-text-1);
}
.vp-doc .model-change__legend {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 18px;
  margin: 10px 0 0;
  font-size: 12.5px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.model-change__key {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
/* Five lines are kept, so that the page does not jump from slide to slide. */
.model-change__told {
  min-height: 8em;
  margin-top: 12px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--vp-c-text-3);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.model-change__told strong {
  color: var(--vp-c-text-1);
}
/* Wide: one row per band, a column per kind of part, an arrow between two columns; the tiles under the name. */
@container (min-width: 760px) {
  .model-change__heads,
  .model-change__band {
    display: grid;
    grid-template-columns: 1.15fr 18px 1fr 18px 1.15fr 18px 1.15fr 18px 0.8fr;
    gap: 0 6px;
    align-items: center;
  }
  .model-change__heads {
    margin-top: 10px;
    padding: 0 13px;
  }
  .model-change__band {
    margin-top: 6px;
  }
  .model-change__arrow {
    display: block;
    text-align: center;
    color: var(--vp-c-text-3);
  }
  .model-change__label {
    display: none;
  }
  .model-change__top {
    flex-direction: column;
    align-items: flex-start;
    gap: 3px;
  }
  .model-change__item--aggregate {
    padding: 9px 12px 10px;
  }
  /* The aggregate and the view stand alone in their columns, which are narrow: their line may take two. */
  .model-change__item--tall .model-change__mark {
    min-height: 2.7em;
  }
  .model-change__told {
    min-height: 6.4em;
  }
}
</style>
