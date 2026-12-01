<script setup lang="ts">
// The model of the box office in the notation of the map of the engine: a band per aggregate, and in it what is asked
// (commands), who decides (the aggregate), what happened (events), what follows (tasks) and what people see (views),
// each in the colour of its part. The tasks of the concert send the commands of the fan: that is how the two
// aggregates meet. What a part is, and which chapter declares it, is told in place: the line under the figure, while
// the pointer rests on a part (a tap on a phone). Nothing is a link.
import { computed, ref } from 'vue'
import { PARTS, type PartId } from './parts'

type Item = { name: string; sub?: string; note: string }
type Column = { part: PartId; heading: string; chapter: string }
type Band = { aggregate: string; cells: Item[][] }

// The kinds of part, left to right, with the chapter that declares each.
const COLUMNS: Column[] = [
  { part: 'command', heading: 'Commands', chapter: 'Commands' },
  { part: 'aggregate', heading: 'Aggregate', chapter: 'Aggregate' },
  { part: 'event', heading: 'Events', chapter: 'Events' },
  { part: 'task', heading: 'Tasks', chapter: 'Tasks' },
  { part: 'view', heading: 'Views', chapter: 'Views and queries' },
]

const BANDS: Band[] = [
  {
    aggregate: 'Concert',
    cells: [
      [
        { name: 'AnnounceConcert', note: 'the organiser announces the concert: artist, city, date.' },
        { name: 'BookSeat', note: 'a fan asks for a seat.' },
        { name: 'CancelBooking', note: 'the holder of a ticket gives the seat back.' },
      ],
      [
        {
          name: 'Concert',
          sub: 'its bookings',
          note: 'the concert and every booking by seat; it keeps the rules: a seat is held once, a fan holds at most four tickets, only the holder cancels.',
        },
      ],
      [
        { name: 'ConcertAnnounced', note: 'the concert is open for booking.' },
        { name: 'SeatBooked', note: 'the seat is the fan’s, at the price of its row.' },
        { name: 'BookingCancelled', note: 'the seat is free again; the price paid goes back.' },
      ],
      [
        { name: 'record_ticket', sub: '→ Fan', note: 'after SeatBooked: puts the ticket into the ledger of the fan.' },
        {
          name: 'record_cancellation',
          sub: '→ Fan',
          note: 'after BookingCancelled: takes the ticket out of the ledger of the fan.',
        },
      ],
      [{ name: 'Hall', note: 'the concert as a screen of the box office shows it: its taken seats and its takings.' }],
    ],
  },
  {
    aggregate: 'Fan',
    cells: [
      [
        { name: 'RecordTicket', sub: '← record_ticket', note: 'sent by the task record_ticket, never by a person.' },
        {
          name: 'RecordCancellation',
          sub: '← record_cancellation',
          note: 'sent by the task record_cancellation, never by a person.',
        },
      ],
      [{ name: 'Fan', sub: 'the ledger', note: 'the ledger of one fan: every ticket the fan holds or has given back.' }],
      [
        { name: 'TicketRecorded', note: 'the ticket is in the ledger.' },
        { name: 'TicketCancelled', note: 'the ticket left the ledger.' },
      ],
      [
        { name: 'send_e_ticket', sub: '→ mail', note: 'after TicketRecorded: mails the e-ticket, again later if the mail service refuses.' },
        { name: 'issue_refund', sub: '→ mail', note: 'after TicketCancelled: mails the refund.' },
      ],
      [{ name: 'Wallet', note: 'what a fan sees: the tickets the fan holds, and their total.' }],
    ],
  },
]

// The part under the pointer, and the part tapped last, as "band.column.item".
const hovered = ref('')
const tapped = ref('')
const toldKey = computed(() => hovered.value || tapped.value)
const keyOf = (b: number, c: number, i: number) => `${b}.${c}.${i}`
const told = computed(() => {
  if (!toldKey.value) return undefined
  const [b, c, i] = toldKey.value.split('.').map(Number)
  return { item: BANDS[b].cells[c][i], column: COLUMNS[c] }
})
const tap = (key: string) => (tapped.value = tapped.value === key ? '' : key)
</script>

<template>
  <figure class="model">
    <div class="model__heads">
      <template v-for="(column, c) in COLUMNS" :key="column.part">
        <span v-if="c > 0" />
        <span class="model__heading" :style="{ '--tone': PARTS[column.part].tone }">{{ column.heading }}</span>
      </template>
    </div>
    <section v-for="(band, b) in BANDS" :key="band.aggregate" class="model__band">
      <template v-for="(cell, c) in band.cells" :key="c">
        <span v-if="c > 0" class="model__arrow" aria-hidden="true">→</span>
        <div class="model__cell">
          <span class="model__label" :style="{ '--tone': PARTS[COLUMNS[c].part].tone }">{{ COLUMNS[c].heading }}</span>
          <div
            v-for="(item, i) in cell"
            :key="item.name"
            class="model__item"
            :class="{
              'model__item--aggregate': COLUMNS[c].part === 'aggregate',
              'model__item--told': toldKey === keyOf(b, c, i),
            }"
            :style="{ '--tone': PARTS[COLUMNS[c].part].tone }"
            @mouseenter="hovered = keyOf(b, c, i)"
            @mouseleave="hovered = ''"
            @click="tap(keyOf(b, c, i))"
          >
            <span class="model__name">{{ item.name }}</span>
            <span v-if="item.sub" class="model__sub">{{ item.sub }}</span>
          </div>
        </div>
      </template>
    </section>
    <figcaption class="model__told" :style="{ '--tone': told ? PARTS[told.column.part].tone : 'var(--vp-c-text-3)' }">
      <template v-if="told">
        <strong>{{ told.item.name }}</strong>, {{ PARTS[told.column.part].term.toLowerCase() }} — {{ told.item.note }}
        <span class="model__chapter">Declared in the chapter {{ told.column.chapter }}.</span>
      </template>
      <span v-else class="model__hint">Point at a part, or tap it, to read what it is and which chapter declares it.</span>
    </figcaption>
  </figure>
</template>

<style scoped>
.model {
  margin: 20px 0 24px;
  container-type: inline-size;
}
/* Narrow: a band is a column of its cells, each under its own heading; the shared headings and arrows are hidden. */
.model__heads,
.model__arrow {
  display: none;
}
.model__band {
  display: flex;
  flex-direction: column;
  gap: 10px;
  margin-top: 10px;
  padding: 12px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.model__cell {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  align-items: center;
}
.model__label {
  flex: 0 0 100%;
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--tone);
}
.model__item {
  display: flex;
  flex-direction: column;
  padding: 5px 9px;
  border: 1.5px solid var(--tone);
  border-radius: 7px;
  background: linear-gradient(color-mix(in srgb, var(--tone) 12%, transparent), color-mix(in srgb, var(--tone) 12%, transparent)),
    var(--vp-c-bg);
  cursor: pointer;
  transition: background-color 0.15s;
}
/* The aggregate is the judge: a stronger frame, its name larger. */
.model__item--aggregate {
  border-width: 2px;
  padding: 10px 14px;
}
.model__item--aggregate .model__name {
  font-size: 15px;
  font-weight: 600;
}
.model__item--told {
  background: linear-gradient(color-mix(in srgb, var(--tone) 30%, transparent), color-mix(in srgb, var(--tone) 30%, transparent)),
    var(--vp-c-bg);
}
.model__name {
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  line-height: 1.35;
  color: var(--vp-c-text-1);
  overflow-wrap: anywhere;
}
.model__sub {
  font-size: 11.5px;
  line-height: 1.3;
  color: var(--vp-c-text-2);
}
.model__told {
  min-height: 4.8em;
  margin-top: 12px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--tone);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.model__told strong {
  color: var(--tone);
}
.model__chapter {
  display: block;
  color: var(--vp-c-text-3);
}
.model__hint {
  color: var(--vp-c-text-3);
}
/* Wide: one row per band, a column per kind of part, an arrow between two columns. */
@container (min-width: 760px) {
  .model__heads,
  .model__band {
    display: grid;
    grid-template-columns: 1.15fr 18px 1fr 18px 1.15fr 18px 1.15fr 18px 0.8fr;
    gap: 0 6px;
    align-items: center;
  }
  .model__heads {
    padding: 0 13px;
  }
  .model__heading {
    font-size: 11.5px;
    font-weight: 600;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--tone);
  }
  .model__arrow {
    display: block;
    text-align: center;
    color: var(--vp-c-text-3);
  }
  .model__label {
    display: none;
  }
  .model__cell {
    flex-direction: column;
    align-items: stretch;
  }
}
</style>
