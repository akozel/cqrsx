<script setup lang="ts">
// The business of the box office, an action at a time: what comes in, what the concert keeps, what follows by itself.
// The language is that of the introduction: a colour is an entity (the concert indigo, a booking green, the fan's
// ledger amber), a document is a white sheet whose fields carry the colour of their entity, what takes no part steps
// back. The figure stands still: an action changes what is lit and which seat is taken, never where things are. What a
// part is, is told in place: the line under the figure gives the action and its rules, and, while the pointer rests on
// a part (a tap on a phone), what that part is. Nothing is a link.
import { computed, ref, watch } from 'vue'
import OperationBar from './OperationBar.vue'

type Entity = 'concert' | 'booking' | 'fan'
type Sheet = { title: string; from: string; blocks: { of: Entity; fields: string[] }[] }
type Action = {
  name: string
  verb: string
  document: Sheet
  // The seats taken after the action, by seat: the emoji of the holder; the seat the action touches is lit.
  taken: Record<string, string>
  touched?: string
  announced: boolean
  wallet?: { lines: string[]; total: string }
  mail?: string
  says: string
  rules: string[]
}

const ROWS = ['A', 'B', 'C', 'D', 'E']
const SEATS = [1, 2, 3, 4, 5, 6, 7, 8]
const PRICE: Record<string, string> = { A: '€120', B: '€80', C: '€80', D: '€50', E: '€50' }
// Two seats held by Panda, so that the hall is not empty after the first booking.
const OTHERS = { A2: '🐼', C6: '🐼' }

const ACTIONS: Action[] = [
  {
    name: 'ANNOUNCE',
    verb: 'announce',
    document: { title: 'Announcement', from: 'from the organiser', blocks: [{ of: 'concert', fields: ['artist', 'city', 'date'] }] },
    taken: {},
    announced: true,
    says: 'The organiser announces a concert. Its hall opens with all forty seats free.',
    rules: ['A concert is announced once.'],
  },
  {
    name: 'BOOK A SEAT',
    verb: 'book',
    document: {
      title: 'Booking',
      from: 'from a fan',
      blocks: [
        { of: 'concert', fields: ['concertId'] },
        { of: 'booking', fields: ['seat', 'fanId', 'fanName'] },
      ],
    },
    taken: { ...OTHERS, B4: '🦊' },
    touched: 'B4',
    announced: true,
    wallet: { lines: ['B4 · €80'], total: '€80' },
    mail: 'e-ticket for B4',
    says: '🦊 Fox books seat B4, at the price of row B. Then, by itself, the ticket goes into Fox’s wallet and an e-ticket goes out by mail.',
    rules: [
      'The concert is announced.',
      'The seat exists and is free.',
      'A fan holds at most four tickets of a concert.',
    ],
  },
  {
    name: 'CANCEL A BOOKING',
    verb: 'cancel',
    document: {
      title: 'Cancellation',
      from: 'from the fan',
      blocks: [
        { of: 'concert', fields: ['concertId'] },
        { of: 'booking', fields: ['seat', 'fanId'] },
      ],
    },
    taken: { ...OTHERS },
    touched: 'B4',
    announced: true,
    wallet: { lines: ['B4 · cancelled'], total: '€0' },
    mail: 'refund of €80',
    says: '🦊 Fox cancels the booking of B4, and the seat is free again. Then, by itself, the ticket leaves Fox’s wallet and the price that was paid goes back by mail.',
    rules: ['Somebody holds the seat.', 'Only the holder of the ticket cancels it.'],
  },
]

// What every part of the figure is: told while the pointer rests on the part.
const PARTS = {
  document: 'what a person sends for one action: its fields and nothing more.',
  concert:
    'keeps its rules and everything they need: what the concert is, and every booking by seat. Every action asks the concert, and the concert may refuse.',
  wallet: 'what a fan sees: the tickets the fan holds, and their total.',
  mail: 'the letters to a fan: an e-ticket after a booking, a refund after a cancellation. A mail service that refuses is asked again later.',
} as const
type PartId = keyof typeof PARTS
const TITLES: Record<PartId, string> = { document: 'A document', concert: 'The concert', wallet: 'The wallet', mail: 'The mail' }

const chosen = ref(0)
const action = computed(() => ACTIONS[chosen.value])
const hovered = ref<PartId | ''>('')
const tapped = ref<PartId | ''>('')
watch(chosen, () => (tapped.value = ''))
const told = computed<PartId | ''>(() => hovered.value || tapped.value)
const tap = (id: PartId) => (tapped.value = tapped.value === id ? '' : id)
const point = (id: PartId) => ({
  onMouseenter: () => (hovered.value = id),
  onMouseleave: () => (hovered.value = ''),
  onClick: () => tap(id),
})

const seatClass = (id: string) => {
  const holder = action.value.taken[id]
  return {
    'box-office__seat--taken': Boolean(holder),
    'box-office__seat--touched': id === action.value.touched,
  }
}
// Nothing follows an announcement: the column of what follows steps back.
const follows = computed(() => Boolean(action.value.wallet))
</script>

<template>
  <figure class="box-office">
    <OperationBar v-model="chosen" :operations="ACTIONS.map((each) => each.name)" label="Action" />
    <div class="box-office__board">
      <section class="box-office__column">
        <h4 class="box-office__heading">Comes in</h4>
        <div
          class="box-office__sheet"
          :class="{ 'box-office__part--told': told === 'document' }"
          v-bind="point('document')"
        >
          <span class="box-office__title">{{ action.document.title }}</span>
          <span class="box-office__from">{{ action.document.from }}</span>
          <span
            v-for="block in action.document.blocks"
            :key="block.of"
            class="box-office__block"
            :style="{ background: `var(--${block.of}-soft)` }"
          >
            <span v-for="field in block.fields" :key="field">{{ field }}</span>
          </span>
        </div>
      </section>

      <div class="box-office__arrow"><span>{{ action.verb }}</span></div>

      <section class="box-office__column">
        <h4 class="box-office__heading">Is kept</h4>
        <div
          class="box-office__concert"
          :class="{ 'box-office__part--told': told === 'concert' }"
          v-bind="point('concert')"
        >
          <span class="box-office__title">Concert</span>
          <span class="box-office__block box-office__info" :style="{ background: 'var(--concert-soft)' }">
            <span>artist · city · date</span>
          </span>
          <div class="box-office__hall" role="img" aria-label="The hall: rows A to E, eight seats each">
            <template v-for="row in ROWS" :key="row">
              <span class="box-office__row">{{ row }}</span>
              <span
                v-for="n in SEATS"
                :key="`${row}${n}`"
                class="box-office__seat"
                :class="seatClass(`${row}${n}`)"
              >
                {{ action.taken[`${row}${n}`] ?? '' }}
              </span>
              <span class="box-office__price">{{ PRICE[row] }}</span>
            </template>
          </div>
          <span class="box-office__legend">
            <span class="box-office__key" /> a booking: seat, fan, price paid
          </span>
        </div>
      </section>

      <div class="box-office__arrow" :class="{ 'box-office__arrow--off': !follows }"><span>then</span></div>

      <section class="box-office__column" :class="{ 'box-office__column--off': !follows }">
        <h4 class="box-office__heading">Follows</h4>
        <div class="box-office__sheet" :class="{ 'box-office__part--told': told === 'wallet' }" v-bind="point('wallet')">
          <span class="box-office__title">🦊 Fox’s wallet</span>
          <span class="box-office__from">for the fan</span>
          <span class="box-office__block" :style="{ background: 'var(--fan-soft)' }">
            <span v-for="line in action.wallet?.lines ?? ['no tickets']" :key="line">{{ line }}</span>
            <span>total {{ action.wallet?.total ?? '€0' }}</span>
          </span>
        </div>
        <div class="box-office__sheet" :class="{ 'box-office__part--told': told === 'mail' }" v-bind="point('mail')">
          <span class="box-office__title">Mail</span>
          <span class="box-office__from">to the fan</span>
          <span class="box-office__block" :style="{ background: 'var(--fan-soft)' }">
            <span>{{ action.mail ?? 'nothing' }}</span>
          </span>
        </div>
      </section>
    </div>

    <figcaption class="box-office__told">
      <template v-if="told">
        <strong>{{ TITLES[told] }}</strong> — {{ PARTS[told] }}
      </template>
      <template v-else>
        {{ action.says }}
        <span class="box-office__rules"><strong>Rules:</strong> {{ action.rules.join(' ') }}</span>
      </template>
    </figcaption>
  </figure>
</template>

<style scoped>
.box-office {
  margin: 16px 0;
  container-type: inline-size;
  /* The colour of each entity: solid for the entity itself, soft for a field that belongs to it. */
  --concert: var(--vp-c-indigo-3);
  --concert-soft: rgba(100, 108, 255, 0.2);
  --booking: var(--vp-c-green-3);
  --booking-soft: rgba(16, 185, 129, 0.24);
  --fan-soft: rgba(234, 179, 8, 0.24);
}
.box-office__board {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  margin-top: 14px;
}
.box-office__column {
  display: flex;
  flex-direction: column;
  gap: 8px;
  transition: opacity 0.2s;
}
.box-office__column--off {
  opacity: 0.35;
}
.vp-doc .box-office__heading {
  margin: 0;
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--vp-c-text-3);
}
/* A white sheet, as the documents of the introduction. */
.box-office__sheet,
.box-office__concert {
  display: flex;
  flex-direction: column;
  padding: 8px 10px 10px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 6px;
  line-height: 1.45;
  background: var(--vp-c-bg);
  cursor: pointer;
  transition: box-shadow 0.15s;
}
/* The concert is the entity itself: in its colour. */
.box-office__concert {
  border: 2px solid var(--concert);
}
.box-office__part--told {
  box-shadow: 0 0 0 2px var(--vp-c-brand-1);
}
.box-office__title {
  font-size: 14px;
  font-weight: 600;
}
.box-office__from {
  font-size: 12px;
  color: var(--vp-c-text-2);
}
.box-office__block {
  display: flex;
  flex-direction: column;
  margin-top: 6px;
  padding: 2px 8px;
  border-radius: 4px;
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  line-height: 1.65;
  color: var(--vp-c-text-1);
}
/* The hall: a row letter, eight seats, the price of the row. */
.box-office__hall {
  display: grid;
  grid-template-columns: 16px repeat(8, minmax(0, 24px)) 32px;
  gap: 3px;
  justify-content: center;
  margin-top: 8px;
  font-family: var(--vp-font-family-mono);
  font-size: 11px;
}
.box-office__row,
.box-office__price {
  align-self: center;
  color: var(--vp-c-text-3);
}
.box-office__price {
  text-align: right;
}
.box-office__seat {
  display: flex;
  align-items: center;
  justify-content: center;
  aspect-ratio: 1;
  border: 1px solid var(--vp-c-divider);
  border-radius: 4px;
  font-size: 13px;
  line-height: 1;
  color: var(--vp-c-text-1);
  transition:
    background-color 0.2s,
    border-color 0.2s;
}
.box-office__seat--taken {
  border-color: transparent;
  background: var(--booking-soft);
}
/* The seat the action touches: outlined in the colour of a booking, taken or freed. */
.box-office__seat--touched {
  border: 2px solid var(--booking);
  font-weight: 700;
}
.box-office__legend {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-top: 8px;
  font-size: 12px;
  color: var(--vp-c-text-2);
}
.box-office__key {
  width: 12px;
  height: 12px;
  border-radius: 3px;
  background: var(--booking-soft);
}
/* An arrow with its word: down in a column, to the right in a row. */
.box-office__arrow {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  min-height: 40px;
  font-size: 12.5px;
  color: var(--vp-c-text-2);
  transition: opacity 0.2s;
}
.box-office__arrow--off {
  opacity: 0.35;
}
.box-office__arrow::before {
  content: '';
  position: absolute;
  top: 4px;
  bottom: 4px;
  left: 50%;
  border-left: 1.5px solid var(--vp-c-text-3);
}
.box-office__arrow::after {
  content: '';
  position: absolute;
  bottom: 2px;
  left: calc(50% - 4px);
  border: 5px solid transparent;
  border-top: 7px solid var(--vp-c-text-3);
  border-bottom: 0;
}
.box-office__arrow span {
  position: relative;
  padding: 0 6px;
  background: var(--vp-c-bg);
}
/* What the action is and its rules, or what the told part is. Four lines are kept, so that the page does not jump. */
.box-office__told {
  min-height: 6.4em;
  margin-top: 14px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--vp-c-text-3);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.box-office__told strong {
  color: var(--vp-c-text-1);
}
.box-office__rules {
  display: block;
}
@container (min-width: 640px) {
  .box-office__board {
    display: grid;
    grid-template-columns: minmax(0, 1fr) 64px minmax(0, 1.5fr) 64px minmax(0, 1fr);
    /* The columns stand from the top, so that their headings stand in one line; the arrows at the height of the
       first sheets. */
    align-items: start;
  }
  .box-office__arrow {
    min-height: 0;
    height: 36px;
    margin-top: 64px;
    align-items: flex-start;
  }
  .box-office__arrow::before {
    top: auto;
    bottom: 10px;
    left: 4px;
    right: 6px;
    border-left: 0;
    border-top: 1.5px solid var(--vp-c-text-3);
  }
  .box-office__arrow::after {
    top: auto;
    left: auto;
    right: 2px;
    bottom: 6px;
    border: 5px solid transparent;
    border-left: 7px solid var(--vp-c-text-3);
    border-right: 0;
  }
  .box-office__arrow span {
    padding: 0 2px;
  }
}
</style>
