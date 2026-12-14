<script setup lang="ts">
// The change the hall asks for, as the business sees it: the price list of the hall, the wallets of two fans and the
// takings of the concert, today and after the change. The language is that of `BoxOffice`: a white sheet is what a
// person sees, a taken seat is a booking, the hall is the concert. The figure stands still: the second slide changes
// the prices of rows D and E, adds the booking of Fox and the totals, and puts a label on every sheet: a filled one
// where the change is asked for, an outlined one where nothing may change. The state is that of the concert
// `metallica` of the example: what release 1 left, then the first booking of release 2.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

// A label on a sheet: what the hall asks for there (`new`) or what must stay as it is (`kept`).
type Label = { text: string; kind: 'new' | 'kept' }
type Line = { text: string; lit?: boolean }
type Slide = {
  button: string
  // The price of each row; `was` is the price a row had before, struck beside the new one.
  prices: Record<string, string>
  was: Record<string, string>
  taken: Record<string, string>
  touched?: string
  dino: Line[]
  dinoTotal: string
  fox: Line[]
  foxTotal: string
  takings: Line[]
  labels: { hall?: Label; dino?: Label; fox?: Label; takings?: Label }
  lead: string
  says: string
}

const ROWS = ['A', 'B', 'C', 'D', 'E']
const SEATS = [1, 2, 3, 4, 5, 6, 7, 8]
const RETURNED = 'E5–E8 · given back, €50 each'

const SLIDES: Slide[] = [
  {
    button: 'TODAY',
    prices: { A: '€120', B: '€80', C: '€80', D: '€50', E: '€50' },
    was: {},
    taken: { E1: '🦖', E2: '🦖' },
    dino: [{ text: 'E1 · €50' }, { text: 'E2 · on its way' }, { text: RETURNED }],
    dinoTotal: '€50',
    fox: [{ text: 'no tickets' }],
    foxTotal: '€0',
    takings: [{ text: '2 seats sold' }, { text: 'takings €100' }],
    labels: {},
    lead: 'Today.',
    says: 'The box office counts in whole euros. 🦖 Dino took E5–E8 at €50 and gave them back, and holds E1 and E2 of the same row at €50 each; the ticket of E2 is on its way to the wallet.',
  },
  {
    button: 'AFTER THE CHANGE',
    prices: { A: '€120', B: '€80', C: '€80', D: '€50.90', E: '€50.90' },
    was: { D: '€50', E: '€50' },
    taken: { E1: '🦖', E2: '🦖', D1: '🦊' },
    touched: 'D1',
    dino: [{ text: 'E1 · €50' }, { text: 'E2 · €50', lit: true }, { text: RETURNED }],
    dinoTotal: '€100',
    fox: [{ text: 'D1 · €50.90', lit: true }],
    foxTotal: '€50.90',
    takings: [{ text: '3 seats sold', lit: true }, { text: 'takings €150.90', lit: true }, { text: '€50 + €50 + €50.90' }],
    labels: {
      hall: { text: 'a new price for rows D and E', kind: 'new' },
      dino: { text: 'sold before: stays as it was sold', kind: 'kept' },
      fox: { text: 'booked at the new price', kind: 'new' },
      takings: { text: 'old and new in one total', kind: 'new' },
    },
    lead: 'After the change.',
    says: '🦊 Fox books D1 at the new price. Nothing 🦖 Dino bought or gave back changes: E1 and E2 stay at €50, though their row now costs €50.90, and the ticket that was on its way has arrived. The takings count all three tickets together.',
  },
]

const chosen = ref(0)
const slide = computed(() => SLIDES[chosen.value])
const seatClass = (id: string) => ({
  'request__seat--taken': Boolean(slide.value.taken[id]),
  'request__seat--touched': id === slide.value.touched,
})
</script>

<template>
  <figure class="request">
    <OperationBar v-model="chosen" :operations="SLIDES.map((each) => each.button)" label="Before or after the change" />
    <div class="request__board">
      <section class="request__column">
        <h4 class="request__heading">The price list</h4>
        <div class="request__sheet request__sheet--concert">
          <span class="request__title">Metallica</span>
          <span class="request__from">the hall of the concert</span>
          <div class="request__hall" role="img" aria-label="The hall: rows A to E, eight seats each, with the price of a row">
            <template v-for="row in ROWS" :key="row">
              <span class="request__row">{{ row }}</span>
              <span v-for="n in SEATS" :key="`${row}${n}`" class="request__seat" :class="seatClass(`${row}${n}`)">
                {{ slide.taken[`${row}${n}`] ?? '' }}
              </span>
              <span class="request__price" :class="{ 'request__price--new': slide.was[row] }">
                <s v-if="slide.was[row]">{{ slide.was[row] }}</s>
                {{ slide.prices[row] }}
              </span>
            </template>
          </div>
          <span class="request__label" :class="`request__label--${slide.labels.hall?.kind ?? 'none'}`">
            {{ slide.labels.hall?.text }}
          </span>
        </div>
      </section>

      <section class="request__column">
        <h4 class="request__heading">What fans see</h4>
        <div class="request__sheet">
          <span class="request__title">🦖 Dino’s wallet</span>
          <span class="request__block request__block--fan">
            <span v-for="line in slide.dino" :key="line.text" :class="{ 'request__line--lit': line.lit }">{{ line.text }}</span>
            <span>total {{ slide.dinoTotal }}</span>
          </span>
          <span class="request__label" :class="`request__label--${slide.labels.dino?.kind ?? 'none'}`">
            {{ slide.labels.dino?.text }}
          </span>
        </div>
        <div class="request__sheet">
          <span class="request__title">🦊 Fox’s wallet</span>
          <span class="request__block request__block--fan">
            <span v-for="line in slide.fox" :key="line.text" :class="{ 'request__line--lit': line.lit }">{{ line.text }}</span>
            <span :class="{ 'request__line--lit': slide.labels.fox }">total {{ slide.foxTotal }}</span>
          </span>
          <span class="request__label" :class="`request__label--${slide.labels.fox?.kind ?? 'none'}`">
            {{ slide.labels.fox?.text }}
          </span>
        </div>
      </section>

      <section class="request__column">
        <h4 class="request__heading">What the box office sees</h4>
        <div class="request__sheet">
          <span class="request__title">The takings</span>
          <span class="request__from">of the concert</span>
          <span class="request__block request__block--concert">
            <span v-for="line in slide.takings" :key="line.text" :class="{ 'request__line--lit': line.lit }">{{ line.text }}</span>
          </span>
          <span class="request__label" :class="`request__label--${slide.labels.takings?.kind ?? 'none'}`">
            {{ slide.labels.takings?.text }}
          </span>
        </div>
      </section>
    </div>
    <figcaption class="request__told">
      <strong>{{ slide.lead }}</strong> {{ slide.says }}
    </figcaption>
  </figure>
</template>

<style scoped>
.request {
  margin: 16px 0 24px;
  container-type: inline-size;
  /* The colours of `BoxOffice`: the concert, a booking, what belongs to a fan. */
  --concert: var(--vp-c-indigo-3);
  --concert-soft: rgba(100, 108, 255, 0.2);
  --booking: var(--vp-c-green-3);
  --booking-soft: rgba(16, 185, 129, 0.24);
  --fan-soft: rgba(234, 179, 8, 0.24);
}
.request__board {
  display: flex;
  flex-direction: column;
  gap: 16px;
  margin-top: 14px;
}
.request__column {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.vp-doc .request__heading {
  margin: 0;
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--vp-c-text-3);
}
/* A white sheet, as the documents of the introduction; the hall is the concert itself, in its colour. */
.request__sheet {
  display: flex;
  flex-direction: column;
  padding: 8px 10px 10px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 6px;
  line-height: 1.45;
  background: var(--vp-c-bg);
}
.request__sheet--concert {
  border: 2px solid var(--concert);
}
.request__title {
  font-size: 14px;
  font-weight: 600;
}
.request__from {
  font-size: 12px;
  color: var(--vp-c-text-2);
}
.request__block {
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
.request__block--fan {
  background: var(--fan-soft);
}
.request__block--concert {
  background: var(--concert-soft);
}
/* What the change brought: in bold, in the colour of the selection. */
.request__line--lit,
.request__price--new {
  font-weight: 700;
  color: var(--vp-c-brand-1);
}
/* The hall: a row letter, eight seats, the price of the row. */
.request__hall {
  display: grid;
  grid-template-columns: 14px repeat(8, minmax(0, 24px)) minmax(72px, auto);
  gap: 3px;
  justify-content: center;
  margin-top: 8px;
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
}
.request__row,
.request__price {
  align-self: center;
  color: var(--vp-c-text-3);
}
.request__price {
  text-align: right;
  white-space: nowrap;
}
.request__price.request__price--new {
  color: var(--vp-c-brand-1);
}
.request__price s {
  margin-right: 3px;
  font-weight: 400;
  color: var(--vp-c-text-3);
}
.request__seat {
  display: flex;
  align-items: center;
  justify-content: center;
  aspect-ratio: 1;
  border: 1px solid var(--vp-c-divider);
  border-radius: 4px;
  font-size: 13px;
  line-height: 1;
  transition:
    background-color 0.2s,
    border-color 0.2s;
}
.request__seat--taken {
  border-color: transparent;
  background: var(--booking-soft);
}
.request__seat--touched {
  border: 2px solid var(--booking);
}
/* The label of a sheet: filled where the hall asks for a change, outlined where nothing may change. Its line is kept
   on the first slide too, so that nothing moves. */
.request__label {
  align-self: flex-start;
  min-height: 22px;
  margin-top: 8px;
  padding: 1px 8px;
  border: 1px solid transparent;
  border-radius: 999px;
  font-size: 12px;
  line-height: 1.5;
}
.request__label--new {
  color: var(--vp-c-white);
  background: var(--vp-c-brand-1);
}
.request__label--kept {
  border-color: var(--vp-c-text-2);
  color: var(--vp-c-text-1);
}
/* Four lines are kept, so that the page does not jump. */
.request__told {
  min-height: 6.4em;
  margin-top: 14px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--vp-c-text-3);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.request__told strong {
  color: var(--vp-c-text-1);
}
@container (min-width: 640px) {
  .request__board {
    display: grid;
    grid-template-columns: minmax(0, 1.35fr) minmax(0, 1fr) minmax(0, 1fr);
    gap: 20px;
    align-items: start;
  }
}
</style>
