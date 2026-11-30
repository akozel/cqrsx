<script setup lang="ts">
// The story of one concert as a journal of events: every step appends one, and the hall is their fold up to any
// event. With `crud` the same story is also kept the usual way, as rows of a table that every step overwrites, and
// both are asked the same questions.
import { computed, ref, watch } from 'vue'
import StepBar from './StepBar.vue'

withDefaults(defineProps<{ crud?: boolean }>(), { crud: false })

type Fact =
  | { type: 'ConcertAnnounced'; artist: string }
  | { type: 'SeatBooked'; seat: string; fan: string; price: number }
  | { type: 'BookingCancelled'; seat: string; fan: string; refund: number }
type Step = { says: string; sql: string; event: Fact }

const SEATS = ['A1', 'B4']
const story: Step[] = [
  {
    says: 'The concert is announced.',
    sql: "INSERT INTO seats (seat, fan) VALUES ('A1', NULL), ('B4', NULL)",
    event: { type: 'ConcertAnnounced', artist: 'Radiohead' },
  },
  {
    says: 'Fox books B4.',
    sql: "UPDATE seats SET fan = 'fox' WHERE seat = 'B4'",
    event: { type: 'SeatBooked', seat: 'B4', fan: 'fox', price: 80 },
  },
  {
    says: 'Panda books A1.',
    sql: "UPDATE seats SET fan = 'panda' WHERE seat = 'A1'",
    event: { type: 'SeatBooked', seat: 'A1', fan: 'panda', price: 120 },
  },
  {
    says: 'Fox gives B4 back and gets a refund.',
    sql: "UPDATE seats SET fan = NULL WHERE seat = 'B4'",
    event: { type: 'BookingCancelled', seat: 'B4', fan: 'fox', refund: 80 },
  },
  {
    says: 'Panda books B4 too.',
    sql: "UPDATE seats SET fan = 'panda' WHERE seat = 'B4'",
    event: { type: 'SeatBooked', seat: 'B4', fan: 'panda', price: 80 },
  },
]

// The steps played so far, and the event up to which the journal is replayed.
const current = ref(0)
const asOf = ref(0)
watch(current, (played) => (asOf.value = played))
const step = computed(() => (current.value > 0 ? story[current.value - 1] : undefined))

type Hall = { announced: boolean; holders: Record<string, { fan: string; price: number }> }

/** The hall after `events`: the state is nothing but the events applied in order. */
function fold(events: Fact[]): Hall {
  const hall: Hall = { announced: false, holders: {} }
  for (const event of events) {
    if (event.type === 'ConcertAnnounced') hall.announced = true
    else if (event.type === 'SeatBooked') hall.holders[event.seat] = { fan: event.fan, price: event.price }
    else delete hall.holders[event.seat]
  }
  return hall
}

const journal = computed(() => story.slice(0, current.value).map((played) => played.event))
// The table holds the present only; the journal gives the hall of any moment.
const table = computed(() => fold(journal.value))
const replayed = computed(() => fold(journal.value.slice(0, asOf.value)))
const revenue = (hall: Hall) => Object.values(hall.holders).reduce((sum, seat) => sum + seat.price, 0)

const details = (event: Fact) =>
  event.type === 'ConcertAnnounced'
    ? event.artist
    : event.type === 'SeatBooked'
      ? `${event.seat}, ${event.fan}, ${event.price}`
      : `${event.seat}, ${event.fan}, refund ${event.refund}`

// The same questions to both. The table can answer the history only while nothing has been overwritten.
const questions = computed(() => {
  const now = table.value.holders.B4?.fan ?? 'nobody'
  const bookings = journal.value.flatMap((event, i) =>
    event.type === 'SeatBooked' && event.seat === 'B4' ? [{ fan: event.fan, number: i + 1 }] : [],
  )
  const earlier = table.value.holders.B4 ? bookings.slice(0, -1) : bookings
  const refunds = journal.value.flatMap((event) => (event.type === 'BookingCancelled' ? [event.refund] : []))
  const lost = 'unknown: the row was overwritten'
  return [
    { asks: 'Who holds B4 now?', table: now, journal: now, known: true },
    {
      asks: 'Who held B4 before?',
      table: earlier.length ? lost : 'nobody',
      journal: earlier.length ? earlier.map((b) => `${b.fan} (event ${b.number})`).join(', ') : 'nobody',
      known: earlier.length === 0,
    },
    {
      asks: 'How much was refunded?',
      table: refunds.length ? lost : '0',
      journal: String(refunds.reduce((sum, refund) => sum + refund, 0)),
      known: refunds.length === 0,
    },
  ]
})
</script>

<template>
  <figure class="story">
    <div class="story__panels" :class="{ 'story__panels--two': crud }">
      <section v-if="crud" class="story__panel">
        <p class="story__title">A table <span>keeps the present</span></p>
        <code class="story__sql">{{ step ? step.sql : '-- nothing yet' }}</code>
        <div class="story__rows">
          <div class="story__row story__row--head"><span>seat</span><span>fan</span></div>
          <template v-if="table.announced">
            <div v-for="seat in SEATS" :key="seat" class="story__row">
              <span>{{ seat }}</span>
              <span :class="{ 'story__changed': step && 'seat' in step.event && step.event.seat === seat }">
                {{ table.holders[seat]?.fan ?? 'NULL' }}
              </span>
            </div>
          </template>
        </div>
      </section>

      <section class="story__panel">
        <p class="story__title">A journal <span>keeps what happened</span></p>
        <ol class="story__journal">
          <li v-if="!journal.length" class="story__empty">no events yet</li>
          <li
            v-for="(event, i) in journal"
            :key="i"
            :class="{ 'story__new': i + 1 === current, 'story__later': i + 1 > asOf }"
          >
            <span class="story__number">{{ i + 1 }}</span>
            <span class="story__event">{{ event.type }}</span>
            <span class="story__details">{{ details(event) }}</span>
          </li>
        </ol>
        <div v-if="current > 0" class="story__replay">
          <label>
            The hall as of event
            <input v-model.number="asOf" type="range" min="0" :max="current" aria-label="As of event" />
            <strong>{{ asOf }}</strong>
          </label>
          <p>
            <template v-for="seat in SEATS" :key="seat">
              <span class="story__seat">{{ seat }}: {{ replayed.holders[seat]?.fan ?? 'free' }}</span>
            </template>
            <span class="story__seat">revenue: {{ revenue(replayed) }}</span>
          </p>
        </div>
      </section>
    </div>

    <StepBar v-model="current" :count="story.length">
      <template v-if="step">{{ step.says }}</template>
      <template v-else>Press › to play the story of one concert, step by step.</template>
    </StepBar>

    <div v-if="crud" class="story__questions">
      <div class="story__question story__question--head">
        <span>The same question</span><span>The table says</span><span>The journal says</span>
      </div>
      <div v-for="question in questions" :key="question.asks" class="story__question">
        <span>{{ question.asks }}</span>
        <span :class="{ 'story__lost': !question.known }">{{ question.table }}</span>
        <span>{{ question.journal }}</span>
      </div>
    </div>
  </figure>
</template>

<style scoped>
.story {
  margin: 16px 0;
}
.story__panels {
  display: grid;
  gap: 12px;
}
@media (min-width: 720px) {
  .story__panels--two {
    grid-template-columns: 1fr 1fr;
  }
}
.story__panel {
  min-height: 250px;
  padding: 14px 16px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 8px;
  background: var(--vp-c-bg-soft);
}
.story__title {
  margin: 0 0 10px;
  font-weight: 600;
  line-height: 1.4;
}
.story__title span {
  font-weight: 400;
  color: var(--vp-c-text-2);
}
.story__sql {
  display: block;
  padding: 6px 8px;
  font-size: 12.5px;
  line-height: 1.5;
  white-space: pre-wrap;
  color: var(--vp-c-text-2);
  background: var(--vp-c-bg);
  border-radius: 6px;
}
.story__rows {
  margin-top: 10px;
  font-family: var(--vp-font-family-mono);
  font-size: 14px;
}
.story__row {
  display: grid;
  grid-template-columns: 64px 1fr;
  padding: 4px 8px;
  border-bottom: 1px solid var(--vp-c-divider);
}
.story__row--head {
  color: var(--vp-c-text-2);
  font-size: 12.5px;
}
.story__changed {
  justify-self: start;
  padding: 0 6px;
  margin-left: -6px;
  border-radius: 4px;
  background: var(--vp-c-warning-soft);
}
.story__journal {
  margin: 0;
  padding: 0;
  list-style: none;
  font-family: var(--vp-font-family-mono);
  font-size: 14px;
}
.story__journal li {
  display: flex;
  gap: 8px;
  align-items: baseline;
  margin: 0;
  padding: 3px 8px;
  border-radius: 4px;
  transition: opacity 0.2s;
}
.story__journal li + li {
  margin-top: 2px;
}
.story__empty {
  color: var(--vp-c-text-3);
}
.story__number {
  width: 1.2em;
  color: var(--vp-c-text-3);
  text-align: right;
}
.story__event {
  color: var(--vp-c-green-1);
  font-weight: 600;
}
.story__details {
  color: var(--vp-c-text-2);
}
.story__new {
  background: var(--vp-c-green-soft);
}
/* Events after the one the journal is replayed to: they happened, but this hall does not hold them yet. */
.story__later {
  opacity: 0.35;
}
.story__replay {
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px dashed var(--vp-c-divider);
  font-size: 14px;
}
.story__replay label {
  display: flex;
  gap: 8px;
  align-items: center;
  color: var(--vp-c-text-2);
}
.story__replay input {
  flex: 1;
  min-width: 0;
  accent-color: var(--vp-c-green-1);
}
.story__replay p {
  margin: 6px 0 0;
  line-height: 1.6;
}
.story__seat {
  display: inline-block;
  margin-right: 14px;
  font-family: var(--vp-font-family-mono);
}
.story :deep(.step-bar) {
  margin-top: 12px;
}
.story__questions {
  margin-top: 4px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 8px;
  font-size: 14.5px;
}
.story__question {
  display: grid;
  grid-template-columns: 1.1fr 1.3fr 1.3fr;
  gap: 12px;
  padding: 8px 14px;
}
.story__question + .story__question {
  border-top: 1px solid var(--vp-c-divider);
}
.story__question--head {
  color: var(--vp-c-text-2);
  font-size: 13px;
}
.story__lost {
  color: var(--vp-c-danger-1);
}
</style>
