<script setup lang="ts">
// What is stored, the code that takes it, and what comes out: a row for every stored thing, the stored shape on the
// left as the database (or a test) holds it, the result on the right. The rows keep their places; a slide changes what
// stands in them. The values are those of the example: the history of `metallica` (tests/release.rs), the samples
// (the tests of the event modules and tests/samples.rs), the hall of release 1 (concert_hall.rs) and the walk-through
// of the README.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

type Tone = 'grey' | 'green' | 'indigo' | 'sky' | 'plum' | 'amber' | 'red'
type Card = { head: string; body?: string; tone: Tone; ghost?: boolean; mark?: 'ok' | 'bad' }
type Row = { stored: Card; by: string; got: Card }
type Slide = { button: string; rows: Row[]; note: string }
type Scene = { left: string; right: string; slides: Slide[] }

const TONES: Record<Tone, string> = {
  grey: '#64748b',
  green: '#16a34a',
  indigo: '#6366f1',
  sky: '#0284c7',
  plum: '#a3366f',
  amber: '#d97706',
  red: '#dc2626',
}

const V1: Card = { head: '#10 · SeatBooked · 1', body: '{"seat":"E1",…,"price":50}', tone: 'grey' }
const V2: Card = { head: '#12 · SeatBooked · 2', body: '{"seat":"D1",…,"price_cents":5090}', tone: 'green' }
const HALL_1: Card = { head: 'concert_halls · metallica', body: '{"sold":2,"revenue":100}', tone: 'grey' }
const HISTORY: Card = { head: 'the events of metallica', body: '#1 … #11', tone: 'green' }
const NOTHING: Card = { head: 'not used', tone: 'grey', ghost: true }
const TASK_1: Card = { head: 'record_ticket · 1', body: '{"seat":"E2",…,"price":50}', tone: 'grey' }
const TASK_2: Card = { head: 'record_ticket · 2', body: '{"seat":"D1",…,"price_cents":5090}', tone: 'plum' }
const COMMAND_2: Card = { head: 'RecordTicket', body: 'price_cents: 5090', tone: 'amber' }

const ok = (head: string, body?: string): Card => ({ head, body, tone: 'green', mark: 'ok' })
const bad = (head: string, body: string): Card => ({ head, body, tone: 'red', mark: 'bad' })
const SAMPLE_E1: Card = { head: 'SeatBooked · 1', body: '{"seat":"B4",…,"price":80}', tone: 'grey' }
const SAMPLE_E2: Card = { head: 'SeatBooked · 2', body: '{"seat":"B4",…,"price_cents":8000}', tone: 'grey' }
const SAMPLE_STATE: Card = { head: 'the state of Concert · version 2', body: '{"bookings":{"B4":{…,"price_cents":8000}}}', tone: 'grey' }
const SAMPLE_T1: Card = { head: 'record_ticket · 1', body: '{"seat":"B4",…,"price":80}', tone: 'grey' }
const READS_E1: Row = { stored: SAMPLE_E1, by: 'decodes as', got: ok('SeatBookedV1, then SeatBooked', 'price_cents: 8000') }
const READS_E2: Row = { stored: SAMPLE_E2, by: 'decodes as', got: ok('SeatBooked', 'price_cents: 8000') }
const READS_STATE: Row = { stored: SAMPLE_STATE, by: 'equals', got: ok('the sample events, applied', 'the same JSON') }
const READS_T1: Row = { stored: SAMPLE_T1, by: 'decodes as', got: ok('RecordTicketV1', 'price: 80') }

const SCENES: Record<string, Scene> = {
  // Events: an old event is read as the current version; a later release makes the chain longer.
  event: {
    left: 'In the event store',
    right: 'What the code gets',
    slides: [
      {
        button: 'RELEASE 2',
        rows: [
          { stored: V1, by: 'the upcast 1 → 2', got: { head: 'SeatBooked', body: 'price_cents: 5000', tone: 'green' } },
          { stored: V2, by: 'as it is', got: { head: 'SeatBooked', body: 'price_cents: 5090', tone: 'green' } },
          { stored: { head: 'SeatBooked · 3', body: 'no release writes it yet', tone: 'grey', ghost: true }, by: '', got: NOTHING },
        ],
        note: '<b>Release 2.</b> An event of version 1 stays as release 1 wrote it. Each time it is read, the upcast makes it version 2, so the rest of the code knows one version only.',
      },
      {
        button: 'A LATER RELEASE',
        rows: [
          { stored: V1, by: 'two upcasts: 1 → 2 → 3', got: { head: 'SeatBooked', body: 'price_cents: 5000, booked_at: …', tone: 'green' } },
          { stored: V2, by: 'the upcast 2 → 3', got: { head: 'SeatBooked', body: 'price_cents: 5090, booked_at: …', tone: 'green' } },
          {
            stored: { head: 'SeatBooked · 3', body: '{"seat":"B4",…,"booked_at":"…"}', tone: 'green' },
            by: 'as it is',
            got: { head: 'SeatBooked', body: 'price_cents: 8000, booked_at: …', tone: 'green' },
          },
        ],
        note: '<b>A later release</b> adds version 3 the same way, and the chain grows: an event of version 1 goes through both upcasts. No old version ever leaves the code.',
      },
    ],
  },
  // Tasks: a task is run by the handler of its version; the old handler leaves when the queue holds no such task.
  task: {
    left: 'In the queue',
    right: 'What its handler does',
    slides: [
      {
        button: 'RELEASE 2',
        rows: [
          { stored: TASK_1, by: 'record_ticket_v1', got: { head: 'RecordTicket', body: 'price_cents: 5000', tone: 'amber' } },
          { stored: TASK_2, by: 'record_ticket', got: COMMAND_2 },
        ],
        note: '<b>A task is never converted.</b> The handler of its own version runs it, and both handlers send the same command of today.',
      },
      {
        button: 'THE OLD HANDLER REMOVED TOO EARLY',
        rows: [
          { stored: TASK_1, by: 'no handler', got: bad('the build does not start', 'record_ticket v1 (pending)') },
          { stored: TASK_2, by: 'record_ticket', got: COMMAND_2 },
        ],
        note: '<b>The old handler leaves</b> when the queue holds no task of version 1. A build without that handler, over a queue that still holds such a task, does not start and names the task.',
      },
    ],
  },
  // Views: where the new document comes from, and what becomes of the old one, on each of the three roads.
  view: {
    left: 'What release 1 left',
    right: 'The view of release 2',
    slides: [
      {
        button: 'A NEW FIELD BESIDE THE OLD',
        rows: [
          { stored: HALL_1, by: 'event #12 moves it', got: { head: 'concert_halls · metallica', body: '{"sold":3,"revenue_cents":15090}', tone: 'sky' } },
          { stored: HISTORY, by: '', got: { head: 'not read again', tone: 'grey', ghost: true } },
        ],
        note: '<b>A new field beside the old one.</b> Both fields are optional, so a document of release 1 still reads. The first event that touches the document moves it to cents as a whole. The box office takes this road.',
      },
      {
        button: 'A NEW NAME',
        rows: [
          { stored: HALL_1, by: 'stays, dropped later', got: HALL_1 },
          { stored: HISTORY, by: 'folded from event #1', got: { head: 'concert_halls_v2 · metallica', body: '{"sold":2,"revenue_cents":10000}', tone: 'sky' } },
        ],
        note: '<b>A new name.</b> The view of release 2 is another view. It is built from the first event beside the old view, and a later release drops the old one.',
      },
      {
        button: 'A REBUILD',
        rows: [
          { stored: HALL_1, by: 'replaced, not read', got: { head: 'gone', tone: 'grey', ghost: true } },
          { stored: HISTORY, by: 'folded again', got: { head: 'concert_halls · metallica', body: '{"sold":2,"revenue_cents":10000}', tone: 'sky' } },
        ],
        note: '<b>A rebuild.</b> The view keeps its name, and after the release its documents are computed again from the events, while commands go on.',
      },
    ],
  },
  // Queries: the reader of an answer takes the new field where a document has it and the old field elsewhere.
  answer: {
    left: 'The answer of the query',
    right: 'What the page shows',
    slides: [
      {
        button: '',
        rows: [
          { stored: { head: 'a hall no event has touched', body: '{"sold":2,"revenue":100}', tone: 'grey' }, by: 'revenueCents(hall)', got: { head: 'Revenue', body: '€100.00', tone: 'sky' } },
          { stored: { head: 'the hall after event #12', body: '{"sold":3,"revenue_cents":15090}', tone: 'sky' }, by: 'revenueCents(hall)', got: { head: 'Revenue', body: '€150.90', tone: 'sky' } },
        ],
        note: '<b>One reader for both shapes.</b> The page takes <code>revenue_cents</code> where a document has it, and <code>revenue</code> × 100 elsewhere.',
      },
    ],
  },
  // Views: a rebuild, stage by stage, for one document.
  rebuild: {
    left: 'What the view store and the event store hold',
    right: 'What comes of it',
    slides: [
      {
        button: 'BEFORE',
        rows: [
          { stored: HALL_1, by: 'read as it is', got: { head: 'the answer of a query', body: '{"sold":2,"revenue":100}', tone: 'grey' } },
          { stored: HISTORY, by: '', got: { head: 'not read', tone: 'grey', ghost: true } },
        ],
        note: '<b>Before the rebuild.</b> No event has touched the hall of metallica since the release, so its document is still the one release 1 wrote.',
      },
      {
        button: 'THE REBUILD',
        rows: [
          { stored: HALL_1, by: 'replaced, not read', got: { head: 'gone', tone: 'grey', ghost: true } },
          { stored: HISTORY, by: 'folded again', got: { head: 'concert_halls · metallica', body: '{"sold":2,"revenue_cents":10000}', tone: 'sky' } },
        ],
        note: '<b>The rebuild</b> computes every document again from its events, one concert after another, while commands go on. A document that a new event touches meanwhile is rebuilt at once.',
      },
      {
        button: 'VERIFY',
        rows: [
          { stored: { head: 'concert_halls · metallica', body: '{"sold":2,"revenue_cents":10000}', tone: 'sky' }, by: 'compared with', got: ok('the fold of its events', 'no difference') },
          { stored: HISTORY, by: 'folded once more', got: { head: 'the fold', body: '{"sold":2,"revenue_cents":10000}', tone: 'grey' } },
        ],
        note: '<b><code>verify</code></b> folds the events once more and compares the result with every stored document. A difference is a wrong document, named by its key.',
      },
    ],
  },
  // Views: what the two tests of a document of release 1 check.
  'hall-sample': {
    left: 'A hall as release 1 wrote it',
    right: 'The view of release 2',
    slides: [
      {
        button: '',
        rows: [
          { stored: { head: 'the sample', body: '{…,"sold":2,"revenue":100}', tone: 'grey' }, by: 'decodes as', got: ok('ConcertHallView', 'revenue: 100, revenue_cents: none') },
          { stored: { head: 'the sample, then a booking of D1', body: '{…,"sold":2,"revenue":100}', tone: 'grey' }, by: 'apply', got: ok('the document, written again', '{…,"sold":3,"revenue_cents":15090}') },
        ],
        note: '<b>Two tests over one sample.</b> The document of release 1 still reads, and one event moves it to cents as a whole: no field of release 1 is left in it.',
      },
    ],
  },
  // Tasks: what the test of the samples of the tasks catches.
  'task-samples': {
    left: 'A sample: a task as the queue holds it',
    right: 'The handlers of the release',
    slides: [
      {
        button: 'RELEASE 2',
        rows: [
          { stored: SAMPLE_T1, by: 'decodes as', got: ok('RecordTicketV1', 'the task of record_ticket_v1') },
          { stored: { head: 'record_ticket · 2', body: '{"seat":"B4",…,"price_cents":8000}', tone: 'grey' }, by: 'decodes as', got: ok('RecordTicketV2', 'the task of record_ticket') },
        ],
        note: '<b>Every version with a handler has a sample</b>, and the struct of the handler reads it back as it was written.',
      },
      {
        button: 'AN OLD TASK EDITED',
        rows: [
          { stored: SAMPLE_T1, by: 'decodes as', got: bad('RecordTicketV1', 'the sample does not read') },
          { stored: { head: 'record_ticket · 2', body: '{"seat":"B4",…,"price_cents":8000}', tone: 'grey' }, by: 'decodes as', got: ok('RecordTicketV2', 'the task of record_ticket') },
        ],
        note: '<b>A field of version 1 was renamed.</b> The sample no longer reads, and neither would the tasks that wait in the queue.',
      },
      {
        button: 'THE OLD HANDLER REMOVED',
        rows: [
          { stored: SAMPLE_T1, by: '', got: bad('no handler of version 1', 'a sample without a handler') },
          { stored: { head: 'record_ticket · 2', body: '{"seat":"B4",…,"price_cents":8000}', tone: 'grey' }, by: 'decodes as', got: ok('RecordTicketV2', 'the task of record_ticket') },
        ],
        note: '<b>The handler of version 1 left the code.</b> The test fails until its sample leaves too: the sample stays as long as the handler does.',
      },
    ],
  },
  // Testing: what each sample test catches.
  samples: {
    left: 'A sample: JSON written by hand',
    right: 'The code of the release',
    slides: [
      {
        button: 'RELEASE 2',
        rows: [READS_E1, READS_E2, READS_STATE, READS_T1],
        note: '<b>Every stored format has a sample</b>, and the code of release 2 reads every sample: the tests pass.',
      },
      {
        button: 'AN OLD STRUCT EDITED',
        rows: [{ stored: SAMPLE_E1, by: 'decodes as', got: bad('SeatBookedV1', 'the sample does not decode') }, READS_E2, READS_STATE, READS_T1],
        note: '<b>The struct of version 1 was edited.</b> Its sample no longer decodes, and neither would the events release 1 wrote.',
      },
      {
        button: 'THE STATE CHANGED',
        rows: [READS_E1, READS_E2, { stored: SAMPLE_STATE, by: 'equals', got: bad('the sample events, applied', 'another JSON: raise the version') }, READS_T1],
        note: '<b>The state or <code>apply</code> changed, and its <code>version</code> did not.</b> The events fold into another JSON than the sample, so a snapshot of the old code would be taken for the new state.',
      },
      {
        button: 'A VERSION WITHOUT A SAMPLE',
        rows: [READS_E1, { stored: { head: 'SeatBooked · 2', body: 'no sample', tone: 'grey', ghost: true }, by: '', got: bad('SeatBooked', 'the tests do not compile') }, READS_STATE, READS_T1],
        note: '<b>A version was added without its sample.</b> The tests do not compile: <code>#[event]</code> names the test of the sample the version lacks.',
      },
    ],
  },
}

const props = defineProps<{ scene: string }>()
const scene = computed(() => SCENES[props.scene])
const index = ref(0)
const slide = computed(() => scene.value.slides[index.value])
const card = (c: Card) => ({ '--tone': TONES[c.tone] })
</script>

<template>
  <figure class="shape">
    <OperationBar v-if="scene.slides.length > 1" v-model="index" :operations="scene.slides.map((s) => s.button)" label="Case" />

    <div class="shape__box">
      <div class="shape__row shape__row--head">
        <span>{{ scene.left }}</span>
        <span />
        <span>{{ scene.right }}</span>
      </div>
      <div v-for="(row, i) in slide.rows" :key="i" class="shape__row">
        <div class="shape__card" :class="{ 'is-ghost': row.stored.ghost }" :style="card(row.stored)">
          <b>{{ row.stored.head }}</b>
          <code v-if="row.stored.body">{{ row.stored.body }}</code>
        </div>
        <div class="shape__by" :class="{ 'is-empty': !row.by }">
          <span>{{ row.by }}</span>
        </div>
        <div class="shape__card" :class="{ 'is-ghost': row.got.ghost, [`is-${row.got.mark}`]: row.got.mark }" :style="card(row.got)">
          <b>{{ row.got.head }}</b>
          <code v-if="row.got.body">{{ row.got.body }}</code>
        </div>
      </div>
    </div>

    <p class="shape__note" v-html="slide.note" />
  </figure>
</template>

<style scoped>
.shape {
  container-type: inline-size;
  margin: 24px 0;
}
.shape__box {
  margin-top: 12px;
  padding: 10px 12px 12px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  background: var(--vp-c-bg-soft);
}
.shape__row {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(130px, 200px) minmax(0, 1fr);
  align-items: stretch;
  margin-top: 8px;
}
.shape__row--head {
  margin-top: 0;
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.shape__card {
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 2px;
  min-height: 52px;
  padding: 6px 10px;
  border: 1.5px solid color-mix(in srgb, var(--tone) 45%, transparent);
  border-left: 4px solid var(--tone);
  border-radius: 5px;
  line-height: 1.4;
  background: color-mix(in srgb, var(--tone) 9%, var(--vp-c-bg));
}
.shape__card b {
  font-size: 13px;
  color: var(--vp-c-text-1);
}
.shape__card code {
  padding: 0;
  font-size: 12px;
  overflow-wrap: anywhere;
  color: var(--vp-c-text-2);
  background: none;
}
/* A place that holds nothing on this slide. */
.shape__card.is-ghost {
  border: 1.5px dashed var(--vp-c-divider);
  background: none;
}
.shape__card.is-ghost b {
  font-weight: 500;
  color: var(--vp-c-text-3);
}
.shape__card.is-ok b::before,
.shape__card.is-bad b::before {
  margin-right: 6px;
  color: var(--tone);
}
.shape__card.is-ok b::before {
  content: '✓';
}
.shape__card.is-bad b::before {
  content: '✕';
}
.shape__card.is-bad code {
  color: var(--tone);
}
/* The code that takes the stored thing: its name over an arrow. */
.shape__by {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 0 14px 0 8px;
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
  line-height: 1.3;
  text-align: center;
  color: var(--vp-c-text-1);
}
.shape__by span {
  position: relative;
  z-index: 1;
  padding: 1px 5px;
  background: var(--vp-c-bg-soft);
}
.shape__by::before {
  content: '';
  position: absolute;
  top: 50%;
  right: 6px;
  left: 2px;
  border-top: 1.5px solid var(--vp-c-text-3);
}
.shape__by::after {
  content: '';
  position: absolute;
  top: calc(50% - 4.5px);
  right: 1px;
  border: 5px solid transparent;
  border-left: 7px solid var(--vp-c-text-3);
  border-right: 0;
}
.shape__by.is-empty::before,
.shape__by.is-empty::after {
  display: none;
}
.shape__note {
  min-height: 4.8em;
  margin: 10px 0 0;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 14px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.shape__note :deep(b) {
  color: var(--vp-c-text-1);
}
.shape__note :deep(code) {
  font-size: 13px;
}
/* A phone: the stored thing, the code under it, the result under the code. */
@container (max-width: 560px) {
  .shape__row {
    grid-template-columns: 1fr;
    margin-top: 12px;
  }
  .shape__row--head span:not(:first-child) {
    display: none;
  }
  .shape__by {
    justify-content: flex-start;
    padding: 4px 0 4px 18px;
  }
  .shape__by::before {
    top: 2px;
    bottom: 6px;
    left: 8px;
    right: auto;
    border-top: 0;
    border-left: 1.5px solid var(--vp-c-text-3);
  }
  .shape__by::after {
    top: auto;
    bottom: 0;
    left: 3.5px;
    right: auto;
    border: 5px solid transparent;
    border-top: 7px solid var(--vp-c-text-3);
    border-bottom: 0;
  }
  .shape__by.is-empty {
    display: none;
  }
}
</style>
