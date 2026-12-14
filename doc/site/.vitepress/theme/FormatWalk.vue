<script setup lang="ts">
// The check of the stored formats at the start of a build (draft page "What a build checks when it starts"). On the
// left the database: an index whose entries stand in the order of their format, walked from format to format. A lit
// entry is one the walk lands on, with the number of its jump; the pale line under it counts the entries of the same
// format that are not read. On the right the build: the formats its code lists. A button picks the build; the database
// stays as it is, and only the marks change: a stored format is in the list of the build or it is not. The line under
// the figure says how the start ends, and, while the pointer rests on a lit entry (a tap on a phone), what the jump
// that found it asked. The scene `events` walks the index of the formats of the events of one aggregate type; the scene
// `tasks` walks the two indexes of the queue and reads the tasks in work.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

type Entry = { name: string; version: number; rest?: number; aside?: string; uncounted?: string; note: string }
type Source = { title: string; index: string; whole?: boolean; entries: Entry[]; end?: string }
type Build = { button: string; title: string; listed: [string, number][]; refusal?: string; outcome: string }
type Scene = { tone: string; ok: string; bad: string; absent: string; sources: Source[]; builds: Build[] }

const first = (table: string, order: string) =>
  `<strong>Jump 1.</strong> The first entry of the index: <code>SELECT … FROM ${table} ORDER BY ${order} LIMIT 1</code>.`
const above = (jump: number, name: string, version: number, columns: string) =>
  `<strong>Jump ${jump}.</strong> The first entry above <code>${name}&nbsp;·&nbsp;${version}</code>: <code>WHERE (${columns}) > ('${name}', ${version}) … LIMIT 1</code>. The index leads straight to it, and the entries between are not read.`

const SCENES: Record<string, Scene> = {
  events: {
    tone: '#16a34a',
    ok: 'in the list',
    bad: 'not in the list',
    absent: 'not stored yet',
    sources: [
      {
        title: 'events of Concert',
        index: 'index (aggregate_type, event_type, event_version)',
        entries: [
          { name: 'BookingCancelled', version: 1, rest: 2, note: first('events WHERE aggregate_type = \'Concert\'', 'event_type, event_version') },
          { name: 'BookingCancelled', version: 2, note: above(2, 'BookingCancelled', 1, 'event_type, event_version') },
          { name: 'ConcertAnnounced', version: 1, rest: 1, note: above(3, 'BookingCancelled', 2, 'event_type, event_version') },
          { name: 'SeatBooked', version: 1, rest: 9, note: above(4, 'ConcertAnnounced', 1, 'event_type, event_version') },
          { name: 'SeatBooked', version: 2, rest: 4, note: above(5, 'SeatBooked', 1, 'event_type, event_version') },
        ],
        end: '<strong>Jump 6.</strong> Nothing stands above <code>SeatBooked&nbsp;·&nbsp;2</code>: the walk ends. Six jumps for 21 events, and the same six for 21 million.',
      },
    ],
    builds: [
      {
        button: 'RELEASE 2',
        title: 'Release 2 · the formats its code reads',
        listed: [['BookingCancelled', 1], ['BookingCancelled', 2], ['ConcertAnnounced', 1], ['SeatBooked', 1], ['SeatBooked', 2]],
        outcome: '<strong>Release 2 starts</strong>: every stored format is in the list of its code.',
      },
      {
        button: 'RELEASE 1',
        title: 'Release 1 · the formats its code reads',
        listed: [['BookingCancelled', 1], ['ConcertAnnounced', 1], ['SeatBooked', 1]],
        refusal: 'the journal of `Concert` holds formats this build does not read: BookingCancelled v2, SeatBooked v2',
        outcome: '<strong>Release 1 does not start</strong>: two stored formats are outside the list of its code. The walk was the same; the list differs.',
      },
      {
        button: 'RELEASE 3',
        title: 'A release 3 · the formats its code reads',
        listed: [['BookingCancelled', 1], ['BookingCancelled', 2], ['ConcertAnnounced', 1], ['SeatBooked', 1], ['SeatBooked', 2], ['SeatBooked', 3]],
        outcome: '<strong>A release 3 starts</strong>: a format the code lists and nobody has written yet is no error.',
      },
    ],
  },
  tasks: {
    tone: '#a3366f',
    ok: 'has a handler',
    bad: 'no handler',
    absent: 'no such task to run',
    sources: [
      {
        title: 'tasks that wait',
        index: 'index (task_type, task_version, …) of the pending tasks',
        entries: [
          { name: 'record_ticket', version: 1, note: first('transactional_outbox WHERE status = \'pending\'', 'task_type, task_version') },
          { name: 'record_ticket', version: 2, rest: 3, note: above(2, 'record_ticket', 1, 'task_type, task_version') },
          { name: 'send_e_ticket', version: 1, rest: 2, note: above(3, 'record_ticket', 2, 'task_type, task_version') },
        ],
        end: '<strong>Jump 4.</strong> Nothing stands above <code>send_e_ticket&nbsp;·&nbsp;1</code>: the walk of the pending tasks ends.',
      },
      {
        title: 'tasks that failed',
        index: 'index (task_type, task_version, finished_at ↓), without the tasks a handler refused',
        entries: [
          {
            name: 'issue_refund',
            version: 1,
            rest: 1,
            aside: 'failed 2 hours ago',
            note: '<strong>Jump 1.</strong> The first entry of a format is its latest failure: the index keeps the failures of a format newest first. Two hours ago is inside the three days, so the format counts.',
          },
          {
            name: 'record_cancellation',
            version: 1,
            aside: 'failed 5 days ago',
            uncounted: 'outside the three days',
            note: '<strong>Jump 2.</strong> The latest failure of this format is five days old. Nobody returned the task in three days, so the format does not count.',
          },
        ],
        end: '<strong>Jump 3.</strong> Nothing stands above <code>record_cancellation&nbsp;·&nbsp;1</code>: the walk of the failed tasks ends.',
      },
      {
        title: 'tasks in work',
        index: 'read whole: they are as few as the workers',
        whole: true,
        entries: [
          { name: 'record_ticket', version: 2, note: '<strong>A task in work</strong> is read as it is. A worker holds each such task, so they are few, and no walk is needed.' },
          { name: 'send_e_ticket', version: 1, note: '<strong>A task in work</strong> is read as it is. A worker holds each such task, so they are few, and no walk is needed.' },
        ],
      },
    ],
    builds: [
      {
        button: 'RELEASE 2',
        title: 'Release 2 · its task handlers',
        listed: [['issue_refund', 1], ['issue_refund', 2], ['record_cancellation', 1], ['record_cancellation', 2], ['record_ticket', 1], ['record_ticket', 2], ['send_e_ticket', 1]],
        outcome: '<strong>Release 2 starts</strong>: every task that may still run has the handler of its version.',
      },
      {
        button: 'VERSION 1 REMOVED',
        title: 'A release without the handlers of version 1',
        listed: [['issue_refund', 2], ['record_cancellation', 2], ['record_ticket', 2], ['send_e_ticket', 1]],
        refusal: 'the queue holds tasks of formats this build has no handler for: issue_refund v1 (failed), record_ticket v1 (pending)',
        outcome: '<strong>The build does not start</strong>: a task of version 1 still waits, and another failed two hours ago. <code>record_cancellation&nbsp;·&nbsp;1</code> failed too long ago to count.',
      },
    ],
  },
}

const props = defineProps<{ scene: 'events' | 'tasks' }>()
const scene = computed(() => SCENES[props.scene])
const chosen = ref(0)
const build = computed(() => scene.value.builds[chosen.value])
const key = (name: string, version: number) => `${name} · ${version}`
const listed = computed(() => new Set(build.value.listed.map(([name, version]) => key(name, version))))
// The formats the database holds that count: every lit entry but one left out of the count.
const stored = computed(
  () => new Set(scene.value.sources.flatMap((source) => source.entries.filter((e) => !e.uncounted).map((e) => key(e.name, e.version)))),
)
const mark = (entry: Entry) => (entry.uncounted ? 'out' : listed.value.has(key(entry.name, entry.version)) ? 'ok' : 'bad')
const markText = (entry: Entry) => entry.uncounted ?? (mark(entry) === 'ok' ? scene.value.ok : scene.value.bad)

const hovered = ref('')
const tapped = ref('')
const told = computed(() => hovered.value || tapped.value)
const tap = (id: string) => (tapped.value = tapped.value === id ? '' : id)
const note = computed(() => {
  for (const [s, source] of scene.value.sources.entries()) {
    for (const [e, entry] of source.entries.entries()) if (told.value === `${s}-${e}`) return entry.note
    if (source.end && told.value === `${s}-end`) return source.end
  }
  return `${build.value.outcome} <span class="walk__hint">Point at a lit entry, or tap it, to read the question that found it.</span>`
})
</script>

<template>
  <figure class="walk" :style="{ '--tone': scene.tone }">
    <OperationBar v-model="chosen" :operations="scene.builds.map((b) => b.button)" label="Build" />
    <div class="walk__grid">
      <div class="walk__side">
        <div class="walk__head">The database</div>
        <div v-for="(source, s) in scene.sources" :key="source.title" class="walk__source">
          <div class="walk__caption">
            <span class="walk__title">{{ source.title }}</span>
            <span class="walk__index">{{ source.index }}</span>
          </div>
          <template v-for="(entry, e) in source.entries" :key="`${s}-${e}`">
            <button
              type="button"
              class="walk__entry"
              :class="[`walk__entry--${mark(entry)}`, { 'walk__entry--told': told === `${s}-${e}` }]"
              @mouseenter="hovered = `${s}-${e}`"
              @mouseleave="hovered = ''"
              @click="tap(`${s}-${e}`)"
            >
              <span class="walk__step">{{ source.whole ? '·' : e + 1 }}</span>
              <span class="walk__format">{{ key(entry.name, entry.version) }}</span>
              <span v-if="entry.aside" class="walk__aside">{{ entry.aside }}</span>
              <span class="walk__mark">{{ markText(entry) }}</span>
            </button>
            <div v-if="entry.rest" class="walk__rest">+ {{ entry.rest }} more of this format, not read</div>
          </template>
          <button
            v-if="source.end"
            type="button"
            class="walk__entry walk__entry--end"
            :class="{ 'walk__entry--told': told === `${s}-end` }"
            @mouseenter="hovered = `${s}-end`"
            @mouseleave="hovered = ''"
            @click="tap(`${s}-end`)"
          >
            <span class="walk__step">{{ source.entries.length + 1 }}</span>
            <span class="walk__format">nothing above: the end</span>
          </button>
        </div>
      </div>
      <div class="walk__side">
        <div class="walk__head">The build</div>
        <div class="walk__source">
          <div class="walk__caption">
            <span class="walk__title">{{ build.title }}</span>
          </div>
          <div
            v-for="[name, version] in build.listed"
            :key="key(name, version)"
            class="walk__listed"
            :class="{ 'walk__listed--absent': !stored.has(key(name, version)) }"
          >
            <span class="walk__format">{{ key(name, version) }}</span>
            <span v-if="!stored.has(key(name, version))" class="walk__mark">{{ scene.absent }}</span>
          </div>
        </div>
        <div class="walk__outcome" :class="build.refusal ? 'walk__outcome--refused' : 'walk__outcome--starts'">
          <span class="walk__verdict">{{ build.refusal ? 'does not start · exit code 70' : 'starts' }}</span>
          <span v-if="build.refusal" class="walk__refusal">{{ build.refusal }}</span>
        </div>
      </div>
    </div>
    <figcaption class="walk__note" v-html="note" />
  </figure>
</template>

<style scoped>
.walk {
  container-type: inline-size;
  margin: 24px 0;
  --ok: #16a34a;
  --bad: #dc2626;
}
.walk__grid {
  display: grid;
  grid-template-columns: 3fr 2fr;
  gap: 16px;
  margin-top: 12px;
  align-items: start;
}
.walk__side {
  display: grid;
  gap: 10px;
}
.walk__head {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-3);
}
.walk__source {
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  overflow: hidden;
  background: var(--vp-c-bg);
}
.walk__caption {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 2px 10px;
  padding: 7px 12px;
  border-bottom: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg-soft);
}
.walk__title {
  font-size: 13.5px;
  font-weight: 600;
  color: var(--vp-c-text-1);
}
.walk__index {
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
  color: var(--vp-c-text-2);
}
.walk__entry,
.walk__listed,
.walk__rest {
  display: flex;
  align-items: baseline;
  gap: 10px;
  width: 100%;
  padding: 3px 12px;
  border-top: 1px solid color-mix(in srgb, var(--vp-c-divider) 60%, transparent);
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  line-height: 1.7;
  text-align: left;
  color: var(--vp-c-text-1);
}
.walk__entry {
  box-shadow: inset 3px 0 0 var(--tone);
  background: color-mix(in srgb, var(--tone) 8%, var(--vp-c-bg));
  cursor: pointer;
  transition: background 0.2s;
}
.walk__entry:hover,
.walk__entry--told {
  background: color-mix(in srgb, var(--tone) 24%, var(--vp-c-bg));
}
.walk__entry--end {
  box-shadow: inset 3px 0 0 var(--vp-c-text-3);
  background: var(--vp-c-bg);
  color: var(--vp-c-text-2);
}
.walk__entry--end:hover,
.walk__entry--end.walk__entry--told {
  background: var(--vp-c-bg-soft);
}
.walk__step {
  flex: none;
  width: 1.5em;
  border-radius: 999px;
  font-size: 11px;
  font-weight: 600;
  line-height: 1.5em;
  text-align: center;
  color: #fff;
  background: var(--tone);
}
.walk__entry--end .walk__step {
  background: var(--vp-c-text-3);
}
.walk__format {
  overflow-wrap: anywhere;
}
.walk__aside {
  font-family: var(--vp-font-family-base);
  font-size: 12px;
  color: var(--vp-c-text-2);
}
.walk__mark {
  flex: none;
  margin-left: auto;
  font-family: var(--vp-font-family-base);
  font-size: 12px;
  font-weight: 600;
}
.walk__entry--ok .walk__mark {
  color: var(--ok);
}
.walk__entry--bad {
  box-shadow: inset 3px 0 0 var(--bad);
  background: color-mix(in srgb, var(--bad) 10%, var(--vp-c-bg));
}
.walk__entry--bad:hover,
.walk__entry--bad.walk__entry--told {
  background: color-mix(in srgb, var(--bad) 22%, var(--vp-c-bg));
}
.walk__entry--bad .walk__mark {
  color: var(--bad);
}
.walk__entry--out .walk__mark {
  color: var(--vp-c-text-3);
}
.walk__rest {
  padding-left: calc(12px + 1.5em + 10px);
  font-size: 12px;
  color: var(--vp-c-text-3);
}
.walk__listed--absent {
  color: var(--vp-c-text-3);
}
.walk__listed--absent .walk__mark {
  font-weight: 400;
}
.walk__outcome {
  display: grid;
  gap: 4px;
  padding: 8px 12px;
  border: 1.5px solid var(--verdict);
  border-radius: 6px;
  background: color-mix(in srgb, var(--verdict) 8%, var(--vp-c-bg));
}
.walk__outcome--starts {
  --verdict: var(--ok);
}
.walk__outcome--refused {
  --verdict: var(--bad);
}
.walk__verdict {
  font-size: 13px;
  font-weight: 600;
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--verdict);
}
.walk__refusal {
  font-family: var(--vp-font-family-mono);
  font-size: 12px;
  line-height: 1.6;
  overflow-wrap: anywhere;
  color: var(--vp-c-text-1);
}
.walk__note {
  min-height: 4.8em;
  max-width: 760px;
  margin-top: 12px;
  padding-left: 12px;
  border-left: 3px solid var(--vp-c-divider);
  font-size: 13.5px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.walk__note :deep(strong) {
  color: var(--vp-c-text-1);
}
.walk__note :deep(code) {
  font-size: 12px;
  overflow-wrap: anywhere;
}
.walk__note :deep(.walk__hint) {
  display: block;
  color: var(--vp-c-text-3);
}
/* A phone: the build under the database; the mark of an entry under its format. */
@container (max-width: 640px) {
  .walk__grid {
    grid-template-columns: 1fr;
  }
}
@container (max-width: 440px) {
  .walk__entry {
    flex-wrap: wrap;
    row-gap: 0;
  }
  .walk__aside {
    order: 3;
    width: 100%;
    padding-left: calc(1.5em + 10px);
  }
}
</style>
