<script setup lang="ts">
// Domain-Driven Design, Event Sourcing and CQRS as the three sides of one triangle. A side is a pattern with its
// three words; a corner is the word two neighbours share, the place where one pattern ends and the next begins.
// The arrows run around the triangle: the work of a system is a cycle.
//
//   DDD             command → aggregate → event      the bottom side
//   Event Sourcing  event → event store → view       the right side
//   CQRS            view → query → command           the left side
//
// The triangle stands still. A slide brings one side forward: a band of light lies under it, its words take their
// colour and an example, its arrows get their verbs, and one detail of its own opens inside the triangle. The other
// two sides wait in grey. The aggregate is lit on every slide: each pattern has something to say about it.
//
// The caption under the triangle says the pattern in one sentence, then what each of the lit words answers for.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

// The drawing is 680 by 440; everything in it is placed in percent of that, so it shrinks as a whole.
const WIDTH = 680
const HEIGHT = 440
const at = (x: number, y: number) => ({ left: `${(x / WIDTH) * 100}%`, top: `${(y / HEIGHT) * 100}%` })

type WordId = 'command' | 'aggregate' | 'event' | 'store' | 'view' | 'query'
// The example of a word, from the order that is being paid. The event store holds two events by now: the one kept
// before, and the one that has just come (`now`).
type Example = { text: string; now?: boolean }[]
const WORDS: { id: WordId; term: string; example: Example; x: number; y: number }[] = [
  { id: 'command', term: 'command', example: [{ text: 'PayOrder' }], x: 120, y: 330 },
  { id: 'aggregate', term: 'aggregate', example: [{ text: 'Order' }], x: 340, y: 330 },
  { id: 'event', term: 'event', example: [{ text: 'OrderPaid' }], x: 560, y: 330 },
  { id: 'store', term: 'event store', example: [{ text: 'placed' }, { text: 'paid', now: true }], x: 450, y: 190 },
  { id: 'view', term: 'view', example: [{ text: 'My order' }], x: 340, y: 50 },
  { id: 'query', term: 'query', example: [{ text: 'GetMyOrder' }], x: 230, y: 190 },
]
const placeOf = (id: WordId) => WORDS.find((word) => word.id === id) ?? WORDS[0]

// A verb names an arrow of the side; the other labels belong to the detail of the pattern.
type Label = { text: string; x: number; y: number; align?: 'left' | 'right'; verb?: boolean }
type Pattern = {
  short: string
  name: string
  // What the letters of the name stand for, when it is an abbreviation.
  expansion?: string
  // The three words of the side, in the order of the flow.
  words: WordId[]
  // Where the name of the pattern stands beside its side.
  x: number
  y: number
  // What opens when the side comes forward: the verbs of its arrows and the labels of its own detail.
  labels: Label[]
  // The pattern in one sentence, after its name.
  essence: string
  // What each word lit on the slide answers for, from the side of this pattern.
  parts: { word: WordId; does: string }[]
}
const PATTERNS: Pattern[] = [
  {
    short: 'DDD',
    name: 'Domain-Driven Design',
    words: ['command', 'aggregate', 'event'],
    x: 340,
    y: 408,
    labels: [
      { text: 'asks', x: 230, y: 311, verb: true },
      { text: 'accepts', x: 450, y: 311, verb: true },
      { text: 'checks its rules', x: 340, y: 281 },
    ],
    essence: 'describes the business in its own words: what is asked, who decides and what happened.',
    parts: [
      { word: 'command', does: 'asks for one change, in the words of the business' },
      { word: 'aggregate', does: 'decides: checks its rules, then accepts or refuses' },
      { word: 'event', does: 'states what was accepted: a fact that never changes' },
    ],
  },
  {
    short: 'Event Sourcing',
    name: 'Event Sourcing',
    words: ['event', 'store', 'view'],
    x: 566,
    y: 108,
    labels: [
      { text: 'is kept', x: 523, y: 262, align: 'left', verb: true },
      { text: 'builds', x: 413, y: 118, align: 'left', verb: true },
      { text: 'state', x: 384, y: 262, align: 'right' },
    ],
    essence: 'keeps what happened, not what is: the events are the only thing stored.',
    parts: [
      { word: 'event', does: 'is written once and never changed' },
      { word: 'store', does: 'keeps every event in order: the source of truth' },
      { word: 'aggregate', does: 'is the true state of its entities: what its events add up to' },
      { word: 'view', does: 'is a state too, in whatever shape is easy to read' },
    ],
  },
  {
    short: 'CQRS',
    name: 'CQRS',
    expansion: 'Command Query Responsibility Segregation',
    words: ['view', 'query', 'command'],
    x: 114,
    y: 108,
    labels: [
      { text: 'is read by', x: 267, y: 118, align: 'right', verb: true },
      { text: 'leads to the next', x: 157, y: 252, align: 'right', verb: true },
    ],
    essence: 'takes changing and reading apart and gives each a model of its own.',
    parts: [
      { word: 'view', does: 'holds the data in the shape one reader wants' },
      { word: 'query', does: 'reads a view and changes nothing' },
      { word: 'command', does: 'asks for a change and returns no data' },
      { word: 'aggregate', does: 'is the write side: it takes commands and is never read' },
    ],
  },
]

// The pattern whose side stands forward.
const current = ref(0)
const pattern = computed(() => PATTERNS[current.value])
// The aggregate belongs to every pattern: the rules of one, the state of another, the write side of the third.
const isFront = (id: WordId) => id === 'aggregate' || pattern.value.words.includes(id)
const termOf = (id: WordId) => placeOf(id).term

// A side as two segments between its three words, an arrowhead in the middle of each.
const SIDES = PATTERNS.map((each) => {
  const [from, through, to] = each.words.map(placeOf)
  const head = (a: { x: number; y: number }, b: { x: number; y: number }) => ({
    x: (a.x + b.x) / 2,
    y: (a.y + b.y) / 2,
    angle: (Math.atan2(b.y - a.y, b.x - a.x) * 180) / Math.PI,
  })
  return { from, to, heads: [head(from, through), head(through, to)] }
})
</script>

<template>
  <figure class="prism">
    <OperationBar v-model="current" :operations="PATTERNS.map((each) => each.short.toUpperCase())" label="Pattern" />

    <div class="prism__canvas">
      <svg class="prism__lines" :viewBox="`0 0 ${WIDTH} ${HEIGHT}`" preserveAspectRatio="none" aria-hidden="true">
        <!-- The band under the side that stands forward: drawn first, so every side and word lies over it. -->
        <g
          v-for="(side, i) in SIDES"
          :key="`band-${i}`"
          class="prism__band"
          :class="{ 'prism__band--front': i === current }"
        >
          <line class="prism__band-ground" :x1="side.from.x" :y1="side.from.y" :x2="side.to.x" :y2="side.to.y" />
          <line :x1="side.from.x" :y1="side.from.y" :x2="side.to.x" :y2="side.to.y" />
        </g>
        <g v-for="(side, i) in SIDES" :key="i" class="prism__side" :class="{ 'prism__side--front': i === current }">
          <line :x1="side.from.x" :y1="side.from.y" :x2="side.to.x" :y2="side.to.y" />
          <path
            v-for="(head, k) in side.heads"
            :key="k"
            d="M-6,-6 L5,0 L-6,6"
            :transform="`translate(${head.x} ${head.y}) rotate(${head.angle})`"
          />
        </g>

        <!-- The detail of Event Sourcing: the state of the aggregate comes from the events kept. -->
        <g class="prism__detail" :class="{ 'prism__detail--open': current === 1 }">
          <line x1="436" y1="208" x2="356" y2="306" />
          <path d="M-6,-6 L5,0 L-6,6" transform="translate(356 306) rotate(129.2)" />
        </g>
        <!-- The detail of CQRS: the line between the two sides of a system. It crosses the side of CQRS between
             the query and the command, and the side of Event Sourcing where a view is built from the store. -->
        <g class="prism__detail" :class="{ 'prism__detail--open': current === 2 }">
          <line x1="141" y1="281" x2="495" y2="57" />
        </g>
      </svg>

      <!-- The names of the two sides stand at the end of that line, one on each side of it and along it. -->
      <span class="prism__border" :class="{ 'prism__border--open': current === 2 }" :style="at(452, 84.5)" aria-hidden="true">
        <span>read side</span>
        <span>write side</span>
      </span>

      <template v-for="(each, i) in PATTERNS" :key="each.short">
        <span
          v-for="label in each.labels"
          :key="label.text"
          class="prism__label"
          :class="[
            `prism__label--${label.align ?? 'center'}`,
            { 'prism__label--open': i === current, 'prism__label--verb': label.verb },
          ]"
          :style="at(label.x, label.y)"
          aria-hidden="true"
        >
          {{ label.text }}
        </span>
        <button
          type="button"
          class="prism__name"
          :class="{ 'prism__name--front': i === current }"
          :style="at(each.x, each.y)"
          @click="current = i"
        >
          {{ each.short }}
        </button>
      </template>

      <div
        v-for="word in WORDS"
        :key="word.id"
        class="prism__word"
        :class="[`prism__word--${word.id}`, { 'prism__word--front': isFront(word.id) }]"
        :style="at(word.x, word.y)"
      >
        <strong>{{ word.term }}</strong>
        <span class="prism__example">
          <template v-for="(part, k) in word.example" :key="part.text">
            <i v-if="k">|</i>
            <em :class="{ 'prism__now': part.now }">{{ part.text }}</em>
          </template>
        </span>
      </div>
    </div>

    <figcaption class="prism__caption">
      <p class="prism__essence">
        <strong>{{ pattern.name }}</strong
        ><template v-if="pattern.expansion">, {{ pattern.expansion }},</template>
        {{ pattern.essence }}
      </p>
      <dl>
        <template v-for="part in pattern.parts" :key="part.word">
          <dt :class="`prism__word--${part.word}`">{{ termOf(part.word) }}</dt>
          <dd>{{ part.does }}</dd>
        </template>
      </dl>
    </figcaption>
  </figure>
</template>

<style scoped>
.prism {
  margin: 16px 0;
  /* The colour of a word is the colour of its part on the map of the engine. */
  --command: var(--vp-c-yellow-1);
  --command-soft: var(--vp-c-yellow-soft);
  --event: var(--vp-c-green-1);
  --event-soft: var(--vp-c-green-soft);
  --view: #0284c7;
  --view-soft: rgba(14, 165, 233, 0.16);
  --plain: var(--vp-c-text-2);
  --plain-soft: var(--vp-c-default-soft);
}
.prism__canvas {
  position: relative;
  margin-top: 8px;
  aspect-ratio: 680 / 440;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.prism__lines {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
}
.prism__lines line,
.prism__lines path {
  fill: none;
  stroke: var(--vp-c-text-3);
  stroke-width: 1.5;
  vector-effect: non-scaling-stroke;
  transition:
    stroke 0.3s,
    stroke-width 0.3s,
    opacity 0.3s;
}
.prism__side--front line,
.prism__side--front path {
  stroke: var(--vp-c-brand-1);
  stroke-width: 3;
}
/* The band: a wide stroke with round ends, in the colour of the selection, over a ground of the page's own colour
   so that it looks the same on the grey of the canvas in both themes. */
.prism__lines .prism__band line {
  stroke: var(--vp-c-brand-soft);
  stroke-width: 76;
  stroke-linecap: round;
  opacity: 0;
}
.prism__lines .prism__band .prism__band-ground {
  stroke: var(--vp-c-bg);
}
.prism__lines .prism__band--front line {
  opacity: 1;
}
/* A detail of one pattern: drawn inside the triangle only while the side of that pattern stands forward. */
.prism__detail line,
.prism__detail path {
  stroke: var(--vp-c-text-2);
  opacity: 0;
}
.prism__detail line {
  stroke-dasharray: 5 4;
}
.prism__detail--open line,
.prism__detail--open path {
  opacity: 1;
}
.prism__word,
.prism__name,
.prism__label {
  position: absolute;
  transform: translate(-50%, -50%);
}
/* A word of a side that waits: its name only, in grey. */
.prism__word {
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 4px 10px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 8px;
  font-size: 13px;
  line-height: 1.35;
  white-space: nowrap;
  color: var(--vp-c-text-3);
  background: var(--vp-c-bg);
  transition:
    color 0.3s,
    border-color 0.3s,
    background-color 0.3s;
}
.prism__word strong {
  font-weight: 600;
}
.prism__example {
  display: none;
  gap: 5px;
  align-items: center;
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
  color: var(--vp-c-text-2);
}
.prism__example em,
.prism__example i {
  font-style: normal;
}
.prism__example i {
  color: var(--vp-c-text-3);
}
/* Of several examples in one word, the one that has just come: the others are kept and wait. */
.prism__example:has(.prism__now) em:not(.prism__now) {
  color: var(--vp-c-text-3);
}
.prism__now {
  padding: 0 6px;
  border-radius: 4px;
  font-weight: 600;
  color: var(--vp-c-white);
  background: var(--vp-c-green-3);
}
/* A word of the side that stands forward, and the aggregate always: in its colour, with an example, a little
   above the canvas. */
.prism__word--front {
  border-color: var(--tone);
  color: var(--vp-c-text-1);
  background: linear-gradient(var(--tone-soft), var(--tone-soft)), var(--vp-c-bg);
  box-shadow: 0 2px 6px rgba(0, 0, 0, 0.12);
}
.prism__word--front .prism__example {
  display: flex;
}
.prism__word--command {
  --tone: var(--command);
  --tone-soft: var(--command-soft);
}
.prism__word--aggregate,
.prism__word--query {
  --tone: var(--plain);
  --tone-soft: var(--plain-soft);
}
.prism__word--event,
.prism__word--store {
  --tone: var(--event);
  --tone-soft: var(--event-soft);
}
.prism__word--view {
  --tone: var(--view);
  --tone-soft: var(--view-soft);
}
.prism__name {
  padding: 3px 12px;
  border-radius: 999px;
  font-size: 14px;
  font-weight: 600;
  line-height: 1.3;
  text-align: center;
  color: var(--vp-c-text-3);
  transition:
    color 0.3s,
    background-color 0.3s;
}
.prism__name:hover {
  color: var(--vp-c-brand-1);
}
/* The name of the pattern in front: a filled pill, as the pressed button of the bar says the same. */
.prism__name--front,
.prism__name--front:hover {
  color: var(--vp-c-white);
  background: var(--vp-c-brand-3);
}
.prism__label {
  font-size: 12px;
  font-style: italic;
  line-height: 1.2;
  white-space: nowrap;
  color: var(--vp-c-text-2);
  opacity: 0;
  transition: opacity 0.3s;
}
/* The two names of the border of CQRS: one point of the line, turned along it, one name above and one below. */
.prism__border {
  position: absolute;
  display: grid;
  gap: 7px;
  justify-items: center;
  font-size: 12px;
  font-weight: 600;
  line-height: 1.2;
  white-space: nowrap;
  color: var(--vp-c-text-1);
  opacity: 0;
  transform: translate(-50%, -50%) rotate(-32.3deg);
  transition: opacity 0.3s;
}
.prism__border--open {
  opacity: 1;
}
.prism__label--left {
  transform: translate(0, -50%);
}
.prism__label--right {
  transform: translate(-100%, -50%);
}
.prism__label--open {
  opacity: 1;
}
.prism__caption {
  min-height: 11.5em;
  margin-top: 12px;
  font-size: 15px;
  line-height: 1.6;
}
.prism__essence {
  margin: 0 0 6px;
}
/* What each lit word answers for: the word in its colour, then its part. */
.prism__caption dl {
  display: grid;
  grid-template-columns: max-content 1fr;
  gap: 2px 12px;
  margin: 0;
}
.prism__caption dt {
  padding: 0 8px;
  border-left: 3px solid var(--tone);
  font-weight: 600;
  white-space: nowrap;
}
.prism__caption dd {
  margin: 0;
  color: var(--vp-c-text-2);
}
/* A phone: the same drawing, a little taller, with smaller words. */
@media (max-width: 560px) {
  .prism__canvas {
    aspect-ratio: 680 / 520;
  }
  .prism__word {
    padding: 3px 6px;
    font-size: 11.5px;
  }
  .prism__example {
    font-size: 10.5px;
  }
  .prism__name {
    padding: 2px 9px;
    font-size: 12.5px;
  }
  .prism__lines .prism__band line {
    stroke-width: 54;
  }
  .prism__label {
    font-size: 10.5px;
  }
  /* The canvas is taller here, so the line of the border is steeper. */
  .prism__border {
    gap: 5px;
    font-size: 10.5px;
    transform: translate(-50%, -50%) rotate(-36.7deg);
  }
  /* The verbs of the arrows do not fit between the words here; the caption says them. */
  .prism__label--verb {
    display: none;
  }
  .prism__caption {
    font-size: 14px;
  }
}
</style>
