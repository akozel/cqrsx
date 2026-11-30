<script setup lang="ts">
// Domain-Driven Design, Event Sourcing and CQRS as three circles that overlap. A word stands where the patterns
// that use it meet: the aggregate in the middle of all three, a command, an event and a view where two of them
// share it, and one word of its own in the rest of every circle.
//
// The picture stands still. A slide brings one circle forward: it fills with light, its four words take their
// colour and an example, and the caption says how this pattern sees each of them. The same word under another
// pattern is the same thing from another side.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

// The drawing is 680 by 530; everything in it is placed in percent of that, so it shrinks as a whole.
const WIDTH = 680
const HEIGHT = 530
const RADIUS = 145
const at = (x: number, y: number) => ({ left: `${(x / WIDTH) * 100}%`, top: `${(y / HEIGHT) * 100}%` })

type WordId = 'command' | 'aggregate' | 'rules' | 'event' | 'store' | 'view' | 'query'
// Every word stands inside the circles of the patterns that use it and outside the others.
const WORDS: { id: WordId; term: string; example: string; x: number; y: number }[] = [
  { id: 'aggregate', term: 'aggregate', example: 'Order', x: 340, y: 236 },
  { id: 'event', term: 'event', example: 'OrderPaid', x: 340, y: 132 },
  { id: 'command', term: 'command', example: 'PayOrder', x: 238, y: 318 },
  { id: 'view', term: 'view', example: 'My order', x: 442, y: 318 },
  { id: 'rules', term: 'rules', example: 'paid once', x: 168, y: 176 },
  { id: 'store', term: 'event store', example: '1 · 2 · 3', x: 512, y: 176 },
  { id: 'query', term: 'query', example: 'TrackOrder', x: 340, y: 430 },
]

type Pattern = {
  short: string
  name: string
  role: string
  // The centre of the circle, and the place of the name beside it.
  cx: number
  cy: number
  x: number
  y: number
  // The words of the pattern, and what each of them is from its side.
  sees: { word: WordId; as: string }[]
}
const PATTERNS: Pattern[] = [
  {
    short: 'DDD',
    name: 'Domain-Driven Design',
    role: 'the meaning',
    cx: 252,
    cy: 200,
    x: 150,
    y: 36,
    sees: [
      { word: 'command', as: 'an action, in the words of the business' },
      { word: 'aggregate', as: 'what must stay consistent together' },
      { word: 'rules', as: 'what the aggregate checks before it accepts' },
      { word: 'event', as: 'the fact an accepted command leaves' },
    ],
  },
  {
    short: 'Event Sourcing',
    name: 'Event Sourcing',
    role: 'the memory',
    cx: 428,
    cy: 200,
    x: 530,
    y: 36,
    sees: [
      { word: 'event', as: 'the record that is kept' },
      { word: 'store', as: 'all the events, in order, nothing rewritten' },
      { word: 'aggregate', as: 'its state is its events, applied one after another' },
      { word: 'view', as: 'the same events, applied for a reader' },
    ],
  },
  {
    short: 'CQRS',
    name: 'Command Query Responsibility Segregation',
    role: 'the frame',
    cx: 340,
    cy: 346,
    x: 340,
    y: 510,
    sees: [
      { word: 'command', as: 'asks for a change and returns no data' },
      { word: 'aggregate', as: 'the write side: it takes commands and is never read' },
      { word: 'view', as: 'the read side: the shape one reader wants' },
      { word: 'query', as: 'reads a view and changes nothing' },
    ],
  },
]

// The pattern whose circle stands forward.
const current = ref(0)
const pattern = computed(() => PATTERNS[current.value])
const termOf = (id: WordId) => WORDS.find((word) => word.id === id)?.term
const isFront = (id: WordId) => pattern.value.sees.some((each) => each.word === id)
</script>

<template>
  <figure class="circles">
    <OperationBar v-model="current" :operations="PATTERNS.map((each) => each.short.toUpperCase())" label="Pattern" />

    <div class="circles__canvas">
      <svg class="circles__drawing" :viewBox="`0 0 ${WIDTH} ${HEIGHT}`" aria-hidden="true">
        <!-- The light of the circle in front lies under the outlines of all three. -->
        <g
          v-for="(each, i) in PATTERNS"
          :key="`light-${each.short}`"
          class="circles__light"
          :class="{ 'circles__light--front': i === current }"
        >
          <circle class="circles__ground" :cx="each.cx" :cy="each.cy" :r="RADIUS" />
          <circle :cx="each.cx" :cy="each.cy" :r="RADIUS" />
        </g>
        <circle
          v-for="(each, i) in PATTERNS"
          :key="each.short"
          class="circles__outline"
          :class="{ 'circles__outline--front': i === current }"
          :cx="each.cx"
          :cy="each.cy"
          :r="RADIUS"
        />
      </svg>

      <button
        v-for="(each, i) in PATTERNS"
        :key="each.short"
        type="button"
        class="circles__name"
        :class="{ 'circles__name--front': i === current }"
        :style="at(each.x, each.y)"
        @click="current = i"
      >
        {{ each.short }}
      </button>

      <div
        v-for="word in WORDS"
        :key="word.id"
        class="circles__word"
        :class="[`circles__word--${word.id}`, { 'circles__word--front': isFront(word.id) }]"
        :style="at(word.x, word.y)"
      >
        <strong>{{ word.term }}</strong>
        <span>{{ word.example }}</span>
      </div>
    </div>

    <figcaption class="circles__caption">
      <p class="circles__title">
        {{ pattern.name }} <span>{{ pattern.role }}</span>
      </p>
      <dl>
        <template v-for="each in pattern.sees" :key="each.word">
          <dt :class="`circles__term--${each.word}`">{{ termOf(each.word) }}</dt>
          <dd>{{ each.as }}</dd>
        </template>
      </dl>
    </figcaption>
  </figure>
</template>

<style scoped>
.circles {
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
.circles__canvas {
  position: relative;
  margin-top: 8px;
  aspect-ratio: 680 / 530;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.circles__drawing {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
}
.circles__outline {
  fill: none;
  stroke: var(--vp-c-text-3);
  stroke-width: 1.5;
  vector-effect: non-scaling-stroke;
  transition:
    stroke 0.3s,
    stroke-width 0.3s;
}
.circles__outline--front {
  stroke: var(--vp-c-brand-1);
  stroke-width: 3;
}
/* The light: the colour of the selection over a ground of the page's own colour, so that it looks the same on the
   grey of the canvas in both themes. */
.circles__light circle {
  fill: var(--vp-c-brand-soft);
  opacity: 0;
  transition: opacity 0.3s;
}
.circles__light .circles__ground {
  fill: var(--vp-c-bg);
}
.circles__light--front circle {
  opacity: 1;
}
.circles__word,
.circles__name {
  position: absolute;
  transform: translate(-50%, -50%);
}
/* A word outside the circle in front: its name only, in grey. */
.circles__word {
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
    background-color 0.3s,
    box-shadow 0.3s;
}
.circles__word strong {
  font-weight: 600;
}
.circles__word span {
  display: none;
  font-family: var(--vp-font-family-mono);
  font-size: 11.5px;
  color: var(--vp-c-text-2);
}
/* A word of the circle in front: in its colour, with an example, a little above the canvas. */
.circles__word--front {
  border-color: var(--tone);
  color: var(--vp-c-text-1);
  background: linear-gradient(var(--tone-soft), var(--tone-soft)), var(--vp-c-bg);
  box-shadow: 0 2px 6px rgba(0, 0, 0, 0.12);
}
.circles__word--front span {
  display: block;
}
.circles__word--command,
.circles__term--command {
  --tone: var(--command);
  --tone-soft: var(--command-soft);
}
.circles__word--aggregate,
.circles__word--rules,
.circles__word--query,
.circles__term--aggregate,
.circles__term--rules,
.circles__term--query {
  --tone: var(--plain);
  --tone-soft: var(--plain-soft);
}
.circles__word--event,
.circles__word--store,
.circles__term--event,
.circles__term--store {
  --tone: var(--event);
  --tone-soft: var(--event-soft);
}
.circles__word--view,
.circles__term--view {
  --tone: var(--view);
  --tone-soft: var(--view-soft);
}
.circles__name {
  padding: 3px 12px;
  border-radius: 999px;
  font-size: 14px;
  font-weight: 600;
  line-height: 1.3;
  white-space: nowrap;
  color: var(--vp-c-text-3);
  transition:
    color 0.3s,
    background-color 0.3s;
}
.circles__name:hover {
  color: var(--vp-c-brand-1);
}
/* The name of the pattern in front: a filled pill, as the pressed button of the bar says the same. */
.circles__name--front,
.circles__name--front:hover {
  color: var(--vp-c-white);
  background: var(--vp-c-brand-3);
}
.circles__caption {
  min-height: 9.5em;
  margin-top: 12px;
  font-size: 15px;
  line-height: 1.6;
}
.circles__title {
  margin: 0 0 4px;
  font-weight: 600;
}
.circles__title span {
  font-weight: 400;
  color: var(--vp-c-text-2);
}
.circles__title span::before {
  content: '· ';
}
/* How the pattern sees each of its words: the word in its colour, then what it is from this side. */
.circles__caption dl {
  display: grid;
  grid-template-columns: max-content 1fr;
  gap: 2px 12px;
  margin: 0;
}
.circles__caption dt {
  padding: 0 8px;
  border-left: 3px solid var(--tone);
  font-weight: 600;
  white-space: nowrap;
}
.circles__caption dd {
  margin: 0;
  color: var(--vp-c-text-2);
}
/* A phone: the same drawing with smaller words. */
@media (max-width: 560px) {
  .circles__word {
    padding: 2px 6px;
    font-size: 11.5px;
  }
  .circles__word span {
    font-size: 10px;
  }
  .circles__name {
    padding: 2px 9px;
    font-size: 12.5px;
  }
  .circles__caption {
    font-size: 14px;
  }
}
</style>
