<script setup lang="ts">
// The map of the engine in the notation of the other figures: every part a shape in the colour of its role; the event
// store and the view are cylinders, the task a queue; an arrow says what one part does to the next. The command and
// the query, the two ways in from outside, stand in the left column, one above the other. The write side runs along
// the top from the command to the event; the journal and the projection go down under the event and the view comes
// back along the bottom to the query; the tasks go down the right column, and the next command a task handler may
// send goes round the top of the map back to the command.
//
// The figure leads nowhere. What a part is, the line under the map says while the pointer rests on the part (a tap on
// a phone), and the part deepens its colour as the hint. On a narrow screen the grid turns a quarter: the rows become
// columns, and the verbs of the arrows give way to the line under the map.
//
// A dotted line parts what happens while the caller of a command waits from what follows a moment later, with the
// name of each side by the line. The grid stands that way: the two upper rows are written in the call (the event, its
// place in the journal, the tasks the reaction plans), the lower row follows (the projection and its view, the task
// handler). Two arrows cross the line, and their verbs stand under it: the journal is followed by the projection, the
// task is run by its handler. On the turned grid the line stands upright and the two names head the columns.
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { PARTS, type PartId } from './parts'

// Column and row of every part on the wide grid.
const PLACES: Record<PartId, [number, number]> = {
  command: [0, 0],
  aggregate: [1, 0],
  event: [2, 0],
  reaction: [3, 0],
  store: [2, 1],
  task: [3, 1],
  query: [0, 2],
  view: [1, 2],
  projection: [2, 2],
  handler: [3, 2],
}
const SHAPES: Partial<Record<PartId, 'cylinder' | 'queue'>> = { store: 'cylinder', view: 'cylinder', task: 'queue' }

// `later`: the arrow crosses the line between the call and what follows it.
type Edge = { from: PartId; to: PartId; verb: string; command?: boolean; around?: boolean; later?: boolean }
const EDGES: Edge[] = [
  { from: 'command', to: 'aggregate', verb: 'asks' },
  { from: 'aggregate', to: 'event', verb: 'decides one' },
  { from: 'event', to: 'store', verb: 'is appended to' },
  { from: 'store', to: 'projection', verb: 'is followed by', later: true },
  { from: 'projection', to: 'view', verb: 'builds' },
  { from: 'query', to: 'view', verb: 'reads' },
  { from: 'event', to: 'reaction', verb: 'is followed by' },
  { from: 'reaction', to: 'task', verb: 'plans' },
  { from: 'task', to: 'handler', verb: 'is run by', later: true },
  // A command, like the one at the start: in the colour of a command, dashed because it may not come; it goes round
  // the map, the way a caller from outside does.
  { from: 'handler', to: 'command', verb: 'may send the next', command: true, around: true },
]

// The two grids, in the units of their drawings: the columns and rows of the wide one, turned for the narrow one.
const WIDE = { width: 800, height: 420, xs: [115, 305, 495, 685], ys: [90, 222, 354], half: [54, 26] }
// The turned grid leaves a band above its first row for the names of the two sides.
const NARROW = { width: 440, height: 562, xs: [110, 235, 360], ys: [82, 217, 352, 487], half: [50, 24] }
const NARROW_BAND = 46
// How far the arrow that goes round the map keeps from the shapes.
const AROUND = 32

const root = ref<HTMLElement>()
const narrow = ref(false)
let observer: ResizeObserver | undefined
onMounted(() => {
  observer = new ResizeObserver(([entry]) => (narrow.value = entry.contentRect.width < 640))
  if (root.value) observer.observe(root.value)
})
onBeforeUnmount(() => observer?.disconnect())

const grid = computed(() => (narrow.value ? NARROW : WIDE))
const centre = (id: PartId) => {
  const [column, row] = PLACES[id]
  return narrow.value ? { x: NARROW.xs[row], y: NARROW.ys[column] } : { x: WIDE.xs[column], y: WIDE.ys[row] }
}
const percent = (x: number, y: number) => ({
  left: `${(x / grid.value.width) * 100}%`,
  top: `${(y / grid.value.height) * 100}%`,
})

const parts = computed(() =>
  (Object.keys(PLACES) as PartId[]).map((id) => {
    const { x, y } = centre(id)
    const [w, h] = grid.value.half
    const [x0, x1, y0, y1] = [x - w, x + w, y - h, y + h]
    const shape = SHAPES[id]
    let body: string
    let rim = ''
    if (shape === 'cylinder') {
      const r = 7
      body = `M${x0} ${y0 + r} A${w} ${r} 0 0 1 ${x1} ${y0 + r} V${y1 - r} A${w} ${r} 0 0 1 ${x0} ${y1 - r} Z`
      rim = `M${x0} ${y0 + r} A${w} ${r} 0 0 0 ${x1} ${y0 + r}`
    } else if (shape === 'queue') {
      const r = 9
      body = `M${x0 + r} ${y0} H${x1 - r} A${r} ${h} 0 0 1 ${x1 - r} ${y1} H${x0 + r} A${r} ${h} 0 0 1 ${x0 + r} ${y0} Z`
      rim = `M${x1 - r} ${y0} A${r} ${h} 0 0 0 ${x1 - r} ${y1}`
    } else {
      const r = 8
      body = `M${x0 + r} ${y0} H${x1 - r} Q${x1} ${y0} ${x1} ${y0 + r} V${y1 - r} Q${x1} ${y1} ${x1 - r} ${y1} H${x0 + r} Q${x0} ${y1} ${x0} ${y1 - r} V${y0 + r} Q${x0} ${y0} ${x0 + r} ${y0} Z`
    }
    // The words of a cylinder sit a little lower, under its rim.
    const label = {
      ...percent(x, y + (shape === 'cylinder' ? 3 : 0)),
      width: `${((2 * w) / grid.value.width) * 100}%`,
      height: `${((2 * h) / grid.value.height) * 100}%`,
    }
    return { id, body, rim, label, ...PARTS[id] }
  }),
)

// The line between the call and what follows it, in the gap before the last row (on the turned grid: the last
// column), and the two names of its sides: beside the line on the wide grid, above the columns on the turned one.
const SIDES = [
  { id: 'call', name: 'Synchronous', says: 'the caller waits' },
  { id: 'later', name: 'Asynchronous', says: 'a moment later' },
]
const boundary = computed(() => {
  const [w, h] = grid.value.half
  if (narrow.value) {
    const x = (NARROW.xs[1] + w + NARROW.xs[2] - w) / 2
    const centres = [(NARROW.xs[0] - w + x) / 2, (x + NARROW.width) / 2]
    return {
      line: { x1: x, y1: 8, x2: x, y2: Math.max(...NARROW.ys) + h },
      sides: SIDES.map((side, i) => ({ ...side, style: percent(centres[i], NARROW_BAND / 2) })),
    }
  }
  const y = (WIDE.ys[1] + h + WIDE.ys[2] - h) / 2
  const left = WIDE.xs[0] - w
  return {
    line: { x1: left, y1: y, x2: Math.max(...WIDE.xs) + w, y2: y },
    sides: SIDES.map((side) => ({ ...side, style: percent(left, y) })),
  }
})

// Every arrow runs along a row or a column, from the edge of one shape to the edge of the next; the arrow that goes
// round leaves its shape away from the map, runs past the last column and above the first row, and comes down (on the
// turned grid: from the left) into its target.
type Point = { x: number; y: number }
const edges = computed(() =>
  EDGES.map((edge) => {
    const a = centre(edge.from)
    const b = centre(edge.to)
    const [w, h] = grid.value.half
    let points: Point[]
    if (edge.around && !narrow.value) {
      const right = Math.max(...WIDE.xs) + w + AROUND
      const top = Math.min(...WIDE.ys) - h - AROUND
      points = [{ x: a.x + w, y: a.y }, { x: right, y: a.y }, { x: right, y: top }, { x: b.x, y: top }, { x: b.x, y: b.y - h }]
    } else if (edge.around) {
      const bottom = Math.max(...NARROW.ys) + h + AROUND
      const left = Math.min(...NARROW.xs) - w - AROUND
      points = [{ x: a.x, y: a.y + h }, { x: a.x, y: bottom }, { x: left, y: bottom }, { x: left, y: b.y }, { x: b.x - w, y: b.y }]
    } else {
      const dx = Math.sign(b.x - a.x)
      const dy = Math.sign(b.y - a.y)
      points = a.y === b.y ? [{ x: a.x + dx * w, y: a.y }, { x: b.x - dx * w, y: b.y }] : [{ x: a.x, y: a.y + dy * h }, { x: b.x, y: b.y - dy * h }]
    }
    // The head points along the last stretch; the verb stands by the middle of the longest one.
    const [before, end] = points.slice(-2)
    const dx = Math.sign(end.x - before.x)
    const dy = Math.sign(end.y - before.y)
    const [bx, by] = [end.x - dx * 9, end.y - dy * 9]
    const head = dy === 0 ? `${end.x},${end.y} ${bx},${by - 5} ${bx},${by + 5}` : `${end.x},${end.y} ${bx - 5},${by} ${bx + 5},${by}`
    const stretches = points.slice(1).map((to, i) => ({ from: points[i], to }))
    const longest = stretches.reduce((best, each) =>
      Math.abs(each.to.x - each.from.x) + Math.abs(each.to.y - each.from.y) > Math.abs(best.to.x - best.from.x) + Math.abs(best.to.y - best.from.y) ? each : best,
    )
    const along = longest.from.y === longest.to.y
    // The verb of an arrow that crosses the line stands under the line, on the side the arrow goes to.
    const middle =
      edge.later && !narrow.value
        ? percent(end.x, (boundary.value.line.y1 + end.y) / 2)
        : percent((longest.from.x + longest.to.x) / 2, (longest.from.y + longest.to.y) / 2)
    return { ...edge, line: points.map((point) => `${point.x},${point.y}`).join(' '), head, along, middle }
  }),
)

// The part under the pointer, and the part tapped last; the line under the map tells what it is.
const hovered = ref<PartId | ''>('')
const tapped = ref<PartId | ''>('')
const toldId = computed(() => hovered.value || tapped.value)
const told = computed(() => (toldId.value ? PARTS[toldId.value] : undefined))
const tap = (id: PartId) => (tapped.value = tapped.value === id ? '' : id)
</script>

<template>
  <figure ref="root" class="engine-map" :class="{ 'engine-map--narrow': narrow }">
    <div class="engine-map__canvas" :style="{ aspectRatio: `${grid.width} / ${grid.height}` }">
      <svg class="engine-map__drawing" :viewBox="`0 0 ${grid.width} ${grid.height}`" aria-hidden="true">
        <line class="engine-map__boundary" v-bind="boundary.line" />
        <g v-for="edge in edges" :key="`${edge.from}-${edge.to}`" class="engine-map__edge" :class="{ 'engine-map__edge--command': edge.command }">
          <polyline :points="edge.line" />
          <polygon :points="edge.head" />
        </g>
        <g
          v-for="part in parts"
          :key="part.id"
          class="engine-map__shape"
          :class="{ 'engine-map__shape--told': toldId === part.id }"
          :style="{ '--tone': part.tone }"
        >
          <path :d="part.body" />
          <path v-if="part.rim" class="engine-map__rim" :d="part.rim" />
        </g>
      </svg>

      <span
        v-for="edge in edges"
        :key="`verb-${edge.from}-${edge.to}`"
        class="engine-map__verb"
        :class="{ 'engine-map__verb--along': edge.along, 'engine-map__verb--command': edge.command }"
        :style="edge.middle"
      >
        {{ edge.verb }}
      </span>

      <span
        v-for="side in boundary.sides"
        :key="side.id"
        class="engine-map__side"
        :class="`engine-map__side--${side.id}`"
        :style="side.style"
      >
        <strong>{{ side.name }}</strong> {{ side.says }}
      </span>

      <div
        v-for="part in parts"
        :key="`part-${part.id}`"
        class="engine-map__part"
        :style="{ ...part.label, '--tone': part.tone }"
        @mouseenter="hovered = part.id"
        @mouseleave="hovered = ''"
        @click="tap(part.id)"
      >
        <strong>{{ part.term }}</strong>
      </div>
    </div>

    <figcaption class="engine-map__told" :style="told ? { '--tone': told.tone } : undefined">
      <template v-if="told"><strong>{{ told.term }}</strong> — {{ told.essence }}</template>
      <span v-else class="engine-map__hint">Point at a part, or tap it, to read what it is.</span>
    </figcaption>
  </figure>
</template>

<style scoped>
.engine-map {
  margin: 20px 0 24px;
  container-type: inline-size;
}
.engine-map__canvas {
  position: relative;
}
/* The turned grid is tall: it keeps the width of a phone. */
.engine-map--narrow .engine-map__canvas {
  max-width: 440px;
  margin: 0 auto;
}
.engine-map__drawing {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  overflow: visible;
}
.engine-map__edge polyline {
  fill: none;
  stroke: var(--vp-c-text-3);
  stroke-width: 1.5;
  vector-effect: non-scaling-stroke;
}
.engine-map__edge polygon {
  fill: var(--vp-c-text-3);
}
.engine-map__edge--command polyline {
  stroke: #d97706;
  stroke-dasharray: 5 4;
}
.engine-map__edge--command polygon {
  fill: #d97706;
}
/* The line between the call and what follows it: dotted, so that it is no arrow and no dashed command. */
.engine-map__boundary {
  stroke: var(--vp-c-text-2);
  stroke-width: 2;
  stroke-dasharray: 1 6;
  stroke-linecap: round;
  vector-effect: non-scaling-stroke;
}
.engine-map__shape path {
  fill: color-mix(in srgb, var(--tone) 12%, var(--vp-c-bg));
  stroke: var(--tone);
  stroke-width: 1.5;
  vector-effect: non-scaling-stroke;
  transition:
    fill 0.15s,
    stroke-width 0.15s;
}
.engine-map__shape path.engine-map__rim {
  fill: none;
}
/* The part the line under the map tells of, while the pointer rests on it: a hint, not a link. */
.engine-map__shape--told path {
  fill: color-mix(in srgb, var(--tone) 28%, var(--vp-c-bg));
  stroke-width: 2.5;
}
.engine-map__part {
  position: absolute;
  transform: translate(-50%, -50%);
  display: flex;
  align-items: center;
  justify-content: center;
  text-align: center;
  cursor: default;
  line-height: 1.25;
}
/* The names shrink with the map, so that a narrow laptop keeps the verbs. */
.engine-map__part strong {
  font-size: clamp(11px, 1.45cqw, 14.5px);
  font-weight: 600;
  color: var(--tone);
}
.engine-map__verb {
  position: absolute;
  font-size: clamp(10px, 1.25cqw, 12.5px);
  line-height: 1.2;
  white-space: nowrap;
  color: var(--vp-c-text-2);
  transform: translate(8px, -50%);
}
/* The verb of an arrow along a row stands above its middle. */
.engine-map__verb--along {
  transform: translate(-50%, calc(-100% - 4px));
}
.engine-map__verb--command {
  color: #d97706;
}
/* The name of a side of the line: above the line what the caller waits for, under the line what follows. */
.engine-map__side {
  position: absolute;
  font-size: clamp(10px, 1.25cqw, 12.5px);
  line-height: 1.3;
  white-space: nowrap;
  color: var(--vp-c-text-2);
}
.engine-map__side strong {
  margin-right: 0.5em;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--vp-c-text-1);
}
.engine-map__side--call {
  transform: translateY(calc(-100% - 6px));
}
.engine-map__side--later {
  transform: translateY(6px);
}
.engine-map__told {
  min-height: 3.2em;
  margin-top: 12px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--tone, transparent);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.engine-map__told strong {
  color: var(--tone);
  font-weight: 600;
}
.engine-map__hint {
  color: var(--vp-c-text-3);
}
/* A narrow screen: the turned grid without the verbs; the name of a side heads its columns, in two lines. */
.engine-map--narrow .engine-map__verb {
  display: none;
}
.engine-map--narrow .engine-map__side {
  transform: translate(-50%, -50%);
  font-size: 11px;
  text-align: center;
}
.engine-map--narrow .engine-map__side strong {
  display: block;
  margin-right: 0;
  font-size: 10px;
  letter-spacing: 0.05em;
}
.engine-map--narrow .engine-map__part strong {
  font-size: 12.5px;
}
</style>
