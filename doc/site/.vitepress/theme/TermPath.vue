<script setup lang="ts">
// The path a term belongs to, with that term lit: the opening figure of a page about a part of the engine. The parts
// stand in a row in the order the work goes, each with its example from the box office; an arrow between two says
// what the one does to the other, in the words of the map of the engine. The lit part takes its colour from the map;
// the others wait in grey. The figure leads nowhere: a part is not a link to another page. What a part is, is told in
// place: the line under the figure says it of the term of the page, and of any part the pointer rests on (a tap on a
// phone), which deepens that part as a hint.
import { computed, ref } from 'vue'
import { PARTS, type PartId } from './parts'

type Path = { parts: PartId[]; edges: { verb: string; back?: boolean }[] }

const PATHS: Record<string, Path> = {
  // The write side: a command asks an aggregate, the aggregate decides one event.
  write: { parts: ['command', 'aggregate', 'event'], edges: [{ verb: 'asks' }, { verb: 'decides one' }] },
  // The read side: the journal is followed by a projection, which builds a view; a query reads the view.
  read: {
    parts: ['store', 'projection', 'view', 'query'],
    edges: [{ verb: 'is followed by' }, { verb: 'builds' }, { verb: 'reads', back: true }],
  },
  // The tasks: an event is followed by a reaction, which plans a task, which a task handler runs.
  tasks: {
    parts: ['event', 'reaction', 'task', 'handler'],
    edges: [{ verb: 'is followed by' }, { verb: 'plans' }, { verb: 'is run by' }],
  },
}

const props = defineProps<{ path: keyof typeof PATHS; lit: PartId | PartId[] }>()
const path = computed(() => PATHS[props.path])
const lit = computed<PartId[]>(() => (Array.isArray(props.lit) ? props.lit : [props.lit]))
const isLit = (id: PartId) => lit.value.includes(id)

// The part under the pointer, and the part tapped last; without either, the term of the page (the first lit part).
const hovered = ref<PartId | ''>('')
const tapped = ref<PartId | ''>('')
const toldId = computed<PartId>(() => hovered.value || tapped.value || lit.value[0])
const told = computed(() => PARTS[toldId.value])
const tap = (id: PartId) => (tapped.value = tapped.value === id ? '' : id)
</script>

<template>
  <figure class="term-path">
    <div class="term-path__row">
      <template v-for="(id, i) in path.parts" :key="id">
        <div v-if="i > 0" class="term-path__edge" :class="{ 'term-path__edge--back': path.edges[i - 1].back }">
          <span>{{ path.edges[i - 1].verb }}</span>
        </div>
        <div
          class="term-path__part"
          :class="{ 'term-path__part--lit': isLit(id), 'term-path__part--told': toldId === id && (hovered || tapped) }"
          :style="{ '--tone': PARTS[id].tone }"
          @mouseenter="hovered = id"
          @mouseleave="hovered = ''"
          @click="tap(id)"
        >
          <strong>{{ PARTS[id].term }}</strong>
          <code>{{ PARTS[id].example }}</code>
        </div>
      </template>
    </div>
    <figcaption class="term-path__told" :style="{ '--tone': told.tone }">
      <strong>{{ told.term }}</strong> — {{ told.essence }}
    </figcaption>
  </figure>
</template>

<style scoped>
.term-path {
  margin: 20px 0 24px;
  container-type: inline-size;
}
.term-path__row {
  display: flex;
  flex-direction: column;
  align-items: stretch;
}
.term-path__part {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 2px;
  padding: 10px 14px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
  color: var(--vp-c-text-3);
  transition:
    border-color 0.15s,
    color 0.15s,
    background-color 0.15s;
}
/* The part whose essence the line under the figure tells, while the pointer rests on it: a hint, not a link. */
.term-path__part--told {
  border-color: var(--tone);
  color: var(--vp-c-text-1);
}
.term-path__part--lit.term-path__part--told {
  background: linear-gradient(color-mix(in srgb, var(--tone) 26%, transparent), color-mix(in srgb, var(--tone) 26%, transparent)),
    var(--vp-c-bg);
}
.term-path__part strong {
  font-size: 15px;
  font-weight: 600;
}
.vp-doc .term-path__part code {
  padding: 0;
  background: none;
  font-size: 12.5px;
  color: inherit;
}
/* The part the page is about: in the colour of its kind, with a tint of it. */
.term-path__part--lit {
  border-color: var(--tone);
  border-width: 2px;
  color: var(--vp-c-text-1);
  background: linear-gradient(color-mix(in srgb, var(--tone) 14%, transparent), color-mix(in srgb, var(--tone) 14%, transparent)),
    var(--vp-c-bg);
  box-shadow: 0 2px 8px rgba(0, 0, 0, 0.1);
}
.term-path__part--lit strong {
  color: var(--tone);
}
/* What the told part is: its name in its colour, then one sentence. Two lines are kept, so the page does not jump. */
.term-path__told {
  min-height: 3.2em;
  margin-top: 12px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--tone);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.term-path__told strong {
  color: var(--tone);
  font-weight: 600;
}
/* An arrow with its verb: down in a column, to the right in a row; a "back" arrow points the other way. */
.term-path__edge {
  position: relative;
  display: flex;
  align-items: center;
  justify-content: center;
  min-height: 40px;
  font-size: 12.5px;
  color: var(--vp-c-text-2);
}
.term-path__edge::before {
  content: '';
  position: absolute;
  top: 4px;
  bottom: 4px;
  left: 50%;
  border-left: 1.5px solid var(--vp-c-text-3);
}
.term-path__edge::after {
  content: '';
  position: absolute;
  bottom: 2px;
  left: calc(50% - 4px);
  border: 5px solid transparent;
  border-top: 7px solid var(--vp-c-text-3);
  border-bottom: 0;
}
.term-path__edge--back::after {
  top: 2px;
  bottom: auto;
  border-top: 0;
  border-bottom: 7px solid var(--vp-c-text-3);
}
.term-path__edge span {
  position: relative;
  padding: 0 6px;
  background: var(--vp-c-bg);
  line-height: 1.2;
}
@container (min-width: 600px) {
  .term-path__row {
    flex-direction: row;
    align-items: center;
  }
  .term-path__part {
    flex: 1 1 0;
    min-width: 0;
  }
  .term-path__edge {
    flex: 0 0 96px;
    min-height: 0;
    height: 36px;
    align-items: flex-start;
  }
  .term-path__edge::before {
    top: auto;
    bottom: 10px;
    left: 4px;
    right: 6px;
    border-left: 0;
    border-top: 1.5px solid var(--vp-c-text-3);
  }
  .term-path__edge::after {
    top: auto;
    left: auto;
    right: 2px;
    bottom: 6px;
    border: 5px solid transparent;
    border-left: 7px solid var(--vp-c-text-3);
    border-right: 0;
  }
  .term-path__edge--back::after {
    right: auto;
    left: 2px;
    border-left: 0;
    border-right: 7px solid var(--vp-c-text-3);
  }
  .term-path__edge span {
    padding: 0 2px;
    text-align: center;
    white-space: nowrap;
  }
}
</style>
