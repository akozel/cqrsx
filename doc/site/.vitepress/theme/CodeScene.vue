<script setup lang="ts">
// A fragment of a source file with its important blocks marked (the `scene` block of code-scene.ts). The code in the
// slot is static: every line carries the blocks it belongs to in `data-steps`. A marked block has a light background,
// light blue and light orange in turn, so that two blocks side by side stay apart. Pointing at a block, or tapping it
// on a phone, deepens its colour and shows below the code why it is marked.
import { computed, onMounted, ref, watch } from 'vue'

const props = defineProps<{ file: string; steps: { tone?: string; note: string }[] }>()

// The path shown over the code. A file of the example is named from the example's own root, the sources from `src`:
// `/concert/domain/events/seat_booked.rs`, `/tests/samples.rs`; a file of the library keeps its path in the repository.
const EXAMPLE = 'demo/ticketing-example/back-end'
const shownPath = computed(() => {
  if (props.file.startsWith(`${EXAMPLE}/src/`)) return props.file.slice(`${EXAMPLE}/src`.length)
  if (props.file.startsWith(`${EXAMPLE}/`)) return props.file.slice(EXAMPLE.length)
  return props.file
})

// The colour of block k: its own, or light blue and light orange in turn.
const toneOf = (block: number) => props.steps[block - 1]?.tone ?? (block % 2 ? 'blue' : 'orange')

const code = ref<HTMLElement>()
// The block under the pointer, and the block tapped last; 0 for none.
const hovered = ref(0)
const pinned = ref(0)
const current = computed(() => hovered.value || pinned.value)
const note = computed(() => (current.value > 0 ? props.steps[current.value - 1]?.note : undefined))

const blockOf = (target: EventTarget | null) => {
  const line = (target as Element | null)?.closest?.('.line[data-steps]')
  return Number(line?.getAttribute('data-steps')?.split(' ')[0] ?? 0)
}

function paint() {
  for (const line of code.value?.querySelectorAll('.line[data-steps]') ?? []) {
    const block = blockOf(line)
    line.classList.add('code-scene__mark', `code-scene__tone--${toneOf(block)}`)
    line.classList.toggle('code-scene__mark--current', block === current.value)
  }
}

function tap(event: MouseEvent) {
  // A drag that selects code to copy is not a tap on a block.
  if (window.getSelection()?.toString()) return
  const block = blockOf(event.target)
  pinned.value = block === pinned.value ? 0 : block
}

onMounted(paint)
watch(current, paint)
</script>

<template>
  <figure class="code-scene">
    <figcaption class="code-scene__file" :title="file">{{ shownPath }}</figcaption>
    <div
      ref="code"
      class="code-scene__code"
      @mouseover="hovered = blockOf($event.target)"
      @mouseleave="hovered = 0"
      @click="tap"
    >
      <slot />
    </div>
    <p
      v-if="steps.length"
      class="code-scene__note"
      :class="current ? ['code-scene__note--marked', `code-scene__tone--${toneOf(current)}`] : undefined"
    >
      <!-- The note is the page's own markdown, rendered when the page was built. -->
      <span v-if="note" v-html="note" />
      <span v-else class="code-scene__hint">Point at a marked block, or tap it, to read why it is marked.</span>
    </p>
  </figure>
</template>

<style scoped>
.code-scene {
  margin: 16px 0;
}
.code-scene__file {
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  color: var(--vp-c-text-2);
  overflow-wrap: anywhere;
}
.code-scene__code :deep(div[class*='language-']) {
  margin-top: 6px;
  margin-bottom: 0;
}
/* A marked line spans the whole width of the block of code. */
.code-scene__code :deep(.line.code-scene__mark) {
  display: inline-block;
  width: calc(100% + 48px);
  margin: 0 -24px;
  padding: 0 24px;
  cursor: pointer;
  transition: background-color 0.15s;
}
.code-scene__code :deep(.code-scene__mark) {
  background-color: var(--mark);
}
.code-scene__code :deep(.code-scene__mark.code-scene__mark--current) {
  background-color: var(--mark-strong);
}
/* Why the block is marked: two lines are kept for it, so that the page does not jump. */
.code-scene__note {
  min-height: 3.2em;
  margin: 8px 0 0;
  padding: 2px 0 2px 12px;
  border-left: 3px solid transparent;
  font-size: 15px;
  line-height: 1.6;
  transition: border-color 0.15s;
}
.code-scene__note--marked {
  border-left-color: var(--mark-edge);
}
.code-scene__hint {
  color: var(--vp-c-text-3);
}
</style>

<style>
/* The colours of a marked block: its tint, the tint while it is pointed at, and the edge of its note. They are global
   because the marked lines come from the page, outside the component. The named ones are the colours of the entities
   on the figure of an order; `darkorange` is a second shade of orange, for a block of the same kind as its orange
   neighbours that still differs from them (a rule of a decision that reads the settings, among the rules the state
   answers). On the dark background a tint needs more strength. */
.code-scene__tone--blue { --mark: rgba(14, 165, 233, 0.12); --mark-strong: rgba(14, 165, 233, 0.26); --mark-edge: #0284c7; }
.code-scene__tone--orange { --mark: rgba(245, 158, 11, 0.14); --mark-strong: rgba(245, 158, 11, 0.3); --mark-edge: #d97706; }
.code-scene__tone--darkorange { --mark: rgba(234, 88, 12, 0.15); --mark-strong: rgba(234, 88, 12, 0.3); --mark-edge: #c2410c; }
.code-scene__tone--indigo { --mark: rgba(100, 108, 255, 0.14); --mark-strong: rgba(100, 108, 255, 0.3); --mark-edge: var(--vp-c-indigo-3); }
.code-scene__tone--green { --mark: rgba(16, 185, 129, 0.14); --mark-strong: rgba(16, 185, 129, 0.3); --mark-edge: var(--vp-c-green-3); }
.code-scene__tone--amber { --mark: rgba(234, 179, 8, 0.16); --mark-strong: rgba(234, 179, 8, 0.32); --mark-edge: var(--vp-c-yellow-3); }
.code-scene__tone--plum { --mark: rgba(219, 39, 119, 0.12); --mark-strong: rgba(219, 39, 119, 0.26); --mark-edge: #b0417c; }
.code-scene__tone--grey { --mark: rgba(142, 150, 170, 0.14); --mark-strong: rgba(142, 150, 170, 0.3); --mark-edge: var(--vp-c-text-3); }
.dark .code-scene__tone--blue { --mark: rgba(56, 189, 248, 0.16); --mark-strong: rgba(56, 189, 248, 0.32); --mark-edge: #38bdf8; }
.dark .code-scene__tone--orange { --mark: rgba(251, 191, 36, 0.16); --mark-strong: rgba(251, 191, 36, 0.32); --mark-edge: #fbbf24; }
.dark .code-scene__tone--darkorange { --mark: rgba(249, 115, 22, 0.2); --mark-strong: rgba(249, 115, 22, 0.36); --mark-edge: #fb923c; }
.dark .code-scene__tone--indigo { --mark: rgba(129, 140, 248, 0.2); --mark-strong: rgba(129, 140, 248, 0.36); }
.dark .code-scene__tone--green { --mark: rgba(52, 211, 153, 0.16); --mark-strong: rgba(52, 211, 153, 0.32); }
.dark .code-scene__tone--amber { --mark: rgba(250, 204, 21, 0.16); --mark-strong: rgba(250, 204, 21, 0.32); }
.dark .code-scene__tone--plum { --mark: rgba(236, 72, 153, 0.18); --mark-strong: rgba(236, 72, 153, 0.34); }
</style>
