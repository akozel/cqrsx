<script setup lang="ts">
// The figure of an `advanced` page: one "what if…" played out step by step. The participants stand in lanes across the
// top, the steps go down in the order they happen: a message is an arrow from one lane to another, an action is a box
// on its lane. A case is a button over the figure; the lanes stay where they are from case to case, only the steps
// change. What a step means is told in place: the line under the figure gives the outcome of the case, and, while the
// pointer rests on a step (a tap on a phone), what that step does; the step deepens as the hint. Nothing is a link.
import { computed, ref, watch } from 'vue'
import OperationBar from './OperationBar.vue'
import { PARTS } from './parts'
import { KINDS, SCENES, type Step } from './what-if'

const props = defineProps<{ scene: keyof typeof SCENES }>()
const scene = computed(() => SCENES[props.scene])
const chosen = ref(0)
const current = computed(() => scene.value.cases[chosen.value])

// The step under the pointer, and the step tapped last; -1 for none.
const hovered = ref(-1)
const tapped = ref(-1)
watch(chosen, () => {
  hovered.value = -1
  tapped.value = -1
})
const toldIndex = computed(() => (hovered.value >= 0 ? hovered.value : tapped.value))
const told = computed(() => (toldIndex.value >= 0 ? current.value.steps[toldIndex.value] : undefined))
const tap = (i: number) => (tapped.value = tapped.value === i ? -1 : i)

const laneTone = (part?: keyof typeof PARTS) => (part ? PARTS[part].tone : 'var(--vp-c-text-2)')
const isArrow = (step: Step): step is Extract<Step, { from: number }> => 'from' in step
// The grid has a narrow column for the number of the step, then a column per lane.
const placeOf = (step: Step) => {
  if (!isArrow(step)) return { gridColumn: `${step.at + 2}` }
  const first = Math.min(step.from, step.to)
  const last = Math.max(step.from, step.to)
  return { gridColumn: `${first + 2} / ${last + 3}`, '--span': last - first + 1 }
}
</script>

<template>
  <figure class="what-if" :style="{ '--lanes': scene.lanes.length }">
    <OperationBar
      v-if="scene.cases.length > 1"
      v-model="chosen"
      class="what-if__cases"
      :operations="scene.cases.map((each) => each.name)"
      label="Case"
    />
    <div class="what-if__board">
      <div
        v-for="(lane, i) in scene.lanes"
        :key="`line-${lane.name}`"
        class="what-if__lifeline"
        :style="{ '--lane': i, '--tone': laneTone(lane.part) }"
      />
      <div class="what-if__row what-if__heads">
        <div
          v-for="(lane, i) in scene.lanes"
          :key="lane.name"
          class="what-if__head"
          :style="{ gridColumn: `${i + 2}`, '--tone': laneTone(lane.part) }"
        >
          {{ lane.name }}
        </div>
      </div>
      <ol class="what-if__steps">
        <li
          v-for="(step, i) in current.steps"
          :key="`${chosen}-${i}`"
          class="what-if__row what-if__step"
          :class="{ 'what-if__step--told': toldIndex === i }"
          :style="{ '--tone': KINDS[step.kind].tone }"
          @mouseenter="hovered = i"
          @mouseleave="hovered = -1"
          @click="tap(i)"
        >
          <span class="what-if__number">{{ i + 1 }}</span>
          <div
            v-if="isArrow(step)"
            class="what-if__arrow"
            :class="{
              'what-if__arrow--back': step.to < step.from,
              'what-if__arrow--broken': KINDS[step.kind].broken,
            }"
            :style="placeOf(step)"
          >
            <span class="what-if__label">{{ step.label }}</span>
            <span class="what-if__line" />
          </div>
          <div
            v-else
            class="what-if__action"
            :class="{ 'what-if__action--wait': KINDS[step.kind].dashed }"
            :style="placeOf(step)"
          >
            {{ step.label }}
          </div>
        </li>
      </ol>
    </div>
    <figcaption class="what-if__told" :style="{ '--tone': told ? KINDS[told.kind].tone : 'var(--vp-c-text-3)' }">
      <!-- The notes are the figure's own text, written in what-if.ts. -->
      <span v-if="told" v-html="`<strong>${toldIndex + 1}.</strong> ${told.note}`" />
      <template v-else>
        <span v-html="current.outcome" />
        <span class="what-if__hint">Point at a step, or tap it, to read what happens there.</span>
      </template>
    </figcaption>
  </figure>
</template>

<style scoped>
.what-if {
  --number: 26px;
  margin: 20px 0 24px;
}
.what-if__cases {
  margin-bottom: 14px;
}
.what-if__board {
  position: relative;
  padding-bottom: 8px;
}
.what-if__row {
  display: grid;
  grid-template-columns: var(--number) repeat(var(--lanes), minmax(0, 1fr));
  align-items: end;
}
/* The lane of a participant: a thin line down the whole board, under its name. */
.what-if__lifeline {
  position: absolute;
  top: 18px;
  bottom: 0;
  left: calc(var(--number) + (100% - var(--number)) * (var(--lane) + 0.5) / var(--lanes));
  border-left: 1.5px dashed color-mix(in srgb, var(--tone) 45%, transparent);
}
.what-if__head {
  position: relative;
  justify-self: center;
  max-width: calc(100% - 6px);
  margin-bottom: 6px;
  padding: 5px 10px;
  border: 2px solid var(--tone);
  border-radius: 999px;
  background: linear-gradient(color-mix(in srgb, var(--tone) 14%, transparent), color-mix(in srgb, var(--tone) 14%, transparent)),
    var(--vp-c-bg);
  font-size: 13.5px;
  font-weight: 600;
  line-height: 1.25;
  text-align: center;
  color: var(--vp-c-text-1);
}
.vp-doc .what-if__steps {
  margin: 0;
  padding: 0;
  list-style: none;
}
.vp-doc .what-if__step {
  position: relative;
  margin: 0;
  padding: 3px 0;
  border-radius: 6px;
  cursor: pointer;
  transition: background-color 0.15s;
}
.what-if__step--told {
  background: color-mix(in srgb, var(--tone) 12%, transparent);
}
.what-if__number {
  align-self: center;
  font-size: 12px;
  font-weight: 600;
  text-align: center;
  color: var(--vp-c-text-3);
}
.what-if__step--told .what-if__number {
  color: var(--tone);
}
/* A message: its words above a line from the middle of one lane to the middle of another. */
.what-if__arrow {
  position: relative;
  display: flex;
  justify-content: center;
  padding: 0 calc(50% / var(--span)) 12px;
}
.what-if__label {
  position: relative;
  padding: 0 4px;
  font-size: 12.5px;
  line-height: 1.3;
  text-align: center;
  color: var(--vp-c-text-1);
  background: var(--vp-c-bg);
  border-radius: 4px;
}
.what-if__step--told .what-if__label {
  background: none;
}
.what-if__line {
  position: absolute;
  bottom: 5px;
  left: calc(50% / var(--span));
  right: calc(50% / var(--span));
  border-top: 2px solid var(--tone);
}
.what-if__line::after {
  content: '';
  position: absolute;
  top: -6px;
  right: -1px;
  border: 5px solid transparent;
  border-left: 8px solid var(--tone);
  border-right: 0;
}
.what-if__arrow--back .what-if__line::after {
  right: auto;
  left: -1px;
  border-left: 0;
  border-right: 8px solid var(--tone);
}
/* A message that does not arrive: a dashed line that ends in a cross. */
.what-if__arrow--broken .what-if__line {
  border-top-style: dashed;
}
.what-if__arrow--broken .what-if__line::after {
  content: '✕';
  top: -10px;
  right: -6px;
  border: 0;
  font-size: 13px;
  font-weight: 700;
  line-height: 1;
  color: var(--tone);
}
.what-if__arrow--back.what-if__arrow--broken .what-if__line::after {
  left: -6px;
  right: auto;
}
/* An action: a box on the lane of the participant that does it. */
.what-if__action {
  position: relative;
  justify-self: center;
  max-width: calc(100% - 6px);
  margin: 2px 0;
  padding: 3px 8px;
  border: 1.5px solid var(--tone);
  border-radius: 6px;
  background: linear-gradient(color-mix(in srgb, var(--tone) 14%, transparent), color-mix(in srgb, var(--tone) 14%, transparent)),
    var(--vp-c-bg);
  font-size: 12.5px;
  line-height: 1.3;
  text-align: center;
  color: var(--vp-c-text-1);
}
.what-if__action--wait {
  border-style: dashed;
  background: var(--vp-c-bg);
  color: var(--vp-c-text-2);
}
/* The outcome of the case, or what the told step does. Three lines are kept, so that the page does not jump. */
.what-if__told {
  min-height: 4.8em;
  margin-top: 10px;
  padding: 2px 0 2px 12px;
  border-left: 3px solid var(--tone);
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-2);
}
.what-if__told :deep(strong) {
  color: var(--vp-c-text-1);
}
.what-if__hint {
  display: block;
  color: var(--vp-c-text-3);
}
@media (max-width: 480px) {
  .what-if {
    --number: 18px;
  }
  .what-if__head {
    padding: 4px 6px;
    font-size: 12px;
  }
  .what-if__label,
  .what-if__action {
    font-size: 11.5px;
  }
  .what-if__action {
    padding: 3px 4px;
  }
}
</style>
