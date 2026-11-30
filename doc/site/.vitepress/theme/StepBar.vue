<script setup lang="ts">
// The bar under a scene: the steps of a walkthrough and the note of the current one. Step 0 is the whole scene,
// step k its k-th step; the owner of the bar decides what a step shows.
defineProps<{ count: number; modelValue: number }>()
const emit = defineEmits<{ 'update:modelValue': [step: number] }>()
</script>

<template>
  <div class="step-bar">
    <div class="step-bar__controls">
      <button
        type="button"
        aria-label="Previous step"
        :disabled="modelValue === 0"
        @click="emit('update:modelValue', modelValue - 1)"
      >
        ‹
      </button>
      <input
        type="range"
        min="0"
        :max="count"
        :value="modelValue"
        aria-label="Step"
        @input="emit('update:modelValue', Number(($event.target as HTMLInputElement).value))"
      />
      <button
        type="button"
        aria-label="Next step"
        :disabled="modelValue === count"
        @click="emit('update:modelValue', modelValue + 1)"
      >
        ›
      </button>
      <span class="step-bar__count">{{ modelValue ? `Step ${modelValue} of ${count}` : `${count} ${count === 1 ? 'step' : 'steps'}` }}</span>
    </div>
    <p class="step-bar__note"><slot /></p>
  </div>
</template>

<style scoped>
.step-bar__controls {
  display: flex;
  align-items: center;
  gap: 10px;
}
.step-bar__controls button {
  width: 32px;
  height: 32px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 6px;
  font-size: 20px;
  line-height: 1;
  color: var(--vp-c-text-1);
  background: var(--vp-c-bg-soft);
}
.step-bar__controls button:hover:not(:disabled) {
  border-color: var(--vp-c-brand-1);
}
.step-bar__controls button:disabled {
  opacity: 0.4;
  cursor: default;
}
.step-bar__controls input[type='range'] {
  flex: 1;
  min-width: 0;
  accent-color: var(--vp-c-brand-1);
}
.step-bar__count {
  min-width: 96px;
  font-size: 14px;
  color: var(--vp-c-text-2);
  font-variant-numeric: tabular-nums;
  text-align: right;
}
.step-bar__note {
  min-height: 3.2em;
  margin: 8px 0 0;
  font-size: 15px;
  line-height: 1.6;
  color: var(--vp-c-text-1);
}
</style>
