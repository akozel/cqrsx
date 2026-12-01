<script setup lang="ts">
// The bar over a scene of slides: a button per slide, one of them pressed. The operations of CRUD, the actions of a
// business and the three patterns stand in the same bar; the owner of the bar decides what a slide shows.
withDefaults(defineProps<{ operations: string[]; modelValue: number; label?: string }>(), { label: 'Operation' })
const emit = defineEmits<{ 'update:modelValue': [index: number] }>()
</script>

<template>
  <div
    class="operation-bar"
    role="group"
    :aria-label="label"
    :style="{ gridTemplateColumns: `repeat(${operations.length}, 1fr)` }"
  >
    <button
      v-for="(operation, i) in operations"
      :key="operation"
      type="button"
      :aria-pressed="i === modelValue"
      @click="emit('update:modelValue', i)"
    >
      {{ operation }}
    </button>
  </div>
</template>

<style scoped>
.operation-bar {
  display: grid;
  gap: 6px;
}
.operation-bar button {
  padding: 6px 4px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 6px;
  font-size: 13px;
  font-weight: 600;
  line-height: 1.3;
  letter-spacing: 0.06em;
  color: var(--vp-c-text-2);
  background: var(--vp-c-bg-soft);
  transition:
    color 0.2s,
    border-color 0.2s;
}
.operation-bar button:hover {
  border-color: var(--vp-c-text-3);
}
.operation-bar button[aria-pressed='true'] {
  border-color: var(--vp-c-brand-1);
  color: var(--vp-c-brand-1);
  background: var(--vp-c-bg);
}
/* A phone: five actions in one row, a long one on two lines. */
@media (max-width: 480px) {
  .operation-bar button {
    padding: 6px 2px;
    font-size: 11.5px;
    letter-spacing: 0.03em;
  }
}
</style>
