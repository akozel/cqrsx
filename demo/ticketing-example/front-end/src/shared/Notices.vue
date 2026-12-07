<script setup lang="ts">
// What became of the last commands: applied, refused by a rule (in the words of the box office), or
// not answered.
import { useBoxOffice } from '@/box-office'

const office = useBoxOffice()
const MARK = { done: '✓', refused: '✋', failed: '⚠' }
</script>

<template>
  <div
    class="pointer-events-none fixed inset-x-0 bottom-5 z-20 flex flex-col items-center gap-2 px-4"
    aria-live="polite"
  >
    <button
      v-for="notice in office.notices"
      :key="notice.id"
      type="button"
      class="pointer-events-auto flex max-w-md animate-arrive cursor-pointer items-center gap-2 rounded-xl border px-4 py-2.5 text-left text-sm shadow-lg"
      :class="
        notice.kind === 'done' ? 'border-booking/50 bg-booking-soft' : 'border-danger/50 bg-danger-soft'
      "
      :data-notice="notice.kind"
      title="Dismiss"
      @click="office.dismiss(notice.id)"
    >
      <span aria-hidden="true">{{ MARK[notice.kind] }}</span>
      <span>{{ notice.text }}</span>
    </button>
  </div>
</template>
