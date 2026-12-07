<script setup lang="ts">
// Who the visitor is: Fox or Panda. There is no sign-in: a click, and the next command is theirs.
import { computed } from 'vue'
import { useBoxOffice } from '@/box-office'
import { ACTORS } from '@/fan/fans'

const office = useBoxOffice()

/** The seats each fan holds in the hall on the screen. */
const seatsOf = computed(() => {
  const counts: Record<string, number> = {}
  for (const entry of Object.values(office.hall?.view.seats ?? {})) {
    counts[entry.fan_id] = (counts[entry.fan_id] ?? 0) + 1
  }
  return counts
})
</script>

<template>
  <div class="flex items-center gap-2" role="radiogroup" aria-label="You are">
    <span class="mr-1 text-sm text-ink-soft">You are</span>
    <button
      v-for="actor in ACTORS"
      :key="actor.id"
      type="button"
      role="radio"
      :aria-checked="office.fan.id === actor.id"
      :data-fan="actor.id"
      class="flex cursor-pointer items-center gap-2 rounded-xl border px-3 py-1.5 text-left transition focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-concert"
      :class="
        office.fan.id === actor.id
          ? 'border-booking bg-booking-soft shadow-sm'
          : 'border-line bg-surface opacity-70 hover:border-booking/60 hover:opacity-100'
      "
      @click="office.become(actor)"
    >
      <span class="text-2xl leading-none">{{ actor.avatar }}</span>
      <span>
        <span class="block text-sm leading-tight font-semibold">{{ actor.name }}</span>
        <span class="block text-xs leading-tight text-ink-soft">
          {{ seatsOf[actor.id] ?? 0 }} {{ seatsOf[actor.id] === 1 ? 'seat' : 'seats' }} here
        </span>
      </span>
    </button>
  </div>
</template>
