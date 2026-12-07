<script setup lang="ts">
// The announced concerts, one card each, and the way to announce one more.
import { useBoxOffice } from '@/box-office'
import AnnounceConcert from '@/concert/AnnounceConcert.vue'
import { formatDate } from '@/concert/concert'

const office = useBoxOffice()
</script>

<template>
  <nav class="flex items-stretch gap-3 overflow-x-auto pb-1" aria-label="Concerts">
    <button
      v-for="concert in office.concerts"
      :key="concert.concert_id"
      type="button"
      :aria-current="office.concertId === concert.concert_id"
      :data-concert="concert.concert_id"
      class="min-w-44 shrink-0 cursor-pointer rounded-xl border px-4 py-3 text-left transition focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-concert"
      :class="
        office.concertId === concert.concert_id
          ? 'border-concert bg-concert-soft shadow-sm'
          : 'border-line bg-surface hover:border-concert/60'
      "
      @click="office.open(concert.concert_id)"
    >
      <span class="block truncate font-semibold">{{ concert.artist }}</span>
      <span class="block text-xs text-ink-soft">{{ formatDate(concert.date) }}</span>
      <span class="mt-2 block h-1 overflow-hidden rounded-full bg-line">
        <span
          class="block h-full rounded-full bg-concert transition-[width]"
          :style="{ width: `${concert.capacity ? (100 * concert.sold) / concert.capacity : 0}%` }"
        />
      </span>
      <span class="mt-1 block text-xs text-ink-soft">{{ concert.sold }} of {{ concert.capacity }} sold</span>
    </button>
    <AnnounceConcert />
  </nav>
</template>
