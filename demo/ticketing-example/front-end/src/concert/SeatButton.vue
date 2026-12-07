<script setup lang="ts">
// One seat of the hall: free with its number, or taken with the face of its fan.
import { computed } from 'vue'
import type { SeatState } from '@/concert/concert'
import { fanOf } from '@/fan/fans'
import { formatCents } from '@/shared/money'
import type { Seat } from '@/shared/venue'

const props = defineProps<{
  seat: Seat
  state: SeatState
  /** The fan who holds the seat. */
  holder?: string
  /** What the holder paid, in cents. */
  paidCents?: number
  /** A command about this seat is on its way or not yet in the hall. */
  pending: boolean
  /** A rule has just refused a command about this seat. */
  refused: boolean
  /** The visitor is asked whether to give this seat back. */
  chosen: boolean
}>()
defineEmits<{ click: [] }>()

const fan = computed(() => (props.holder ? fanOf(props.holder) : null))
const label = computed(() => {
  if (props.state === 'free') return `Seat ${props.seat.id}, free, ${formatCents(props.seat.priceCents)}`
  const paid = formatCents(props.paidCents ?? props.seat.priceCents)
  const whose = props.state === 'mine' ? 'yours' : `taken by ${fan.value?.name}`
  return `Seat ${props.seat.id}, ${whose}, ${paid}`
})
</script>

<template>
  <button
    type="button"
    class="flex size-7 cursor-pointer items-center justify-center rounded-lg border transition hover:-translate-y-0.5 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-concert sm:size-10"
    :class="{
      'border-line bg-surface text-ink-faint hover:border-booking hover:text-booking': state === 'free',
      'border-booking bg-booking-soft': state === 'mine',
      'border-transparent bg-fan-soft': state === 'taken',
      'ring-2 ring-booking ring-offset-2 ring-offset-surface': chosen,
      'animate-waiting': pending,
      'animate-refused border-danger!': refused && !pending,
    }"
    :data-seat="seat.id"
    :data-state="state"
    :aria-label="label"
    :aria-busy="pending"
    :title="label"
    @click="$emit('click')"
  >
    <span v-if="fan" class="text-sm leading-none sm:text-xl">{{ fan.avatar }}</span>
    <span v-else class="font-mono text-[11px]">{{ seat.number }}</span>
  </button>
</template>
