<script setup lang="ts">
// The hall of the concert on the screen. A click on a seat is a command: `BookSeat` for a seat that
// is free or somebody else's (the screen does not refuse it: the aggregate does), `CancelBooking`,
// once confirmed, for the visitor's own.
import { computed, ref, watch } from 'vue'
import { seatKey, useBoxOffice } from '@/box-office'
import { formatDate, paidCents, revenueCents, seatState } from '@/concert/concert'
import SeatButton from '@/concert/SeatButton.vue'
import { formatCents } from '@/shared/money'
import { HALL } from '@/shared/venue'

const office = useBoxOffice()
/** The visitor's own seat they clicked: the one to give back, once confirmed. */
const chosen = ref<string | null>(null)

const refund = computed(() => {
  const entry = chosen.value ? office.hall?.view.seats[chosen.value] : undefined
  return entry ? paidCents(entry) : 0
})

watch([() => office.fan.id, () => office.concertId], () => (chosen.value = null))

function click(seat: string) {
  if (seatState(office.hall, seat, office.fan.id) === 'mine') {
    chosen.value = chosen.value === seat ? null : seat
    return
  }
  chosen.value = null
  void office.bookSeat(seat)
}

function giveBack() {
  const seat = chosen.value
  chosen.value = null
  if (seat && office.concertId) void office.cancelBooking(office.concertId, seat)
}
</script>

<template>
  <section class="rounded-2xl border border-line bg-surface p-4 sm:p-6" aria-label="Hall">
    <p v-if="!office.concertId" class="py-16 text-center text-ink-soft">
      {{ office.loaded ? 'No concert is announced yet. Announce the first one.' : 'Opening the box office…' }}
    </p>
    <template v-else>
      <header class="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <div>
          <h2 class="text-xl font-semibold">{{ office.hall?.view.artist ?? office.concertId }}</h2>
          <p class="text-sm text-ink-soft">
            <template v-if="office.hall">{{ formatDate(office.hall.view.date) }} · </template>
            <code class="font-mono text-xs">{{ office.concertId }}</code>
          </p>
        </div>
        <p v-if="office.hall" class="text-sm text-ink-soft" data-test="totals">
          <span class="font-semibold text-ink">{{ office.hall.view.sold }}</span> of
          {{ office.hall.view.capacity }} sold ·
          <span class="font-semibold text-ink">{{ formatCents(revenueCents(office.hall)) }}</span>
        </p>
        <p v-else class="text-sm text-ink-soft">The hall is being written…</p>
      </header>

      <!-- A screen narrower than the hall scrolls it sideways. -->
      <div class="mt-6 overflow-x-auto pt-1 pb-2">
        <div class="mx-auto w-fit" :class="{ 'opacity-50': !office.hall }">
          <div
            class="mx-auto mb-6 h-7 w-4/5 rounded-b-[2rem] border border-t-0 border-concert/40 bg-concert-soft text-center text-[11px] leading-7 font-semibold tracking-[0.35em] text-concert uppercase"
          >
            Stage
          </div>
          <div class="flex flex-col gap-1 sm:gap-1.5">
            <div v-for="row in HALL" :key="row.row" class="flex items-center gap-1 sm:gap-1.5">
              <span class="w-4 font-mono text-sm text-ink-soft sm:w-5">{{ row.row }}</span>
              <SeatButton
                v-for="seat in row.seats"
                :key="seat.id"
                :seat="seat"
                :state="seatState(office.hall, seat.id, office.fan.id)"
                :holder="office.hall?.view.seats[seat.id]?.fan_id"
                :paid-cents="
                  office.hall?.view.seats[seat.id] ? paidCents(office.hall.view.seats[seat.id]!) : undefined
                "
                :pending="office.isPending(office.concertId, seat.id)"
                :refused="office.refused === seatKey(office.concertId, seat.id)"
                :chosen="chosen === seat.id"
                @click="click(seat.id)"
              />
              <span class="w-13 text-right font-mono text-[10px] text-ink-soft sm:w-16 sm:text-xs">
                {{ formatCents(row.priceCents) }}
              </span>
            </div>
          </div>
        </div>
      </div>

      <div
        v-if="chosen"
        class="mt-5 flex animate-arrive flex-wrap items-center justify-between gap-3 rounded-xl border border-booking/40 bg-booking-soft px-4 py-3 text-sm"
        data-test="give-back"
      >
        <span>
          Give seat <span class="font-mono font-semibold">{{ chosen }}</span> back? The refund is
          <span class="font-semibold">{{ formatCents(refund) }}</span>.
        </span>
        <span class="flex gap-2">
          <button
            type="button"
            class="cursor-pointer rounded-lg border border-line bg-surface px-3 py-1.5 hover:border-ink-faint"
            @click="chosen = null"
          >
            Keep it
          </button>
          <button
            type="button"
            class="cursor-pointer rounded-lg bg-danger px-3 py-1.5 font-semibold text-surface hover:opacity-90"
            data-test="confirm-give-back"
            @click="giveBack"
          >
            Cancel the booking
          </button>
        </span>
      </div>

      <footer class="mt-5 flex flex-wrap items-center gap-x-5 gap-y-1 text-xs text-ink-soft">
        <span class="flex items-center gap-1.5">
          <span class="size-3 rounded border border-line bg-surface" /> free: click to book
        </span>
        <span class="flex items-center gap-1.5">
          <span class="size-3 rounded border border-booking bg-booking-soft" /> yours: click to give back
        </span>
        <span class="flex items-center gap-1.5">
          <span class="size-3 rounded bg-fan-soft" /> taken: ask anyway, the box office answers
        </span>
      </footer>
    </template>
  </section>
</template>
