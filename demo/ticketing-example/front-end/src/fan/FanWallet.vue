<script setup lang="ts">
// The wallet of the visitor: the tickets across every concert and what the active ones cost. It
// follows the hall a moment later: a task records the ticket in the fan's ledger after the booking.
import { computed } from 'vue'
import { useBoxOffice } from '@/box-office'
import { spentCents, ticketsOf } from '@/fan/wallet'
import { formatCents } from '@/shared/money'

const office = useBoxOffice()

const tickets = computed(() => ticketsOf(office.wallet))
const active = computed(() => office.wallet?.view.active ?? 0)

function artistOf(concertId: string): string {
  return office.concerts.find((concert) => concert.concert_id === concertId)?.artist ?? concertId
}
</script>

<template>
  <aside class="rounded-2xl border border-line bg-surface p-5" aria-label="Wallet">
    <header class="flex items-center gap-3">
      <span
        class="flex size-12 items-center justify-center rounded-full bg-booking-soft text-3xl leading-none"
      >
        {{ office.fan.avatar }}
      </span>
      <div>
        <h2 class="font-semibold">{{ office.fan.name }}'s wallet</h2>
        <p class="text-sm text-ink-soft" data-test="wallet-totals">
          {{ active }} {{ active === 1 ? 'ticket' : 'tickets' }} ·
          {{ formatCents(spentCents(office.wallet)) }}
        </p>
      </div>
    </header>

    <p v-if="tickets.length === 0" class="mt-5 text-sm text-ink-soft">
      No tickets yet. Pick a seat in the hall.
    </p>
    <ul v-else class="mt-4 max-h-96 divide-y divide-line overflow-y-auto">
      <li
        v-for="ticket in tickets"
        :key="ticket.bookingId"
        class="flex items-center justify-between gap-3 py-2.5"
        :class="{ 'opacity-50': !ticket.active }"
        :data-ticket="`${ticket.concertId}:${ticket.seat}`"
        :data-active="ticket.active"
      >
        <button
          type="button"
          class="min-w-0 cursor-pointer text-left hover:text-concert"
          :title="`Open ${artistOf(ticket.concertId)}`"
          @click="office.open(ticket.concertId)"
        >
          <span class="block truncate text-sm font-medium" :class="{ 'line-through': !ticket.active }">
            {{ artistOf(ticket.concertId) }}
          </span>
          <span class="block text-xs text-ink-soft">
            Seat <span class="font-mono">{{ ticket.seat }}</span> · {{ formatCents(ticket.priceCents) }}
          </span>
        </button>
        <button
          v-if="ticket.active"
          type="button"
          :disabled="office.isPending(ticket.concertId, ticket.seat)"
          class="shrink-0 cursor-pointer rounded-lg border border-line px-2.5 py-1 text-xs transition hover:border-danger hover:text-danger disabled:cursor-wait disabled:opacity-50"
          @click="office.cancelBooking(ticket.concertId, ticket.seat)"
        >
          Give back
        </button>
        <span v-else class="shrink-0 text-xs text-ink-soft">refunded</span>
      </li>
    </ul>

    <p class="mt-4 border-t border-line pt-3 text-xs text-ink-faint">
      The wallet follows the hall a moment later: a task records each ticket after its booking.
    </p>
  </aside>
</template>
