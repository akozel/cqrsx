<script setup lang="ts">
import { onMounted, onUnmounted, watch } from 'vue'
import { rememberFan, useBoxOffice } from '@/box-office'
import ConcertTabs from '@/concert/ConcertTabs.vue'
import SeatMap from '@/concert/SeatMap.vue'
import FanSwitch from '@/fan/FanSwitch.vue'
import FanWallet from '@/fan/FanWallet.vue'
import Notices from '@/shared/Notices.vue'

/** How often the screen is read again: what another visitor did (a second tab, a curl request) shows up by itself. */
const POLL_MS = 2_500

const office = useBoxOffice()
let poll: ReturnType<typeof setInterval> | undefined

/** The concert of the link: `#metallica`. */
function openLinked() {
  const id = decodeURIComponent(location.hash.slice(1))
  if (id && id !== office.concertId) office.open(id)
}

watch(() => office.fan.id, rememberFan)
watch(
  () => office.concertId,
  (id) => history.replaceState(null, '', id ? `#${encodeURIComponent(id)}` : location.pathname),
)

onMounted(() => {
  void office.refresh()
  poll = setInterval(() => {
    if (!document.hidden) void office.refresh()
  }, POLL_MS)
  addEventListener('hashchange', openLinked)
})
onUnmounted(() => {
  clearInterval(poll)
  removeEventListener('hashchange', openLinked)
})
</script>

<template>
  <div class="mx-auto flex min-h-screen max-w-5xl flex-col gap-5 px-3 py-6 sm:px-6">
    <header class="flex flex-wrap items-center justify-between gap-4">
      <div>
        <h1 class="text-2xl font-bold tracking-tight">🎟 Box office</h1>
        <p class="text-sm text-ink-soft">
          A small concert hall on cqrsx: announce a concert, book a seat, give it back.
        </p>
      </div>
      <FanSwitch />
    </header>

    <p
      v-if="!office.online"
      role="alert"
      class="rounded-xl border border-danger/40 bg-danger-soft px-4 py-3 text-sm"
    >
      The box office does not answer. Start it in <code class="font-mono">demo/ticketing-example</code>:
      <code class="font-mono">podman compose up -d</code>, then <code class="font-mono">cargo run</code>.
    </p>

    <ConcertTabs />

    <main class="grid grid-cols-1 items-start gap-5 lg:grid-cols-[minmax(0,1fr)_20rem]">
      <SeatMap />
      <FanWallet />
    </main>

    <Notices />
  </div>
</template>
