<script setup lang="ts">
// `AnnounceConcert`: the organiser opens a concert for booking. Anybody may: the example has no
// sign-in. The id of the concert is made here, from the artist and the date.
import { computed, nextTick, ref, useTemplateRef } from 'vue'
import { useBoxOffice } from '@/box-office'
import { concertIdOf } from '@/concert/concert'

const ARTISTS = [
  'Radiohead',
  'Muse',
  'Arctic Monkeys',
  'Foo Fighters',
  'Rammstein',
  'Queens of the Stone Age',
]
const CITIES = ['Tbilisi', 'Berlin', 'Prague', 'Oslo', 'Tokyo']

const office = useBoxOffice()
const shown = ref(false)
const busy = ref(false)
const artist = ref('')
const city = ref(CITIES[0] ?? '')
const date = ref('')
const first = useTemplateRef<HTMLInputElement>('first')

const concertId = computed(() => concertIdOf(artist.value, date.value))

/** The day `days` from today, as `YYYY-MM-DD`. */
function inDays(days: number): string {
  const day = new Date()
  day.setDate(day.getDate() + days)
  const two = (n: number) => String(n).padStart(2, '0')
  return `${day.getFullYear()}-${two(day.getMonth() + 1)}-${two(day.getDate())}`
}

async function show() {
  const announced = new Set(office.concerts.map((concert) => concert.artist))
  artist.value = ARTISTS.find((name) => !announced.has(name)) ?? ''
  date.value = inDays(90)
  shown.value = true
  await nextTick()
  first.value?.select()
}

async function submit() {
  busy.value = true
  try {
    if (await office.announceConcert(artist.value, city.value, date.value)) shown.value = false
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <button
    type="button"
    data-test="announce"
    class="min-w-44 shrink-0 cursor-pointer rounded-xl border border-dashed border-line px-4 py-3 text-sm text-ink-soft transition hover:border-concert hover:text-concert focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-concert"
    @click="show"
  >
    <span class="block text-xl leading-none">＋</span>
    Announce a concert
  </button>

  <div
    v-if="shown"
    class="fixed inset-0 z-10 flex items-center justify-center bg-black/40 p-4 backdrop-blur-xs"
    @click.self="shown = false"
    @keydown.esc="shown = false"
  >
    <form
      class="w-full max-w-sm animate-arrive space-y-4 rounded-2xl border border-line bg-surface p-6 shadow-2xl"
      role="dialog"
      aria-modal="true"
      aria-labelledby="announce-title"
      @submit.prevent="submit"
    >
      <h2 id="announce-title" class="text-lg font-semibold">Announce a concert</h2>
      <label class="block text-sm">
        <span class="mb-1 block text-ink-soft">Artist</span>
        <input
          ref="first"
          v-model="artist"
          name="artist"
          required
          maxlength="80"
          list="artists"
          class="w-full rounded-lg border border-line bg-bg px-3 py-2 outline-none focus:border-concert"
        />
        <datalist id="artists">
          <option v-for="name in ARTISTS" :key="name" :value="name" />
        </datalist>
      </label>
      <div class="grid grid-cols-2 gap-3">
        <label class="block text-sm">
          <span class="mb-1 block text-ink-soft">City</span>
          <input
            v-model="city"
            name="city"
            required
            maxlength="80"
            list="cities"
            class="w-full rounded-lg border border-line bg-bg px-3 py-2 outline-none focus:border-concert"
          />
          <datalist id="cities">
            <option v-for="name in CITIES" :key="name" :value="name" />
          </datalist>
        </label>
        <label class="block text-sm">
          <span class="mb-1 block text-ink-soft">Date</span>
          <input
            v-model="date"
            name="date"
            type="date"
            required
            class="w-full rounded-lg border border-line bg-bg px-3 py-2 outline-none focus:border-concert"
          />
        </label>
      </div>
      <p class="text-xs text-ink-soft">
        Five rows of eight seats. The concert gets the id
        <code class="font-mono text-ink">{{ concertId }}</code>
      </p>
      <div class="flex justify-end gap-2">
        <button
          type="button"
          class="cursor-pointer rounded-lg border border-line px-4 py-2 text-sm hover:border-ink-faint"
          @click="shown = false"
        >
          Not now
        </button>
        <button
          type="submit"
          :disabled="busy"
          class="cursor-pointer rounded-lg bg-concert px-4 py-2 text-sm font-semibold text-surface transition hover:opacity-90 disabled:cursor-wait disabled:opacity-60"
        >
          {{ busy ? 'Announcing…' : 'Announce' }}
        </button>
      </div>
    </form>
  </div>
</template>
