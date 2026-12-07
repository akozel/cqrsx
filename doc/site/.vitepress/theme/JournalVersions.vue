<script setup lang="ts">
// The journal of one concert after the release: the events release 1 wrote, in grey, stay version 1 and are read as
// version 2; release 2 writes version 2, in the colour of an event. The rows are those of the example's history (db/)
// and of its walk-through (README). A figure without slides.
type Row = { number: string; format: string; payload: string }
const GROUPS: { kind: 'old' | 'new'; title: string; note: string; rows: Row[] }[] = [
  {
    kind: 'old',
    title: 'Existing events · version 1',
    note: 'stay in the journal as written; converted to version 2 each time they are read',
    rows: [
      { number: '#2', format: 'SeatBooked · 1', payload: '{"seat":"E5",…,"price":50}' },
      { number: '#10', format: 'SeatBooked · 1', payload: '{"seat":"A1",…,"price":120}' },
      { number: '#11', format: 'SeatBooked · 1', payload: '{"seat":"A2",…,"price":120}' },
    ],
  },
  {
    kind: 'new',
    title: 'New events · version 2',
    note: 'the format the journal is written in from now on',
    rows: [{ number: '#12', format: 'SeatBooked · 2', payload: '{"seat":"D1",…,"price_cents":5090}' }],
  },
]
</script>

<template>
  <figure class="journal">
    <span class="journal__label">The journal of <code>metallica</code></span>
    <div v-for="group in GROUPS" :key="group.kind" class="journal__group" :class="`journal__group--${group.kind}`">
      <span class="journal__title">{{ group.title }}<span class="journal__note">{{ group.note }}</span></span>
      <div v-for="row in group.rows" :key="row.number" class="journal__row">
        <span class="journal__number">{{ row.number }}</span>
        <span class="journal__format">{{ row.format }}</span>
        <span class="journal__payload">{{ row.payload }}</span>
      </div>
    </div>
  </figure>
</template>

<style scoped>
.journal {
  container-type: inline-size;
  display: block;
  margin: 24px 0;
  padding: 8px 12px 10px;
  border: 1.5px solid var(--vp-c-divider);
  border-radius: 6px;
  background: var(--vp-c-bg-soft);
  --event: #16a34a;
}
.journal__label {
  display: block;
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.journal__label code {
  text-transform: none;
}
.journal__group {
  margin-top: 10px;
  padding: 6px 8px 8px;
  border-radius: 5px;
}
.journal__group--old {
  background: color-mix(in srgb, var(--vp-c-text-3) 14%, var(--vp-c-bg));
}
.journal__group--new {
  background: color-mix(in srgb, var(--event) 14%, var(--vp-c-bg));
  box-shadow: inset 3px 0 0 var(--event);
}
.journal__title {
  display: block;
  font-size: 13px;
  font-weight: 600;
  color: var(--vp-c-text-1);
}
.journal__note {
  margin-left: 8px;
  font-weight: 400;
  color: var(--vp-c-text-2);
}
.journal__group--old .journal__row {
  color: var(--vp-c-text-2);
}
.journal__row {
  display: grid;
  grid-template-columns: 3em 9em 1fr;
  gap: 8px;
  margin-top: 3px;
  font-family: var(--vp-font-family-mono);
  font-size: 12.5px;
  line-height: 1.6;
  color: var(--vp-c-text-1);
}
.journal__payload {
  overflow-wrap: anywhere;
}
/* A phone: the note goes under its title, the payload under the number and the format. */
@container (max-width: 520px) {
  .journal__note {
    display: block;
    margin-left: 0;
  }
  .journal__row {
    grid-template-columns: 3em 1fr;
  }
  .journal__payload {
    grid-column: 1 / -1;
    padding-left: calc(3em + 8px);
  }
}
</style>
