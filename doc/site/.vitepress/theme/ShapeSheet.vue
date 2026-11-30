<script lang="ts">
export type EntityId = 'order' | 'lines' | 'payment' | 'delivery'
export type Sheet = {
  id: string
  title: string
  note: string
  // The command a document belongs to; shown when the figure names its parts.
  command?: string
  // The operation of the figure the sheet belongs to: a click on the sheet opens it.
  operation: number
  // The fields of the sheet, grouped by the entity they belong to.
  blocks: { of: EntityId; fields: string[] }[]
  // Columnar data over all orders: a view for analytics.
  columns?: { of: EntityId; head: string[]; body: string[][] }
}
</script>

<script setup lang="ts">
// A sheet of the `DataShapes` figure: a document that comes in or a view that goes out. Its fields stand in blocks,
// one per entity, each in the colour of its entity (the `--<entity>-soft` properties of the figure). The sheets of
// the current operation are `on`; the others step back.
defineProps<{ sheet: Sheet; on: boolean; named?: boolean }>()
defineEmits<{ pick: [] }>()
</script>

<template>
  <button type="button" class="sheet" :class="on ? 'sheet--on' : 'sheet--off'" @click="$emit('pick')">
    <span class="sheet__title">
      {{ sheet.title }}
      <code v-if="named && sheet.command">{{ sheet.command }}</code>
      <span class="sheet__note">{{ sheet.note }}</span>
    </span>
    <span
      v-for="block in sheet.blocks"
      :key="block.of"
      class="sheet__block"
      :style="{ background: `var(--${block.of}-soft)` }"
    >
      <span v-for="field in block.fields" :key="field">{{ field }}</span>
    </span>
    <span
      v-if="sheet.columns"
      class="sheet__columns"
      :style="{ gridTemplateColumns: `1fr repeat(${sheet.columns.head.length - 1}, auto)` }"
    >
      <span
        v-for="(name, i) in sheet.columns.head"
        :key="name"
        class="sheet__column"
        :class="{ 'sheet__number': i > 0 }"
        :style="{ background: `var(--${sheet.columns.of}-soft)` }"
      >
        {{ name }}
      </span>
      <template v-for="line in sheet.columns.body" :key="line[0]">
        <span v-for="(cell, i) in line" :key="i" class="sheet__cell" :class="{ 'sheet__number': i > 0 }">
          {{ cell }}
        </span>
      </template>
    </span>
  </button>
</template>

<style scoped>
/* A white sheet, as the document of a CRUD operation; here its fields belong to more than one entity. */
.sheet {
  display: flex;
  flex-direction: column;
  width: 100%;
  padding: 8px 10px 10px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 6px;
  text-align: left;
  line-height: 1.45;
  background: var(--vp-c-bg);
  cursor: pointer;
  transition:
    opacity 0.2s,
    box-shadow 0.2s;
}
.sheet:hover,
.sheet--on {
  box-shadow: 0 0 0 1.5px var(--vp-c-text-2);
}
.sheet--off {
  opacity: 0.35;
}
.sheet__title {
  font-size: 14px;
  font-weight: 600;
}
.sheet__title code {
  padding: 1px 5px;
  font-size: 11.5px;
  font-weight: 500;
  border-radius: 4px;
  background: var(--vp-c-default-soft);
}
.sheet__note {
  display: block;
  font-size: 12px;
  font-weight: 400;
  color: var(--vp-c-text-2);
}
.sheet__block {
  display: flex;
  flex-direction: column;
  margin-top: 6px;
  padding: 2px 8px;
  border-radius: 4px;
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  line-height: 1.65;
  color: var(--vp-c-text-1);
}
.sheet__columns {
  display: grid;
  gap: 2px;
  margin-top: 6px;
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  line-height: 1.65;
}
.sheet__column {
  padding: 2px 8px;
  border-radius: 3px;
  color: var(--vp-c-text-1);
}
.sheet__cell {
  padding: 0 8px;
  font-size: 12px;
  color: var(--vp-c-text-2);
}
.sheet__number {
  text-align: right;
}
</style>
