<script setup lang="ts">
// The four operations of CRUD on one entity, a slide each. From slide to slide only the label of the arrow and the
// set of fields change: the fields stand in one green block, the colour of the one entity they belong to, and so
// does its table in the database. The table it refers to stays grey: no operation touches it.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'

type Slide = {
  operation: string
  fields: string[]
  // The fields come back from the database instead of going to it.
  back?: boolean
  says: string
  sql: string
}

const slides: Slide[] = [
  {
    operation: 'CREATE',
    fields: ['name', 'groupId', 'year'],
    says: 'A new student becomes one row of one table.',
    sql: 'INSERT INTO student (name, groupId, year) VALUES (…)',
  },
  {
    operation: 'READ',
    fields: ['id', 'name', 'groupId', 'year'],
    back: true,
    says: 'The same fields come back, from the same table.',
    sql: 'SELECT id, name, groupId, year FROM student WHERE id = …',
  },
  {
    operation: 'UPDATE',
    fields: ['id', 'year'],
    says: 'A changed field goes to the same row.',
    sql: 'UPDATE student SET year = … WHERE id = …',
  },
  {
    operation: 'DELETE',
    fields: ['id'],
    says: 'The id is enough to remove the row.',
    sql: 'DELETE FROM student WHERE id = …',
  },
]

const current = ref(0)
const slide = computed(() => slides[current.value])
</script>

<template>
  <figure class="crud">
    <OperationBar v-model="current" :operations="slides.map((each) => each.operation)" />

    <div class="crud__scene">
      <div class="crud__entity">
        <p class="crud__name">student</p>
        <ul>
          <li v-for="field in slide.fields" :key="field">{{ field }}</li>
        </ul>
      </div>

      <div class="crud__arrow" :class="{ 'crud__arrow--back': slide.back }">
        <span class="crud__operation">{{ slide.operation }}</span>
      </div>

      <div class="crud__database">
        <p class="crud__name">SQL</p>
        <span class="crud__table crud__table--used">student</span>
        <span class="crud__reference" aria-hidden="true"></span>
        <span class="crud__table">group</span>
      </div>
    </div>

    <p class="crud__note">
      {{ slide.says }}
      <code>{{ slide.sql }}</code>
    </p>
  </figure>
</template>

<style scoped>
.crud {
  margin: 16px 0;
}
.crud__scene {
  display: flex;
  align-items: center;
  justify-content: center;
  margin-top: 8px;
  padding: 28px 16px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.crud__name {
  margin: 0;
  font-size: 15px;
  font-weight: 600;
  line-height: 1.4;
}
/* The entity: a white sheet. Its fields stand in one green block: they all belong to one entity. */
.crud__entity {
  flex: 0 1 160px;
  min-width: 108px;
  min-height: 148px;
  padding: 12px 10px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 6px;
  background: var(--vp-c-bg);
}
.crud__entity ul {
  margin: 8px 0 0;
  padding: 4px 8px;
  border-radius: 4px;
  list-style: none;
  background: var(--vp-c-green-soft);
}
.crud__entity li {
  margin: 0;
  font-family: var(--vp-font-family-mono);
  font-size: 14px;
  line-height: 1.7;
  white-space: nowrap;
  color: var(--vp-c-text-1);
}
/* The arrow: a line with a head at the database, or at the entity when the fields come back. */
.crud__arrow {
  position: relative;
  flex: 1 1 96px;
  min-width: 48px;
  max-width: 220px;
  height: 2px;
  margin: 0 10px;
  background: var(--vp-c-text-2);
}
.crud__arrow::after {
  content: '';
  position: absolute;
  top: 50%;
  right: 0;
  width: 9px;
  height: 9px;
  border-top: 2px solid var(--vp-c-text-2);
  border-right: 2px solid var(--vp-c-text-2);
  transform: translateY(-50%) rotate(45deg);
}
.crud__arrow--back::after {
  right: auto;
  left: 0;
  transform: translateY(-50%) rotate(-135deg);
}
.crud__operation {
  position: absolute;
  bottom: 8px;
  left: 50%;
  font-size: 13px;
  font-weight: 700;
  letter-spacing: 0.06em;
  transform: translateX(-50%);
}
/* The database: a can. The elliptic lid carries its name, the tables stand in its body. */
.crud__database {
  position: relative;
  display: flex;
  flex: 0 1 180px;
  flex-direction: column;
  min-width: 124px;
  padding: 52px 16px 26px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 50% / 20px;
  background: var(--vp-c-bg);
}
.crud__database::before {
  content: '';
  position: absolute;
  top: -1.5px;
  right: -1.5px;
  left: -1.5px;
  height: 40px;
  border: 1.5px solid var(--vp-c-text-2);
  border-radius: 50%;
}
.crud__database .crud__name {
  position: absolute;
  top: 0;
  right: 0;
  left: 0;
  height: 37px;
  line-height: 37px;
  text-align: center;
}
.crud__table {
  padding: 5px 8px;
  border-radius: 4px;
  font-family: var(--vp-font-family-mono);
  font-size: 14px;
  line-height: 1.5;
  text-align: center;
  color: var(--vp-c-text-3);
  background: var(--vp-c-default-soft);
}
.crud__table--used {
  font-weight: 600;
  color: var(--vp-c-white);
  background: var(--vp-c-green-3);
}
/* A student refers to its group: an arrow from one table to the other. */
.crud__reference {
  position: relative;
  align-self: center;
  width: 1.5px;
  height: 22px;
  background: var(--vp-c-text-3);
}
.crud__reference::after {
  content: '';
  position: absolute;
  bottom: 0;
  left: 50%;
  width: 7px;
  height: 7px;
  border-right: 1.5px solid var(--vp-c-text-3);
  border-bottom: 1.5px solid var(--vp-c-text-3);
  transform: translateX(-50%) rotate(45deg);
}
.crud__note {
  min-height: 3.4em;
  margin: 10px 0 0;
  font-size: 15px;
  line-height: 1.6;
}
.crud__note code {
  display: block;
  width: fit-content;
  max-width: 100%;
  margin-top: 2px;
  font-size: 13px;
  overflow-wrap: anywhere;
}
</style>
