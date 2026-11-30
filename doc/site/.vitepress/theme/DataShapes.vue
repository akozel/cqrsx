<script setup lang="ts">
// What comes in, what is kept and what goes out of an order, an operation at a time. The operations are the actions of
// a business, as the four of CRUD are the operations of a table. The order is an aggregate of four entities, each with
// a colour of its own. A document that comes in and a view that goes out are white sheets whose fields carry the
// colour of the entity they belong to: no sheet has the shape of what is kept, and an operation is a piece of a
// business process. With `named` the order carries the names of its parts: commands, events, the write side and the
// read side.
import { computed, ref } from 'vue'
import OperationBar from './OperationBar.vue'
import ShapeSheet, { type EntityId, type Sheet } from './ShapeSheet.vue'

const props = withDefaults(defineProps<{ named?: boolean }>(), { named: false })

const ENTITIES: { id: EntityId; title: string; attributes: string[] }[] = [
  { id: 'order', title: 'Order', attributes: ['id', 'status', 'total'] },
  { id: 'lines', title: 'Lines', attributes: ['product', 'quantity', 'price'] },
  { id: 'payment', title: 'Payment', attributes: ['method', 'amount', 'paidAt'] },
  { id: 'delivery', title: 'Delivery', attributes: ['address', 'carrier', 'tracking'] },
]

const DOCUMENTS: Sheet[] = [
  {
    id: 'cart',
    title: 'Cart',
    note: 'from the customer',
    command: 'PlaceOrder',
    operation: 0,
    blocks: [{ of: 'lines', fields: ['product', 'quantity'] }],
  },
  {
    id: 'address',
    title: 'Delivery address',
    note: 'from the customer',
    command: 'PlaceOrder',
    operation: 0,
    blocks: [{ of: 'delivery', fields: ['address'] }],
  },
  {
    id: 'receipt',
    title: 'Payment receipt',
    note: 'from the bank',
    command: 'PayOrder',
    operation: 1,
    blocks: [
      { of: 'order', fields: ['orderId'] },
      { of: 'payment', fields: ['method', 'amount', 'paidAt'] },
    ],
  },
  {
    id: 'waybill',
    title: 'Waybill',
    note: 'from the courier',
    command: 'ShipOrder',
    operation: 2,
    blocks: [
      { of: 'order', fields: ['orderId'] },
      { of: 'delivery', fields: ['carrier', 'tracking'] },
    ],
  },
]

const VIEWS: Sheet[] = [
  {
    id: 'my-order',
    title: 'My order',
    note: 'for the customer',
    operation: 3,
    blocks: [
      { of: 'order', fields: ['orderId', 'status', 'total'] },
      { of: 'lines', fields: ['product', 'quantity'] },
      { of: 'delivery', fields: ['tracking'] },
    ],
  },
  {
    id: 'sales',
    title: 'Sales by product',
    note: 'for the owner, over all orders',
    operation: 4,
    blocks: [],
    columns: {
      of: 'lines',
      head: ['product', 'units', 'revenue'],
      body: [
        ['Desk', '312', '28 080'],
        ['Lamp', '540', '21 600'],
      ],
    },
  },
]

type Operation = {
  // The action in the words of the business: the label of its button and of its arrow.
  action: string
  says: string
  // The documents that come in, or the view that goes out.
  sheets: string[]
  // The attributes of the aggregate the documents write or the view reads, as `entity.attribute`.
  touches: string[]
  // How far the order has gone in its business process once the operation is done; a view moves nothing.
  status?: string
  // What happens under the hood, and the same in the names of the parts (trusted markup of this file).
  hood: string
  named: string
}

const STATUSES = ['placed', 'paid', 'shipped']
const ONLY_READS = 'No rule runs here: a view only reads.'
const operations: Operation[] = [
  {
    action: 'PLACE ORDER',
    says: 'The customer places the order. Two documents come in: a cart and a delivery address.',
    sheets: ['cart', 'address'],
    touches: [
      'order.id',
      'order.status',
      'order.total',
      'lines.product',
      'lines.quantity',
      'lines.price',
      'delivery.address',
    ],
    status: 'placed',
    hood: 'Every product must be in stock. The id, the prices and the total are set here: nobody sends them in.',
    named: '<code>PlaceOrder</code> asks; every product must be in stock. Accepted: <code>OrderPlaced</code>.',
  },
  {
    action: 'PAY',
    says: 'The bank reports the payment: a receipt comes in.',
    sheets: ['receipt'],
    touches: ['order.id', 'order.status', 'payment.method', 'payment.amount', 'payment.paidAt'],
    status: 'paid',
    hood: 'The amount must equal the total, and an order is paid once.',
    named: '<code>PayOrder</code> asks; the amount must equal the total. Accepted: <code>OrderPaid</code>.',
  },
  {
    action: 'SHIP',
    says: 'The courier takes the parcel: a waybill comes in.',
    sheets: ['waybill'],
    touches: ['order.id', 'order.status', 'delivery.carrier', 'delivery.tracking'],
    status: 'shipped',
    hood: 'Only a paid order is shipped.',
    named: '<code>ShipOrder</code> asks; only a paid order is shipped. Accepted: <code>OrderShipped</code>.',
  },
  {
    action: 'TRACK ORDER',
    says: 'The customer tracks the order: “My order” takes half of the attributes, from three entities of the four.',
    sheets: ['my-order'],
    touches: ['order.id', 'order.status', 'order.total', 'lines.product', 'lines.quantity', 'delivery.tracking'],
    hood: ONLY_READS,
    named: 'A projection builds this view from the events of the order. A query only reads it.',
  },
  {
    action: 'REPORT SALES',
    says: 'The owner reports the sales: one entity of every order, added up in columns.',
    sheets: ['sales'],
    touches: ['lines.product', 'lines.quantity', 'lines.price'],
    hood: ONLY_READS,
    named: 'A projection adds up the <code>OrderPlaced</code> of every order. A query only reads it.',
  },
]

const current = ref(0)
const operation = computed(() => operations[current.value])
// An operation without a status of its own is a view: it reads the order at the end of its process.
const reads = computed(() => operation.value.status === undefined)
const reached = computed(() => (reads.value ? STATUSES.length - 1 : STATUSES.indexOf(operation.value.status ?? '')))

const words = props.named
  ? { in: ['Commands', 'what is asked'], kept: ['Aggregate', 'decides by its rules'], out: ['Views', 'what is shown'] }
  : { in: ['Comes in', 'documents'], kept: ['Is kept', 'an aggregate'], out: ['Goes out', 'views'] }

const isOn = (sheet: Sheet) => operation.value.sheets.includes(sheet.id)
/** Whether the current operation touches the attribute, or any attribute of the entity. */
const isTouched = (entity: EntityId, attribute?: string) =>
  operation.value.touches.some((key) => (attribute ? key === `${entity}.${attribute}` : key.startsWith(`${entity}.`)))
</script>

<template>
  <figure class="shapes" :class="{ 'shapes--named': named }">
    <OperationBar v-model="current" :operations="operations.map((each) => each.action)" />

    <div class="shapes__sides">
      <div class="shapes__side">
        <span v-if="named" class="shapes__side-name">write side</span>
        <div class="shapes__write">
          <section class="shapes__column">
            <p class="shapes__heading">
              {{ words.in[0] }} <span>{{ words.in[1] }}</span>
            </p>
            <div class="shapes__sheets">
              <ShapeSheet
                v-for="sheet in DOCUMENTS"
                :key="sheet.id"
                :sheet="sheet"
                :named="named"
                :on="isOn(sheet)"
                @pick="current = sheet.operation"
              />
            </div>
          </section>

          <div class="shapes__arrow" :class="{ 'shapes__arrow--on': !reads }">
            <span v-if="!reads" class="shapes__action">{{ operation.action }}</span>
          </div>

          <section class="shapes__column">
            <p class="shapes__heading">
              {{ words.kept[0] }} <span>{{ words.kept[1] }}</span>
            </p>
            <div class="shapes__frame">
              <p class="shapes__frame-title">Order <span>four entities, a colour each</span></p>
              <div class="shapes__entities">
                <div
                  v-for="entity in ENTITIES"
                  :key="entity.id"
                  class="shapes__entity"
                  :class="{ 'shapes__entity--off': !isTouched(entity.id) }"
                  :style="{ '--entity': `var(--${entity.id})`, '--entity-soft': `var(--${entity.id}-soft)` }"
                >
                  <p>{{ entity.title }}</p>
                  <ul>
                    <li
                      v-for="attribute in entity.attributes"
                      :key="attribute"
                      :class="{ 'shapes__attribute--off': !isTouched(entity.id, attribute) }"
                    >
                      {{ attribute }}
                    </li>
                  </ul>
                </div>
              </div>
            </div>

            <p class="shapes__heading shapes__heading--below">Under the hood <span>a business process</span></p>
            <div class="shapes__hood">
              <p class="shapes__process">
                <template v-for="(name, i) in STATUSES" :key="name">
                  <span v-if="i" aria-hidden="true">→</span>
                  <code :class="{ 'shapes__reached': i <= reached, 'shapes__now': operation.status === name }">
                    {{ name }}
                  </code>
                </template>
              </p>
              <!-- The texts of the operations are constants of this file. -->
              <p class="shapes__rule" v-html="named ? operation.named : operation.hood" />
            </div>
          </section>
        </div>
      </div>

      <div class="shapes__arrow" :class="{ 'shapes__arrow--on': reads }">
        <span v-if="reads" class="shapes__action">{{ operation.action }}</span>
      </div>

      <div class="shapes__side">
        <span v-if="named" class="shapes__side-name">read side</span>
        <section class="shapes__column">
          <p class="shapes__heading">
            {{ words.out[0] }} <span>{{ words.out[1] }}</span>
          </p>
          <div class="shapes__sheets shapes__sheets--views">
            <ShapeSheet
              v-for="sheet in VIEWS"
              :key="sheet.id"
              :sheet="sheet"
              :on="isOn(sheet)"
              @pick="current = sheet.operation"
            />
          </div>
        </section>
      </div>
    </div>

    <p class="shapes__note">{{ operation.says }}</p>
  </figure>
</template>

<style scoped>
.shapes {
  margin: 16px 0;
  container-type: inline-size;
  /* The colour of each entity: solid for the entity itself, soft for a field that belongs to it. */
  --order: var(--vp-c-indigo-3);
  --order-soft: rgba(100, 108, 255, 0.2);
  --lines: var(--vp-c-green-3);
  --lines-soft: rgba(16, 185, 129, 0.2);
  --payment: var(--vp-c-yellow-3);
  --payment-soft: rgba(234, 179, 8, 0.24);
  --delivery: #b0417c;
  --delivery-soft: rgba(219, 39, 119, 0.18);
}
/* Narrow: the three columns stand one under another, their sheets side by side. */
.shapes__sides,
.shapes__write {
  display: grid;
  gap: 6px;
}
.shapes__sides {
  margin-top: 8px;
  padding: 14px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.shapes__side {
  position: relative;
  display: grid;
}
.shapes--named .shapes__side {
  padding: 26px 10px 10px;
  border: 1px dashed var(--vp-c-text-3);
  border-radius: 10px;
}
.shapes__side-name {
  position: absolute;
  top: 6px;
  left: 12px;
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.shapes__column {
  display: flex;
  flex-direction: column;
  min-width: 0;
}
.shapes__heading {
  margin: 0 0 6px;
  font-size: 14px;
  font-weight: 600;
  line-height: 1.4;
}
.shapes__heading span,
.shapes__frame-title span {
  font-weight: 400;
  color: var(--vp-c-text-2);
}
.shapes__heading--below {
  margin-top: 12px;
}
.shapes__sheets {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
  gap: 8px;
  align-content: start;
}
/* A view is wider than a document: on a phone the views stand one under another. */
.shapes__sheets--views {
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
}
/* An arrow between two columns: a line with a head, down while the columns stand one under another. The arrow of the
   current operation is dark and carries its action; the other one waits in grey. */
.shapes__arrow {
  position: relative;
  justify-self: center;
  width: 2px;
  height: 24px;
  margin: 2px 0;
  color: var(--vp-c-text-3);
  background: currentColor;
  opacity: 0.6;
  transition: opacity 0.2s;
}
.shapes__arrow::after {
  content: '';
  position: absolute;
  bottom: 0;
  left: 50%;
  width: 8px;
  height: 8px;
  border-right: 2px solid currentColor;
  border-bottom: 2px solid currentColor;
  transform: translateX(-50%) rotate(45deg);
}
.shapes__arrow--on {
  color: var(--vp-c-text-2);
  opacity: 1;
}
.shapes__action {
  position: absolute;
  top: 50%;
  left: 14px;
  font-size: 12px;
  font-weight: 700;
  line-height: 1.25;
  letter-spacing: 0.06em;
  white-space: nowrap;
  color: var(--vp-c-text-1);
  transform: translateY(-50%);
}
/* The boundary of the aggregate: its entities change only together and only by its rules. */
.shapes__frame {
  padding: 10px;
  border: 2px solid var(--vp-c-brand-1);
  border-radius: 10px;
  background: var(--vp-c-bg);
}
.shapes__frame-title {
  margin: 0 0 8px;
  font-size: 14px;
  font-weight: 600;
  line-height: 1.4;
}
.shapes__entities {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
}
/* An entity: its name on its own colour, its attributes on the soft one. An operation leaves the entities it does
   not touch grey, as a table no operation works with. */
.shapes__entity {
  overflow: hidden;
  border-radius: 6px;
  background: var(--entity-soft);
  transition: background-color 0.2s;
}
.shapes__entity p {
  margin: 0;
  padding: 3px 10px;
  font-size: 14px;
  font-weight: 600;
  line-height: 1.5;
  color: var(--vp-c-white);
  background: var(--entity);
  transition:
    color 0.2s,
    background-color 0.2s;
}
.shapes__entity ul {
  margin: 0;
  padding: 3px 10px 5px;
  list-style: none;
}
.shapes__entity li {
  margin: 0;
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  line-height: 1.65;
  color: var(--vp-c-text-1);
  transition: opacity 0.2s;
}
.shapes__attribute--off {
  opacity: 0.3;
}
.shapes__entity--off {
  background: var(--vp-c-default-soft);
}
.shapes__entity--off p {
  color: var(--vp-c-text-3);
  background: var(--vp-c-default-soft);
}
/* What stands behind an action: a block of its own under the aggregate, as the SQL statement under a CRUD slide. */
.shapes__hood {
  padding: 8px 10px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 8px;
  background: var(--vp-c-bg);
}
.shapes__hood p {
  margin: 0;
  line-height: 1.5;
}
.shapes__process {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  align-items: center;
  padding: 0 0 4px;
  color: var(--vp-c-text-3);
}
.shapes__process code {
  padding: 1px 6px;
  font-size: 12px;
  color: var(--vp-c-text-2);
  background: var(--vp-c-default-soft);
  border-radius: 4px;
  transition:
    color 0.2s,
    box-shadow 0.2s;
}
.shapes__process code:not(.shapes__reached) {
  opacity: 0.45;
}
.shapes__process code.shapes__now {
  color: var(--vp-c-text-1);
  box-shadow: 0 0 0 1.5px var(--vp-c-text-2);
}
.shapes__rule {
  min-height: 4.5em;
  font-size: 13px;
  color: var(--vp-c-text-2);
}
.shapes__rule :deep(code) {
  padding: 1px 4px;
  font-size: 12px;
}
.shapes__note {
  min-height: 3.2em;
  margin: 10px 0 0;
  font-size: 15px;
  line-height: 1.6;
}
/* Wide: what comes in, what is kept and what goes out stand left to right, and the arrows lie between them with
   the action over the line. */
@container (min-width: 860px) {
  .shapes__sides {
    grid-template-columns: minmax(0, 2.9fr) 64px minmax(0, 1.15fr);
  }
  .shapes__write {
    grid-template-columns: minmax(0, 1fr) 64px minmax(0, 1.75fr);
  }
  .shapes__sheets,
  .shapes__sheets--views {
    grid-template-columns: 1fr;
  }
  .shapes__arrow {
    align-self: center;
    width: 100%;
    height: 2px;
    margin: 0;
  }
  .shapes__arrow::after {
    top: 50%;
    right: 0;
    bottom: auto;
    left: auto;
    transform: translateY(-50%) rotate(-45deg);
  }
  .shapes__action {
    top: auto;
    bottom: 8px;
    left: 50%;
    width: max-content;
    max-width: 100%;
    text-align: center;
    white-space: normal;
    transform: translateX(-50%);
  }
}
</style>
