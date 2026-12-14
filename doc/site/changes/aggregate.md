---
aside: false
pageClass: wide
---

# Changing an aggregate

The state of an [aggregate](/getting-started/aggregates) is not stored as the truth: it is computed
from the events each time the aggregate is loaded. So its type and its `apply` change freely.

## In code

Release 2 keeps the price of a booking in cents. The state changes, and its number, `STATE_VERSION`, is raised:

```scene-diff demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@show pub struct Booking
@lines impl Aggregate for Concert {
@lines const STATE_VERSION: i32 = 2;

@was pub price_cents: u64,
pub price: u32,

@added const STATE_VERSION: i32 = 2;
```

The number is raised whenever the state may differ for the same events: the type of the state changes, `apply`
changes, an upcast is corrected. An aggregate that does not write the number has version 1.

## The snapshot

One thing is stored, the **snapshot**: a saved copy of the state that lets a load skip the events before it. A
snapshot lives **until it is computed again**. It carries the number of the code that saved it, and a snapshot
with another number is not used:

<EventStrip scene="snapshot" />

The old snapshot leaves by itself, and the change costs one full load per aggregate.
