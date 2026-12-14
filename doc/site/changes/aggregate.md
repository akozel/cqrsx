---
aside: false
pageClass: wide
---

# Changing an aggregate

The state of an [aggregate](/getting-started/aggregates) is not stored as the truth: it is computed
from the events each time the aggregate is loaded. So its type and its `apply` change freely. One thing is
stored, the **snapshot**: a saved copy of the state that lets a load skip the events before it. A snapshot lives
**until it is computed again**.

<Lifetimes lit="computed" />

## What is free

Nothing here is converted. A field of the state is added, renamed, retyped or removed, `apply` folds an event
another way, and the next load computes the new state from the same events.

## In code

Release 2 keeps the price of a booking in cents. The state changes, so its number is raised:

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@show pub struct Booking
@lines impl Aggregate for Concert {
@lines const STATE_VERSION: i32 = 2;

@line pub price_cents: u64,
**The state of release 2.** Release 1 kept `price`, in whole euros.

@line const STATE_VERSION: i32 = 2;
**The mark of the snapshots.** It is raised whenever the state may differ for the same events: the type of the
state changes, `apply` changes, an upcast is corrected.
```

A snapshot carries the number of the code that saved it, and a snapshot with another number is not used:

<EventStrip scene="snapshot" />

## When the old leaves

By itself. The first command of a concert after the release saves a snapshot of release 2, and nothing reads the
old one again. The price is one full load per aggregate.
