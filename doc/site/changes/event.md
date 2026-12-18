---
aside: false
pageClass: wide
---

# Changing an event

An [event](/getting-started/events) lives **for ever**. It is a fact: written once, never rewritten, never
deleted. Release 1 is gone, and its events are still the history of every concert.

## What is free

A **new type** of event is added as in Getting started: no stored event is of that type yet.

## In code

A change of the shape or of the meaning of an event is a **new version**. The struct of version 1 moves to
`v1.rs` and is not edited again. The current struct names it as `previous`, and an **upcast** makes the new
version from the old one:

<div class="scene-pair"><div class="scene-pair__grid">

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked/v1.rs
@show pub struct SeatBookedV1

@line #[event(name = "SeatBooked", version = 1)]
**The old version**, as the event store holds it. It is only read: nothing writes it any more.

@line pub price: u32
**Whole euros**: what release 1 wrote.
```

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@show pub struct SeatBooked
@show impl From<SeatBookedV1> for SeatBooked

@line #[event(name = "SeatBooked", version = 2
**The current version names the one before.** A skipped number or a missing upcast does not compile.

@line pub price_cents: u64
**Euro cents**: what release 2 writes.

@block impl From<SeatBookedV1> for SeatBooked
**The upcast.** It is written once and converts every stored value: euros × 100.
```

</div></div>

The event store is not touched. An old event is converted each time it is read, so the aggregate, the views and
the tasks know one version only:

<ShapeChange scene="event" />

## When the old leaves

Never. The event store holds the events of version 1 for ever, so version 1 and its upcast stay in the code for
ever. For the same reason a type of event is never removed or renamed, and the struct of an old version never
reads more strictly than it did.

## Contract test

Every version has a test of its sample, and version 2 one more, of its upcast:
[Testing a change](/changes/testing#an-event).
