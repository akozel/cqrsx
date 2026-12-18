---
aside: false
pageClass: wide
---

# An event

An **event** is a fact the [aggregate](/getting-started/aggregates) accepted, in the words of
[the business](/getting-started/example-app): seat B4 was booked by Fox. An event is written once and never
changed. The state of the aggregate is what its events add up to.

<TermPath path="write" lit="event" />

## In code

The events of an aggregate are one enum, a variant each:

```scene demo/ticketing-example/back-end/src/concert/domain/events.rs
@show pub enum ConcertEvent

@line #[derive(Events, …)]
**One type for all its facts.** The aggregate writes a `ConcertEvent`; the derive finds the name and the
version of every variant.

@line:green SeatBooked(SeatBooked),
**A variant per event**, holding the event's own type.
```

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@lines #[event(name = "SeatBooked", version = 1)] .. pub price: u32,

@line #[event(name = "SeatBooked", version = 1)]
**The event store keeps the name and the version** with every event: by them it knows how to read the event.
```

To get the state of the [aggregate](/getting-started/aggregates), the framework loads its last
snapshot, a saved copy of its state, and the events written after it in the
[event store](/reference/event-store). It applies these events one after another, in the order they were
written; the result is the current state:

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@lines impl Aggregate for Concert {
@show fn apply(&mut self, event: ConcertEvent)
the types of the aggregate

@line fn apply(
**One arm per event.** `apply` never refuses: a fact has already happened, so no rule is checked here.

@block:indigo ConcertEvent::ConcertAnnounced(ConcertAnnounced {
**ConcertAnnounced** sets the info of the concert: who plays, where and when.

@block:green ConcertEvent::SeatBooked(SeatBooked {
**SeatBooked** adds a booking for the seat, with the fan and the price the event keeps.

@block:amber ConcertEvent::BookingCancelled(BookingCancelled
**BookingCancelled** removes the booking: the seat is free again.
```

## In the event store

The event store keeps every event as one row of an ordinary PostgreSQL table, `events`. Three of its columns are the
event itself: its name, its version and its JSON. The others are what the event store keeps with it: whose event it
is, its number, when it was written and which command wrote it.

<StoredEvent />

## Contract test

`event_sample` is a contract test of the event: it fixes how one `version` of the event is stored.
`#[event]` does not let the tests compile without it. A new version of the event gets one of its own, and one more
for its upcast: [Testing a change](/changes/testing).

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@lines const SAMPLE_V1
@lines /// Release 1 writes the sample of version 1 .. pub(super) fn event_sample() {
@lines assert_event_roundtrip::<SeatBooked>(SAMPLE_V1);

@line const SAMPLE_V1
**The event as the event store holds it**: its JSON, written by hand.

@line pub(super) fn event_sample() {
**`pub(super)`**, so that the event sees the test.

@line assert_event_roundtrip::<SeatBooked>(SAMPLE_V1);
**It reads, and is written back as the same JSON**: a struct changed without a new version fails here.
```
