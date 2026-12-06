---
aside: false
pageClass: wide
---

# An event

An **event** is a fact the [aggregate](/getting-started/aggregate/aggregate) accepted, in the words of
[the business](/getting-started/example-app): seat B4 was booked by Fox. An event is written once and never
changed. The state of the aggregate is what its events add up to.

<TermPath path="write" lit="event" />

The events of an aggregate are one enum, a variant each:

```scene demo/ticketing-example/src/concert/domain/events.rs
@show pub enum ConcertEvent

@line #[derive(Events, …)]
**One type for all its facts.** The aggregate writes a `ConcertEvent`; the derive finds the name and the
version of every variant.

@line SeatBooked(SeatBooked),
**A variant per event**, holding the event's own type.
```

A variant holds the event itself. The box office first kept its prices in whole euros, and this is the first version
of `SeatBooked`. The application now writes a second version, in cents; the next page,
[An event changes](/getting-started/events/versions), shows how an event changes without rewriting the journal.

```scene demo/ticketing-example/src/concert/domain/events/seat_booked/v1.rs
@show pub struct SeatBookedV1

@line #[event(name = "SeatBooked", version = 1)]
**A name and a version.** The journal keeps them with every event, so an old event can still be read.

@line pub price: u32
**What was true then.** The fact keeps the price paid: a new price list never rewrites history.
```

To get the state of the [aggregate](/getting-started/aggregate/aggregate), the framework loads its last
snapshot, a saved copy of its state, and the events written after it in the
[event store](/reference/event-store). It applies these events one after another, in the order they were
written; the result is the current state:

```scene demo/ticketing-example/src/concert/domain/aggregate.rs
@lines impl Aggregate for Concert {
@show fn apply(&mut self, event: ConcertEvent)
the name and the types of the aggregate

@line fn apply(
**One arm per event.** `apply` never refuses: a fact has already happened, so no rule is checked here.

@block:indigo ConcertEvent::ConcertAnnounced(ConcertAnnounced {
**ConcertAnnounced** sets the info of the concert: who plays, where and when.

@block:green ConcertEvent::SeatBooked(SeatBooked {
**SeatBooked** adds a booking for the seat, with the fan and the price the event keeps.

@block:amber ConcertEvent::BookingCancelled(BookingCancelled
**BookingCancelled** removes the booking: the seat is free again.
```
