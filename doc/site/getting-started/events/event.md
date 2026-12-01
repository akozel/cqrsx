---
aside: false
pageClass: wide
---

# An event

An **event** is a fact the [aggregate](/getting-started/aggregate/aggregate) accepted: seat B4 was booked by
Fox. An event is written once and never changed. The state of the aggregate is what its events add up to.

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

A variant holds the event itself:

```scene demo/ticketing-example/src/concert/domain/events/seat_booked.rs
@show pub struct SeatBooked

@line #[event(name = "SeatBooked"
**A name and a version.** The journal keeps them with every event, so an old event can still be read.

@line pub price: u32
**What was true then.** The fact keeps the price paid: a new price list never rewrites history.
```

The aggregate applies its events, one after another, to get its state:

```scene demo/ticketing-example/src/concert/domain/aggregate.rs
@lines fn apply(&mut self .. }) => self.info = Some(ConcertInfo { artist, city, date }),
@show ConcertEvent::BookingCancelled(BookingCancelled

@line fn apply( .. }) => self.info = Some(
**One arm per event.** Loading a concert applies its events in order.

@block ConcertEvent::BookingCancelled(BookingCancelled
**No rules here.** `apply` never refuses: a fact has already happened.
```
