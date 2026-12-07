---
aside: false
pageClass: wide
---

# A view

A **view** is a document in the shape one screen wants, folded from the events of one aggregate: the hall
of a concert with its taken seats and its totals. The journal holds events, not halls. A **projection**
follows the journal and keeps the view up to date.

<TermPath path="read" :lit="['view', 'projection']" />

```scene demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs
@show pub struct ConcertHallView
@lines impl View<Concert> for ConcertHallView .. match &envelope.payload {
@lines ConcertEvent::SeatBooked(booked) => {
@lines self.seats.insert(booked.seat.clone(), entry);
@lines self.sold = .. self.revenue_cents = Some(

@line pub struct ConcertHallView
**The shape the screen wants**, not the shape of the aggregate.

@line const NAME
**A name**: the collection of its documents, and of its projection.

@block ConcertEvent::SeatBooked(booked) => {
**One event at a time**, in the order of the journal: a booked seat enters the hall.

@line self.sold = .. self.revenue_cents = Some(
**Totals are recomputed** from the seats, never incremented. The takings are kept in cents: the field in euros
leaves a document an event touches ([An event changes](/getting-started/events/versions)).
```

A line in the [module](/getting-started/configuration) registers the view:
`.view::<ConcertHallView, Concert>()`. The framework gives the view a store and a
[projection](/reference/projection) that follows the journal and applies every new event.
