---
aside: false
pageClass: wide
---

# Views

A **view** is a document in the shape one screen wants, folded from the events of one aggregate: the hall
of a concert with its taken seats and its totals. The journal holds events, not halls. A **projection**
follows the journal and keeps the view up to date. A **query** reads a view and changes nothing: show the
hall of this concert.

<TermPath path="read" :lit="['view', 'projection', 'query']" />

## A view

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
leaves a document an event touches ([Changing an event](/changes/event)).
```

A line in the [module](/getting-started/configuration) registers the view:
`.view::<ConcertHallView, Concert>()`. The framework gives the view a store and a
[projection](/reference/projection) that follows the journal and applies every new event.

## A query

A query asks for one document by the id of the concert and never touches the journal.

```scene demo/ticketing-example/back-end/src/concert/presentation/http/queries/get.rs
@lines let found = cqrsx
@show match found.map_err(

@line let found = cqrsx
**One read** of one document. The journal is not touched.

@line Some(hall) =>
**The hall**, with `last_sequence`: the number of the last event it holds.

@block None => Err(
**No document**: nobody announced this concert.
```

A view follows the journal after the commit, so right after a command a query may see the state before
that command. [Testing](/getting-started/testing/views) shows it.
