---
aside: false
pageClass: wide
---

# Testing a change

The tests of Getting started start from nothing. The tests of a change start from what release 1 wrote. A
**sample** is the JSON of one stored thing, written by hand and never made from the code: the code may change,
the sample may not.

A change is tested twice: every stored format against its sample, and the whole release over the data release 1
left.

## Contract tests

Every stored format has a sample. Release 2 passes the tests of the samples; the other slides are the
mistakes they catch:

<ShapeChange scene="samples" />

### An event

Every version of an event has the test of its sample in its own module, and `#[event]` does not let the tests
compile without it. The test of version 1, in `v1.rs`, checks that its sample reads. Version 2 names a `previous`,
so it has two tests: its sample and its upcast.

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@lines mod tests {
@lines use super::{SeatBooked, v1::tests::SAMPLE_V1};
@lines use cqrsx_core::testing::stored
@lines const SAMPLE_V2
@show pub(super) fn event_sample()
@show pub(super) fn event_upcast()

@line const SAMPLE_V2
**An event of release 2 as the event store holds it.** It is added with the version and never edited.

@line assert_event_roundtrip::<
**It reads, and is written back as the same JSON**: a struct changed without a new version fails here.

@line assert_event_upcast::<
**The sample of version 1 reads through the upcast as the same booking**: 80 euros are 8000 cents.
```

### The snapshot

The sample of a snapshot is the JSON of the state, compared with what the sample events fold into. It lies next to
the aggregate, in the tests of its module, and `#[aggregate]` does not let the tests compile without it
([Contract test](/getting-started/aggregates#contract-test)):

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@lines mod tests {
@lines #[test] .. ("SeatBooked", 1, SEAT_BOOKED_V1),

@line pub(super) fn snapshot_sample() {
**The test the aggregate requires**, by this name; `pub(super)`, so that the aggregate sees it.

@line 2,
**The version of the state.** A state that changes without a raised `version` fails here.
```

## The release over the data of release 1

One more test runs release 2 over the database release 1 left.

### The history of release 1

Its events, its snapshot and its task in the queue:

```scene demo/ticketing-example/back-end/tests/release.rs
@lines let concert_rows = stored_history::<Concert>("metallica", METALLICA); .. .persist_with_tasks::<Concert>(&concert_rows[10..], None, &[pending_task()])

@line let concert_rows = stored_history::<Concert>("metallica", METALLICA);
**The events of release 1**, as samples.

@line format: "v1|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1".into(),
**A snapshot of release 1**, saved after ten events.

@line .persist_with_tasks::<Concert>(&concert_rows[10..], None, &[pending_task()])
**The eleventh event with its task**, which still waits.
```

### A business requirement

The same history carries the tests of the [business requirements](/changes/release-2#business-requirements) of
the change. One of them: a refund returns what the fan paid. 🦖 Dino booked seat E1 at €50, and row E costs €50.90
today:

```scene demo/ticketing-example/back-end/tests/release.rs
@lines async fn a_ticket_sold_by_release_1_is_refunded_at_the_price_paid() { .. execute(&cqrsx, book("E1", "fox")).await;
@lines assert_eq!(cancelled.refund_cents, 5_000, "what Dino paid"); .. assert_eq!(booked.price_cents, 5_090, "what the seat costs today");

@line assert_eq!(price_today("E1"), 5_090);
**The price of the seat today**, from the price list of release 2.

@line assert_eq!(cancelled.refund_cents, 5_000, "what Dino paid");
**The refund is what was paid.** The event of release 1 holds the price, and no price list is asked.

@line assert_eq!(booked.price_cents, 5_090, "what the seat costs today");
**The same seat, sold again**, at the price of today.
```
