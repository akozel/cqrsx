---
aside: false
pageClass: wide
---

# An event changes

The work on an application never stops. Look at the backlog of any project: while it has tasks, one of them will
sooner or later change something the application has already stored. Changing requirements are a normal part of
the development process, and both the team and the design of the application must be ready for them.

## What if the original vision changes

The [box office](/getting-started/example-app) shows how it happens. Its first requirements gave prices in whole
euros, and this version of the application went to production: the mistake was in the requirements themselves, so
every stage of development took it as right. The new requirement, prices in euro cents, is a breaking change: the
price gets a new name and a new meaning, and the new code cannot read the old bookings. Nor can they be fixed in
place: a stored [event](/getting-started/events/event) is never edited. The technical answer is an **upcast**: the
event gets a **new version**, and old events are converted to it when they are read. A field with a default needs no
new version when code that does not know the field may go on without it.

The current contract moves, as it is, to `v1.rs`; the event keeps its file, `seat_booked.rs`, and becomes version 2
with its upcast:

<div class="scene-pair"><div class="scene-pair__grid">

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked/v1.rs
@show pub struct SeatBookedV1

@line #[event(name = "SeatBooked", version = 1)]
**The old version**, as the journal holds it. It is only read: nothing writes it any more.

@line pub price: u32
**Whole euros**: what the first release wrote.
```

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@show pub struct SeatBooked
@show impl From<SeatBookedV1> for SeatBooked

@line #[event(name = "SeatBooked", version = 2
**The current version names the one before.** A skipped number or an upcast that is not written does not compile.

@line pub price_cents: u64
**Euro cents**: what release 2 writes.

@block impl From<SeatBookedV1> for SeatBooked
**The upcast.** It is written once and converts every stored value: euros × 100.
```

</div></div>

In the journal, the events release 1 wrote stay as they are, and release 2 writes the next version beside them:

<JournalVersions />

## Loading the state

Before every command the aggregate loads its state:

1. It takes its last snapshot and the events written after it. A snapshot made by release 1 holds prices in euros,
   so release 2 does not use it and reads the whole history.
2. Every row of the journal names its format, the type and the version of its event. The type picks the event:
   `SeatBooked`.
3. A row of the current version is parsed as it is. A row of an old version is parsed by the struct of that version
   and converted by the upcasts, one version at a time, up to the current one.
4. `apply` folds every event into the state, so the aggregate only ever sees the current version.
5. A version this build does not know stops the load: the command fails, and nothing is guessed.

<WhatIf scene="old-event" />

The views and the history read the journal the same way.

## Writing an upcast

An upcast comes in two kinds:

- **simple**: `From` the old version. It fits when the old event alone gives the new one, as euros give cents;
- **full**: `Step`, which also gets what the event store
  [keeps with the event](/getting-started/events/event#in-the-event-store): its aggregate, its number, the instant it
  was written.

cqrsx derives the full kind from the simple one, so a pair of versions has exactly one upcast. To show both kinds,
the test module of the same file adds version 3, which keeps the instant of a booking. Version 2 has no instant, so
its upcast takes the instant the event was written:

<div class="scene-pair"><div class="scene-pair__grid">

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@show impl From<SeatBookedV1> for SeatBooked

@line fn from(v1: SeatBookedV1) -> Self {
**Simple**, version 1 to 2: the old event alone.

@line price_cents: u64::from(v1.price) * 100,
**The price in cents** comes from the price in euros: × 100.
```

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@show impl Step<SeatBookedV2> for SeatBooked

@line fn step(v2: SeatBookedV2, stored: &Stored<'_>) -> Self {
**Full**, version 2 to 3: the old event and what the event store keeps with it.

@line price_cents: v2.price_cents,
**The price** is already in cents.

@line:green booked_at: stored.recorded_at,
**The instant of the booking** is the instant the event was written.
```

</div></div>

What the rest of a release does with the old events (snapshots, views, tasks):
[Event versions](/under-the-hood/event-versions/old-event).

## Testing an upcast

Test every upcast, and test it on real JSON: copy a stored event from the database into the test, as it is, once.
Never build the old event in code and serialize it: such a test still passes after a field of `v1.rs` is renamed,
while the events in the database no longer read.

```scene demo/ticketing-example/back-end/tests/samples.rs
@lines const SEAT_BOOKED_V1
@lines const SEAT_BOOKED_V2
@show fn every_format_of_the_concert_events_has_a_sample

@line const SEAT_BOOKED_V1
**A sample of every stored format**: JSON written by hand, never made from the code.

@block assert_every_format_has_a_sample::<ConcertEvent>
**Every format needs a sample.** A new version without one fails the test, and so does a sample of a format that no longer exists.
```
