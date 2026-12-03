---
aside: false
pageClass: wide
---

# An event changes

A stored [event](/getting-started/events/event) is never edited. When its meaning or its shape changes, the event
gets a **new version**: the old struct stays as the journal holds it, the current one names it, and a **step**
turns the old event into the current one.

<TermPath path="write" lit="event" />

The box office kept its prices in whole euros, and a seat at 12.50 needs cents. The old version moves to a file of
its own and is not touched again:

```scene demo/event-versions-example/release-2/src/box_office/domain/events/seat_booked/v1.rs
@show pub struct SeatBookedV1

@line #[event(name = "SeatBooked", version = 1)]
**The old version**, as the journal holds it. It is only read: nothing writes it any more.

@line pub price: u32
**Whole euros**: what the first release wrote.
```

The current version names the version before it and says how an old event reads now:

```scene demo/event-versions-example/release-2/src/box_office/domain/events/seat_booked.rs
@lines #[event(name = "SeatBooked", version = 2
@show impl From<SeatBookedV1> for SeatBooked

@line #[event(name = "SeatBooked", version = 2
**The current version names the one before.** A skipped number or a step that is not written does not compile.

@block impl From<SeatBookedV1> for SeatBooked
**The step.** It is written once and gives an event for every stored value.
```

Every reader of the journal gets the current version: the aggregate, the views and the history. A build that does
not know a stored format does not read it.

A field with a default needs no new version when code that does not know the field may go on without it.

The step is checked on stored JSON, not on the code that wrote it:

```scene demo/event-versions-example/release-2/src/box_office/domain/events.rs
@lines const SEAT_BOOKED_V1
@lines const SEAT_BOOKED_V2
@show fn every_stored_format_of_a_concert_has_a_sample

@line const SEAT_BOOKED_V1
**A sample of every stored format**, as literal JSON, written once and never regenerated from the code.

@block assert_every_format_has_a_sample::<ConcertEvent>
**A format without a sample fails the test.** So does a sample of a format that no longer exists.
```

The state of the aggregate, the views and the tasks that carry the changed value change with the event, and such a
release has an order: section "An event changes" of `doc/typical_scenario.md` and rules 19-25 of
`.claude/rules/cqrsx-application.md`. Guarantees G-40, G-41 and G-43 of `doc/guarantees.md`. The code of this page
is `demo/event-versions-example`: the box office before the release and after it, side by side.
