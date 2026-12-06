---
aside: false
pageClass: wide
---

# A snapshot of another release

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if release 1 computed the stored [snapshot](/under-the-hood/write-path/one-attempt) of a concert? The state of a
concert keeps the price of every booking. Release 1 keeps it in whole euros, `"price":80`; release 2 keeps it in
cents, `"price_cents":8000`. Release 2 must not take that state as its own.

In the example the field was renamed, so the JSON of release 1 would not even parse as the state of release 2. That
is luck. If the field had kept the name `price` with the new meaning, the JSON would parse: 80 euros would read as
80 cents, and a refund would be a hundred times too small, with no error.

The **format of a snapshot** says what code computed the snapshot, in two halves around `|`. The snapshot is refused
by its format before its JSON is read.

- Before `|`: the version of the aggregate's state and the formats of its events above version 1. This half is the
  same for every snapshot of one build. The version of the state is `STATE_VERSION`, a number the aggregate
  declares, 1 by default.
- After `|`: the formats of the events the snapshot folds.

<WhatIf scene="snapshot-format" />

The scenario tests of the example read these formats from the database, with the revision of the snapshot and the
number of the event it was taken at:

```scene demo/event-versions-example/tests/rollout.rs
@lines Some(("v1|ConcertAnnounced.1;SeatBooked.1".to_owned(), 1, 2)),
@lines "v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.2"

@line Some(("v1|ConcertAnnounced.1;SeatBooked.1"
**Release 1**: state version 1 and no event above version 1. The state folds an announcement and a booking, both
of version 1.

@line "v2;BookingCancelled.2;SeatBooked.2|
**Release 2**: state version 2, and the two events that changed are at version 2. The state folds a booking of
release 1 and a cancellation of release 2.
```

- **The first half names the chains** because a new version may change what an old event means: release 2 reads
  `SeatBooked` of version 1 as cents. A state that older code folded holds the old meaning, so no snapshot of older
  code is used.
- **Version 1 is left out of the first half.** An event of version 1 has no chain, and its meaning has not changed.
  So a new type of event changes no first half, and the snapshots of aggregates that never had it stay good.
- **The second half names what is folded** because the first half stays the same when a type is added. A node of the
  old release must not use a state that folds an event it cannot read. Snapshots that fold no such event stay good
  for both releases, and that keeps a rollback open.
- **`STATE_VERSION` is raised by hand** when the state may differ for the same events: its type or `apply` changed,
  or a step was corrected. Release 2 raises it to 2, because its state keeps cents. Nothing else in the format would
  show such a change. The sample of the state folds a literal history and compares the result with a literal JSON;
  it fails on such a change and asks for the version to be raised.
- **The cost is one replay per aggregate**: the whole history at its first command that commits, about 0.4 µs an
  event. The check of the journal names the longest history beforehand.

Guarantees G-07 and G-41 of `doc/guarantees.md`.
