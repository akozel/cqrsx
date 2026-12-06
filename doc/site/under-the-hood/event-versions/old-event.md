---
aside: false
pageClass: wide
---

# An old event, read today

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if the journal holds an event that older code wrote in an older shape? Every reader still gets the event in its
current shape: the old row is translated when it is read and is never rewritten.

The **format** of a stored [event](/reference/event) is its name and its version, kept in two columns beside its
JSON. The **chain** of an event is its versions: each struct names the one before it (`previous`), and a **step**
turns one version into the next.

The chapter follows one change of `demo/ticketing-example`, a box office. A **release** is a version of the
application's code that goes out, and its **build** is the program made of it. Release 1 keeps prices in whole euros:
Dino's booking of seat A1 costs 120, and the event `SeatBooked`, version 1, is stored as
`{"seat":"A1","fan_id":"dino",…,"price":120}`. Release 2 sells the rows D and E at 50.90, which whole euros cannot
hold, so it keeps prices in cents: its `SeatBooked` is version 2, `"price_cents":12000` for the same seat. The
databases of the example start with the state release 1 left (`db/`), so the journal of a concert sold by both
releases holds both versions.

<WhatIf scene="old-event" />

A step is written once. It is a `From`, or a `Step` when it needs the envelope of the row: the aggregate, the
number of the event, the instant it was written, its metadata.

```scene cqrsx/cqrsx-core/src/domain/event.rs
@show pub trait Step<P>: Sized
@show impl<P, E: From<P>> Step<P> for E

@block pub trait Step<P>: Sized
**One step of a chain.** When a struct names its `previous` and no step is written, the code does not compile, and
the error names the step to write.

@block impl<P, E: From<P>> Step<P> for E
**Every `From` is a step.** One pair of versions has one step, either way.
```

- **One place decodes.** These readers all turn a row into an event by one function, so they cannot disagree: the
  load of an aggregate, the live feed and the rebuild of a view, the history of an aggregate, the verification of a
  view and the check of a journal.
- **The compiler checks the shape of the chain**: the first version is 1, each `previous` is exactly one less, every
  pair has its step, and no two events of an enum share a format.
- **Steps add up.** A third version would read a row of version 1 through two steps, 1 → 2 → 3. Each step is
  written once, in the release that adds its version.
- **A step is total.** It gives an event for every stored value and cannot refuse. When it cannot compute a value,
  the new version says "unknown" explicitly. For example, a field the old event never had is an `Option` and stays
  `None` for old rows.
- **The rest of the code sees one version.** The variant `ConcertEvent::SeatBooked(SeatBooked)` does not change:
  `apply`, the views and `decide` know only the current struct, in cents.
- **The compiler does not see the value.** It checks that a step exists, not that 120 euros become 12 000 cents. A
  wrong step or an edited old struct is caught only by **samples**: tests over literal JSON of every stored format
  ([An event changes](/getting-started/events/versions)).

Guarantees G-34 and G-40 of `doc/guarantees.md`.
