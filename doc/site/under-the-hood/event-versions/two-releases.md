---
aside: false
pageClass: wide
---

# Two releases at once

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if nodes of release 1 still run when release 2 writes its first `SeatBooked` of version 2, with a price in cents?
A **node** is one running process of a build. While a release goes out, nodes of both releases may work over one
database. Nothing is corrupted: release 1 stops at every event it cannot read. That stop is safe, and it is the
reason the old nodes are stopped first.

There is **no compatibility forward**: a build reads only the formats its code lists. Release 1 knows `SeatBooked`
of version 1 only.

<WhatIf scene="two-releases" />

A [task](/reference/task) that carries a changed value gets a version of its own, and the handler of the old version
stays:

```scene demo/ticketing-example/back-end/src/fan/application/record_ticket.rs
@lines #[task(name = "record_ticket", version = 2)]
@lines #[task(name = "record_ticket", version = 1)]
@lines pub async fn record_ticket_v1(
@lines price_cents: u64::from(price) * 100,

@line #[task(name = "record_ticket", version = 2)]
**The new version** carries cents. It is a type of its own, not a step: a task in the queue is never translated, and
the handler of its own version runs it.

@line pub async fn record_ticket_v1(
**The handler of version 1 stays** while the queue may hold such a task: pending, in work, or failed and to be
requeued.

@line price_cents: u64::from(price) * 100,
**The old task carries whole euros.** Its handler converts them and records the same ticket as version 2.
```

- **What keeps the data right.**
  - The old node uses no snapshot of the new code, and none that folds an event it cannot read.
  - The old node refuses the commands of an aggregate that holds such an event.
  - The old node gives up a view it cannot feed, so that a node of the new release can take the view.
- **What still goes wrong in the window**, while both releases run:
  - The old node answers `Unavailable` for those aggregates.
  - Task handlers on the old node send commands to those aggregates, spend their attempts and end failed.
  - An aggregate that both releases serve replays its whole history at every switch between them, because each
    release takes the other's snapshot as foreign.
  - An old node that stops does not come back: a build does not start over a journal that holds a format it does
    not read, nor over a queue that holds a task of a version it has no handler for.
- **The order of a release**: stop the nodes of the old build, then start the new one. A rolling restart, blue/green
  and a canary all run both releases at once, so they leave the window open.
- **The pause grows from node to node.** A node that gives up a view waits before it claims the view again. The pause
  doubles with every failure, from 0.5 s up to 10 s. The count of failures is kept in the row of the view's
  checkpoint, so two old nodes that pass the view between them do not start again from 0.5 s.

Guarantees G-23, G-24, G-43, G-44 and G-46 of `doc/guarantees.md`.
