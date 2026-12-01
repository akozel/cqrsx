---
aside: false
pageClass: wide
---

# One attempt

What if the process stops after the event is written and before its task is? There is no such moment:
an attempt writes everything at once.

An **attempt** is the work of the [command executor](/reference/command-executor) on one command: load
the aggregate, compare the command id with the loaded events, decide, plan the tasks, write. A
**snapshot** is the state of the aggregate as of one event, kept so that a load does not read the whole
history.

<WhatIf scene="one-attempt" />

- **One load.** The snapshot and the events after it; a snapshot is taken every ten events
  (`TICKETING_SNAPSHOT_EVERY`).
- **One event.** The decision answers one event or a rejection, never two events.
- **Tasks are planned, not run.** The [reaction](/getting-started/tasks/reaction) of the aggregate names
  the tasks that follow the event; the tasks run later.
- **One write, all or nothing.** The event, the snapshot when one is due and the tasks go in one
  statement. A task without its event is never written.

Guarantees G-04, G-06 and G-07 of `doc/guarantees.md`.
