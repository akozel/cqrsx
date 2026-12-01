---
aside: false
pageClass: wide
---

# Two processes, one aggregate

What if two copies of the application take commands for one concert? The lock of one process does not
reach the other, so both may load the same state.

The [event store](/reference/event-store) makes an **optimistic check**: an event is keyed by its
aggregate and its number, and of two writers of event #8 the second finds #8 taken. That is a
**conflict**: nothing of the losing attempt is written, and the attempt starts over on the fresh state.

<WhatIf scene="two-processes" />

- **The whole attempt is repeated**: load, decide, plan the tasks.
- **Three attempts in all**, with a pause of about 5 ms before the second and 10 ms before the third.
  After the third conflict the answer is `409 conflict`, and the caller repeats later.
- **A conflict over the same command id** ends as a [duplicate](/under-the-hood/write-path/same-command-twice),
  without another attempt.
- **One command executor per aggregate type and process.** Inside a process the lock orders the commands,
  so a conflict comes only from another process.

Guarantees G-05 and G-11 of `doc/guarantees.md`.
