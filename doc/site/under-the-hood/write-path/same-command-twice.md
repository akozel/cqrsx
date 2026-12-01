---
aside: false
pageClass: wide
---

# The same command twice

What if the answer to a command is lost, and the caller sends the command again? The repeat must not
book a second seat.

Every command carries a [command id](/reference/command-id) chosen by its caller; over HTTP it is the
header `Idempotency-Key`. A repeat is a **duplicate**: the same command id on the same aggregate. The
event store keeps the command id with the event and holds at most one event per command id of an
aggregate, so a duplicate writes nothing and is answered with the number of the event that applied it.

<WhatIf scene="same-command-twice" />

- **The id decides, not the content.** The same id with another body is still a duplicate; the same id
  on another concert is a new command.
- **A rejected command wrote nothing**, so its id is decided again: a seat freed since then may be booked
  by the repeat.
- **The repeat pays, not the first run.** An accepted command reads nothing to check its id; only an
  attempt that wrote nothing looks its id up.
- **Without the header** every request gets a new id, and two requests are two commands.

Guarantee G-39 of `doc/guarantees.md`.
