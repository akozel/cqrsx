---
aside: false
pageClass: wide
---

# A crash during a commit

What if the connection to the database breaks while an event is being written? The write may have
landed or not, and nobody in the process can tell which.

Such a write has an **unknown outcome**. The [command executor](/reference/command-executor) does not
guess and does not retry: it answers `503 unavailable`. The caller repeats the command under the same
[command id](/reference/command-id), and the journal tells which way the write went.

<WhatIf scene="crash-in-commit" />

- **A repeat settles it.** If the first write landed, the repeat is a duplicate; if not, the repeat is
  applied now. Either way the seat is booked once.
- **A caller does not cancel a command in flight.** A cancelled command may still land, and its caller
  learns nothing; only a repeat under the same id tells.

Guarantee G-10 of `doc/guarantees.md`.
