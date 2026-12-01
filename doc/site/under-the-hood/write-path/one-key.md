---
aside: false
pageClass: wide
---

# Two commands for one key

What if two fans ask for the same seat at the same moment? Both commands go to one concert, and the
concert must see them one after the other.

The **lock** of an aggregate lets one command of that aggregate run at a time, first in, first out.
Every process keeps the locks of its own [command executor](/reference/command-executor); the commands
of different concerts run in parallel.

<WhatIf scene="one-key" />

- **The second command sees the first.** It loads the state after the first command's event, so the
  rules answer it, not a conflict.
- **A wait has limits.** A command waits at most 1 s, behind at most 128 others; past either limit the
  answer is `503 unavailable`, with nothing loaded or written. A repeat under the same command id is safe.
- **The lock holds through the retries** of a command, so the next command never sees a half-done one.
- **The lock lives in one process.** Between two processes only the event store decides:
  [Two processes, one aggregate](/under-the-hood/write-path/two-processes).

Guarantees G-01, G-02 and G-03 of `doc/guarantees.md`.
