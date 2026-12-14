---
aside: false
pageClass: wide
---

# Where an event came from

What if someone asks why a ticket is in the ledger of a fan? The journal answers: every event names the
command that wrote it and the chain of work that command belongs to.

Every event carries three fields of the framework: `command_id`, the [command id](/reference/command-id)
of its command; `correlation_id`, the **chain**, the id of the first command of the work; and
`recorded_at`, the time of its commit. The application's own metadata is kept apart, and the framework
never reads it.

<WhatIf scene="causation" />

- **A command from outside starts a chain**: its chain is its own id.
- **The command of a [task](/getting-started/tasks#a-task-handler) continues the chain.** Its id is the id of
  the task, derived from the command that planned the task, so a task delivered twice is a duplicate too.

Guarantees G-12 and G-13 of `doc/guarantees.md`.

## What is not promised

- **One command changes one aggregate.** Two aggregates never change in one write: the second change
  follows as a task.
- **No lock between processes.** Only the optimistic check of the event store orders them.
- **The caller repeats.** The engine retries only a conflict, three times in all; after `409` or `503`
  the caller repeats, under the same command id.
