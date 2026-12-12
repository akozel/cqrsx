---
aside: false
pageClass: wide
---

# Before a deploy or a rollback

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if the journal holds something a build cannot read, such as a version that was removed or a type that was
renamed? A build answers when it starts.

**At its start** a build compares the formats the journal holds with the formats its code lists, for every aggregate
type its modules register, and reads no event. A format outside the list stops the start: the build names the
aggregate type and the format, and the process ends with the code 70.

<WhatIf scene="journal-check" />

The example runs no rollback. In its test of release 2 the first command on `metallica` cancels `A1`: event 12, a
`BookingCancelled` of version 2. Brought back after it, release 1 would not start:
``the journal of `Concert` holds formats this build does not read: BookingCancelled v2``.

Before the release:

1. **Samples pass.** There is a sample of every stored format and of the state of every aggregate (rule 22). The
   samples show that every stored format still parses: the start of a build reads no event.
2. **The longest history replays in time.** The snapshots of the old release are not used, so the first command of
   every aggregate of a changed type replays its whole history. The longest history decides the slowest such
   command, and it is held in memory at once.

The release: stop the old nodes, then start the new ones. The log of the start names every aggregate type with the
number of its stored formats. `Aggregate::TYPE` is the name the journal keeps events under: if it is renamed, the
build finds an empty journal, every aggregate looks new, and nothing fails. Rebuild and verify the views whose
meaning changed. Keep the handlers of old task versions.

A rollback: start the old build. It does not start over a journal that holds a format it does not read. Look at
the queue of tasks too. A task of a version the old build
has no handler for stays pending: the old build warns about it in its log, and nothing runs it.

Guarantees G-43, G-44 and G-46 of `doc/guarantees.md`.
