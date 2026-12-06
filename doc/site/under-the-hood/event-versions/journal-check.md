---
aside: false
pageClass: wide
---

# Before a deploy or a rollback

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if the new build cannot read something the journal holds, such as a version that was removed or a type that was
renamed? Ask the build before it serves. It reads the whole journal and reports what it found.

The **check of a journal**, `Cqrsx::check_journals()`, reads the journal of every aggregate type the modules of the
build register. It decodes every event by the same call the readers use, and it writes nothing. Its report names:

- the stored formats, each with its number of events;
- the events the build cannot read;
- the longest history.

The build does not run the check by itself at start-up; the release runs it, as a command of the application. In
the example that command is `release-2 check-journal`.

<WhatIf scene="journal-check" />

A rollback in the example, closed by one event of version 2. Release 2 announced the concert `r` and booked a seat
in it, a `SeatBooked` of version 2. Then release 1 checks the journal:

```scene demo/event-versions-example/tests/rollback.rs
@lines async fn a_rollback_after_the_first_event_of_the_new_version_is_closed
@lines let checks = one.cqrsx.check_journals().await.unwrap();
@lines assert!(journal_report(&checks).contains("r #2 SeatBooked v2: unknown_format"));
@lines Err(CommandError::Unavailable)

@line let checks = one.cqrsx.check_journals()
**The old build checks the journal** it would be rolled back onto.

@line contains("r #2 SeatBooked v2: unknown_format")
**The report names the row**: the concert `r`, its event #2, the format and the kind of the failure.
```

Before the release:

1. **Samples pass.** There is a sample of every stored format and of the state of every aggregate (rule 22).
2. **The new build reads the journal.** No event is unreadable, and no type that has long been written reports zero
   events. `Aggregate::TYPE` is the name the journal keeps events under. If it is renamed, the build finds an empty
   journal, every aggregate looks new, and nothing fails.
3. **The longest history replays in time.** The snapshots of the old release are not used, so the first command of
   every aggregate of a changed type replays its whole history. The longest history decides the slowest such
   command, and it is held in memory at once.

The release: stop the old nodes, then start the new ones. Rebuild and verify the views whose meaning changed. Keep
the handlers of old task versions.

A rollback: run the check of the old build first. Look at the queue of tasks too. A task of a version the old build
has no handler for stays pending, and nothing reports it.

Guarantees G-42 and G-43 of `doc/guarantees.md`.
