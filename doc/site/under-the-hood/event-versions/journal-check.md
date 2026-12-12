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
the example that command is `cargo run -- check-journal`.

<WhatIf scene="journal-check" />

The example runs no rollback. In its test of release 2 the first command on `metallica` cancels `A1`: event 12, a
`BookingCancelled` of version 2. Brought back after it, release 1 would report that event as
`metallica #12 BookingCancelled v2: unknown_format`, a line of the form `<aggregate> #<event> <type> v<version>: <kind>`.
The check is a mode of the example's process:

```scene demo/ticketing-example/back-end/src/main.rs
@lines async fn check_journal() -> ExitCode {
@lines match check_journals().await {
@lines Ok(checks) => {
@lines if all_readable(&checks) .. FailureCause::Defect.exit_code()

@line match check_journals().await
**The release runs the check**: a mode of the application, not of the engine.

@line FailureCause::Defect.exit_code()
**A journal the build cannot read ends with the code 70**: the code does not go out.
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
has no handler for stays pending: the old build warns about it in its log, and nothing runs it.

Guarantees G-42, G-43 and G-44 of `doc/guarantees.md`.
