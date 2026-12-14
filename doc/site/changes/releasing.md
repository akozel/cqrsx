---
aside: false
pageClass: wide
---

# Releasing

A release replaces the code over a database that stays. A build reads the formats of its own code and no
others, so two releases never run at once. The release takes four steps:

1. **Stop** the nodes of release 1.
2. **Start** the build of release 2. Before the build serves, it checks what the database holds.
3. **Rebuild** the views that need it ([Rebuilding a view](/changes/views-and-queries/rebuild)).
4. **Remove** the old shapes in the next release: a handler whose tasks are done, a field no document holds.

## The check at the start

The build compares the formats of the stored events with the ones its code reads, and the tasks that may still
run with its handlers. A stored format the code does not know stops the start: the build names the format and
the process ends with the code 70.

<FormatWalk scene="events" />

The application writes nothing for the check: it runs inside `serve`. How the check asks the database:
[What a build checks when it starts](/drafts/start-check).

```scene demo/ticketing-example/back-end/src/main.rs
@show async fn main

@line .serve(cqrsx_framework::axum::server)
**The check runs here.** The build opens the database, asks for the stored formats and only then serves.

@line error.exit_code()
**70 for a stored format the build does not read**: the code must change, not the moment.
```

## The way back

A rollback starts the build of release 1 again, and the same check decides it:

<EventStrip scene="rollback" />

## What the engine does not check

- **A meaning.** A field that keeps its name and changes its unit reads well everywhere.
- **The JSON of the events.** The start compares formats only: a sample finds a payload that no longer parses.
- **A second release that runs.** A rolling restart, blue/green and a canary run both releases at once:
  [Two releases at once](/under-the-hood/event-versions/two-releases).
