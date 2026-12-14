---
aside: false
pageClass: wide
---

# What a build checks when it starts

::: warning Draft
Ideas only: how the start of a build compares what the database holds with what the code reads.
:::

A **format** is a name and a version: `SeatBooked` version 2, `record_ticket` version 1. Every stored event and every
stored task carries its format in two columns, beside its JSON. When a build starts, it compares two sets of formats
with its code, and nothing else:

- the formats of the **events** the event store holds, with the formats the code reads;
- the formats of the **tasks** that may still run, with the task handlers the code has.

A stored format the code does not know stops the start. The check reads no event and no JSON of a task: the
database answers from its indexes, one question per format.

What the start does not compare: a snapshot is checked each time it is loaded, a document of a view carries no
format, and the JSON of an event is parsed only when the event is read. Before the comparison the start also asks
whether the database has the tables and the indexes of cqrsx. That is the shape of the database, not what it holds.

## Events

### What the code reads

The application declares the version of an event on its struct and lists the events of an aggregate in one enum.
cqrsx makes the list of formats from these declarations. For `Concert` the list is `ConcertAnnounced` 1, `SeatBooked`
1 and 2, `BookingCancelled` 1 and 2.

<div class="scene-pair"><div class="scene-pair__grid">

```scene demo/ticketing-example/back-end/src/concert/domain/events.rs
@show pub enum ConcertEvent

@line SeatBooked(SeatBooked),
**A variant per event.** The enum is the whole list of what a concert reads.
```

```scene demo/ticketing-example/back-end/src/concert/domain/events/seat_booked.rs
@show pub struct SeatBooked

@line #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
**Two formats from one line**: `SeatBooked` 2, and through `previous` the format of `SeatBookedV1`, `SeatBooked` 1.
```

</div></div>

### What the event store holds

The table of the events has an index over the aggregate type, the event type and the event version. Its entries
stand in the order of their format, so the events of one format stand together. To list the formats, the database
does not read the events. It takes the first entry of the index, and then **jumps**: the first entry above the format
it holds. A jump is one descent into the index. The walk ends when nothing is above.

The figure shows the events of the concerts after release 2 has worked for a while, and three builds that start
over them:

<FormatWalk scene="events" />

The cost follows the number of formats, not the number of events. A plain list of distinct values would read every
event.

### The comparison

The check runs once for every aggregate type the modules register, an aggregate or the aggregate of a view:

- A stored format **outside the list** stops the start. The build names the aggregate type and every such format.
- A format of the list that is **not stored** is no error: nobody has written it yet.
- A type that passes is logged with the number of its stored formats. A type with 0 stored formats has no events:
  a new aggregate type, or the sign of a renamed one.

### In the application

The application writes nothing for the check: it runs inside `serve`, before the first command. A refusal is the
error of the start, and the process ends with the code 70, a defect: a new start will not help.

```scene demo/ticketing-example/back-end/src/main.rs
@show async fn main

@line .module(concert::module) .. .module(fan::module)
**The modules name what is checked**: their aggregates, their views and their task handlers.

@line .serve(cqrsx_framework::axum::server)
**The check runs here.** The build opens the database, asks for the stored formats and only then serves.

@line error.exit_code()
**70 for a stored format the build does not read**: the code must change, not the moment.
```

The check sees a version or an event type the code does not list: a rollback to a build without it, an event type
removed or renamed. It does not see JSON that no longer parses, nor an event that another node writes after the
start.

## Tasks

### What the code runs

A task handler runs the tasks of one format. The module registers a handler for every version it still runs:

```scene demo/ticketing-example/back-end/src/fan.rs
@lines Ok(Module::new("fan") .. .task(issue_refund_v1, policies.mail)

@line:plum .task(record_ticket, policies.step)
**The handler of `record_ticket` 2**, the version release 2 writes.

@line:grey .task(record_ticket_v1, policies.step)
**The handler of `record_ticket` 1** stays while the queue may hold a task of release 1.
```

### Which tasks count

Only a task that **may still run** counts:

- a task that waits, whatever its time;
- a task in work;
- a task that failed in the last three days, unless its handler refused it. Such a task may be returned to the queue.

A completed task does not count. Nor does a task its handler refused: the handler read the task and said no.

### What the queue holds

The queue answers the same way, in one statement. It walks the index of the pending tasks from format to format,
then the index of the failed tasks, where the first entry of a format is its latest failure. The tasks in work are
few, and are read whole.

<FormatWalk scene="tasks" />

### The comparison

- A stored version of a task the build handles, **without a handler of that version**, stops the start. The build
  names every such format with the state of its tasks, and the process ends with the code 70.
- A task type the build has **no handler for at all** belongs to another process: the build starts and logs a
  warning.
- A build without task handlers does not ask the queue.

The check sees what is stored when it reads. A task planned after the start is seen by the next start, and nothing
checks the queue while the process runs.

Guarantees G-44, G-45 and G-46 of `doc/guarantees.md`.
