---
aside: false
pageClass: wide
---

# A reaction

A **task** is work that must happen after an [event](/getting-started/events/event): a command to another aggregate, an e-mail. A command
changes one aggregate only, so a booked seat reaches the fan's ledger as a task. A **reaction** names the
tasks that follow an event.

<TermPath path="tasks" :lit="['reaction', 'task']" />

```scene demo/ticketing-example/src/concert/application/reactions.rs
@lines impl Reactions for Concert { .. match decided.event {
@lines ConcertEvent::ConcertAnnounced(_) => {}
@show ConcertEvent::SeatBooked(booked) => then.task(

@line ConcertEvent::ConcertAnnounced(_) => {}
**Nothing** follows an announcement.

@block ConcertEvent::SeatBooked(booked) => then.task(
**A booked seat** plans `record_ticket`. Everything the task needs comes from the fact: a reaction reads
nothing and calls nobody.
```

A task is declared as data, with a name and a version, as an event is:

```scene demo/ticketing-example/src/fan/application/record_ticket.rs
@lines Task)] .. pub struct RecordTicketV1 {

@line #[task(name = "record_ticket", version = 1)]
**Its name and version**: the queue keeps the task by them.
```

## Committed with the event

```scene demo/ticketing-example/tests/aggregate.rs
@lines assert_eq!(planned, ["record_ticket v1"]); .. cqrsx.outbox().unwrap().tasks().len(), 1

@line assert_eq!(planned, ["record_ticket v1"]);
**Planned** by the reaction, in the answer of the command.

@line cqrsx.outbox().unwrap().tasks().len(), 1
**Waiting in the outbox.** The event and its task were written together: a sold seat without its
follow-up cannot exist.
```
