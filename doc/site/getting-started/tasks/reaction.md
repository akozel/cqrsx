---
aside: false
pageClass: wide
---

# A reaction

A **task** is work that must happen after an [event](/getting-started/events/event): a command to another aggregate, an e-mail. A command
changes one aggregate only, so a booked seat reaches the fan's ledger as a task. A **reaction** names the
tasks that follow an event.

<TermPath path="tasks" :lit="['reaction', 'task']" />

```scene demo/ticketing-example/back-end/src/concert/application/reactions.rs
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

```scene demo/ticketing-example/back-end/src/fan/application/record_ticket.rs
@lines #[task(name = "record_ticket", version = 2)] .. pub struct RecordTicketV2 {

@line #[task(name = "record_ticket", version = 2)]
**Its name and version**: the queue keeps the task by them.
```

The task carries the price, so it got version 2 together with the event; the handler of version 1 stays while the
queue may still hold such a task ([An event changes](/getting-started/events/versions)).

## Committed with the event

```scene demo/ticketing-example/back-end/tests/aggregate.rs
@lines assert_eq!(planned, ["record_ticket v2"]); .. cqrsx.outbox().unwrap().tasks().len(), 1

@line assert_eq!(planned, ["record_ticket v2"]);
**Planned** by the reaction, in the answer of the command.

@line cqrsx.outbox().unwrap().tasks().len(), 1
**Waiting in the outbox.** The event and its task were written together: a sold seat without its
follow-up cannot exist.
```
