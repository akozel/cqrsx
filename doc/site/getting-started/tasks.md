---
aside: false
pageClass: wide
---

# Tasks

A **task** is work that must happen after an [event](/getting-started/events): a command to another aggregate,
an e-mail. A command changes one aggregate only, so a booked seat reaches the fan's ledger as a task. A
**reaction** names the tasks that follow an event. A **task handler** does the work of one type of task and
answers done, retry or fail.

<TermPath path="tasks" :lit="['reaction', 'task', 'handler']" />

## A reaction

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
queue may still hold such a task ([Changing an event](/changes/event)).

### Committed with the event

```scene demo/ticketing-example/back-end/tests/aggregate.rs
@lines assert_eq!(planned, ["record_ticket v2"]); .. cqrsx.outbox().unwrap().tasks().len(), 1

@line assert_eq!(planned, ["record_ticket v2"]);
**Planned** by the reaction, in the answer of the command.

@line cqrsx.outbox().unwrap().tasks().len(), 1
**Waiting in the outbox.** The event and its task were written together: a sold seat without its
follow-up cannot exist.
```

## A task handler

The work of a task handler is one command to another aggregate, or one effect outside: an e-mail.

### A command to another aggregate

```scene demo/ticketing-example/back-end/src/fan/application/record_ticket.rs
@lines #[task_handler] .. pub async fn record_ticket(
@show async fn record(

@line pub async fn record_ticket(
**The handler asks for what it needs**: the task, and a `TaskCommand` to run one command.

@line command.execute::<Fan>(&fan_id, record).await.into()
**One command** to the fan's ledger, under the id of the task: a task delivered twice changes the ledger
once. `into` makes the answer a result: accepted or a duplicate is done, a conflict is retried, a
rejection fails the task.
```

### An effect: an e-mail

```scene demo/ticketing-example/back-end/src/fan/application/send_e_ticket.rs
@show pub async fn send_e_ticket(

@line pub async fn send_e_ticket(
**The mail service** is provided by the [module](/getting-started/configuration).

@line Ok(()) => TaskResult::done(),
**Done**: the task leaves the queue.

@line Err(refused) => TaskResult::retry(
**Retry** after the pause of the task's policy, until its attempts run out.
```

The module gives each type of task its handler and its policy: `.task(send_e_ticket, policies.mail)`.
`tests/tasks.rs` follows a booking through both tasks, with a mail service that refuses twice.
