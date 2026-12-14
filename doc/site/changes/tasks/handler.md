---
aside: false
pageClass: wide
---

# Changing a task

A [task](/getting-started/tasks) is stored: it waits in the queue from its event **until it is done**.
A task that release 1 planned may run in release 2, so a task has a **version**, as an event has.

<Lifetimes lit="done" />

## What is free

A new type of task with its [handler](/getting-started/tasks#a-task-handler). The body of a handler changes freely
too: the tasks that wait are run by the new body.

## In code

A task whose fields change gets a new version. Unlike an event, a task is never converted: the handler of the
old version stays and does the work of the old task.

```scene demo/ticketing-example/back-end/src/fan/application/record_ticket.rs
@lines #[task(name = "record_ticket", version = 1)] .. pub struct RecordTicketV1 {
@lines pub price: u32,
@lines pub async fn record_ticket_v1(
@lines price_cents: u64::from(price) * 100,

@line #[task(name = "record_ticket", version = 1)] .. pub struct RecordTicketV1 {
**The task of release 1** keeps its version and its struct, as the queue holds it.

@line pub async fn record_ticket_v1(
**The handler of version 1 stays** and is registered beside the handler of version 2.

@line price_cents: u64::from(price) * 100,
**The old task becomes the command of today**: euros × 100.
```

<ShapeChange scene="task" />

## When the old leaves

The handler of version 1 leaves in a release after the one that stopped planning version 1, once the queue holds
no such task: none that waits, none in work, none that failed in the last three days.

<FormatWalk scene="tasks" />
