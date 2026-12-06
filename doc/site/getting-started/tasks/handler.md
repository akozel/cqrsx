---
aside: false
pageClass: wide
---

# A task handler

A **task handler** does the work of one type of [task](/getting-started/tasks/reaction) and answers done,
retry or fail. The work is one
command to another aggregate, or one effect outside: an e-mail.

<TermPath path="tasks" lit="handler" />

## A command to another aggregate

```scene demo/ticketing-example/src/fan/application/record_ticket.rs
@lines #[task_handler] .. pub async fn record_ticket(
@lines command.execute::<Fan>(&fan_id, record).await.into()

@line pub async fn record_ticket(
**The handler asks for what it needs**: the task, and a `TaskCommand` to run one command.

@line command.execute::<Fan>(&fan_id, record).await.into()
**One command** to the fan's ledger, under the id of the task: a task delivered twice changes the ledger
once. `into` makes the answer a result: accepted or a duplicate is done, a conflict is retried, a
rejection fails the task.
```

## An effect: an e-mail

```scene demo/ticketing-example/src/fan/application/send_e_ticket.rs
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
