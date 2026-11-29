# A typical application on cqrsx

This guide describes the API implemented by the framework. A complete running application is
[Encore](../demo/encore/README.md); the standalone [quick start](../cqrsx/cqrsx-framework/README.md#quick-start) exercises the same
shape in memory. The detailed contracts and lower-level components are in [Components](components.md).

## Overview and module boundaries

An application contains modules such as a concert box office and a fan's ledger. Each module owns its
domain (aggregate, commands, events and rules), application (reactions, tasks, views), and presentation
(HTTP routes by transport and kind of framework entry). A file inside a module is named by its role (`domain/aggregate.rs`,
`domain/commands/`, `domain/events/`), never by a name its path already says. A module root registers its pieces. Shared
contracts and infrastructure live outside the modules; modules do not reach into each other's
internals. The framework assembles their components; it does not decide business rules. See the [concert root](../demo/encore/back-end/src/concert.rs),
[fan root](../demo/encore/back-end/src/fan.rs), and [architecture tests](../demo/encore/back-end/tests/architecture.rs).

## Aggregate, events and typed ID

An `Aggregate` has an `Id`, command, event, error and rules type. It starts with `Default` and `apply`
folds a committed event into its state. A typed ID's `Display` supplies the journal key. `Event` and
`Events` derive the persisted name and version for facts and their aggregate enum. A snapshot and the
events after it restore the state. See [Concert](../demo/encore/back-end/src/concert/domain/aggregate.rs)
and [Fan](../demo/encore/back-end/src/fan/domain/aggregate.rs).

## Commands and decisions

Each command implements `Decide<A>`: given the current aggregate and its rules it returns one event or a rejection,
without side effects. `Command` and `Decide` derive, for an aggregate's enum of commands, the information the
framework needs and the routing of the decision; `Rejection` supplies a code and parameters. A caller uses
`cqrsx.execute::<A>(&id, command_id, command)` (`command_id` is the id of the command; an entry point that is given
none makes one with `CommandId::generate()`; `cqrsx.with_metadata(..)` adds the application's metadata); inside a
task, `command.execute::<A>` of its `TaskCommand` continues the task's chain under the task's id. The executor
serializes commands per key in a process; an optimistic conflict across processes reloads and retries the decision. A
command id the aggregate's journal already holds is answered `CommandError::Duplicate { sequence }` and writes nothing;
a task handler turns it into done (`TaskResult::from`). See
[BookSeat](../demo/encore/back-end/src/concert/domain/commands/book_seat.rs).

## Reactions and commit

`Reactions::react` is a pure, synchronous match over an aggregate's events. A reaction receives a `Decided` and adds
follow-up tasks with `Then::task`; it does not execute them or do I/O. The framework plans again on a conflict and
commits the event, optional snapshot and tasks atomically. Rejections and duplicates publish no tasks. Every event
stores the command's id, the id of its chain and the time of its commit; the tasks carry the ids of the command and of
the chain. See [concert reactions](../demo/encore/back-end/src/concert/application/reactions.rs) and [fan
reactions](../demo/encore/back-end/src/fan/application/reactions.rs).

## Task handlers, policies and dependencies

A versioned `Task` and its `#[task_handler]` live near the step they describe. The handler receives the task, a
`TaskCommand` when it runs a command, a `TaskContext` when needed, and dependencies by type. Module roots supply
dependencies and register every handler with its policy (`module.task(handler, policy)`): the policy provides the
attempt budget and the retry pause. A policy is a `Copy` value, so tasks of one module or of several share one by
passing it (the fan module keeps its two in [policies](../demo/encore/back-end/src/fan/application/policies.rs)). The shared
handler returns done, retry or fail; an external effect must be repeat-safe because delivery is at least once. The
task ID is suitable as an idempotency key, and it is the id of the task's command: a task delivered again is answered
a duplicate, so the aggregate applies the command once. See
[record_cancellation](../demo/encore/back-end/src/fan/application/record_cancellation.rs),
[issue_refund](../demo/encore/back-end/src/fan/application/issue_refund.rs), and [fan module](../demo/encore/back-end/src/fan.rs).

## Views and queries

A `View<A>` names a collection and folds events from one aggregate stream. The framework keeps a
checkpoint and applies events per key in order. A view document remembers its last applied sequence:
duplicate delivery is skipped and a gap stops the write; the processor can rebuild from history.
One collection has one projection. The framework offers get, list and range queries and operations such
as status, rebuild and verify. Verify compares each document with the fold of its applied history. Rebuild and
verify are behind the framework's feature `operation-utils`; status and lag are not.
See [concert hall](../demo/encore/back-end/src/concert/application/views/concert_hall.rs) and
[fan wallet](../demo/encore/back-end/src/fan/application/views/fan_wallet.rs).

## Bootstrap and configuration

The same module registrations are assembled over in-memory stores in a test (`event_store(InMemory)`,
`projections(InMemory)`) and over PostgreSQL and MongoDB in the process (`event_store(Postgres)`,
`projections(MongoDb)`); the builder has no default store and refuses to build without them. For a durable
application, `Cqrsx::from_env("ENCORE")` reads framework and module keys with that prefix; `OUTBOX_*`
remain unprefixed. `.defaults(DEMO_DEFAULTS)` supplies application defaults only when a variable is
absent. Register `Postgres`, `MongoDb` and module roots, then `serve(cqrsx_framework::axum::server)` with the `axum` feature (any other server fits `serve` too). `Setup`
provides module-local configuration and framework settings, not shared infrastructure. The exact running
assembly is [main.rs](../demo/encore/back-end/src/main.rs); configuration and feature flags are in the
[README](../cqrsx/cqrsx-framework/README.md#configuration).

## Cancellation to refund

1. The HTTP endpoint sends `CancelBooking` to the concert. Its decision emits `BookingCancelled`; the
   concert reaction plans `RecordCancellation`, committed with that event.
2. The task handler commands the fan ledger. If the cancellation arrives before its ticket, the step
   retries; once accepted it emits `TicketCancelled` and the fan reaction plans `IssueRefund`.
3. The refund handler invokes the mail service with an idempotency key derived from the cancellation ID. Its type's policy
   determines retry pauses and budget. Read-model processors independently fold the journal into the
   hall and wallet; retrying a task or rebuilding a view must not send duplicate effects.

The code is in [cancel booking](../demo/encore/back-end/src/concert/domain/commands/cancel_booking.rs),
[concert reactions](../demo/encore/back-end/src/concert/application/reactions.rs),
[record cancellation](../demo/encore/back-end/src/fan/application/record_cancellation.rs),
[fan reactions](../demo/encore/back-end/src/fan/application/reactions.rs), and
[issue refund](../demo/encore/back-end/src/fan/application/issue_refund.rs).

## Testing and rules

`TestFramework` (`cqrsx_core::testing`, feature `test-utils`) tests an aggregate's decisions; a framework over `InMemory`
stores tests modules and their chains; `run_tasks()` runs due work and `catch_up()` waits for views (the framework's
feature `test-utils`, in the application's `[dev-dependencies]`). A task context, a `TaskCommand` and
`MemoryTaskQueue` permit focused task tests. Modules register one executor per aggregate and one owner per view name;
handlers must tolerate repeat delivery, while reactions must stay pure. The tests in
[`tests/framework/scenario.rs`](../cqrsx/cqrsx-framework/tests/framework/scenario.rs) cover the full in-memory path.
