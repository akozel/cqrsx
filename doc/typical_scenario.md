# A typical application on cqrsx

This guide describes the API implemented by the framework. A complete running application is the
[box office](../demo/ticketing-example/README.md); the standalone [quick start](../cqrsx/cqrsx-framework/README.md#quick-start) exercises the same
shape in memory. The detailed contracts and lower-level components are in [Components](components.md).

## Overview and module boundaries

An application contains modules such as a concert box office and a fan's ledger. Each module owns its
domain (aggregate, commands, events and rules), application (reactions, tasks, views), and presentation
(HTTP routes by transport and kind of framework entry). A file inside a module is named by its role (`domain/aggregate.rs`,
`domain/commands/`, `domain/events/`), never by a name its path already says. A module root registers its pieces. Shared
contracts and infrastructure live outside the modules; modules do not reach into each other's
internals. The framework assembles their components; it does not decide business rules. See the [concert root](../demo/ticketing-example/back-end/src/concert.rs)
and the [fan root](../demo/ticketing-example/back-end/src/fan.rs).

## Aggregate, events and typed ID

An `Aggregate` has an `Id`, command, event, error and rules type. It starts with `Default` and `apply`
folds a committed event into its state. A typed ID's `Display` supplies the journal key. `#[event(…)]` gives a fact its
persisted name and version, and `Events` derives them for the aggregate's enum. A snapshot and the
events after it restore the state. How an event changes after it has been stored is
[An event changes](#an-event-changes). See [Concert](../demo/ticketing-example/back-end/src/concert/domain/aggregate.rs)
and [Fan](../demo/ticketing-example/back-end/src/fan/domain/aggregate.rs).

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
[BookSeat](../demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs).

## Reactions and commit

`Reactions::react` is a pure, synchronous match over an aggregate's events. A reaction receives a `Decided` and adds
follow-up tasks with `Then::task`; it does not execute them or do I/O. What an application says of a task besides its
body goes into the task's metadata, `then.with_metadata([("tenant", tenant)]).task(..)`, as it does for a command
(`cqrsx.with_metadata(..).execute::<A>(..)`). The framework plans again on a conflict and
commits the event, optional snapshot and tasks atomically. Rejections and duplicates publish no tasks. Every event
stores the command's id, the id of its chain and the time of its commit; the tasks carry the ids of the command and of
the chain. See [concert reactions](../demo/ticketing-example/back-end/src/concert/application/reactions.rs) and [fan
reactions](../demo/ticketing-example/back-end/src/fan/application/reactions.rs).

## Task handlers, policies and dependencies

A versioned `Task` and its `#[task_handler]` live near the step they describe. The handler receives the task, a
`TaskCommand` when it runs a command, a `TaskContext` when needed, and dependencies by type. Module roots supply
dependencies and register every handler with its policy (`module.task(handler, policy)`): the policy provides the
attempt budget and the retry pause. A policy is a `Copy` value, so tasks of one module or of several share one by
passing it (the fan module keeps its two in [policies](../demo/ticketing-example/back-end/src/fan/application/policies.rs)). The shared
handler returns done, retry or fail; an external effect must be repeat-safe because delivery is at least once. The
task ID is suitable as an idempotency key, and it is the id of the task's command: a task delivered again is answered
a duplicate, so the aggregate applies the command once. See
[record_cancellation](../demo/ticketing-example/back-end/src/fan/application/record_cancellation.rs),
[issue_refund](../demo/ticketing-example/back-end/src/fan/application/issue_refund.rs), and [fan module](../demo/ticketing-example/back-end/src/fan.rs).

## Views and queries

A `View<A>` names a collection and folds events from one aggregate stream. The framework keeps a
checkpoint and applies events per key in order. A view document remembers its last applied sequence:
duplicate delivery is skipped and a gap stops the write; the processor can rebuild from history.
One collection has one projection. The framework offers get, list and range queries and operations such
as status, rebuild and verify. Verify compares each document with the fold of its applied history. Rebuild and
verify are behind the framework's feature `operation-utils`; status and lag are not.
See [concert hall](../demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs) and
[fan wallet](../demo/ticketing-example/back-end/src/fan/application/views/fan_wallet.rs).

## Bootstrap and configuration

The same module registrations are assembled over in-memory stores in a test (`event_store(InMemory)`,
`projections(InMemory)`) and over PostgreSQL and MongoDB in the process (`event_store(Postgres)`,
`projections(MongoDb)`); the builder has no default store and refuses to build without them. For a durable
application, `Cqrsx::from_env("TICKETING")` reads framework and module keys with that prefix; `OUTBOX_*`
remain unprefixed. `.defaults(DEFAULTS)` supplies application defaults only when a variable is
absent. Register `Postgres`, `MongoDb` and module roots, then `serve(cqrsx_framework::axum::server)` with the `axum` feature (any other server fits `serve` too). `Setup`
provides module-local configuration and framework settings, not shared infrastructure. The exact running
assembly is [main.rs](../demo/ticketing-example/back-end/src/main.rs); configuration and feature flags are in the
[README](../cqrsx/cqrsx-framework/README.md#configuration).

## Cancellation to refund

1. The HTTP endpoint sends `CancelBooking` to the concert. Its decision emits `BookingCancelled`; the
   concert reaction plans `RecordCancellation`, committed with that event.
2. The task handler commands the fan ledger. If the cancellation arrives before its ticket, the step
   retries; once accepted it emits `TicketCancelled` and the fan reaction plans `IssueRefund`.
3. The refund handler invokes the mail service with an idempotency key derived from the cancellation ID. Its type's policy
   determines retry pauses and budget. Read-model processors independently fold the journal into the
   hall and wallet; retrying a task or rebuilding a view must not send duplicate effects.

The code is in [cancel booking](../demo/ticketing-example/back-end/src/concert/domain/commands/cancel_booking.rs),
[concert reactions](../demo/ticketing-example/back-end/src/concert/application/reactions.rs),
[record cancellation](../demo/ticketing-example/back-end/src/fan/application/record_cancellation.rs),
[fan reactions](../demo/ticketing-example/back-end/src/fan/application/reactions.rs), and
[issue refund](../demo/ticketing-example/back-end/src/fan/application/issue_refund.rs).

## An event changes

A release that changes what the journal holds is one of two: a new version of an event, declared next to the event
(rule 19 of the [application rules](../.claude/rules/cqrsx-application.md)), or a new type of event. Every reader of
the journal gets the current version ([G-40](guarantees.md)); a build that does not know a stored format does not
read it. The rules named below are those of the application rules. Before the release:

1. samples of every stored format of an event and of a task, and the sample of every state, pass (rule 22);
2. the new build reads the journal of production. A build does not start over a journal that holds a format it does
   not list ([G-46](guarantees.md)): a version or an event type it lacks stops it before it serves. Its log names
   every aggregate type with the number of its stored formats, and no type that has long been written shows
   `stored_formats=0` (a renamed `Aggregate::TYPE` reads an empty journal). `check_journals` reads every event
   ([G-42](guarantees.md)): it reports a payload that no longer decodes and a step that fails, which the formats do
   not show;
3. the longest history, which the report of `check_journals` names, is replayed in acceptable time: after a release with a new
   version of an event (or a raised `STATE_VERSION`) every aggregate of that type reads its whole history once, at
   its first command that commits, because its snapshot is of another format. A command that commits nothing reads
   it again ([G-41](guarantees.md)).

The release:

4. stop the nodes of the old build, then start the new one. A node of the old build cannot read an event of a new
   version or of a new type: its commands of an aggregate that holds one answer `Unavailable`, its task handlers
   spend their attempts on it and the tasks end as failed, a view it holds stops on the event and gives its row back
   to a node that reads it ([G-23](guarantees.md), [G-24](guarantees.md)), and the snapshots of the new build that
   fold such an event are not used by it ([G-41](guarantees.md)). A rolling restart, blue/green and a canary all
   leave such a window; blue/green does not close it for an aggregate that task handlers write.
5. After the first event of a new version or of a new type the release cannot be rolled back for the aggregates
   that hold one: the old build does not read it. A node of the old build that is started after that event does not
   start and names the format ([G-46](guarantees.md)); a node that is running answers as step 4 says.
   Before that, a rollback is safe for the journal: the old build does not use a snapshot it cannot trust. Before
   a rollback also look at the outbox
   ([tasks by format](../cqrsx/cqrsx-framework/README.md#tasks-by-format)): a task of a format the old build has no
   handler for stays pending under it, and the old build only warns about it in its log. A view the new build fed must
   be rebuilt; a view the new build gave a new name left the old view as it was.

After the release:

6. rebuild every view whose meaning changed and verify it (rule 24; [G-25](guarantees.md), [G-26](guarantees.md));
7. keep the handlers of old task versions while the outbox holds a task of them that may still run (rule 25).

A new version turns one stored event into one current event, from that event and its envelope alone. A change that
needs more is made by new events, never by a version:

- one event that becomes several, or several that become one: the old type stays as it is, the new events are
  written from the release on, and `apply` reads both;
- a value that depends on other events of the aggregate: `apply` and the fold of a view have the state for it, a
  step does not;
- an event that belongs to another aggregate, another id or another `Aggregate::TYPE`: the journal is not
  rewritten. A renamed `Aggregate::TYPE` reads an empty journal, and nothing fails: the line of the build's log shows
  it as `stored_formats=0`, and the report of `check_journals` as a type with zero events;
- an event type that is no longer written keeps its variant and its `apply`: the history still holds it.

## Testing and rules

`TestFramework` (`cqrsx_core::testing`, feature `test-utils`) tests an aggregate's decisions; a framework over `InMemory`
stores tests modules and their chains; `run_tasks()` runs due work and `catch_up()` waits for views (the framework's
feature `test-utils`, in the application's `[dev-dependencies]`). A task context, a `TaskCommand` and
`MemoryTaskQueue` permit focused task tests; `assert_every_task_format_has_a_sample` checks the JSON samples of the stored
tasks against the formats of `Cqrsx::dispatcher()`. Modules register one executor per aggregate and one owner per view name;
handlers must tolerate repeat delivery, while reactions must stay pure. The tests in
[`tests/framework/scenario.rs`](../cqrsx/cqrsx-framework/tests/framework/scenario.rs) cover the full in-memory path.
