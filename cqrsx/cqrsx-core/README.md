# cqrsx-core

CQRS and event sourcing for Rust: the application owns its business rules, and the components of this core
(journal, transactional outbox, task runtime, projections) are assembled by the framework, the crate
[`cqrsx-framework`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/README.md).

## At a glance

1. An **aggregate** holds state and applies named, versioned events.
2. A **command** decides one event or a domain rejection against that state and its rules.
3. The aggregate's **reactions** describe durable tasks following each event; the event and tasks commit atomically.
4. A **task handler** runs a follow-up command or external effect with its context and dependencies.
5. A **view** folds the aggregate's journal into a queryable document; its processor keeps a checkpoint.

The application registers these pieces in modules and builds `Cqrsx` (crate [`cqrsx-framework`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/README.md))
with PostgreSQL and MongoDB (in tests, in memory).
The [typical scenario](https://github.com/akozel/cqrsx/blob/main/doc/typical_scenario.md) follows a cancellation through a refund.

## Rules worth knowing

- **The aggregate decides events, its reactions plan tasks.** `Reactions::react` is a pure, synchronous
  function of what was decided (the id, the state after the event, the command, the event, the metadata): it
  runs under the aggregate's lock on every attempt, so it does no I/O, and data from outside comes in the
  command. A task that cannot be built refuses the command with nothing written. The executor runs them through
  `ReactionsPlanner`, a `TaskPlanner`; the attempt budget of a task is the policy of its type (`Policies`).
- **The command id is mandatory.** The caller gives it to the executor (`CommandId`; `CommandId::generate()` makes one);
  every event the command commits carries it as a field, with the id of the chain (`correlation_id`) and the time of
  the commit, apart from the application's own metadata. The core stamps the command's causation on every planned task
  and derives the task's id from the command id, the aggregate and the task's format: every attempt plans the same ids,
  and the journal keeps one event of an aggregate per command id: the same command id run a second time on one
  aggregate is answered `CommandError::Duplicate` with the number of the event of the first execution; nothing is
  written or published (no event, no snapshot, no task), and a repeat whose event the load read is not even decided. An
  accepted command reads nothing for it ([G-39](https://github.com/akozel/cqrsx/blob/main/doc/guarantees.md)).
- **An event handler never executes a command**, not even from a task it spawns: a projection writes its
  read model and nothing else, and a follow-up started there would be recorded nowhere, lost by a crash before it
  commits and repeated by every rebuild. Plan the follow-up as a task from the command's decision instead (it commits
  with the command's event and only with it) and let a task handler run it, deciding from the current state whether
  it still applies. The framework does not detect a command executed from an event handler; this rule is the only
  guard.
- **A failed projection does not undo the commit.** The command has answered already; the worker logs the
  cause once per batch and the processor retries (next rule). Rebuild a read model from history with
  `request_rebuild` or, for one key, `request_rebuild_key`.
- **A projection processor never skips an event.** A failed key stops the checkpoint before it, visibly
  (`failures`, `last_error`, the observer), and the round is retried after a growing pause; only a document
  that refused an event as a gap is rebuilt from its history on the spot.
- **A checkpoint belongs to its journal.** It holds a position of the journal, so the two are reset together
  ([resetting the databases](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/README.md#resetting-the-databases)).
- **A view document takes only the next event of its aggregate.** It is the fold of `View::apply` over the
  contiguous prefix `1..=last_sequence` of its aggregate's events, and the document, not the sender, decides what is
  new: delivery may repeat events and come from several processes (a rebuild next to live delivery, two nodes). A
  repeated event is skipped, a batch that jumps ahead fails with `SequenceGap` and writes nothing, so a document that
  fell behind stays a correct prefix of its history until the processor rebuilds it from that history.
- **A projection gets a key's events in journal order**, possibly several commands per call;
  `max_batch = 1` turns the batches off.
- **Task handlers are at-least-once.** Make an external effect repeat-safe (the task id is a ready idempotency key),
  answer `TaskResult::retry` when it is worth another attempt and `TaskResult::fail` when it is not. The pause before
  the next attempt is the policy of the task's type, applied by the runtime; the handler only tells it
  (`ctx.retry_pause()`). A handler runs one command at most, `command.execute::<A>(..)` of the `TaskCommand` it takes
  by value: the command has the id of the task and continues the task's chain, so the aggregate applies it once and a
  task delivered again is answered a duplicate; its conflict or unavailability retries the task.
- **One executor per aggregate type and process.** Two executors of one type order nothing between them;
  the store's optimistic check still decides, like between two processes.
- **Do not cancel a command's future while its commit is in flight.** The events and their tasks may land while
  the caller learns nothing, and the processors find them at their next poll instead of at once. An HTTP server that
  drops handler futures on client disconnect should run the command in a task of its own.

## Outcomes and errors

A command answers `Result<CommitReport<A>, CommandError<A::Rejection>>`; its observer (`CommandObserver`) gets the
same answer as an `Outcome`. A task handler answers a `TaskResult`.

| Answer | What happened | What to do |
|---|---|---|
| `Ok(CommitReport)`, `Outcome::Accepted` | the event committed, with the tasks planned from it | nothing |
| `CommandError::Rejected`, `Outcome::Rejected` | a business rule refused the command (`Rejection::code` and its parameters); nothing was written | do not repeat the same command; a task handler fails the task |
| `CommandError::Conflict`, `Outcome::Conflict` | every attempt of the conflict retry (`AggregateConflictRetryPolicy`) met a concurrent change; nothing was written | repeat later; a task handler retries |
| `CommandError::Duplicate { sequence }`, `Outcome::Duplicate` | the aggregate's journal already holds the event of this command id (`sequence`); nothing was written or published | nothing, the command is applied; a task handler completes the task |
| `CommandError::Unavailable`, `Outcome::Unavailable` | not run, or its outcome is unknown: the lock was not acquired within its limits (`LockLimits`), the store failed or timed out, the tasks could not be planned; the reason is logged | repeat later: with the same command id a repeat is applied if the first execution wrote nothing and is answered as a duplicate if it did |
| `TaskResult::done()` | the effect happened, now or by an earlier attempt | the task is completed |
| `TaskResult::retry(reason)` | not now | another attempt after the pause of the task type's policy; the last attempt of its budget fails the task |
| `TaskResult::fail(reason)` | no attempt will help | the task stays failed until an operator requeues it ([retrying a failed task](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/README.md#retrying-a-failed-task)) |

The answer of `command.execute::<A>(..)` converts into a `TaskResult` with `.into()`: accepted and a duplicate are
done, a rejection fails the task with its code, a conflict or unavailability retries it. A handler that panics or
outlives the handler timeout is retried like `retry`, with the reason `handler panicked` or `handler timed out`. The
errors of building and running a framework are in
[its README](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/README.md#errors-of-building-and-serving).

## Testing

| Tool | Crate | For |
|---|---|---|
| `TestFramework` | `cqrsx-core` (feature `test-utils`) | Aggregate given/when/then tests of a decision and a rejection, without a runtime. |
| `TestCommandExecutor` | `cqrsx-core` (feature `test-utils`) | Use-case tests over a journal in memory, or a store of the test's own. |
| `assert_event_sample`, `assert_event_roundtrip`, `assert_event_upcast`, `stored_event`, `stored_history`, `assert_snapshot_sample`, `stored_task`, `TaskSample`, `assert_every_task_format_has_a_sample` | `cqrsx-core` (feature `test-utils`) | Samples of stored events, of a snapshot's state and of stored tasks: every version of an event reads its sample and its upcast keeps its meaning, the history of an older release is put in a journal in memory, every format a task handler is registered for has a sample that reads. |
| `UnavailableStore` | `cqrsx-core` (feature `test-utils`) | An aggregate store that is never reachable, for the unavailable branches. |
| `TaskContext::new`, `TaskCommand::new` | `cqrsx-core` (`TaskCommand::new`: feature `test-utils`) | Exercise a handler with an attempt, a retry pause and dependencies, and its command with the executors. |
| `MemoryEventRepository`, `MemoryTaskQueue`, `MemoryCheckpointStore`, `MemoryViewRepository` | `cqrsx-core` (feature `test-utils`) | The stores in memory (`cqrsx_core::memory`): the journal with its outbox, the task queue over that outbox (inspect its delivery and settlement), the checkpoints and the views. |
| `event_store(InMemory)`, `projections(InMemory)` | `cqrsx-framework` | A whole application over stores in memory: with the framework's feature `test-utils` (a dev-dependency), `run_tasks()` runs the due tasks and `catch_up()` waits for the views; a test's `.provide` replaces a dependency by type. |

The functions of `cqrsx_core::testing::stored` check samples of what the journal and the queue store. A type under
`#[event(name = "…", version = N)]` does not compile its tests until its module has the test of its sample,
`tests::event_sample`, and a version with a `previous` the test of its upcast, `tests::event_upcast`.
`assert_event_sample` checks that the stored JSON of the version decodes as its struct; for the version the code writes,
`assert_event_roundtrip` also checks that the event is written as the same JSON; `assert_event_upcast` checks that the
sample of the previous version reads through the step as the same event. `stored_event`
reads a row, a type, a version and a payload, through the chain of versions, as every reader of the journal does;
`stored_history` makes the rows of an aggregate's journal of such samples, for a journal in memory beside the snapshot of
an older release. `assert_snapshot_sample` checks that the events of such a history fold into the state a snapshot
sample holds, which reads back as it was written; an aggregate under `#[aggregate(name = "…", version = N)]` does not
compile its tests until its module has that test, `tests::snapshot_sample`. A task has no chain of versions, every
format is read by a type of its own: `stored_task` reads a sample as that type, by the decoder every task handler's
adapter uses, and `assert_every_task_format_has_a_sample` demands, of the formats the handlers are registered for
(`TaskDispatcher::formats`), a `TaskSample` of each and of no other, which decodes and reads back, written again, as
the same JSON.

How a new version of an event is declared and its step checked is on the page [Changing an event](https://github.com/akozel/cqrsx/blob/main/doc/site/changes/event.md).

```
# use cqrsx_core::domain::{aggregate::{Aggregate, aggregate}, command::Decide, event::{Events, event}};
# use serde::{Deserialize, Serialize};
# use std::{collections::BTreeMap, convert::Infallible};
# #[derive(Clone, Debug, PartialEq, Deserialize)]
# #[event(name = "SeatBooked", version = 1)]
# struct SeatBookedV1 {
#     seat: String,
#     price: u32,
# }
# #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
# #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
# struct SeatBooked {
#     seat: String,
#     price_cents: u32,
# }
# impl From<SeatBookedV1> for SeatBooked {
#     fn from(v1: SeatBookedV1) -> Self {
#         Self { seat: v1.seat, price_cents: v1.price * 100 }
#     }
# }
# #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
# enum ConcertEvent {
#     SeatBooked(SeatBooked),
# }
# #[derive(Default, Serialize, Deserialize)]
# struct Concert {
#     booked: BTreeMap<String, u32>,
# }
# #[aggregate(name = "Concert", version = 1)]
# impl Aggregate for Concert {
#     type Id = String;
#     type Command = ();
#     type Event = ConcertEvent;
#     type Rejection = Infallible;
#     type Rules = ();
#     fn apply(&mut self, ConcertEvent::SeatBooked(booked): ConcertEvent) {
#         self.booked.insert(booked.seat, booked.price_cents);
#     }
# }
# impl Decide<Concert> for () {
#     fn decide(self, _: &Concert, _: &()) -> Result<ConcertEvent, Infallible> {
#         Ok(ConcertEvent::SeatBooked(SeatBooked { seat: "B4".into(), price_cents: 8000 }))
#     }
# }
# use cqrsx_core::task::task;
# #[derive(Debug, PartialEq, Serialize, Deserialize)]
# #[task(name = "refund", version = 1)]
# struct RefundV1 {
#     price: u32,
# }
# #[derive(Debug, PartialEq, Serialize, Deserialize)]
# #[task(name = "refund", version = 2)]
# struct RefundV2 {
#     cents: u32,
# }
# impl From<RefundV1> for RefundV2 {
#     fn from(v1: RefundV1) -> Self {
#         Self { cents: v1.price * 100 }
#     }
# }
use cqrsx_core::{
    task::format::TaskFormat,
    testing::stored::{
        TaskSample, assert_event_roundtrip, assert_event_sample, assert_event_upcast, assert_every_task_format_has_a_sample,
        assert_snapshot_sample, stored_task,
    },
};

const SEAT_BOOKED_V1: &str = r#"{"seat":"B4","price":80}"#;
const SEAT_BOOKED_V2: &str = r#"{"seat":"B4","price_cents":8000}"#;
const REFUND_V1: &str = r#"{"price":80}"#;
const REFUND_V2: &str = r#"{"cents":8000}"#;

// The test `event_sample` of each version: the stored JSON of version 1 decodes, and version 2, which the code
// writes, makes a round trip; the test `event_upcast` of version 2: the upcast keeps the meaning of version 1, 80
// euros are 8000 cents.
assert_event_sample::<SeatBookedV1>(SEAT_BOOKED_V1);
assert_event_roundtrip::<SeatBooked>(SEAT_BOOKED_V2);
assert_event_upcast::<SeatBooked>(SEAT_BOOKED_V1, SEAT_BOOKED_V2);
// The state a snapshot holds is what the stored events fold into: the test `snapshot_sample` of the aggregate.
assert_snapshot_sample::<Concert>(1, &[("SeatBooked", 1, SEAT_BOOKED_V1)], r#"{"booked":{"B4":8000}}"#);
// Every format a task handler is registered for has a sample that reads and reads back as it was written.
assert_every_task_format_has_a_sample(
    &[TaskFormat::of::<RefundV1>(), TaskFormat::of::<RefundV2>()],
    &[TaskSample::of::<RefundV1>("refund", 1, REFUND_V1), TaskSample::of::<RefundV2>("refund", 2, REFUND_V2)],
);
// A task has no chain of versions: the meaning of the step is a test of its own.
assert_eq!(
    RefundV2::from(stored_task::<RefundV1>("refund", 1, REFUND_V1).unwrap()),
    stored_task::<RefundV2>("refund", 2, REFUND_V2).unwrap(),
);
```

## Crates

The core has one feature, `test-utils` (the stores in memory and the test tools, for tests), and does not know a database.
The framework, which holds the PostgreSQL and MongoDB stores as modules behind features, and the macros are crates
of their own:
[Crates and their boundaries](https://github.com/akozel/cqrsx/blob/main/doc/crates.md).

## Further reading

- [`doc/components.md`](https://github.com/akozel/cqrsx/blob/main/doc/components.md): the inventory of components, the naming contract and the
  integration rules in full.
- [`doc/guarantees.md`](https://github.com/akozel/cqrsx/blob/main/doc/guarantees.md): every guarantee of the framework, with the code that holds it and its tests.
- [Command path](https://github.com/akozel/cqrsx/blob/main/doc/command-path.html), [read path](https://github.com/akozel/cqrsx/blob/main/doc/read-path.html), [task path](https://github.com/akozel/cqrsx/blob/main/doc/task-path.html): how
  a command, an event and a task travel through the framework, step by step, with their guarantees and weak spots.
- [`demo/`](https://github.com/akozel/cqrsx/blob/main/demo/README.md): the demo projects, among them
  [the box office](https://github.com/akozel/cqrsx/blob/main/demo/ticketing-example/README.md), a complete application on
  the library, with a UI.
- [The repository's README](https://github.com/akozel/cqrsx/blob/main/README.md): building, the local database, the test suite and coverage.
- [`cqrsx-framework/sql/`](https://github.com/akozel/cqrsx/tree/main/cqrsx/cqrsx-framework/sql): the canonical schemas and the operator script that requeues a failed task.
