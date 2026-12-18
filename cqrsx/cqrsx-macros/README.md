# cqrsx-macros

Procedural macros for [cqrsx-core](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-core/README.md). Each macro is re-exported by `cqrsx-core` next to the
trait it implements (`cqrsx_core::domain::aggregate::aggregate`, `cqrsx_core::domain::event::{Events, event}`, `cqrsx_core::domain::command::{Command, Decide}`,
`cqrsx_core::task::task`, `cqrsx_core::domain::rejection::Rejection`, `cqrsx_core::worker::task_handler`): one `use` brings
a trait and its derive, and an attribute is imported from the module of its trait. The macro crate has no feature flags.
Examples of the macros together are in
[`cqrsx-framework/tests/framework/modules.rs`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/tests/framework/modules.rs).

## Aggregates

`#[aggregate(name = "...", version = N)]` on `impl Aggregate for Type` gives an aggregate its persisted name (`TYPE`)
and the version of its state (`STATE_VERSION`), which a snapshot is stored with. The tests of the crate do not compile
until the module of the aggregate has the test of the sample of its snapshot, `tests::snapshot_sample`: a `pub(super)`
`#[test]` of its `mod tests` that calls `cqrsx_core::testing::stored::assert_snapshot_sample`; `test = path` names
another function. [Changing an aggregate](https://github.com/akozel/cqrsx/blob/main/doc/site/changes/aggregate.md)
shows when the version is raised.

## Events

`#[event(name = "...", version = N)]` on a type gives a fact its persisted type and
version; it stands above or below the type's `#[derive(...)]`. `#[derive(Events)]` delegates the aggregate's event enum to the single event in each variant.
A later version of an event names the one before it, `#[event(name = "...", version = 2, previous = SeatBookedV1)]`; the step between the two is a `From<SeatBookedV1>` that the application writes, and the chain is checked when it compiles. [Changing an event](https://github.com/akozel/cqrsx/blob/main/doc/site/changes/event.md) walks through a change step by step.

Every version of an event requires the test of its sample, and a version with a `previous` also the test of its
upcast: compiled with the tests only, `#[event]` names the functions `tests::event_sample` and `tests::event_upcast` of
its module without calling them, so the tests do not compile until they are written and are `pub(super)`. They are
ordinary `#[test]`s of the `mod tests` of the module. The test of the sample calls
`cqrsx_core::testing::stored::assert_event_sample` for a version the code only reads and `assert_event_roundtrip` for
the version the code writes; the test of the upcast calls `assert_event_upcast` with the sample of the previous
version. `test = path` names another test of the sample; `test = false` requires neither, for the tests of cqrsx
itself.

## Commands

`#[derive(Command)]` on a struct gives a command the name an observer reports it by, the name of its type.
On an enum of single-command variants it delegates to each command's implementation. `#[derive(Decide)]` (an enum
only) delegates the decision to each command's `Decide`; an aggregate's enum of commands derives `Command, Decide`.

## Tasks

`#[task(name = "...", version = 1)]` on a type defines a versioned durable task; it stands above or below the type's
`#[derive(...)]`. The type is the body of the task; what an application says of a task besides its body is given
where the task is planned, `then.with_metadata([("tenant", "acme")]).task(..)`.

## Rejections

`#[derive(Rejection)]` on an enum exposes snake-case codes and named fields as parameters; a variant can
override its code with `#[rejection(code = "...")]`.

## Task handlers and dependencies

`#[task_handler]` turns an async function into a registered handler. Its arguments identify the
task, the optional `TaskCommand` (by value: the one command the handler runs, which `execute`
consumes; a second one is refused at compile time), the optional context and dependencies supplied
by type when the framework is built. The function returns a `TaskResult`. See the [handler
guide](https://github.com/akozel/cqrsx/blob/main/doc/typical_scenario.md#task-handlers-policies-and-dependencies).

## Validation

Invalid shapes and attributes produce compile errors. The precise requirements and expansion contracts
are documented in [components](https://github.com/akozel/cqrsx/blob/main/doc/components.md) and the macro source; compile-fail doctests
and unit tests cover invalid inputs.
Every entry point is one call of its expansion, a function over `proc_macro2` that the unit tests call directly.
