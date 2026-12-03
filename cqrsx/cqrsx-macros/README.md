# cqrsx-macros

Procedural macros for [cqrsx-core](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-core/README.md). Each derive is re-exported by `cqrsx-core` next to the
trait it implements (`cqrsx_core::domain::event::{Event, Events}`, `cqrsx_core::domain::command::{Command, Decide}`,
`cqrsx_core::task::Task`, `cqrsx_core::domain::rejection::Rejection`, `cqrsx_core::worker::task_handler`), so one `use` brings
the trait and its derive. The macro crate has no feature flags. Examples of the derives and handler together
are in [`cqrsx-framework/tests/framework/modules.rs`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/tests/framework/modules.rs).

## Events

`#[derive(Event)]` and `#[event(name = "...", version = N)]` give a fact its persisted type and
version. `#[derive(Events)]` delegates the aggregate's event enum to the single event in each variant.
A later version of an event names the one before it, `#[event(name = "...", version = 2, previous = SeatBookedV1)]`; the step between the two is a `From<SeatBookedV1>` that the application writes, and the chain is checked when it compiles. [An event changes](https://github.com/akozel/cqrsx/blob/main/doc/site/getting-started/events/versions.md) walks through a change step by step.

## Commands

`#[derive(Command)]` implements command information on a struct; `#[label]` marks a named displayable field.
On an enum of single-command variants it delegates to each command's implementation. `#[derive(Decide)]` (an enum
only) delegates the decision to each command's `Decide`; an aggregate's enum of commands derives `Command, Decide`.

## Tasks and labels

`#[derive(Task)]` with `#[task(name = "...", version = 1)]` defines a versioned durable task.
`#[label]` on a named field stores that field as metadata and restores it when the task is decoded.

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
