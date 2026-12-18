---
paths:
  - "demo/**"
---

# Writing an application on cqrsx

How application code uses cqrsx: its modules, aggregates, tasks, command ids, events, their versions and metadata, and
entry points.
The demo follows these rules. A decision about how an application uses cqrsx is written here as a rule in the
same change, and a changed decision edits its rule. Rust code style is `.claude/rules/rust-style.md`.

## Modules and layers

1. A module is a directory with its layers (`domain`, `application`, `presentation`, `infrastructure` where needed)
   and a root file next to it (`concert.rs`). The root registers what the module plugs into the framework, one line each:
   `Module::new("fan").aggregate::<Fan>(rules).provide(..).task(handler, policy).view::<V, A>().routes(..)`.
2. Inside a module a layer sees the layers below it and the same layers of `shared`; one module reaches another only
   through `crate::` and only where the rules allow.
3. The tree reads as the business model: one file per command, event, task handler, view and endpoint. A file is named
   by its role, never by what its path already says (`concert/domain/aggregate.rs`, not `concert/domain/concert.rs`).

## Domain

4. An aggregate has no command handler. `impl Aggregate` names its commands, events, rejection and rules
   (`type Command = ConcertCommand;`), and `apply` is its state machine: the command decides, the aggregate remembers.
   Its stored name and the version of its state stand above it, `#[aggregate(name = "Concert", version = 2)]`, never
   as `const TYPE` and `const STATE_VERSION` in the `impl`.
5. Every command decides itself, in its own file: `impl Decide<Concert> for BookSeat`. The rules a decision depends on
   are `type Rules`, given at registration (`aggregate::<Concert>(ConcertRules { .. })`) and never read from history.
6. A command carries business data only; its id is not one of its fields (rule 9).

## Application

7. A task's policy is a value given where the task is registered: `.task(record_ticket, policies.step)`. The module
   builds its policies from the setup (`fan/application/policies.rs`); a task type registered without one gets
   `TaskPolicy::default()`.
8. An application function returns data: domain or framework types, or a type of its own where it computes something
   (a sum, the worst state). It never builds the wire shape of a transport, such as the `json!` of an HTTP answer.
18. A task handler runs one command at most, with the parameter `command: TaskCommand`: `command.execute::<A>(&id,
    command)` takes it, so a second command does not compile. The id of the command is the id of the task, so a task
    delivered again is answered `CommandError::Duplicate`, which `.into()` turns into done: an aggregate has no rule
    against a repeated delivery. Two commands to two aggregates are two tasks planned from one event. What another
    aggregate must react to is an event, whose reaction plans the next task; a rejection writes nothing, so nothing
    follows it. A handler names no `Cqrsx` and no command executor.

## Command ids

9. The id of a command is the argument of `cqrsx.execute::<A>(&id, command_id, command)`, chosen by the entry point
   that answers with it: the id its caller gave (over HTTP the header `Idempotency-Key`, read by `parse_command_id`)
   or, when the caller gave none, `CommandId::generate()`. An aggregate applies a command once: the same id again on
   the same aggregate writes nothing and is answered `CommandError::Duplicate`, whatever its rules would say to the repeat.
   A repeat may be decided before it is recognised, so a decision has no effect but its result. An entry point
   answers a duplicate as a command that was applied (`200` with `outcome: "duplicate"`), never as an error. A
   rejected command wrote nothing, so the same id is decided again. The id of a fact a command records (`booking_id`,
   `cancellation_id`) is data of the command: the entry point makes it apart from the command id and gives it where
   the command is built. The id of a command a task handler runs is the id of its task, given by the framework (rule
   18).

## Events, their versions and metadata

15. An application's own data about a command travels as metadata:
    `cqrsx.with_metadata([("trace_id", trace_id)]).execute::<A>(..)`. Every event the command commits stores the pairs
    as its `metadata`; the framework neither reads them nor names their keys. The name of the entry point, a tenant, a
    trace id are such keys. A task gets its metadata the same way, where its reaction plans it:
    `then.with_metadata([("tenant", tenant)]).task(payload)`; the handler reads it with `ctx.attempt().metadata()`. A
    command and a task carry business data only in their fields: nothing in a type marks a field as metadata. The
    framework's data of an event (`command_id`, `correlation_id`, `recorded_at`) are its
    fields: an application never puts them into the metadata and never reads them from it.
16. Code that reads an event takes the framework's data from the event's fields. A view stamps its document with
    `envelope.recorded_at`, never with a clock, so a rebuild gives the same document. A chain is followed by
    `correlation_id`; a command that starts a chain is the one whose `command_id` equals its `correlation_id`; any
    other was issued by a task handler, and its `command_id` is the id of its task.
19. A stored event never changes. A change of its meaning or of its shape is a new version: the current struct
    gets `version = N + 1, previous = <the struct of version N>`, the struct of version N moves to
    `events/<event>/v<N>.rs` as `<Event>V<N>` and is not edited again, and `impl From<<Event>V<N>> for <Event>`
    is the step; a step that needs the envelope of the stored event (its instant, its aggregate, its metadata) is
    `impl Step<<Event>V<N>> for <Event>`. A step is total: it gives an event for every stored value. The enum of
    the aggregate does not change.
20. A new field with a default (`#[serde(default)]`) needs no new version only when the old code may not see it:
    serde drops a field it does not know, so a node on the old code folds the state and the views without it.
    When that is wrong, the change is a new version.
21. A struct of an old version holds primitives and types whose parsing never becomes stricter. A value type that
    validates when it is parsed (an id, a seat) may accept more later, never less: an old event must still parse.
22. Every version of an event has a sample of its JSON in the test `event_sample` of the `mod tests` of its module,
    `pub(super)` (`#[event]` does not compile the tests without it; `test = false` is for the tests of cqrsx, not for
    an application), written with the version and never changed after it. The test of a version the code only reads
    calls `assert_event_sample`; its `mod tests` is `pub(crate)` and its sample a `pub(crate) const SAMPLE_V1`, named by
    its version (`SAMPLE_V2` for version 2), so the name stays when the struct moves to a file of its own. The test
    of the version the code writes calls `assert_event_roundtrip`. A version that names a `previous` also has the test
    `event_upcast`, which calls `assert_event_upcast` with the samples of the previous version and of its own
    (`SAMPLE_V1, SAMPLE_V2`): one fact in both, so every step is checked once, in the module of the version it leads
    to. A test of a use case that starts from an old history stores a snapshot with it.
    The state of every aggregate has a sample of its snapshot: the test `snapshot_sample` of the `mod tests` of its
    module, `pub(super)`, which calls `assert_snapshot_sample` (`#[aggregate]` does not compile the tests without it).
    A changed sample means a raised `version`. Every format of a task a handler is registered for has a sample of its
    JSON too (`assert_every_task_format_has_a_sample`, over the formats of the framework's dispatcher), added in the
    release that adds the version. The structure of an existing version of a task is not edited in place: a renamed or
    retyped field is a new version.
23. The aggregate raises the `version` of its `#[aggregate]` (its `STATE_VERSION`) whenever the state may differ for
    the same events: the type of the state changes (a field added, removed, renamed or retyped, with a default or
    without), `apply` changes, or a step of a chain is corrected. Snapshots of another version are not used.
24. A view whose `apply` or shape changes gets a new `NAME` (it is built from the start of the journal, and the
    old one is dropped later) or is rebuilt after the release (`request_rebuild`, then `verify`). A view that
    keeps its name and changed its shape stands with a `deserialization` failure until the rebuild is requested;
    until the rebuild ends, its documents mix both meanings and a query of a document not yet rebuilt fails.

    A view whose field changes meaning gets a new field next to the old one and keeps its name. Both are optional
    (`#[serde(default)]`, an `Option`), so a document of the old release still reads; `apply` writes only the new
    field and moves the document it touches, which then holds the new field alone. A reader takes the new field
    where a document has it and the old one elsewhere, until a rebuild moves the rest and a later release removes
    the old field.
25. A task that carries a value of a changed event gets a new version, and the handler of the old version stays
    registered while the outbox holds a task of that version that may still run (pending, in work, or failed
    within `FAILED_TASK_WINDOW_MS` by a cause other than the handler's refusal): a build does not start over a queue
    that holds such a task of a version it has no handler for (G-44). So a handler is removed in a release after the
    one that stopped planning its version,
    once the queue holds no task of it; and a release that has planned a task of a new version cannot be rolled
    back while the queue holds one: the previous build does not start. A task of a type the build has no handler
    for at all belongs to another process: the build starts and warns in the log. The sample of the version stays
    as long as its handler does (rule 22).

## Presentation

10. A presentation is laid out by transport, then by kind of framework entry, then by action:
    `<module>/presentation/<transport>/<kind>/<action>.rs`, with one URL table per module in `presentation/http.rs`
    (a section per kind, a line per endpoint). The kinds are the four entries of `Cqrsx`:

    | Kind | What it does | Framework entry |
    |---|---|---|
    | `commands` | changes the state | `cqrsx.execute::<A>(..)`, `cqrsx.with_metadata(..)` |
    | `queries` | reads a view | `cqrsx.view::<V>()` with `get`, `list`, `range` |
    | `history` | replays the journal | `cqrsx.history::<A>(..)` (`operation-utils`) |
    | `maintenance` | serves the read side | `cqrsx.views()`, `cqrsx.view::<V>().rebuild(..)` |

    `history` reads a stream without a bound and `maintenance` changes the read side or counts without a bound, so their
    calls (`history`, `views().{request_rebuild, request_rebuild_key, verify, totals}`,
    `view::<V>().rebuild(..)`) exist only with the framework's feature `operation-utils`, which the application enables in
    its `Cargo.toml`; `views().{keys, status, lag}` need no feature. The criterion is the framework's API rule in
    `doc/components.md`.

    An endpoint that uses none of the four (health, settings, an event stream) lies directly in `presentation/http/`.
    Another transport (a queue, a scheduler) is a sibling directory of `http`.
11. The input and the answer of an endpoint are types named `<Subject><Action>Request` and `<Subject><Action>Response`:
    the subject is a noun of the domain (the aggregate or the view the endpoint serves), the action is added only when
    the subject has several endpoints: `ConcertCommandRequest`, `ConcertHallResponse`, `ConcertHallListResponse`,
    `FanWalletResponse`. A request type exists for a body or a query string; an id in the path stays
    `Path<String>`, parsed by `parse_*_id`. Every endpoint answers with its response type: a `#[derive(Serialize)]`
    body, or, where the outcome picks the status, a type with `impl IntoResponse` over a private body; errors go
    through `ApiError`. A part of a body is a private type named after the field it fills (`last_result` → `LastResult`,
    `zones` → `Zone`); the domain or application type of the same name keeps its module there (`rebuild::Running`,
    `venue::Zone`), and a word an axum import takes gets the subject (`ConcertState` next to the extractor `State`). No
    presentation code holds `json!` except the one error shape (`shared/presentation/http/error.rs`).
12. A conversion lives with its type, not in the handler: a request becomes a command by
    `into_command(self, fact_id) -> Result<_, ApiError>`, which also normalises the input (trim, non-empty); a
    response is built `From` the data of the application; an outcome becomes a status by `impl IntoResponse`. Business
    rules stay in the aggregate. An endpoint with a conversion or a check is a directory, `<action>.rs` (the handler)
    with `<action>/{request,response}.rs`; otherwise its types lie in the endpoint's file. A handler parses, calls and
    answers.

## Names

13. A new name or a rename that the decision being implemented does not give is agreed before it is written: an
    application type, a part of a body or a function keeps the word the wire, the domain or the existing code already
    uses for the same thing.

## Tests

14. An application names its stores when it builds the framework: `event_store(Postgres)` and, with views,
    `projections(Postgres)` or `projections(MongoDb)`; without them `build()` refuses (`BuildError::NoJournal`,
    `BuildError::ViewsWithoutStore`). Its tests build the framework in memory with `event_store(InMemory)` and
    `projections(InMemory)` and reach its helpers (`run_tasks`, `catch_up`, and the stores themselves: `journal`,
    `outbox`, `checkpoints`, `documents`) through the framework's feature `test-utils`, which the application enables only
    in the `[dev-dependencies]` of the crate that tests (`cqrsx-framework = { workspace = true, features = ["test-utils"] }`).
    `InMemory` and the helpers exist only with that feature, so they lie only in test code (a `#[cfg(test)]` module or
    `tests/*`) and a production build cannot start in memory. The criterion is the framework's API rule in
    `doc/components.md`.
17. Every command a test executes gets an id of its own, `CommandId::generate()`; a test that repeats an id on one
    aggregate is a test of the duplicate.
