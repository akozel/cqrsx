# CLAUDE.md

## Project

`cqrsx` is a Rust library (edition 2024, toolchain pinned in `rust-toolchain.toml`) for CQRS and
Event Sourcing: aggregates and command handling, event and snapshot persistence, projections,
a transactional outbox, and a durable task queue with retries. PostgreSQL stores data (MongoDB may
hold the read side), Tokio runs background tasks. No binary: `cargo run` is unavailable.

The repository has three parts: the documentation `doc/`, the library `cqrsx/` (a Cargo workspace of four crates, with
`Cargo.toml`, `Cargo.lock` and `compose.yaml`) and the demo projects `demo/` (each with a back-end that is a Cargo
workspace of its own). The paths of the library below are relative to `cqrsx/`.

- `cqrsx-core/src/domain` — aggregates, events, how a command decides, rejections.
- `cqrsx-core/src/journal` — the aggregate store, event repositories, snapshots, feed, commit wake-up, the check of the stored formats of a journal.
- `cqrsx-core/src/command` — command execution: attempt, executor, locks, retry, causation, task planning.
- `cqrsx-core/src/reactions.rs` — the tasks that follow each event of an aggregate.
- `cqrsx-core/src/projection` — event handlers, projection checkpoints, the processor that feeds them from the journal.
- `cqrsx-core/src/view` — read models: `View`, their projection, repository and verification.
- `cqrsx-core/src/memory` — the backend in memory: journal, checkpoints, views, task queue (feature `test-utils`; the crate's
  own tests always have it).
- `cqrsx-core/src/testing` — the test tools of an application: `framework.rs` (`TestFramework`, aggregate given/when/then),
  `validator.rs`, `command_executor.rs` (use-case tests over a journal in memory), `stored.rs` (samples of stored
  events, of the state of a snapshot and of stored tasks), `unavailable_store.rs` (feature `test-utils`, as `memory`); `tests/testing.rs`
  runs them on an example application.
- `cqrsx-core/src/task` — a task as data: `NewTask`, format, attempt, policies.
- `cqrsx-core/src/worker` — running tasks: handlers, dispatcher, adapters, executor, queue port, runtime.
- `cqrsx-core/src/diagnostics.rs` — the one public part of the log module: `safe_type`, `StorageFailure` (category and code
  of a failed storage operation, which a store's crate gives the core's logs); the log lines are private.
- `cqrsx-core/src/mutex.rs` — `lock`, `get_mut`: the one public helper that takes a `std::sync::Mutex` (rule 10).
- `cqrsx-framework/src` — the framework, a crate of its own on top of `cqrsx-core`: `lib.rs` (`Cqrsx`),
  `build.rs` with `build/{assembly,formats,install}.rs` (`Builder` and its refusals; the `Assembly` of the modules and the framework
  made of it over the stores; the check of the stored formats of the journals the modules name and of the formats of
  the tasks in the queue, made as the stores are opened; the components installed over them), `stores.rs` (the store
  switch: the choice of the
  stores, `StoreChoice`, and the opened stores, `OpenedStores`, one line per store for the executor, the task queue and
  the installation of a view), `settings.rs` with
  `settings/{variables,read}.rs` (the settings; the reading of their variables; the bounds of the values read),
  `command.rs`, `module.rs`, `setup.rs`,
  `views.rs`, `memory.rs` (feature `test-utils`: the marker `InMemory` and `MemoryStores`, which opens and installs
  the stores in memory over `cqrsx_core::memory`),
  `diagnostics.rs` (the framework's own log line);
  `postgres.rs` + `postgres/` (feature `event-store-postgres`: the marker `Postgres`, the schemas, `PostgresPools`;
  `settings.rs` the settings and the plan of the pools, `open.rs` the opening of the pools, the probe of the schema and
  `PostgresOpenError`, `stores.rs` `PostgresStores`, which opens and installs its parts and the views' store; the event
  repository, outbox, task queue, pools; `checkpoint_store` and `view_repository` with `projections-postgres`),
  `mongodb.rs` + `mongodb/` (feature `projections-mongodb`: views and projection checkpoints in MongoDB), `process.rs` with
  `process/{lifecycle,error,logging}.rs` (the process: the task runtime and the processors next to any server, the
  logger, the shutdown signal; no feature), `axum.rs` (feature `axum`: the HTTP API over axum), `operation_utils.rs`
  (feature `operation-utils`: the operations that read without a bound or change the read side, among them the
  maintenance of a view behind `Views`), `test_utils.rs` (feature `test-utils`: the helpers of a test that drives a
  framework in memory).
- `cqrsx-framework/sql` — the canonical PostgreSQL schemas.
- `cqrsx-framework/tests` — integration tests of the framework; `framework.rs` runs it on PostgreSQL and MongoDB containers
  (from `cqrsx-fixtures`); `postgres.rs` starts PostgreSQL via `testcontainers` and runs the stores against it,
  `log_fallback.rs` checks the logs without a `tracing` subscriber; `mongodb.rs` starts MongoDB, `journal_in_postgres`
  also PostgreSQL.
- `cqrsx-core/tests` — integration tests of the core, in memory.
- `cqrsx-macros` — the derive macros (`Events`, `Command`, `Decide`, `Rejection`) and the attributes `#[aggregate]`,
  `#[event]`, `#[task]`, `#[task_handler]`.
- `cqrsx-fixtures` — a dev-dependency of the crates' tests: PostgreSQL and MongoDB containers on leased ports, captured
  logs, isolated test processes.
- `compose.yaml` — PostgreSQL for the local development of the library, with the schemas of `cqrsx-framework/sql`.
- `LICENSE`, `NOTICE` (the root of the repository) — Apache-2.0 for the whole repository (`license.workspace` in every
  crate), the copyright line a distribution keeps; the README's License section says what it asks. Each published crate
  links both into its directory.
- `doc/crates.md` — the crates, what each may and must not know, the rules of their boundaries, how three of them are
  published on crates.io.
  `doc/components.md` — the components and the naming contract: read both before adding a component or a crate.
- `demo/` — the demo projects on the library, a directory each; `demo/README.md` lists them.
  `demo/ticketing-example/` is the box office the documentation walks through: the application in `back-end/` (a Cargo
  workspace), its UI in `front-end/`, the databases in `db/`, and a `Makefile`, which starts, resets and stops them;
  `demo/ticketing-example/README.md` is its entry.

## Documentation

| What | Where |
|---|---|
| The library: overview, environment for the tests; the commands | `README.md`; `CLAUDE.md` (Commands) |
| Architecture and naming, crates and their boundaries, an application step by step, guarantees | `doc/components.md`, `doc/crates.md`, `doc/typical_scenario.md`, `doc/guarantees.md` |
| How the mechanisms work, explained with diagrams: command path, read path, task path | `doc/*.html` |
| A crate | its `README.md` (`cqrsx-core`, `cqrsx-framework`, `cqrsx-macros`) or one `//!` in its `lib.rs` (the others) |
| The demo projects; the box office: its layout, steps, how to run it and its UI | `demo/README.md`; `demo/ticketing-example/README.md` |
| Unfinished work, findings without an epic, what was decided not to do; the journal of finished work | `doc/backlog/`, `doc/backlog/journal.md` (ignored by git) |
| Known problems and inaccuracies of the present code, why they stay | `doc/known_issues/` |

The documentation stays true only if it changes with the code:
- **A change updates the documents of what it changes, in the same commit:** a renamed type, function, column, log
  field or variable, a new variable or default, a new guarantee, a changed behaviour. Before finishing, search the old
  names in `*.md`, `*.html`, `.env.example` and doc comments.
- **One topic, one place.** Every other document links to it and does not retell it: the list of crates, the rules, the
  commands, the variables. A copy is the first text to go stale.
- **A document describes the present.** No history ("since task 10", "formerly", "was renamed"), no plans: the history
  is git and the journal, plans are the backlog.
- **What mirrors the code is checked by a test** where it can be: the doctests of the crate READMEs (compiled, not
  `ignore`), the samples of the demo's stored formats, the crate graph of `doc/crates.md`. A new table of names or defaults gets such
  a test or is not written.
- **Links resolve:** `python3 .github/scripts/check-links.py` (also run by CI) checks every relative link and anchor in
  the tracked `.md` and `.html`; run it before every commit that touches a document or moves a file. A tracked file
  never links into `doc/backlog/`: a clone has no such directory; naming a task in plain text ("task 05 of epic 09")
  is fine. The README and the doc comments of a published crate are its page on docs.rs, which has no other file of the
  repository: they link to another file by its URL on GitHub main (`…/blob/main/<path>`, `…/tree/main/<directory>`),
  which the check resolves against the working tree as well. The crate graph of `doc/crates.md` is checked against
  `cargo metadata` by
  `python3 .github/scripts/check-crate-graph.py` (also run by CI); run it when a dependency between crates changes.
- **Finished work leaves the backlog:** the task file is deleted and the journal gets one line (epic and task, date,
  result, commit).
- **English.** The documentation is in English, the demo's included. HTML pages are standalone files (`<!doctype html>`,
  `<meta charset="utf-8">`, no external resources) committed to the project.

## Code guidelines

Rust code follows `.claude/rules/rust-style.md`: the Google Rust Style Guide adapted to this project
(no panics outside tests, borrow before clone, newtypes only for values easy to mix up, a parent module
holds its contract, no `#[non_exhaustive]`), with the list of Google rules not adopted. `/rust-style-review`
checks code against it. The rules apply to new and changed code: old code is not rewritten only for style,
defects are fixed wherever found.

Application code on cqrsx (the demo projects) follows `.claude/rules/cqrsx-application.md`: modules, aggregates, tasks, command
ids, events, event versions and metadata, and entry points. It is the one place of these rules: a decision about how an application uses
cqrsx becomes a rule there in the same change, a changed decision edits its rule, and the code follows the file.

## Tests and coverage

Every change ships with tests. Cover new code paths, including error branches, with unit tests
next to the code, integration tests in the crate's `tests`, or doctests.

Verification target: CI enforces **97% line coverage** for the workspace, for `cqrsx-core` and for `cqrsx-framework` alone
(`cqrsx-fixtures` counts only in the workspace total). The core has one feature, `test-utils` (the backend in memory and
the test tools): its own tests always have it, the tests of the other crates enable it. Keep every feature of the framework
(`event-store-postgres`, `projections-postgres`, `projections-mongodb`, `axum`, `operation-utils`, `test-utils`)
compiling and tested on its own together with a store feature, `event-store-postgres` (the default) or `test-utils`:
without either the framework does not compile. The other crates have no features. The framework's own tests get `test-utils`
from its dev-dependency on itself.

Integration tests need the Podman API socket; `DOCKER_HOST` must point to it
(`unix:///run/podman/podman.sock` in this environment). Fix failures, never relax thresholds or
ignore tests.

## Commands

From `cqrsx/`, the library's workspace:

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked -p cqrsx-core -p cqrsx-framework --no-default-features --all-targets -- -D warnings
# the library alone: no test-utils
cargo clippy --locked -p cqrsx-framework --no-default-features --features event-store-postgres --lib -- -D warnings
for p in cqrsx-core cqrsx-macros cqrsx-fixtures; do cargo check --locked -p $p --lib; done
cargo check --locked -p cqrsx-core --lib --features test-utils
cargo check --locked -p cqrsx-framework --no-default-features --features event-store-postgres --lib
# also: projections-postgres, projections-mongodb, test-utils, test-utils,axum, test-utils,operation-utils
RUSTDOCFLAGS=-Dwarnings cargo doc --locked --workspace --all-features --no-deps
python3 ../.github/scripts/check-links.py                    # relative links and anchors of the documentation
python3 ../.github/scripts/check-crate-graph.py              # the crate graph of doc/crates.md
RUST_TEST_THREADS=2 PROPTEST_RNG_SEED=42 cargo test --locked --workspace --all-features
cargo test --locked -p cqrsx-core                             # the core alone
# the framework in memory (without the flag the default feature `event-store-postgres` runs the container tests too)
cargo test --locked -p cqrsx-framework --no-default-features
cargo test --locked -p cqrsx-framework --no-default-features --features event-store-postgres
# also: projections-postgres, projections-mongodb, test-utils, test-utils,axum, test-utils,operation-utils
cargo llvm-cov --locked --workspace --all-features --fail-under-lines 97
cargo llvm-cov --locked -p cqrsx-core --fail-under-lines 97
cargo llvm-cov --locked -p cqrsx-framework --all-features --fail-under-lines 97
```

The back-end of a demo project is a workspace of its own with a CI job of its own; a change that touches one also
needs, from its directory (`demo/ticketing-example/back-end/`):

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace -- -D warnings   # lib and bin alone: no test-utils
cargo test --locked --workspace
```

Its README lists the checks of its UI (`front-end/`) and the smoke check (`make smoke`).

Before finishing: fmt, clippy (also without features and the docs), the link check, full tests, all coverage runs and,
for a change that touches the demo, its checks must pass.
