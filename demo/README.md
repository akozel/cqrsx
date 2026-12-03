# Demo projects

Applications built on the `cqrsx` library, one directory per project. A project is a Cargo workspace of its own: it
takes the library's crates by path (`../../cqrsx/<crate>`), keeps its own `Cargo.lock` and `target/`, and is built,
run and tested from its directory. Its `README.md` is its entry.

| Project | What it shows |
|---|---|
| [`encore/`](encore/README.md) | Encore, an online box office for a concert hall with a UI: two aggregates and their rules, a chain of outbox tasks with retries, read models in MongoDB and their rebuild while the box office stays open, an X-ray of both databases, k6 load tests and chaos scenes |
| [`ticketing-example/`](ticketing-example/README.md) | the box office as small as it gets, the application the documentation walks through: Encore's business logic without what only shows the architecture at work; an aggregate, a view and tasks added step by step, each step with a test in memory, then PostgreSQL, MongoDB and HTTP |
| [`event-versions-example/`](event-versions-example/README.md) | one release that changes the meaning of an event, as two releases of a small box office side by side: event versions with their steps, the version of the state, a task of two versions, a view that is rebuilt, the check of a journal, and the rollout, mixed nodes and rollback on PostgreSQL |

## What the projects share

- **The rules of an application on cqrsx**, [`.claude/rules/cqrsx-application.md`](../.claude/rules/cqrsx-application.md):
  modules and layers, aggregates, tasks, command ids, event versions, metadata, entry points. They apply to every file under `demo/`.
- **The settings of the repository's root**: `rust-toolchain.toml`, `rustfmt.toml` and `clippy.toml`, which `rustup`,
  `cargo fmt` and clippy find from any directory below.
- **CI** (`.github/workflows/ci.yml`): the job `Fmt` checks the formatting of every project; the job `Demo` runs clippy
  and the tests of each project of its matrix. The crate graph of [`doc/crates.md`](../doc/crates.md#dependency-graph)
  holds the edges of every project, which `.github/scripts/check-crate-graph.py` finds by `demo/*/Cargo.toml`.
- **Images**: their build context is the repository's root, since an image needs the library's workspace next to the
  project; the root `.dockerignore` keeps the build artifacts out of it.

## A new project

1. A directory `demo/<project>/` with a `Cargo.toml` that declares a `[workspace]` and takes the library's crates by path,
   and a `README.md`.
2. A line in the table above.
3. The project's name in the matrix of the job `Demo` of `.github/workflows/ci.yml`.
4. Its edges in the graph of `doc/crates.md`: `check-crate-graph.py` lists the missing ones.
5. Ports and a compose project name of its own (`name:` of its `compose.yaml`), so that it runs next to the other
   projects and to the library's PostgreSQL (`cqrsx/compose.yaml`, port 5433).
