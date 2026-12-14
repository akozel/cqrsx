# Demo projects

Applications built on the `cqrsx` library, one directory per project. A project keeps each of its applications in a
directory of its own: the back-end in `back-end/`, a Cargo workspace of its own that takes the library's crates by path
(`../../../cqrsx/<crate>`), keeps its own `Cargo.lock` and `target/`, and is built and tested from its directory; the
UI, if it has one, in `front-end/`. Next to them lie its `README.md`, its entry, and a `Makefile`, which starts the
databases and the applications, resets the databases and stops it all.

| Project | What it shows |
|---|---|
| [`ticketing-example/`](ticketing-example/README.md) | the box office as small as it gets, the application the documentation walks through, with a small UI: two aggregates and their rules, a chain of tasks with retries, views in MongoDB; an aggregate, a view and tasks added step by step, each step with a test in memory, then PostgreSQL, MongoDB and HTTP; one release that moves its prices from euros to cents, with the history of the release before in its database |

## What the projects share

- **The rules of an application on cqrsx**, [`.claude/rules/cqrsx-application.md`](../.claude/rules/cqrsx-application.md):
  modules and layers, aggregates, tasks, command ids, event versions, metadata, entry points. They apply to every file under `demo/`.
- **The settings of the repository's root**: `rust-toolchain.toml`, `rustfmt.toml` and `clippy.toml`, which `rustup`,
  `cargo fmt` and clippy find from any directory below; a back-end may narrow them with a `rustfmt.toml` of its own.
- **CI** (`.github/workflows/ci.yml`): the job `Fmt` checks the formatting of every back-end; the job `Demo` runs clippy
  and the tests of the back-end of each project of its matrix, then its `make smoke`. The crate graph of
  [`doc/crates.md`](../doc/crates.md#dependency-graph) holds the edges of every project, which
  `.github/scripts/check-crate-graph.py` finds by `demo/*/back-end/Cargo.toml`.

## A new project

1. A directory `demo/<project>/` with a `README.md`, a `Makefile`, and a `back-end/` whose `Cargo.toml` declares a
   `[workspace]` and takes the library's crates by path.
2. A line in the table above.
3. The project's name in the matrix of the job `Demo` of `.github/workflows/ci.yml`.
4. Its edges in the graph of `doc/crates.md`: `check-crate-graph.py` lists the missing ones.
5. Ports and container names of its own (the variables of its `Makefile`), so that it runs next to the other projects
   and to the library's PostgreSQL (`cqrsx/compose.yaml`, port 5433).
