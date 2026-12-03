# Event versions example: one release that changes the meaning of an event

A small box office in two states, side by side: `release-1`, where the prices of the hall are whole euros, and
`release-2`, where they are cents, so that a seat can cost 12.50 euros. The release changes the meaning of the events
`SeatBooked` and `BookingCancelled` while their shape stays the same, and the example follows that change through
everything it touches: the event with its steps, the state of the aggregate and its snapshot, a task in the queue, a
view, and the check of the journal before the code goes out or back.

Each release is a complete application of one module, `box_office`, with one aggregate (`Concert`), one task
(`send_receipt`) and one view (`concert_halls`). The releases share no code: they are two states of one repository.
The application follows [the rules of an application on cqrsx](../../.claude/rules/cqrsx-application.md); the order
in which a release goes out is [An event changes](../../doc/typical_scenario.md#an-event-changes), not retold here.

## Layout

| Path | What |
|---|---|
| `release-1/` | the application before the release: a crate with its library and the binary `release-1` |
| `release-2/` | the same application after it |
| `sql/001-concert-halls.sql` | the table of the view, the database both releases work over (the framework creates no tables of views) |
| `tests/` | the releases over one PostgreSQL in a container: the rollout, nodes of both releases, the rollback |
| `src/lib.rs` | no code, only the crate doc of the root package that holds the tests |

## Read the release

```bash
diff -r release-1 release-2
```

The difference is the release:

- the events `SeatBooked` and `BookingCancelled` get a second version (`price_cents`, `refund_cents`); their first
  versions stay as `SeatBookedV1` and `BookingCancelledV1` in `v1.rs` files next to them, and a `From` step turns a
  first version into the current one;
- the state of `Concert` keeps the price of a booking in cents, and `STATE_VERSION` is 2;
- the price list is in cents and has a new row, `C`, at 12.50 euros;
- the task `send_receipt` gets a second version, `SendReceiptV2`; the handler of the first version stays, converts its
  sum and sends the same receipt, because the queue may still hold a task of the first version;
- the view `concert_halls` keeps its name and takes a new shape (`revenue_cents`); it is rebuilt after the release;
- the commands, the reactions, the receipt of the port and the tests of the decisions follow the cents.

Beyond the release the diff shows three places: the name and the description of the package in `Cargo.toml`, the crate
doc in `src/lib.rs`, and the `use release_N::…` line of `src/main.rs`. The new tests of the second release are its
samples: every stored format of an event has a literal JSON sample, the samples of the first and the second version of
one booking decode to equal events, and the state has a sample of its version.

## The scenario tests

Each test starts its own PostgreSQL, builds a `Cqrsx` of a release over it as a node, and drives the nodes through the
commands of the application and `run_tasks()` and `catch_up()`. It needs Docker or Podman (`DOCKER_HOST` set), as the
tests of the library do.

| Test | What it shows |
|---|---|
| `tests/rollout.rs`, `a_release_that_changes_an_event_is_rolled_out` | release 1 books seats, leaves a snapshot and a task in the queue and stops; the journal checks as readable by release 2; its cancellation reads the history through the steps and refunds 8000 cents; the task of the first version runs through the handler that stays; the view is rebuilt and verified |
| `tests/mixed_nodes.rs`, `nodes_of_both_releases_over_one_database` | a concert with an event of the second version is unavailable to a node of release 1; a concert without one is served by both, and a refused command of release 2 leaves the snapshot of release 1 as it was; a task of the second version stays `pending` under a node of release 1 until a node of release 2 runs it |
| `tests/rollback.rs`, `a_rollback_before_the_first_event_of_the_new_version` | release 2 wrote only an event without a new version and a snapshot of its own: release 1 reads the journal, does not use that snapshot and goes on, in euros |
| `tests/rollback.rs`, `a_rollback_after_the_first_event_of_the_new_version_is_closed` | release 2 wrote `SeatBooked` of the second version: the check of release 1 names the unreadable event, and the concert is unavailable to release 1 |

The second way to give a view a new shape is a new name: the new view is built beside the old one and the old one is
removed later. The example takes the first way, the same name and a rebuild.

## Check a journal

`release-N check-journal` reads the whole journal of every aggregate type of the release, writes nothing and prints, per
aggregate type, the events, the stored formats with their counts, the longest history and the events the release does not
read. It needs the database of the release in `BOX_OFFICE_DATABASE_URL` (the other `BOX_OFFICE_*` variables are the
framework's) and exits with 0 when every event is readable.

```bash
BOX_OFFICE_DATABASE_URL=postgresql://… cargo run -p release-2 -- check-journal
```

## What it does not show

A new type of event, a change of the shape of an event without a change of its meaning, and running the application
(HTTP, the task runtime): the tests of the library cover the first two, [`ticketing-example`](../ticketing-example/README.md)
and [Encore](../encore/README.md) the third.

## Checks

From this directory:

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace -- -D warnings
cargo test --locked --workspace
```
