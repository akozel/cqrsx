# cqrsx-framework

The framework of [cqrsx](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-core/README.md): the application's modules assembled into one running application over
PostgreSQL and MongoDB stores (in tests, over stores in memory), with its settings read from the environment and, with
the feature `axum`, served until a signal. The stores are modules of the framework (`postgres`, `mongodb`) behind
features. The framework holds no logic of its own: the components it assembles, the contracts of an application and the
rules are in the README of the core, the crates and their boundaries in
[`doc/crates.md`](https://github.com/akozel/cqrsx/blob/main/doc/crates.md).

The application registers its pieces in modules and builds `Cqrsx` over the stores it names: `event_store(Postgres)` and
`projections(Postgres)` or `projections(MongoDb)`; a test names `InMemory` for both.
The [typical scenario](https://github.com/akozel/cqrsx/blob/main/doc/typical_scenario.md) follows a cancellation through a refund.

## Quick start

An application with its journal in PostgreSQL, its views in MongoDB and an HTTP API, tested in memory:

```toml
[dependencies]
cqrsx-core = "0.1"
cqrsx-framework = { version = "0.1", features = ["projections-mongodb", "axum"] }
serde = { version = "1", features = ["derive"] }
thiserror = "2"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
uuid = { version = "1", features = ["serde", "v7"] }

[dev-dependencies]
cqrsx-core = { version = "0.1", features = ["test-utils"] }
cqrsx-framework = { version = "0.1", features = ["test-utils"] }
```

This complete example is adapted from [`tests/framework/modules.rs`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/tests/framework/modules.rs) and
[`tests/framework/scenario.rs`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/tests/framework/scenario.rs): a box office books a seat, a task records a ticket
in the fan's wallet, a second task mails it, and the hall view catches up. It runs without databases.

```rust
use cqrsx_core::{
    domain::{aggregate::{Aggregate, aggregate}, command::{Command, CommandId, Decide}, event::{EventEnvelope, Events, event}, rejection::Rejection},
    reactions::{Decided, Reactions, Then},
    task::{policy::{RetryPause, TaskPolicy}, task},
    view::View,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use cqrsx_framework::{Cqrsx, memory::InMemory, module::Module, setup::{Setup, SetupError}};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Show {
    seats: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "seat_booked", version = 1)]
struct SeatBooked {
    seat: String,
    fan: String,
    booking_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum ShowEvent {
    SeatBooked(SeatBooked),
}

/// A booking, identified by its `booking_id`.
#[derive(Clone, Debug, Command)]
struct BookSeat {
    seat: String,
    fan: String,
    booking_id: Uuid,
}

#[derive(Debug, PartialEq, thiserror::Error, Rejection)]
enum ShowError {
    #[error("seat {seat} is taken")]
    SeatTaken { seat: String },
}

// The test of the sample of its snapshot, `tests::snapshot_sample`, lies with the tests of the module.
#[aggregate(name = "show", version = 1)]
impl Aggregate for Show {
    type Id = String;
    type Command = BookSeat;
    type Event = ShowEvent;
    type Rejection = ShowError;
    type Rules = ();

    fn apply(&mut self, ShowEvent::SeatBooked(booked): ShowEvent) {
        self.seats.insert(booked.seat, booked.fan);
    }
}

impl Decide<Show> for BookSeat {
    fn decide(self, show: &Show, _: &()) -> Result<ShowEvent, ShowError> {
        if show.seats.contains_key(&self.seat) {
            return Err(ShowError::SeatTaken { seat: self.seat });
        }
        Ok(ShowEvent::SeatBooked(SeatBooked {
            seat: self.seat,
            fan: self.fan,
            booking_id: self.booking_id,
        }))
    }
}

/// A booked seat goes into the fan's wallet.
impl Reactions for Show {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            ShowEvent::SeatBooked(booked) => then.task(RecordTicket {
                fan: booked.fan.clone(),
                seat: booked.seat.clone(),
            }),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Wallet {
    tickets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "ticket_recorded", version = 1)]
struct TicketRecorded {
    seat: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum WalletEvent {
    TicketRecorded(TicketRecorded),
}

#[derive(Clone, Debug, Command)]
struct Record {
    seat: String,
}

#[derive(Debug, PartialEq, thiserror::Error, Rejection)]
enum WalletError {
    #[error("ticket {seat} is recorded already")]
    AlreadyRecorded { seat: String },
}

#[aggregate(name = "wallet", version = 1)]
impl Aggregate for Wallet {
    type Id = String;
    type Command = Record;
    type Event = WalletEvent;
    type Rejection = WalletError;
    type Rules = ();

    fn apply(&mut self, WalletEvent::TicketRecorded(recorded): WalletEvent) {
        self.tickets.push(recorded.seat);
    }
}

impl Decide<Wallet> for Record {
    fn decide(self, wallet: &Wallet, _: &()) -> Result<WalletEvent, WalletError> {
        if wallet.tickets.contains(&self.seat) {
            return Err(WalletError::AlreadyRecorded { seat: self.seat });
        }
        Ok(WalletEvent::TicketRecorded(TicketRecorded { seat: self.seat }))
    }
}

/// A recorded ticket is mailed to its fan; the metadata of the task names the template of the letter.
impl Reactions for Wallet {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            WalletEvent::TicketRecorded(recorded) => then.with_metadata([("template", "ticket")]).task(MailTicket {
                to: decided.aggregate_id.clone(),
                seat: recorded.seat.clone(),
            }),
        }
    }
}

/// The step of the chain: the ticket goes into the fan's wallet.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_ticket", version = 1)]
struct RecordTicket {
    fan: String,
    seat: String,
}

/// Records the ticket. A task delivered again runs its command under the same id: a duplicate, which is done.
#[task_handler]
async fn record_ticket(task: RecordTicket, command: TaskCommand) -> TaskResult {
    command.execute::<Wallet>(&task.fan, Record { seat: task.seat }).await.into()
}

/// The e-mail of a ticket to a fan.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "mail_ticket", version = 1)]
struct MailTicket {
    to: String,
    seat: String,
}

trait MailService: Send + Sync {
    fn send(&self, to: &str, seat: &str);
}

/// The handlers' dependency: the mail service, by this type.
type Mailer = dyn MailService;

#[derive(Default)]
struct Outbox(Mutex<Vec<String>>);

impl MailService for Outbox {
    fn send(&self, to: &str, seat: &str) {
        self.0.lock().unwrap().push(format!("{to}:{seat}"));
    }
}

#[task_handler]
async fn mail_ticket(task: MailTicket, mail: &Mailer) -> TaskResult {
    mail.send(&task.to, &task.seat);
    TaskResult::done()
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Hall {
    seats: BTreeMap<String, String>,
}

impl View<Show> for Hall {
    const NAME: &'static str = "halls";

    fn apply(&mut self, event: &EventEnvelope<Show>) {
        let ShowEvent::SeatBooked(booked) = &event.payload;
        self.seats.insert(booked.seat.clone(), booked.fan.clone());
    }
}

/// The budget of both policies without `ATTEMPTS`.
const ATTEMPTS: NonZeroU16 = NonZeroU16::new(3).unwrap();

/// The box office: the shows and their halls.
fn box_office(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("box_office").aggregate::<Show>(()).view::<Hall, Show>())
}

/// The wallets: the step (a second between attempts) and the e-mail (backing off from a second to eight), both with
/// the budget of `ATTEMPTS`, and a mail service of their own. A policy is a value: tasks that behave alike share it.
fn wallets(setup: &Setup) -> Result<Module, SetupError> {
    let attempts = setup.env("ATTEMPTS", ATTEMPTS)?;
    let step = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), attempts);
    let mail = TaskPolicy::new(RetryPause::backoff(Duration::from_secs(1), Duration::from_secs(8)), attempts);
    let mailer: Arc<Mailer> = Arc::new(Outbox::default());
    Ok(Module::new("wallets")
        .aggregate::<Wallet>(())
        .provide(mailer)
        .task(record_ticket, step)
        .task(mail_ticket, mail))
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory).projections(InMemory)
        .module(box_office).module(wallets)
        .provide(mail).build().await.unwrap();
    let booking_id = Uuid::now_v7();
    cqrsx.execute::<Show>(&"show-1".into(), CommandId::generate(), BookSeat {
        seat: "A1".into(), fan: "fox".into(), booking_id,
    }).await.unwrap();
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 2); // record the ticket, then mail it
    assert_eq!(*outbox.0.lock().unwrap(), ["fox:A1"]);
    cqrsx.catch_up().await.unwrap();
    // `get`, `list` and `range` answer `Result<_, ViewsError>`: `Unknown` for a view the framework does not have
    let hall = cqrsx.view::<Hall>().get(&"show-1").await.unwrap().unwrap();
    assert_eq!(hall.view.seats.get("A1").map(String::as_str), Some("fox"));
}
```

A command enters through `Cqrsx::execute::<A>(&id, command_id, command)`: the entry point of the application gives the
id of the command (from a header, the body of a request or its own generator, `CommandId::generate()`). The command
starts a chain, so its correlation id is its own id, and every event it commits stores the command id, the correlation
id and the time it was written. `cqrsx.with_metadata([("trace_id", trace_id)]).execute::<A>(..)` also stores the
application's metadata with each of those events; the framework neither reads it nor names its keys. A task gets
metadata the same way, in the reaction that plans it: `then.with_metadata([("template", "ticket")]).task(..)` keeps
the entries next to the task's body, where its handler reads them with `ctx.attempt().metadata()`.

## Running on PostgreSQL

The function `serve` of [`demo/ticketing-example/back-end/src/main.rs`](https://github.com/akozel/cqrsx/blob/main/demo/ticketing-example/back-end/src/main.rs) below uses the
`projections-mongodb` and `axum` features; it is application source, not a standalone example. `DEFAULTS` and the module
roots are defined by `ticketing_example`. The framework reads its settings from the `TICKETING_*` variables (and the
library's `OUTBOX_*`), opens PostgreSQL pools and configures the MongoDB read side, then serves the module routes
alongside the workers and projection processors until a signal. It creates no tables: the schemas are applied before
the first start ([Applying the schemas](#applying-the-schemas)). The exit code tells the supervisor whether a new start
can help: 0 after the signal, 78 for the configuration, 70 for a defect, 75 for a failure of the moment.

```text
async fn serve() -> ExitCode {
    let served = Cqrsx::from_env("TICKETING")
        .defaults(DEFAULTS)
        .event_store(Postgres)
        .projections(MongoDb)
        .module(concert::module)
        .module(fan::module)
        .serve(cqrsx_framework::axum::server)
        .await;
    let Err(error) = served else {
        return ExitCode::SUCCESS;
    };
    eprintln!("{}: {error}", env!("CARGO_PKG_NAME"));
    error.exit_code()
}
```

## Features

| Feature | Adds | Default |
|---|---|---|
| `event-store-postgres` | the event store (the journal, the snapshots, the outbox and the task queue) in PostgreSQL: the marker `Postgres` of `Builder::event_store`, and the module `postgres` with the stores, the pools and the schemas | yes |
| `projections-postgres` | the views and the checkpoints of their processors in PostgreSQL: the marker `Postgres` of `Builder::projections`; includes `event-store-postgres` | no |
| `projections-mongodb` | the views and the checkpoints of their processors in MongoDB: the marker `MongoDb` of `Builder::projections`, and the module `mongodb`; includes `event-store-postgres` | no |
| `axum` | the HTTP API over axum 0.8: `Module::routes`, `Cqrsx::router` (with `TraceLayer`) and the server `axum::server`; the process (logger, shutdown signals, the coordinated stop of the server, the task runtime and the processors) is the crate's own, whatever the feature. `Cqrsx::run` takes any server (or `Cqrsx::no_server()` for a process without one), and `Module::endpoints` holds a module's endpoints in the type of a server the application brings (gRPC, MQTT); the routes of the modules are merged when the framework is assembled, so two modules routing one path fail `build` with axum's panic before any store is opened | no |
| `operation-utils` | the operations that read without a bound or change the read side: `Cqrsx::history`; `Views::{totals, verify, request_rebuild, request_rebuild_key}`; `ViewQuery::rebuild`. The criterion is the API rule in [components](https://github.com/akozel/cqrsx/blob/main/doc/components.md#naming-and-integration-rules) | no |
| `test-utils` | the framework in memory: the marker `memory::InMemory` for `Builder::event_store` and `Builder::projections`, and the helpers of a test that drives it: `Cqrsx::{run_tasks, catch_up}`, `Cqrsx::dispatcher` (the task handlers, for an attempt a test makes by hand), `Builder::{postgres_pools, mongodb_client}` (stores a test opened itself, outside the plan of the settings) and the raw stores, `journal`, `outbox`, `checkpoints`, `documents::<V, A>` (the stores themselves come with the core's feature `test-utils`, which this one enables). An application enables it in `[dev-dependencies]`; the crate's own tests have it. The criterion is the API rule in [components](https://github.com/akozel/cqrsx/blob/main/doc/components.md#naming-and-integration-rules) | no |

The framework needs a store feature, `event-store-postgres` (the default) or `test-utils`: without both it does not compile
(`compile_error!`), for there would be nothing to give `event_store(..)`. A builder has no default stores either:
without `event_store(..)` the build is refused (`BuildError::NoJournal`), and modules with views and no
`projections(..)` are refused too (`BuildError::ViewsWithoutStore`). A test takes `test-utils`, names `InMemory` and
drives the framework with `run_tasks()` and `catch_up()`. A durable application takes `event-store-postgres`, a feature
for its views (`projections-postgres` or `projections-mongodb`) and `axum`: `serve` runs the routes, the task runtime
and the processors in one process. The views in MongoDB leave the journal in PostgreSQL, since a checkpoint holds a position of it (views in a database over a journal in memory
are refused when the framework is built).

## Configuration

A `Builder` starts from settings of one's own (`Cqrsx::with_settings`, e.g. `Settings::default()`, the library's) or from
variables (`Cqrsx::from_env`, `Cqrsx::from_lookup`). Every tunable is a checked value
with a default. The framework reads its settings from variables under the
application's prefix (`Cqrsx::from_env("SHOP")`: `SHOP_SNAPSHOT_EVERY`, …) and the task runtime's `OUTBOX_*` as they
are, with the `ApplicationDefaults` where a variable is absent. A variable of the prefix is trimmed and counts as
absent when blank; a value that does not parse or is out of its bounds fails the build and names its variable. A
module reads its own variables through its `Setup`, under the same prefix.

Settings can also be built by hand, without a variable: `Settings::try_new(..)` checks the lock limits against the handler
timeout, and the `with_*` methods set the rest (`with_postgres`, `with_mongodb`, `with_application_name`, `with_http_addr`,
`with_lag_cap`, `with_conflict_retry`, `with_node_name`). They check nothing, since their values
come already checked (`PostgresSettings::try_new`, `NonZeroU64`).

```rust
# #[cfg(feature = "event-store-postgres")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use cqrsx_framework::{
    Cqrsx,
    postgres::{
        DEFAULT_DATABASE_HISTORY_POOL_SIZE, DEFAULT_DATABASE_MAIN_POOL_SIZE, DEFAULT_DATABASE_PROJECTION_POOL_SIZE, Postgres,
        PostgresSettings, pool::StatementTimeout,
    },
    settings::Settings,
};

let postgres = PostgresSettings::try_new(
    "postgresql://shop:secret@db.internal/shop",
    DEFAULT_DATABASE_MAIN_POOL_SIZE,
    StatementTimeout::Default,
    DEFAULT_DATABASE_HISTORY_POOL_SIZE,
    DEFAULT_DATABASE_PROJECTION_POOL_SIZE,
)?;
let settings = Settings::default().with_postgres(postgres).with_application_name("shop");
// Nothing is opened until `build().await`.
let _builder = Cqrsx::with_settings(settings).event_store(Postgres);
# Ok(())
# }
# #[cfg(not(feature = "event-store-postgres"))]
# fn main() {}
```

The table lists every variable with the library's default, as `Settings::description` writes it; a test of this crate
(`tests/readme.rs`) compares it with the code.

| Variable | Default | Setting |
|---|---|---|
| `SNAPSHOT_EVERY` | `10` | a snapshot of an aggregate every this many events |
| `COMMAND_LOCK_MAX_WAIT_MS` | `1 s` | how long a command waits for its aggregate's lock; below `OUTBOX_HANDLER_TIMEOUT_MS`, since a chain step waits inside its handler |
| `COMMAND_LOCK_MAX_WAITERS` | `128` | commands that may wait for one aggregate's lock; the next one is unavailable |
| `PROJECTION_POLL_MS` | `250 ms` | how long a processor waits for the next page when no commit woke it |
| `PROJECTION_PAGE` | `1000` | events per page of the journal |
| `PROJECTION_LEASE_MS` | `10 s` | the lease of a checkpoint (at least 1 s): another node replaces a killed owner after it |
| `PROJECTION_RETRY_BASE_MS` | `500 ms` | the pause after the first failed round; it doubles with every failure in a row |
| `PROJECTION_RETRY_MAX_MS` | `10 s` | the longest pause after a failed round |
| `PROJECTION_WRITE_CONCURRENCY` | `16` | documents written at once, live batches and rebuild writes together |
| `PROJECTION_KEY_BUFFER` | `64` | jobs one key may hold in the delivery (at least 2) |
| `PROJECTION_MAX_BATCH` | `32` | live jobs of one key one handler call takes at most; 1 turns the batches off |
| `PROJECTION_REBUILD_KEYS` | `100` | keys per page of a rebuild, between two live pages |
| `PROJECTION_WAKE_DELAY_MS` | `0 s` | how long a processor waits after a commit woke it, so that the commits of a burst land in one page |
| `PROJECTION_LAG_CAP` | `100000` | events counted at most for how far a view is behind its journal |
| `NODE_NAME` | `none` | the owner of this node's checkpoints; absent, a fresh id every start ([Several nodes](#several-nodes)) |
| `OUTBOX_WORKER_CONCURRENCY` | `128` | task workers of the process |
| `OUTBOX_BUFFER_CAPACITY` | `128` | claimed tasks waiting for a worker |
| `OUTBOX_BUFFER_REFILL_PERCENT` | `25 %` | the next claim comes once fewer than this share of the buffer waits |
| `OUTBOX_POLL_MS` | `1 s` | the pause between the claims of an idle runtime |
| `OUTBOX_HANDLER_TIMEOUT_MS` | `15 s` | how long a handler runs; then its attempt is retried |
| `OUTBOX_LEASE_MS` | `60 s` | how long a claim lasts; it must cover the wait in the buffer, the handler and the storage calls (checked, see `outbox.lease_budget` in the description) |
| `OUTBOX_STORAGE_TIMEOUT_MS` | `6 s` | the budget of one call to the task queue's storage: a claim, a settlement, a recovery |
| `OUTBOX_WORKER_RESTART_LIMIT` | `20` | task workers that die this many times within the window stop the task runtime and the process (code 75) instead of restarting in a loop |
| `OUTBOX_WORKER_RESTART_WINDOW_MS` | `10 s` | the window of `OUTBOX_WORKER_RESTART_LIMIT` |
| `FAILED_TASK_WINDOW_MS` | `259200 s` | three days: how long after its failure a task still counts at the start; a failed task older than this is not looked at (0: no failed task is) (see [Tasks by format](#tasks-by-format)) |
| `DATABASE_URL` | `postgresql://cqrsx:***@localhost:5433/cqrsx` | the PostgreSQL database (feature `event-store-postgres`) |
| `DATABASE_MAIN_POOL_SIZE` | `10` | connections for the commands, the task queue, the checkpoints and the views in PostgreSQL |
| `DATABASE_STATEMENT_TIMEOUT_MS` | `4 s` | the statement timeout of the main and the projection pools; 0: no cap |
| `DATABASE_HISTORY_POOL_SIZE` | `1` | connections for whole-history reads: verify, the size of the journal, the history of one aggregate (feature `operation-utils`) |
| `DATABASE_PROJECTION_POOL_SIZE` | `4` | connections for the processors' reads of the journal |
| `MONGODB_URI` | `mongodb://localhost:27017` | the MongoDB server (feature `projections-mongodb`); the client waits 3 s to select a server and to connect |
| `MONGODB_POOL_SIZE` | `10` | connections of the MongoDB client |
| `MONGODB_DATABASE` | `read` | the database of the views and their checkpoints |
| `HTTP_ADDR` | `127.0.0.1:8080` | where `Builder::serve` listens |

`Cqrsx::description()` (and `Settings::description()`) lists the values a running framework uses under the same names,
with the values derived from them under dotted names in lower case (`outbox.lease_budget`, the plan of each pool:
`postgres.main.max_connections`, …) and the keys its modules describe. `DATABASE_URL` and `MONGODB_URI` are described
with the password replaced by `***` (`settings::redacted`); `Settings` and the settings of the stores print the same
way.

## Testing

`Cqrsx::with_settings(Settings::default()).event_store(InMemory).projections(InMemory)` assembles the application's
modules over the stores in memory; the tools for an aggregate, a use case and a handler are in the
[testing table of the core](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-core/README.md#testing). `InMemory`, `run_tasks()`, `catch_up()` and the stores of the
framework in memory need the feature `test-utils` in the test's `[dev-dependencies]`.

The two helpers answer with a `Result`, so a store that is down fails the test with its reason:
`run_tasks() -> Result<usize, TaskProcessingError>` is `Ok(attempts)` and fails when the lease recovery fails or the queue
refuses a claim (an attempt whose settlement could not be confirmed still counts as an attempt: the lease returns the
task later); `catch_up() -> Result<(), CatchUpError>` fails at once with `CatchUpError::Views` when a view's lag cannot be
read, and with `CatchUpError::TimedOut { view, lag, timeout }` when a view is still behind after `CATCH_UP_TIMEOUT`
(30 s). Both types are in `test_utils`.

## Operations

### Logs

`Builder::serve` installs the process logger: `RUST_LOG` is one level (`error`, `warn`, `info`, `debug`, `trace` or `off`,
default `info`; blank counts as absent), not a list of directives. An application that does not call `Builder::serve` installs a `tracing` subscriber of
its own. A log line names the failure by category and code (`storage_category`, `storage_code`), never by the message of a
driver or the data of a command; when an event cannot be read the line adds the stored format (`decode`, `event_type`, `event_version`). The logger of `serve` also logs every panic of the process as `panicked` with its place
and thread, without its text (the standard hook still prints it to stderr).

### Applying the schemas

The framework creates no tables. Before the first start apply the schemas of
[`sql/`](https://github.com/akozel/cqrsx/tree/main/cqrsx/cqrsx-framework/sql) in the order of their numbers (the documentation of the module `postgres` says how); each view kept in PostgreSQL also needs a table of its own, whose shape `PostgresViewRepository::new`
gives. MongoDB needs nothing: a collection appears with its first document. At start the framework asks the database it
opened for every table it will use with its columns, and MongoDB for the collections of its database: a schema not
applied, a table of a view not created or a store that refuses fails the build instead of every command after the
start. Pools and a client a test hands over (`postgres_pools`, `mongodb_client`, feature `test-utils`) are not asked.
`events` keeps the id of the committing command (`command_id`), the id of the first command of its chain
(`correlation_id`) and the time of the write (`recorded_at`) in columns of their own; its `metadata` is the
application's map alone. The `payload` and `metadata` of `events` and the `payload` of `snapshots` are `json`: the
framework writes the text serde makes of the event, the map and the state (keys in the order of the fields), and reads
it back as it is. A row of `snapshots` also holds the `format` of the snapshot: what the state was computed with, by which a
store decides whether to use it. `events` has two unique keys: its primary key `(aggregate_type, aggregate_id, sequence)`,
which two writers of one aggregate race for (the second finds its sequence taken), and the unique index
`events_command_idx` over `(aggregate_type, aggregate_id, command_id)`, which keeps one event of an aggregate per
command. A write that breaks either key (or a unique key of `snapshots`) writes nothing; the attempt then looks the
command id up in the journal. An event of the same command (written by another node, or by an earlier run of the
command) is answered as a duplicate without a retry; otherwise the write is a conflict, the command is retried on the
fresh state, and when its attempts are used up it is answered `CommandError::Conflict`. At start the framework looks
for a valid unique index over exactly the columns `aggregate_type`, `aggregate_id` and `command_id`, by its columns
and not by its name (in any order; not partial, without an expression or included columns); without it the build
fails as the configuration, with the text `no unique index on (aggregate_type, aggregate_id, command_id)`. A unique
index of one's own on `events` or `snapshots` turns its violations into the same retries and conflict.

The index `events_format_idx` over `(aggregate_type, event_type, event_version)` gives the stored formats of an aggregate
type (`EventRepository::stored_formats`): one visit of the index per format, whatever the number of events. At start the
framework looks for a valid B-tree index over exactly `aggregate_type`, `event_type`, `event_version` in that order, all
ascending and each in the collation of its column, by its columns and not by its name; without it the build fails as the
configuration, with the text `no index on (aggregate_type, event_type, event_version)`. An index of another collation
than its column does not count: PostgreSQL would not walk it for the formats and would sort the events of the type
instead.

The index `transactional_outbox_failed_idx` over `(task_type, task_version, finished_at DESC)` where
`status = 'failed' AND failure_cause <> 'handler_failure'` gives the formats of the failed tasks the start check counts
(`TaskQueue::stored_formats`), the index `transactional_outbox_ready_idx` those of the pending ones. At start the
framework looks for a valid B-tree index over exactly those columns, with `finished_at` descending, partial on exactly
that condition, each column in the collation of its own, by its columns and not by its name; without it the build fails
as the configuration, with the text
`no index on (task_type, task_version, finished_at DESC) where status = 'failed' and failure_cause <> 'handler_failure'`.

#### Stored formats at start

When the build has opened the stores itself, it asks the journal, over the connection that asked for the schema (one
of the main pool, with its statement timeout, so the start opens no other), for the stored formats of every aggregate type the modules name (an aggregate, or the aggregate of a view; each type once) and
compares them with `Events::FORMATS` of the type: one read of the index per type, whatever the number of events. A format
outside the list refuses the build with `BuildError::UnreadableFormats`, which names the aggregate type and every such
format; the cause is a defect, exit code 70. A journal that does not answer fails the build as a failure of the moment,
`BuildError::StoredFormats`, code 75. An event type that lists no formats is not compared. The build logs one `info` line
per type (`component="framework"`, `operation="check_formats"`, `aggregate_type`, `stored_formats`): a type with
`stored_formats=0` has no event under its `Aggregate::TYPE`, which is what a renamed type reads. Pools handed over by a
test (`Builder::postgres_pools`) are not asked, and the stores in memory start empty. The check sees a version or an event
type the code does not list. It reads no event: a payload that does not decode or a step that fails is met when the
event is read. The guarantee is [G-46](https://github.com/akozel/cqrsx/blob/main/doc/guarantees.md).

### Compressing large snapshots

A snapshot larger than about 2 KB (the threshold of TOAST) is compressed by PostgreSQL on every write and decompressed
on every load of its aggregate. The schemas name no compression method: a value takes the one `default_toast_compression`
names when it is written, `pglz` unless the server is told otherwise. `lz4` spends less CPU in both directions and
compresses a little less; it needs a server built with it, as the official images are. Choose it for the server
(`postgresql.conf`, or `-c default_toast_compression=lz4` on the command line), for one database
(`ALTER DATABASE … SET default_toast_compression = lz4`) or for the snapshots alone
(`ALTER TABLE snapshots ALTER COLUMN payload SET COMPRESSION lz4`). The server and the database setting also reach every
other large value (the outbox, the views kept in PostgreSQL); the column's own method limits it to the snapshots. The
values written before keep their method and read as before.

### Retrying a failed task

A task that failed keeps its row in `transactional_outbox` with `status = 'failed'`, the text of its last error
(`last_error`) and the cause of its failure (`failure_cause`), one of four words. The line `task failed` of the log
names the same word in its field `cause`; neither the row nor the line holds the payload or the text of a decoding
error.

| Cause | When | Return it |
|---|---|---|
| `handler_failure` | The handler answered `fail`. | Usually not: the answer is a decision about the task. |
| `unreadable_task` | The attempt did not read as a task of its handler: another format, or a payload its type does not decode. The task fails on this attempt, whatever its budget. | Yes, once the code reads it. |
| `attempt_limit_reached` | A retry, a timeout or a panic on the last attempt. | Yes, once the failure is gone. |
| `lease_expired` | The lease ran out on the last attempt: the worker died or hung. | Yes. |

Once what failed the task is fixed, the operator script
[`requeue-failed-outbox.sql`](https://github.com/akozel/cqrsx/blob/main/cqrsx/cqrsx-framework/sql/requeue-failed-outbox.sql) (the constant
`cqrsx_framework::postgres::REQUEUE_FAILED_OUTBOX_TASK`) returns the task to `pending` with a fresh attempt budget and
no cause; it keeps the id and the payload, so an idempotent receiver recognises the repeat. The failed tasks of one
cause:

```sql
SELECT id, task_type, task_version, attempts, failure_cause, last_error
FROM transactional_outbox WHERE status = 'failed' AND failure_cause = 'unreadable_task';
```

The script takes the task's id as its one parameter: from Rust
`sqlx::query(REQUEUE_FAILED_OUTBOX_TASK).bind(task_id)`, in `psql` 16 or later the statement followed by
`\bind <id> \g`.

### Tasks by format

A task has a format, its `task_type` and `task_version`, and a build runs only the formats it has a handler for. When a
build opens the stores itself and has task handlers, it asks the queue once, over the connection that probed the schema,
for the formats of the tasks that may still run: pending whatever their time, in work, and failed within
`FAILED_TASK_WINDOW_MS` by any cause but `handler_failure` (a task its handler refused is a decision, not a task
waiting for code). A stored version of a task type the build handles that it has no handler for refuses the build,
as a defect (exit code 70), and names every such format with the states of its tasks:

```text
the queue holds tasks of formats this build has no handler for: record_ticket v2 (pending, failed)
```

A format of a task type the build has no handler for at all belongs to another process: the build starts and logs one
`warn` line (`the queue holds tasks of types this build has no handler for`, with `formats`). A build without task
handlers does not ask. A queue that does not answer fails the build as a failure of the moment (code 75). The check runs
at the start and nowhere else, and the refused tasks are as they were.

When a start is refused, give the build the handler of the version again. A failed task of a version taken out of the
code leaves the check when the window ends; or correct its row, or start with `FAILED_TASK_WINDOW_MS=0`. The check does
not see a task planned after the start (the next start does), a completed task, the payload of a task, or a queue the
build did not open (pools handed over). The guarantee is
[G-44](https://github.com/akozel/cqrsx/blob/main/doc/guarantees.md).

The outbox says which formats are in the queue and in which status, one state at a time, each along its own index:

```sql
SELECT task_type, task_version, 'pending' AS status, count(*)
FROM transactional_outbox WHERE status = 'pending' GROUP BY task_type, task_version
UNION ALL
SELECT task_type, task_version, 'processing', count(*)
FROM transactional_outbox WHERE status = 'processing' GROUP BY task_type, task_version
UNION ALL
SELECT task_type, task_version, 'failed', count(*)
FROM transactional_outbox WHERE status = 'failed' AND failure_cause <> 'handler_failure'
GROUP BY task_type, task_version
ORDER BY 1, 2, 3;
```

### Rebuilding and verifying views

`cqrsx.views()` operates the views by name; the application exposes what it needs.
`keys()`, `status()` and `lag(name)` are always there; the requests of a rebuild, `verify` and `totals`, and
`cqrsx.view::<V>().rebuild(&id)`, need the feature `operation-utils`.

- `status()`: the checkpoint rows of the framework's views, with position, owner and lease, `failures` and `last_error` of
  a failing key, and the progress of a rebuild. A failing key stops its checkpoint before it and is retried after a
  growing pause; once its cause is fixed the processor goes on by itself.
- `lag(name)`: the events above the checkpoint, counted up to `PROJECTION_LAG_CAP`.
- `request_rebuild(name, pace)`: every document from its history, `pace` between the events of a key;
  `request_rebuild_key(name, id)`: one document. The processor that holds the checkpoint takes the request on any
  node; live delivery goes on meanwhile. `cqrsx.view::<V>().rebuild(&id)` is the same one-document request by the
  view's type. Both ways answer `ViewsError::NotStarted` while the view's processor has not registered its
  checkpoint; repeat the request later.
- `verify(name)`: every document against the fold of the part of its history it applied; documents behind are
  counted apart, a difference is a wrong document.

### Resetting the databases

A checkpoint holds a position of the PostgreSQL journal, so the journal (events, snapshots, the outbox) and the
checkpoints are reset together: a journal recreated under old checkpoints starts below their positions, and its events
never reach the views. The read side alone may be dropped, documents first and checkpoints second (in PostgreSQL the
view tables, then `projection_checkpoints` and `projection_rebuild_keys`; in MongoDB the view collections, then
`projection_checkpoints`): the processors register their rows again and rebuild every document from the start of the
journal. A dropped document restarts its revision, so a write of an owner that lost its lease before the drop can land
on the recreated document: reset with one node running, or with the writes stopped.

### Several nodes

Several processes may run the same application over one PostgreSQL. Their commands meet only at the store's
optimistic check (the conflict retry); each process keeps one executor per aggregate type. The task queue is shared:
a claim leases its tasks, and any node recovers an expired lease. Each projection's checkpoint has one owner at a time
under its lease; the other nodes take it over when a lease runs out. Give every node a stable, distinct `NODE_NAME`:
it names the owner in `status()`, and without it a restarted node is a new owner. A commit wakes the processors of its
own process only; the others find it at their next poll (`PROJECTION_POLL_MS`).

### Errors of building and serving

`build` fails with a `BuildError`: a setting (`Settings`, the variable named), a module's refusal (`Setup`), an
aggregate type, a view or a view type, an observer or a task type registered twice, one key of the description with two values, the
task handlers refused, no journal (`event_store(..)` not called), views with no store (`projections(..)` not called),
views in a database over a journal in memory, and a store that did not open: `BuildError::Postgres` holds a
`postgres::PostgresOpenError` (`Url`: a URL that does not parse; `Pool`: a database not reachable, the pool named; `Schema`:
a table missing or lacking a column, the table named), `BuildError::MongoDb` a `mongodb::MongoDbOpenError` (`Uri`: a URI that
does not parse; `Client`: a MongoDB that does not answer or refuses). Each store's error names its cause with `cause()`.
`Cqrsx::run` answers `Ok` after the signal and a `ProcessError` when a component stopped the process: the server
failed, panicked or ended before the signal, the task runtime failed or ended, the read side stopped (a processor
panicked), the signal could not be observed. `Builder::serve` adds `ServeError`: the logger (`RUST_LOG` that does not
parse, a second logger), a `BuildError`, the address, or a `ProcessError`.

Each of the three errors names its `FailureCause` with `cause()`, and `exit_code()` gives the exit code of the process
(`sysexits.h`), so that the supervisor knows whether a new start can help:

- `Configuration`, code 78: a setting, a module's variable, a URL or URI that does not parse, the store choice, a
  database that refuses the password or does not exist, a table missing, lacking a column or not granted, a MongoDB that
  refuses the credentials or the database, an address of another host or a port the process may not take;
  the error is written as `invalid configuration: …`;
- `Defect`, code 70: the code of the application, found at assembly: an aggregate type, a view, an observer or a task
  type registered twice, one key described with two values, a second logger, a journal that holds a format the
  events of an aggregate type do not list;
- `Runtime`, code 75: a database not reachable, an address in use, a module's resource it could not make, the stored
  formats of a journal that could not be read, and every failure of the running process.

The demo's `main` prints the error and returns the code (above). A panic that reaches `main` (a module's code at
assembly) exits with Rust's 101, a defect too. Under systemd, `Restart=on-failure` with
`RestartPreventExitStatus=78 70 101` restarts the process only when a new start can help; Kubernetes restarts a pod of a
Deployment whatever the code, which `kubectl describe` and the alerts still show.

## Further reading

- [`doc/components.md`](https://github.com/akozel/cqrsx/blob/main/doc/components.md): the inventory of components, the naming contract and the
  integration rules in full.
- [`doc/guarantees.md`](https://github.com/akozel/cqrsx/blob/main/doc/guarantees.md): every guarantee of the framework, with the code that holds it and its
  tests.
- [`demo/`](https://github.com/akozel/cqrsx/blob/main/demo/README.md): the demo projects, among them
  [the box office](https://github.com/akozel/cqrsx/blob/main/demo/ticketing-example/README.md), a complete application on
  the framework, with a UI.
- [The repository's README](https://github.com/akozel/cqrsx/blob/main/README.md): building, the local database, the test suite and coverage.
