//! The modules of `modules.rs` on the framework over PostgreSQL 18.6, with their views in MongoDB 8.2 or in PostgreSQL:
//! a command, the task its reaction published, the command of the task's chain, the view; the pools the framework opens.

use crate::{
    database::Database,
    modules::*,
    scenario::{a_booking_of_an_older_version_is_read_as_the_current_one, older_booking},
};
#[cfg(feature = "operation-utils")]
use cqrsx_core::{
    domain::command::CommandId,
    task::{attempt::TaskAttempt, format::TaskFormat},
    worker::TaskResult,
};
use cqrsx_core::{journal::serialized_event::SerializedEvent, view::repository::StoredView};
use cqrsx_fixtures::mongo::Mongo;
#[cfg(feature = "operation-utils")]
use cqrsx_framework::views::JournalTotals;
use cqrsx_framework::{
    Cqrsx,
    build::BuildError,
    memory::InMemory,
    module::Module,
    mongodb::MongoDbOpenError,
    postgres::{
        DEFAULT_DATABASE_HISTORY_POOL_SIZE, DEFAULT_DATABASE_MAIN_POOL_SIZE, DEFAULT_DATABASE_PROJECTION_POOL_SIZE, Postgres,
        PostgresOpenError, PostgresSettings, pool::StatementTimeout,
    },
    process::{FailureCause, ServeError},
    settings::{ApplicationDefaults, Settings},
    setup::{Setup, SetupError},
};
#[cfg(feature = "operation-utils")]
use std::time::Duration;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

/// The connections' name of these frameworks.
pub(crate) const SHOP: ApplicationDefaults = ApplicationDefaults::new("shop-test", &[]);

/// The table of the halls in PostgreSQL, in the shape `PostgresViewRepository` reads.
pub(crate) const HALLS_TABLE: &str = "CREATE TABLE halls (view_id TEXT COLLATE \"C\" PRIMARY KEY, \
                                      revision BIGINT CHECK (revision >= 0), last_sequence BIGINT NOT NULL DEFAULT 0, \
                                      payload JSON NOT NULL)";

/// The URL of the fixture's database (its password is the fixture's).
pub(crate) fn url(database: &Database) -> String {
    let options = database.pool.connect_options();
    format!(
        "postgresql://{}:cqrsx_test@{}:{}/{}?sslmode=disable",
        options.get_username(),
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    )
}

/// The variables of a framework over the fixture's database, the views in the database `read_db`.
pub(crate) fn variables(url: String, read_db: String) -> impl Fn(&str) -> Option<String> + Send + Sync + 'static {
    move |name| match name {
        "SHOP_DATABASE_URL" => Some(url.clone()),
        "SHOP_MONGODB_DATABASE" => Some(read_db.clone()),
        "SHOP_ATTEMPTS" => Some("4".to_owned()),
        _ => None,
    }
}

/// Books A1 for fox, runs the step and the e-mail, lets the halls catch up: what both stores of the views show alike.
async fn book_and_follow_the_chain(cqrsx: &Cqrsx, outbox: &Outbox) {
    let booking_id = Uuid::now_v7();
    let booked = cqrsx
        .execute::<Show>(
            &"s-1".into(),
            booking_id.into(),
            BookSeat {
                seat: "A1".into(),
                fan: "fox".into(),
                booking_id,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        booked.tasks[0].max_attempts().get(),
        4,
        "the policy's budget from SHOP_ATTEMPTS"
    );
    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "the step on the queue in PostgreSQL, then its e-mail"
    );
    assert_eq!(*outbox.0.lock().unwrap(), ["fox:A1"]);
    #[cfg(feature = "operation-utils")]
    {
        let recorded = cqrsx.history::<Wallet>(&"fox".into()).await.unwrap();
        assert_eq!(recorded[0].correlation_id, CommandId::from(booking_id), "one chain");
        assert_ne!(
            recorded[0].command_id, recorded[0].correlation_id,
            "the step is a command of its own"
        );
        let booking = cqrsx.history::<Show>(&"s-1".into()).await.unwrap();
        assert_eq!(
            (booking[0].command_id, booking[0].correlation_id),
            (CommandId::from(booking_id), CommandId::from(booking_id)),
            "the booking starts the chain"
        );
        assert!(
            booking[0].recorded_at <= recorded[0].recorded_at,
            "the step is written after the booking"
        );
    }
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 0, "nothing more is due");
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx.view::<Hall>().get(&"s-1").await.unwrap().unwrap();
    assert_eq!(hall.view.seats, BTreeMap::from([("A1".to_owned(), "fox".to_owned())]));
    let views = cqrsx.views();
    assert_eq!(views.lag("halls").await.unwrap(), 0);
    #[cfg(feature = "operation-utils")]
    {
        assert_eq!(views.verify("halls").await.unwrap().differences, vec![]);
        assert_eq!(
            views.totals().await.unwrap(),
            JournalTotals {
                events: 1,
                aggregates: 1
            },
            "the journal of the views' aggregate type"
        );
    }
    let rows = views.status().await.unwrap();
    let owners: Vec<(&str, Option<&str>)> = rows
        .iter()
        .map(|row| (row.projection.as_str(), row.owner.as_deref()))
        .collect();
    assert_eq!(owners, [("halls", Some("node-a"))]);

    let booking_id = Uuid::now_v7();
    cqrsx
        .execute::<Show>(
            &"s-2".into(),
            booking_id.into(),
            BookSeat {
                seat: "B1".into(),
                fan: "owl".into(),
                booking_id,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "the second chain: its step and its e-mail"
    );
    cqrsx.catch_up().await.unwrap();
    let ids = |halls: Vec<StoredView<Hall>>| halls.into_iter().map(|hall| hall.id).collect::<Vec<_>>();
    assert_eq!(
        ids(cqrsx.view::<Hall>().list().await.unwrap()),
        ["s-1", "s-2"],
        "in the order of the ids' bytes"
    );
    assert_eq!(
        ids(cqrsx.view::<Hall>().range("s-1", "s-2").await.unwrap()),
        ["s-1"],
        "[lower, upper)"
    );
    assert_eq!(views.status().await.unwrap().len(), 1, "one view, one row");
    assert_eq!(views.lag("halls").await.unwrap(), 0);
}

/// F5 over the rows of PostgreSQL: the chain of the booking `s-1` read back from the e-mail of fox, which the outbox keeps
/// after its delivery, to the booking in the journal.
async fn walk_the_chain_in(database: &Database) {
    let tasks: Vec<(String, Uuid, serde_json::Value, serde_json::Value)> =
        sqlx::query_as("SELECT task_type, id, payload, metadata FROM transactional_outbox")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    let events: Vec<(String, Uuid, Uuid)> = sqlx::query_as("SELECT aggregate_type, command_id, correlation_id FROM events")
        .fetch_all(&database.pool)
        .await
        .unwrap();
    let tasks: Vec<TaskRow> = tasks
        .into_iter()
        .map(|(task_type, id, payload, metadata)| TaskRow {
            task_type,
            id,
            payload,
            metadata,
        })
        .collect();
    let events: Vec<EventRow> = events
        .into_iter()
        .map(|(aggregate_type, command_id, correlation_id)| EventRow {
            aggregate_type,
            command_id,
            correlation_id,
        })
        .collect();
    walk_the_chain_from_the_mail_to_the_booking(&tasks, &events);
}

/// F1 over PostgreSQL: the step of the chain of `s-1`, which the queue delivered once, is delivered again as after a lost
/// acknowledgement: its command is a duplicate, which is done, and the wallet and the outbox keep what they held.
#[cfg(feature = "operation-utils")]
async fn redeliver_the_step(cqrsx: &Cqrsx, database: &Database) {
    let (id, payload, metadata): (Uuid, serde_json::Value, serde_json::Value) = sqlx::query_as(
        "SELECT id, payload, metadata FROM transactional_outbox WHERE task_type = 'record_ticket' AND payload ->> 'fan' = 'fox'",
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    let count = async || -> (i64, i64) {
        let events = sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_type = 'wallet' AND aggregate_id = 'fox'")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        let tasks = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        (events, tasks)
    };
    let before = count().await;
    assert_eq!(before.0, 1);
    let again = TaskAttempt::try_new(id, TaskFormat::of::<RecordTicket>(), payload, metadata, 2).unwrap();
    assert_eq!(
        cqrsx.dispatcher().unwrap().dispatch(Arc::new(again), Duration::ZERO).await,
        TaskResult::Done
    );
    assert_eq!(
        count().await,
        before,
        "the second delivery wrote no event and planned no task"
    );
    let recorded = cqrsx.history::<Wallet>(&"fox".into()).await.unwrap();
    assert_eq!(
        recorded[0].command_id,
        CommandId::from(id),
        "the event is the command of the step's task"
    );
}

/// A document of the halls in another shape than the view reads, as a release that changed the view leaves it. `corrupt`
/// replaces the stored document of `s-heal` by one of another shape. The next booking of the show fails the view: it is
/// seen in the state of the view, and the document is not rewritten. A rebuild replaces the document without reading
/// it, ends the failure, and both bookings show.
#[cfg(feature = "operation-utils")]
async fn a_view_of_another_shape_fails_until_its_rebuild(cqrsx: &Cqrsx, corrupt: impl AsyncFn()) {
    async fn book(cqrsx: &Cqrsx, seat: &str) {
        let booking_id = Uuid::now_v7();
        cqrsx
            .execute::<Show>(
                &"s-heal".into(),
                booking_id.into(),
                BookSeat {
                    seat: seat.into(),
                    fan: "fox".into(),
                    booking_id,
                },
            )
            .await
            .unwrap();
    }
    async fn until(what: &str, ready: impl AsyncFn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while !ready().await {
            assert!(tokio::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let views = cqrsx.views();
    book(cqrsx, "A1").await;
    cqrsx.catch_up().await.unwrap();
    corrupt().await;
    book(cqrsx, "A2").await;
    until("the view does not fail on a document of another shape", async || {
        views.status().await.unwrap()[0].failures > 0
    })
    .await;
    let failed = views.status().await.unwrap().remove(0);
    assert!(
        failed
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("deserialization")),
        "{:?}",
        failed.last_error
    );

    views.request_rebuild("halls", Duration::ZERO).await.unwrap();
    until("the rebuild does not end the failure", async || {
        let status = views.status().await.unwrap().remove(0);
        status.failures == 0 && status.last_error.is_none() && !status.rebuild_requested && status.rebuild_cursor.is_none()
    })
    .await;
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx.view::<Hall>().get(&"s-heal").await.unwrap().unwrap();
    assert_eq!(
        hall.view.seats,
        BTreeMap::from([("A1".to_owned(), "fox".to_owned()), ("A2".to_owned(), "fox".to_owned())])
    );
}

pub(crate) fn framework(url: String, read_db: String, outbox: &Arc<Outbox>) -> cqrsx_framework::build::Builder {
    let mail: Arc<Mailer> = outbox.clone();
    Cqrsx::from_lookup("SHOP", move |name| match name {
        "SHOP_NODE_NAME" => Some("node-a".to_owned()),
        other => variables(url.clone(), read_db.clone())(other),
    })
    .defaults(SHOP)
    .event_store(Postgres)
    .module(box_office)
    .module(wallets)
    .provide(mail)
}

/// G-09, G-11, G-27: the journal, the outbox and the queue in PostgreSQL, the halls and their checkpoint in MongoDB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_modules_run_on_postgres_with_their_views_in_mongodb() {
    let (database, mongo) = (Database::new().await, Mongo::start().await);
    let outbox = Arc::new(Outbox::default());
    let read_db = mongo.database.name().to_owned();
    let cqrsx = framework(url(&database), read_db, &outbox)
        .projections(cqrsx_framework::mongodb::MongoDb)
        .mongodb_client(mongo.database.client().clone())
        .build()
        .await
        .unwrap();
    book_and_follow_the_chain(&cqrsx, &outbox).await;
    walk_the_chain_in(&database).await;
    #[cfg(feature = "operation-utils")]
    redeliver_the_step(&cqrsx, &database).await;
    assert!(
        cqrsx.checkpoints().is_none(),
        "the views and their checkpoints are in MongoDB"
    );
    assert!(
        cqrsx.documents::<Hall, Show>().is_none(),
        "the halls are documents of MongoDB"
    );
    assert!(cqrsx.journal().is_none(), "the journal is in PostgreSQL");
    assert!(cqrsx.outbox().is_none(), "the outbox is in PostgreSQL");
    let stored = mongo
        .database
        .collection::<mongodb::bson::Document>("halls")
        .count_documents(mongodb::bson::doc! {})
        .await
        .unwrap();
    assert_eq!(stored, 2, "the halls are documents of the read database");
    repeat_a_booking_and_find_the_halls_unchanged(&cqrsx).await;
    repeat_a_booking_older_than_the_snapshot_and_find_the_halls_and_the_outbox_unchanged(&cqrsx, async || {
        outbox_tasks(&database).await
    })
    .await;
    store_an_older_booking(&database, "s-old-mongodb").await;
    a_booking_of_an_older_version_is_read_as_the_current_one(&cqrsx, "s-old-mongodb").await;
    #[cfg(feature = "operation-utils")]
    a_view_of_another_shape_fails_until_its_rebuild(&cqrsx, async || {
        mongo
            .database
            .collection::<mongodb::bson::Document>("halls")
            .update_one(
                mongodb::bson::doc! { "_id": "s-heal" },
                mongodb::bson::doc! { "$set": { "payload": { "places": {} } } },
            )
            .await
            .unwrap();
    })
    .await;
    drop(cqrsx);
    mongo.close().await;
    database.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_modules_run_on_postgres_with_their_views_in_postgres() {
    let database = Database::new().await;
    sqlx::raw_sql(HALLS_TABLE).execute(&database.pool).await.unwrap();
    let outbox = Arc::new(Outbox::default());
    let cqrsx = framework(url(&database), "unused".into(), &outbox)
        .projections(Postgres)
        .build()
        .await
        .unwrap();
    book_and_follow_the_chain(&cqrsx, &outbox).await;
    walk_the_chain_in(&database).await;
    #[cfg(feature = "operation-utils")]
    redeliver_the_step(&cqrsx, &database).await;
    assert_eq!(
        halls_checkpoints(&database).await,
        1,
        "the checkpoint is a row of the database"
    );
    repeat_a_booking_and_find_the_halls_unchanged(&cqrsx).await;
    repeat_a_booking_older_than_the_snapshot_and_find_the_halls_and_the_outbox_unchanged(&cqrsx, async || {
        outbox_tasks(&database).await
    })
    .await;
    store_an_older_booking(&database, "s-old-postgres").await;
    a_booking_of_an_older_version_is_read_as_the_current_one(&cqrsx, "s-old-postgres").await;
    #[cfg(feature = "operation-utils")]
    a_view_of_another_shape_fails_until_its_rebuild(&cqrsx, async || {
        sqlx::query("UPDATE halls SET payload = '{\"places\": {}}' WHERE view_id = 's-heal'")
            .execute(&database.pool)
            .await
            .unwrap();
    })
    .await;
    #[cfg(feature = "operation-utils")]
    the_build_checks_its_journals_on_postgres(&database).await;
    drop(cqrsx);
    database.close().await;
}

/// Writes the first event of `show` as the first version of the box office stored it, the version a number of its row.
async fn store_an_older_booking(database: &Database, show: &str) {
    store_an_event(database, &older_booking(show)).await;
}

/// Writes `event` as a row of the journal, as it is.
pub(crate) async fn store_an_event(database: &Database, event: &SerializedEvent) {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, \
         recorded_at, payload, metadata) VALUES ($1, $2, $3, $4, $5, $6, $7, now(), $8::json, $9::json)",
    )
    .bind(&event.aggregate_type)
    .bind(&event.aggregate_id)
    .bind(i64::try_from(event.sequence).unwrap())
    .bind(&event.event_type)
    .bind(event.event_version)
    .bind(Uuid::from(event.command_id))
    .bind(Uuid::from(event.correlation_id))
    .bind(&event.payload)
    .bind(&event.metadata)
    .execute(&database.pool)
    .await
    .unwrap();
}

/// A framework over the database with its main pool of one connection, which the caller holds, checks the journal of the
/// shows through the pool of whole-history reads. The journal holds the events of the scenarios before this one: the
/// expectations are the difference the rows written here make. A row of the first version is read; a row of a format newer
/// than the code is `unknown_format`; a row whose payload is not a booking is `payload`.
#[cfg(feature = "operation-utils")]
async fn the_build_checks_its_journals_on_postgres(database: &Database) {
    use cqrsx_core::journal::check::{JournalCheck, UnreadableEvent};
    use cqrsx_framework::postgres::PostgresPools;
    use sqlx::postgres::PgPoolOptions;
    let pool = |connections| {
        PgPoolOptions::new()
            .max_connections(connections)
            .acquire_timeout(Duration::from_millis(500))
            .connect_lazy_with((*database.pool.connect_options()).clone())
    };
    let pools = PostgresPools {
        main: pool(1),
        projection: pool(1),
        history: pool(2),
    };
    let held = pools.main.acquire().await.unwrap();
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(Postgres)
        .postgres_pools(pools)
        .module(box_office_without_halls)
        .module(wallets)
        .build()
        .await
        .unwrap();
    let in_version = |check: &JournalCheck, version: i32| {
        let format = check
            .formats
            .iter()
            .find(|format| (format.event_type.as_str(), format.event_version) == ("seat_booked", version));
        format.map_or(0, |format| format.events)
    };
    let before = cqrsx.check_journal::<Show>().await.unwrap();
    assert!(
        before.is_readable(),
        "the journal of the scenarios before holds what the code wrote"
    );

    store_an_older_booking(database, "s-check").await;
    let older = cqrsx.check_journal::<Show>().await.unwrap();
    assert!(older.is_readable());
    assert_eq!(older.events, before.events + 1);
    assert_eq!(in_version(&older, 1), in_version(&before, 1) + 1);

    // The unique key of the journal holds a command once per aggregate: every row is a command of its own.
    let row = |sequence, event_version, payload: &str| {
        let command_id = CommandId::generate();
        SerializedEvent {
            sequence,
            event_version,
            command_id,
            correlation_id: command_id,
            payload: payload.to_owned(),
            ..older_booking("s-check")
        }
    };
    store_an_event(database, &row(2, 3, "{}")).await;
    store_an_event(database, &row(3, 2, r#"{"seat":5}"#)).await;
    let newer = cqrsx.check_journals().await.unwrap();
    let show = newer.iter().find(|check| check.aggregate_type == "show").unwrap();
    assert_eq!(newer.len(), 2, "the shows and the wallets");
    assert_eq!((show.events, show.unreadable), (before.events + 3, 2));
    assert!(!show.is_readable());
    assert_eq!(in_version(show, 3), 1);
    let unreadable = |sequence, event_version, kind| UnreadableEvent {
        aggregate_id: "s-check".into(),
        sequence,
        event_type: "seat_booked".into(),
        event_version,
        kind,
    };
    assert_eq!(
        show.first_unreadable,
        [unreadable(2, 3, "unknown_format"), unreadable(3, 2, "payload")]
    );
    // The journal holds formats this build does not read; a build over pools handed over does not ask the database.
    let again = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(Postgres)
        .postgres_pools(PostgresPools {
            main: pool(1),
            projection: pool(1),
            history: pool(1),
        })
        .module(box_office_without_halls)
        .module(wallets)
        .build()
        .await
        .unwrap();
    drop(again);
    drop(held);
    drop(cqrsx);
}

/// The box office before its halls: the shows alone.
fn box_office_without_halls(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("box_office").aggregate::<Show>(()))
}

/// The number of tasks the outbox holds.
async fn outbox_tasks(database: &Database) -> usize {
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    usize::try_from(count).unwrap()
}

/// The number of checkpoint rows of the halls.
async fn halls_checkpoints(database: &Database) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM projection_checkpoints WHERE projection = 'halls'")
        .fetch_one(&database.pool)
        .await
        .unwrap()
}

/// A node of the event store and the outbox alone takes commands and runs their tasks; the halls added to a later
/// assembly over the same database get their checkpoint then and apply the journal from its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_added_later_applies_the_journal_from_its_start() {
    let database = Database::new().await;
    sqlx::raw_sql(HALLS_TABLE).execute(&database.pool).await.unwrap();
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let without_views = Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
        .defaults(SHOP)
        .event_store(Postgres)
        .module(box_office_without_halls)
        .module(wallets)
        .provide(mail)
        .build()
        .await
        .unwrap();
    for (seat, fan) in [("A1", "fox"), ("A2", "panda")] {
        let booking_id = Uuid::now_v7();
        let book = BookSeat {
            seat: seat.into(),
            fan: fan.into(),
            booking_id,
        };
        without_views
            .execute::<Show>(&"s-1".into(), booking_id.into(), book)
            .await
            .unwrap();
    }
    assert_eq!(without_views.run_tasks().await.unwrap(), 4, "both steps and both e-mails");
    assert_eq!(*outbox.0.lock().unwrap(), ["fox:A1", "panda:A2"]);
    assert_eq!(halls_checkpoints(&database).await, 0, "no view, no checkpoint");
    assert!(
        without_views.checkpoints().is_none(),
        "the checkpoints are in PostgreSQL, and no view needs them"
    );
    drop(without_views);

    let with_halls = framework(url(&database), "unused".into(), &outbox)
        .projections(Postgres)
        .build()
        .await
        .unwrap();
    with_halls.catch_up().await.unwrap();
    let hall = with_halls.view::<Hall>().get(&"s-1").await.unwrap().unwrap();
    assert_eq!(
        hall.view.seats,
        BTreeMap::from([("A1".to_owned(), "fox".to_owned()), ("A2".to_owned(), "panda".to_owned())]),
        "the bookings made before the view"
    );
    assert_eq!(with_halls.views().lag("halls").await.unwrap(), 0);
    assert_eq!(halls_checkpoints(&database).await, 1, "the checkpoint came with the view");
    drop(with_halls);
    database.close().await;
}

/// G-29: the framework opens its three pools at once, one connection each, under the connections' name; a URL or a URI it
/// cannot read names its variable; a MongoDB that does not answer fails the build as a failure of the moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_framework_opens_its_pools_as_the_plan_says() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let cqrsx = framework(url(&database), "unused".into(), &outbox)
        .projections(InMemory)
        .build()
        .await
        .unwrap();
    let opened: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'shop-test'")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(
        opened, 3,
        "the main, the projection and the history pool, one connection each"
    );
    drop(cqrsx);
    let unreachable = Cqrsx::from_lookup("SHOP", {
        let url = url(&database);
        move |name| match name {
            "SHOP_DATABASE_URL" => Some(url.clone()),
            "SHOP_MONGODB_URI" => Some("mongodb://127.0.0.1:1".to_owned()),
            _ => None,
        }
    })
    .event_store(Postgres)
    .projections(cqrsx_framework::mongodb::MongoDb)
    .module(box_office)
    .build()
    .await
    .err()
    .unwrap();
    assert!(
        matches!(unreachable, BuildError::MongoDb(MongoDbOpenError::Client(_))),
        "{unreachable:?}"
    );
    assert_eq!(
        unreachable.cause(),
        FailureCause::Runtime,
        "the server may answer at the next start"
    );
    for (name, value, refused) in [
        (
            "SHOP_DATABASE_URL",
            "postgresql://shop@localhost:port/shop",
            "SHOP_DATABASE_URL: ",
        ),
        ("SHOP_MONGODB_URI", "nonsense://", "SHOP_MONGODB_URI: "),
    ] {
        let url = url(&database);
        let error = Cqrsx::from_lookup("SHOP", move |asked| match asked {
            asked if asked == name => Some(value.to_owned()),
            "SHOP_DATABASE_URL" => Some(url.clone()),
            _ => None,
        })
        .event_store(Postgres)
        .projections(cqrsx_framework::mongodb::MongoDb)
        .build()
        .await
        .err()
        .unwrap();
        assert!(error.to_string().starts_with(refused), "{error}");
        assert!(matches!(
            error,
            BuildError::Postgres(PostgresOpenError::Url { .. }) | BuildError::MongoDb(MongoDbOpenError::Uri { .. })
        ));
        assert_eq!(error.cause(), FailureCause::Configuration);
    }
    database.close().await;
}

/// G-29: settings built by hand name the database and the connections: no variable, no `DATABASE_URL`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_built_by_hand_name_the_database_and_the_connections() {
    let database = Database::new().await;
    let postgres = PostgresSettings::try_new(
        url(&database),
        DEFAULT_DATABASE_MAIN_POOL_SIZE,
        StatementTimeout::Default,
        DEFAULT_DATABASE_HISTORY_POOL_SIZE,
        DEFAULT_DATABASE_PROJECTION_POOL_SIZE,
    )
    .unwrap();
    let settings = Settings::default()
        .with_postgres(postgres)
        .with_application_name("shop-by-hand");
    let cqrsx = Cqrsx::with_settings(settings)
        .event_store(Postgres)
        .projections(InMemory)
        .build()
        .await
        .unwrap();
    let opened: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'shop-by-hand'")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(opened, 3, "the three pools, under the name given by hand");
    drop(cqrsx);
    database.close().await;
}

/// A schema not applied fails the build as the configuration: here the checkpoints of views in PostgreSQL, then the
/// table of a view.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_not_applied_fails_the_build_as_the_configuration() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let build = || {
        framework(url(&database), "unused".into(), &outbox)
            .projections(Postgres)
            .build()
    };
    let no_halls = build().await.err().unwrap();
    assert!(
        matches!(
            no_halls,
            BuildError::Postgres(PostgresOpenError::Schema { table: "halls", .. })
        ),
        "{no_halls:?}"
    );
    sqlx::raw_sql(HALLS_TABLE).execute(&database.pool).await.unwrap();
    sqlx::raw_sql("DROP TABLE projection_rebuild_keys, projection_checkpoints")
        .execute(&database.pool)
        .await
        .unwrap();
    let refused = ServeError::from(build().await.err().unwrap());
    assert!(
        refused
            .to_string()
            .starts_with("invalid configuration: the table `projection_checkpoints`: "),
        "{refused}"
    );
    assert_eq!(refused.cause(), FailureCause::Configuration);
    assert_eq!(refused.exit_code(), FailureCause::Configuration.exit_code());
    database.close().await;
}

/// G1: a database without the unique index of the commands of an aggregate fails the build as the configuration, naming
/// the three columns; with the index under another name the build goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_without_the_unique_index_of_the_commands_fails_the_build_as_the_configuration() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let build = || {
        framework(url(&database), "unused".into(), &outbox)
            .projections(InMemory)
            .build()
    };
    sqlx::raw_sql("DROP INDEX events_command_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    let refused = build().await.err().unwrap();
    assert!(
        matches!(
            refused,
            BuildError::Postgres(PostgresOpenError::Schema { table: "events", .. })
        ),
        "{refused:?}"
    );
    assert!(
        refused
            .to_string()
            .contains("no unique index on (aggregate_type, aggregate_id, command_id)"),
        "{refused}"
    );
    assert_eq!(refused.cause(), FailureCause::Configuration);
    sqlx::raw_sql("CREATE UNIQUE INDEX commands_of_aggregates ON events (aggregate_type, aggregate_id, command_id)")
        .execute(&database.pool)
        .await
        .unwrap();
    drop(build().await.unwrap());
    database.close().await;
}

/// A database without the index of the stored formats fails the build as the configuration, naming the three columns;
/// with the index under another name the build goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_without_the_index_of_the_formats_fails_the_build_as_the_configuration() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let build = || {
        framework(url(&database), "unused".into(), &outbox)
            .projections(InMemory)
            .build()
    };
    sqlx::raw_sql("DROP INDEX events_format_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    let refused = build().await.err().unwrap();
    assert!(
        matches!(
            refused,
            BuildError::Postgres(PostgresOpenError::Schema { table: "events", .. })
        ),
        "{refused:?}"
    );
    assert!(
        refused
            .to_string()
            .contains("no index on (aggregate_type, event_type, event_version)"),
        "{refused}"
    );
    assert_eq!(refused.cause(), FailureCause::Configuration);
    sqlx::raw_sql("CREATE INDEX formats_of_events ON events (aggregate_type, event_type, event_version)")
        .execute(&database.pool)
        .await
        .unwrap();
    drop(build().await.unwrap());
    database.close().await;
}

/// A database that refuses the password or does not exist, and a MongoDB that refuses the credentials, are the
/// configuration, which a new start does not mend; a database that does not answer in time is a failure of the moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_that_refuses_the_connection_is_the_configuration() {
    let database = Database::new().await;
    let good = url(&database);
    let refuse = |url: String| async move {
        Cqrsx::from_lookup("SHOP", move |name| (name == "SHOP_DATABASE_URL").then(|| url.clone()))
            .event_store(Postgres)
            .module(box_office_without_halls)
            .build()
            .await
            .err()
            .unwrap()
    };
    let wrong_password = refuse(good.replace(":cqrsx_test@", ":wrong@")).await;
    let options = database.pool.connect_options();
    let missing_database = refuse(good.replace(
        &format!("/{}?", options.get_database().unwrap_or_default()),
        "/no_such_database?",
    ))
    .await;
    for error in [&wrong_password, &missing_database] {
        assert!(
            matches!(error, BuildError::Postgres(PostgresOpenError::Pool { pool: "main", .. })),
            "{error:?}"
        );
        assert_eq!(error.cause(), FailureCause::Configuration, "{error}");
    }
    assert_eq!(
        PostgresOpenError::Pool {
            pool: "main",
            source: sqlx::Error::PoolTimedOut
        }
        .cause(),
        FailureCause::Runtime
    );
    let mongo = Mongo::start().await;
    let address = mongo.address.clone();
    let wrong_user = Cqrsx::from_lookup("SHOP", {
        let good = good.clone();
        move |name| match name {
            "SHOP_DATABASE_URL" => Some(good.clone()),
            "SHOP_MONGODB_URI" => Some(format!("mongodb://nobody:wrong@{address}/?directConnection=true")),
            _ => None,
        }
    })
    .event_store(Postgres)
    .projections(cqrsx_framework::mongodb::MongoDb)
    .module(box_office)
    .build()
    .await
    .err()
    .unwrap();
    assert!(
        matches!(wrong_user, BuildError::MongoDb(MongoDbOpenError::Client(_))),
        "{wrong_user:?}"
    );
    assert_eq!(
        wrong_user.cause(),
        FailureCause::Configuration,
        "MongoDB refused the credentials"
    );
    mongo.close().await;
    assert!(
        ServeError::from(wrong_password)
            .to_string()
            .starts_with("invalid configuration: cannot connect to PostgreSQL: "),
        "a refused connection reads as the configuration"
    );
    database.close().await;
}

/// G-30 over PostgreSQL: the task runtime of the process runs on the queue of the main pool, and on the signal the server,
/// the runtime and the processors stop before the pools close.
#[cfg(feature = "axum")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_process_runs_the_tasks_on_postgres_until_the_signal() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let cqrsx = Arc::new(
        framework(url(&database), "unused".into(), &outbox)
            .projections(InMemory)
            .build()
            .await
            .unwrap(),
    );
    cqrsx
        .execute::<Show>(
            &"s-1".into(),
            CommandId::generate(),
            BookSeat {
                seat: "A1".into(),
                fan: "fox".into(),
                booking_id: Uuid::now_v7(),
            },
        )
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn({
        let cqrsx = cqrsx.clone();
        async move {
            cqrsx
                .run(cqrsx_framework::axum::server(listener, cqrsx.clone()), async move {
                    let _ = stopped.await;
                    Ok(())
                })
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while outbox.0.lock().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the runtime of the process ran the step and its e-mail");
    stop.send(()).unwrap();
    served.await.unwrap().unwrap();
    let completed: i64 = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox WHERE status = 'completed'")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(completed, 2, "the step and the e-mail, settled in PostgreSQL");
    // A closed pool has said goodbye to its connections; the server ends their backends a moment later.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'shop-test'")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        if left == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the pools of the framework are closed: {left} connections left"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    database.close().await;
}

/// A queue that cannot be read is an error of `run_tasks`, not "no task is due".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_tasks_over_a_dropped_outbox_table_fails() {
    let database = Database::new().await;
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let cqrsx = Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
        .defaults(SHOP)
        .event_store(Postgres)
        .module(box_office_without_halls)
        .module(wallets)
        .provide(mail)
        .build()
        .await
        .unwrap();
    sqlx::query("DROP TABLE transactional_outbox")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(cqrsx.run_tasks().await.is_err());
    drop(cqrsx);
    database.close().await;
}
