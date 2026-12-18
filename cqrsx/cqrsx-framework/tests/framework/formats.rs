//! The check of the stored formats when a framework is built over PostgreSQL: a journal that holds a format the events do
//! not list refuses the build, in the cases of a rollback, a removed event type and a view's aggregate; and the same journal
//! is what the build does not read when the pools are handed over. Every test has a database of its own.
use crate::{
    database::Database,
    modules::*,
    postgres::{SHOP, framework, store_an_event, url, variables},
    scenario::older_booking,
};
use cqrsx_core::{
    command::CommandError,
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::{Events, event},
    },
    journal::{repository::StoredFormat, serialized_event::SerializedEvent},
    reactions::{Decided, Reactions, Then},
    task::{policy::TaskPolicy, task},
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use cqrsx_framework::{
    Cqrsx,
    build::BuildError,
    memory::InMemory,
    module::Module,
    postgres::{Postgres, PostgresOpenError, PostgresPools},
    process::{FailureCause, ServeError},
    setup::{Setup, SetupError},
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

/// The booking as a build of the first release knows it, and no other: the format `seat_booked` v1 only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "seat_booked", version = 1, test = false)]
struct OldSeatBooked {
    seat: String,
    holder: String,
    booking_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum OldShowEvent {
    SeatBooked(OldSeatBooked),
}

/// The shows of the first release: the type is `show`, its events are those of the first version.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct OldShow;

impl Aggregate for OldShow {
    const TYPE: &'static str = "show";
    type Id = String;
    type Command = BookSeat;
    type Event = OldShowEvent;
    type Rejection = ShowError;
    type Rules = ();

    fn apply(&mut self, _: OldShowEvent) {}
}

impl Decide<OldShow> for BookSeat {
    fn decide(self, _: &OldShow, _: &()) -> Result<OldShowEvent, ShowError> {
        Ok(OldShowEvent::SeatBooked(OldSeatBooked {
            seat: self.seat,
            holder: self.fan,
            booking_id: self.booking_id,
        }))
    }
}

impl Reactions for OldShow {
    fn react(_: &Decided<'_, Self>, _: &mut Then) {}
}

/// The box office of the first release.
fn old_box_office(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("box_office").aggregate::<OldShow>(()))
}

/// The shows under another aggregate type than the journal holds: the type was renamed.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct RenamedShow;

impl Aggregate for RenamedShow {
    const TYPE: &'static str = "box_show";
    type Id = String;
    type Command = BookSeat;
    type Event = ShowEvent;
    type Rejection = ShowError;
    type Rules = ();

    fn apply(&mut self, _: ShowEvent) {}
}

impl Decide<RenamedShow> for BookSeat {
    fn decide(self, _: &RenamedShow, _: &()) -> Result<ShowEvent, ShowError> {
        Ok(ShowEvent::SeatBooked(SeatBooked {
            seat: self.seat,
            fan: self.fan,
            booking_id: self.booking_id,
        }))
    }
}

impl Reactions for RenamedShow {
    fn react(_: &Decided<'_, Self>, _: &mut Then) {}
}

fn renamed_box_office(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("box_office").aggregate::<RenamedShow>(()))
}

/// The halls alone: a view whose aggregate type no module registers.
fn halls_alone(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("halls").view::<Hall, Show>())
}

/// The row of the journal of `aggregate_type` that stores `event_type` v`event_version` as the sequence `sequence` of the
/// aggregate `id`, as it is.
fn stored(aggregate_type: &str, id: &str, sequence: usize, event_type: &str, event_version: i32) -> SerializedEvent {
    let command_id = CommandId::generate();
    SerializedEvent {
        aggregate_id: id.to_owned(),
        sequence,
        aggregate_type: aggregate_type.to_owned(),
        event_type: event_type.to_owned(),
        event_version,
        command_id,
        correlation_id: command_id,
        payload: "{}".to_owned(),
        ..older_booking(id)
    }
}

/// The formats of an error as `(type, version)`.
fn named(formats: &[StoredFormat]) -> Vec<(&str, i32)> {
    formats
        .iter()
        .map(|format| (format.event_type.as_str(), format.event_version))
        .collect()
}

fn book(seat: &str) -> BookSeat {
    BookSeat {
        seat: seat.into(),
        fan: "fox".into(),
        booking_id: Uuid::now_v7(),
    }
}

/// The builder of the first release's framework over the database, and of the current one.
fn old_release(database: &Database) -> cqrsx_framework::build::Builder {
    Cqrsx::from_lookup("SHOP", variables(url(database), "unused".into()))
        .defaults(SHOP)
        .event_store(Postgres)
        .projections(InMemory)
        .module(old_box_office)
}

fn new_release(database: &Database) -> cqrsx_framework::build::Builder {
    framework(url(database), "unused".into(), &Arc::new(Outbox::default())).projections(InMemory)
}

/// G-46: the formats of the journal are all in the lists of the modules, and another aggregate type nobody registers
/// holds a format no build reads: the build starts, and the booking of the first version is read by a command.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_starts_over_a_journal_whose_formats_it_reads() {
    let database = Database::new().await;
    store_an_event(&database, &older_booking("s-1")).await;
    store_an_event(&database, &stored("show", "s-2", 1, "seat_booked", 2)).await;
    store_an_event(&database, &stored("hangar", "h-1", 1, "seat_removed", 9)).await;
    let cqrsx = new_release(&database).build().await.unwrap();
    cqrsx
        .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A2"))
        .await
        .unwrap();
    drop(cqrsx);
    database.close().await;
}

/// G-46: a version newer than the code and a removed event type refuse the build and are named; the same rows are what
/// a build over handed-over pools does not ask about, and what its command then cannot read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_refuses_a_journal_that_holds_a_format_it_does_not_read() {
    let database = Database::new().await;
    store_an_event(&database, &older_booking("s-1")).await;
    store_an_event(&database, &stored("show", "s-1", 2, "seat_booked", 3)).await;
    store_an_event(&database, &stored("show", "s-1", 3, "seat_removed", 1)).await;
    let refused = new_release(&database).build().await.err().unwrap();
    assert!(
        matches!(
            &refused,
            BuildError::UnreadableFormats { aggregate_type: "show", formats }
                if named(formats) == [("seat_booked", 3), ("seat_removed", 1)]
        ),
        "{refused:?}"
    );
    assert_eq!(refused.cause(), FailureCause::Defect);
    assert_eq!(
        refused.to_string(),
        "the journal of `show` holds formats this build does not read: seat_booked v3, seat_removed v1"
    );
    let served = ServeError::from(refused);
    assert_eq!(served.exit_code(), FailureCause::Defect.exit_code());
    assert!(served.to_string().starts_with("the journal of `show` holds formats"));

    // The same journal, a build over pools handed over: nothing is asked, and what the check guards happens to a command.
    let pool = || {
        PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with((*database.pool.connect_options()).clone())
    };
    let handed_over = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(Postgres)
        .projections(InMemory)
        .postgres_pools(PostgresPools {
            main: pool(),
            projection: pool(),
            history: pool(),
        })
        .module(box_office)
        .build()
        .await
        .unwrap();
    assert_eq!(
        handed_over
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A2"))
            .await
            .unwrap_err(),
        CommandError::Unavailable,
        "a build that does not read the journal cannot decide on it"
    );
    drop(handed_over);
    database.close().await;
}

/// G-46: a framework with a view and no aggregate checks the journal of the view's aggregate type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_alone_makes_the_build_check_the_journal_of_its_aggregate() {
    let database = Database::new().await;
    let build = || {
        Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
            .defaults(SHOP)
            .event_store(Postgres)
            .projections(InMemory)
            .module(halls_alone)
            .build()
    };
    store_an_event(&database, &older_booking("s-1")).await;
    drop(build().await.unwrap());
    store_an_event(&database, &stored("show", "s-1", 2, "seat_booked", 7)).await;
    let refused = build().await.err().unwrap();
    assert!(
        matches!(
            &refused,
            BuildError::UnreadableFormats { aggregate_type: "show", formats } if named(formats) == [("seat_booked", 7)]
        ),
        "{refused:?}"
    );
    database.close().await;
}

/// G-43, G-46: a rollback to the first release is open until the new release writes an event of its new version: both
/// builds start over the journal of the first version; once the new one has written the second, the old one does not
/// start and names the format, and the new one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_is_open_until_the_new_build_writes_an_event_of_a_new_version() {
    let database = Database::new().await;
    store_an_event(&database, &older_booking("s-1")).await;
    drop(old_release(&database).build().await.unwrap());
    let new = new_release(&database).build().await.unwrap();
    drop(old_release(&database).build().await.unwrap());
    new.execute::<Show>(&"s-1".into(), CommandId::generate(), book("A2"))
        .await
        .unwrap();
    drop(new);
    let refused = old_release(&database).build().await.err().unwrap();
    assert!(
        matches!(
            &refused,
            BuildError::UnreadableFormats { aggregate_type: "show", formats } if named(formats) == [("seat_booked", 2)]
        ),
        "{refused:?}"
    );
    drop(new_release(&database).build().await.unwrap());
    database.close().await;
}

/// G-46: an aggregate type renamed in the code reads an empty journal, so nothing refuses the build, whatever the journal
/// of the old name holds: the show the old name has booked is a new aggregate under the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renamed_aggregate_type_builds_over_an_empty_journal() {
    let database = Database::new().await;
    store_an_event(&database, &older_booking("s-1")).await;
    store_an_event(&database, &stored("show", "s-1", 2, "seat_booked", 9)).await;
    let cqrsx = Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
        .defaults(SHOP)
        .event_store(Postgres)
        .projections(InMemory)
        .module(renamed_box_office)
        .build()
        .await
        .unwrap();
    cqrsx
        .execute::<RenamedShow>(&"s-1".into(), CommandId::generate(), book("A1"))
        .await
        .unwrap();
    let sequences: Vec<i64> = sqlx::query_scalar("SELECT sequence FROM events WHERE aggregate_type = 'box_show'")
        .fetch_all(&database.pool)
        .await
        .unwrap();
    assert_eq!(sequences, [1], "the first event of a new aggregate");
    drop(cqrsx);
    database.close().await;
}

/// The step of the chain as a release with a second version of its payload has it: the same type, the next version.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_ticket", version = 2)]
struct RecordTicketV2 {
    fan: String,
    seat: String,
}

#[task_handler]
async fn record_ticket_v2(task: RecordTicketV2, command: TaskCommand) -> TaskResult {
    command.execute::<Wallet>(&task.fan, Record { seat: task.seat }).await.into()
}

/// The wallets of the second release: both versions of the step, and the e-mail.
fn wallets_of_both_versions(_: &Setup) -> Result<Module, SetupError> {
    let policy = TaskPolicy::default();
    let mailer: Arc<Mailer> = Arc::new(Outbox::default());
    Ok(Module::new("wallets")
        .aggregate::<Wallet>(())
        .provide(mailer)
        .task(record_ticket, policy)
        .task(record_ticket_v2, policy)
        .task(mail_ticket, policy))
}

/// Only the e-mail: a process that runs the one task of the others' chain.
fn mail_alone(_: &Setup) -> Result<Module, SetupError> {
    let mailer: Arc<Mailer> = Arc::new(Outbox::default());
    Ok(Module::new("mail").provide(mailer).task(mail_ticket, TaskPolicy::default()))
}

/// A task of `task_type` and `version` written straight into the outbox in `status` (a task that finished, finished
/// `finished_ago` seconds ago), with a payload the second step reads. A failed task failed as an unreadable one.
async fn put_task(database: &Database, task_type: &str, version: i32, status: &str, finished_ago: i64) -> Uuid {
    put_failing(database, task_type, version, status, "unreadable_task", finished_ago).await
}

/// As [`put_task`], a failed task failing with `cause`.
async fn put_failing(database: &Database, task_type: &str, version: i32, status: &str, cause: &str, finished_ago: i64) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO transactional_outbox (id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version,
                                            payload, status, finished_at, owner, lease_token, lease_until, attempts,
                                            failure_cause)
         VALUES (gen_random_uuid(), 'show', 's-1', 1, $1, $2, '{\"fan\": \"fox\", \"seat\": \"A1\"}', $3::text,
                 CASE WHEN $3::text IN ('completed', 'failed')
                      THEN statement_timestamp() - $4::double precision * interval '1 second' END,
                 CASE WHEN $3::text = 'processing' THEN 'other-node' END,
                 CASE WHEN $3::text = 'processing' THEN gen_random_uuid() END,
                 CASE WHEN $3::text = 'processing' THEN statement_timestamp() + interval '1 hour' END,
                 CASE WHEN $3::text = 'pending' THEN 0 ELSE 1 END,
                 CASE WHEN $3::text = 'failed' THEN $5::text END)
         RETURNING id",
    )
    .bind(task_type)
    .bind(version)
    .bind(status)
    .bind(finished_ago)
    .bind(cause)
    .fetch_one(&database.pool)
    .await
    .unwrap()
}

/// Every row of the outbox as text, in the order of the ids: what a build must leave as it found it.
async fn outbox_rows(database: &Database) -> Vec<String> {
    sqlx::query_scalar("SELECT o::text FROM transactional_outbox AS o ORDER BY id")
        .fetch_all(&database.pool)
        .await
        .unwrap()
}

fn the_refusal(error: &BuildError) -> &[cqrsx_core::worker::queue::StoredTaskFormat] {
    match error {
        BuildError::TasksWithoutHandler { formats } => formats,
        other => panic!("expected the refusal of the tasks without a handler, got {other:?}"),
    }
}

/// G-44: every format of the queue has a handler, or its type is the others'; a handler whose tasks are not there is no
/// error. The build starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_starts_over_a_queue_whose_formats_it_runs() {
    let database = Database::new().await;
    put_task(&database, "record_ticket", 1, "pending", 0).await;
    put_task(&database, "mail_ticket", 1, "failed", 60).await;
    put_task(&database, "mail_ticket", 1, "processing", 0).await;
    put_task(&database, "record_ticket", 7, "completed", 5).await;
    drop(new_release(&database).build().await.unwrap());
    database.close().await;
}

/// G-44: a pending task of a version of the build's own type, which the build has no handler for, refuses it, as a
/// defect, with the code 70; the task is as it was after the refusal, and a build with the handler of its version runs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_refuses_a_queue_with_a_task_of_a_version_it_has_no_handler_for_and_leaves_the_task_as_it_was() {
    let database = Database::new().await;
    let id = put_task(&database, "record_ticket", 2, "pending", 0).await;
    let before = outbox_rows(&database).await;
    let refused = new_release(&database).build().await.err().unwrap();
    let formats = the_refusal(&refused);
    assert_eq!(
        (formats.len(), formats[0].format.to_string(), formats[0].status.to_string()),
        (1, "record_ticket v2".to_owned(), "pending".to_owned())
    );
    assert_eq!(
        refused.to_string(),
        "the queue holds tasks of formats this build has no handler for: record_ticket v2 (pending)"
    );
    assert_eq!(refused.cause(), FailureCause::Defect);
    let served = ServeError::from(refused);
    assert_eq!(served.exit_code(), FailureCause::Defect.exit_code());
    assert_eq!(outbox_rows(&database).await, before, "nothing was claimed or changed");

    // The build of the release that has the handler runs the task the refused one did not take.
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let second = Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
        .defaults(SHOP)
        .event_store(Postgres)
        .projections(InMemory)
        .module(box_office)
        .module(wallets_of_both_versions)
        .provide(mail)
        .build()
        .await
        .unwrap();
    assert_eq!(
        second.run_tasks().await.unwrap(),
        2,
        "the step of version 2, then the e-mail it plans"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM transactional_outbox WHERE id = $1")
        .bind(id)
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(status, "completed");
    drop(second);
    database.close().await;
}

/// G-44: a task in work and a task that failed within the window refuse the build as a pending one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_in_work_and_a_failed_task_inside_the_window_refuse_the_build_too() {
    let database = Database::new().await;
    for (status, ago) in [("processing", 0), ("failed", 3600)] {
        sqlx::query("DELETE FROM transactional_outbox")
            .execute(&database.pool)
            .await
            .unwrap();
        put_task(&database, "mail_ticket", 3, status, ago).await;
        let refused = new_release(&database).build().await.err().unwrap();
        let formats = the_refusal(&refused);
        assert_eq!(
            (formats[0].format.to_string(), formats[0].status.to_string()),
            ("mail_ticket v3".to_owned(), status.to_owned())
        );
        assert_eq!(refused.cause().exit_code(), FailureCause::Defect.exit_code(), "{status}");
    }
    database.close().await;
}

/// G-44, G-47: a task its handler refused is a decision, not a task waiting for code: a version without a handler whose
/// only task failed so does not refuse the build; one that failed for any other cause does, and names the failed state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_task_its_handler_refused_does_not_refuse_the_build_and_one_that_failed_otherwise_does() {
    let database = Database::new().await;
    put_failing(&database, "record_ticket", 2, "failed", "handler_failure", 60).await;
    drop(new_release(&database).build().await.unwrap());
    for cause in ["unreadable_task", "attempt_limit_reached", "lease_expired"] {
        sqlx::query("DELETE FROM transactional_outbox")
            .execute(&database.pool)
            .await
            .unwrap();
        put_failing(&database, "record_ticket", 2, "failed", cause, 60).await;
        let refused = new_release(&database).build().await.err().unwrap();
        let formats = the_refusal(&refused);
        assert_eq!(
            (formats[0].format.to_string(), formats[0].status.to_string()),
            ("record_ticket v2".to_owned(), "failed".to_owned()),
            "{cause}"
        );
    }
    database.close().await;
}

/// G-44: a task that failed outside the window, one that completed, and a failure the window of zero does not look at do
/// not refuse the build; the window is the variable `FAILED_TASK_WINDOW_MS`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_outside_the_window_does_not_refuse_the_build_and_the_window_is_a_variable() {
    let database = Database::new().await;
    put_task(&database, "record_ticket", 2, "failed", 600).await;
    put_task(&database, "record_ticket", 3, "completed", 5).await;
    let window = |millis: &'static str| {
        let variables = variables(url(&database), "unused".into());
        Cqrsx::from_lookup("SHOP", move |name| match name {
            "SHOP_FAILED_TASK_WINDOW_MS" => Some(millis.to_owned()),
            other => variables(other),
        })
        .defaults(SHOP)
        .event_store(Postgres)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
    };
    the_refusal(&window("3600000").await.err().unwrap());
    drop(window("60000").await.unwrap());
    drop(window("0").await.unwrap());
    let refused = new_release(&database).build().await.err().unwrap();
    assert_eq!(
        the_refusal(&refused)[0].format.to_string(),
        "record_ticket v2",
        "the default window is three days"
    );
    database.close().await;
}

/// G-44: a build with the e-mail alone starts over a queue that holds the other process's step; a build with no task
/// handler does not ask the queue at all; pools handed over are not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tasks_of_the_other_types_do_not_refuse_a_build_and_a_build_without_handlers_does_not_ask() {
    let database = Database::new().await;
    put_task(&database, "record_ticket", 1, "pending", 0).await;
    put_task(&database, "record_ticket", 9, "processing", 0).await;
    let mail = || {
        Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
            .defaults(SHOP)
            .event_store(Postgres)
            .projections(InMemory)
            .module(mail_alone)
    };
    drop(mail().build().await.unwrap());
    let outbox_only = |_: &Setup| Ok(Module::new("shows").aggregate::<Show>(()));
    drop(
        Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
            .defaults(SHOP)
            .event_store(Postgres)
            .projections(InMemory)
            .module(outbox_only)
            .build()
            .await
            .unwrap(),
    );
    // A mix: its own type with a version lacking and another's type.
    put_task(&database, "mail_ticket", 2, "pending", 0).await;
    let refused = mail().build().await.err().unwrap();
    assert_eq!(
        refused.to_string(),
        "the queue holds tasks of formats this build has no handler for: mail_ticket v2 (pending)",
        "the other process's record_ticket is not named"
    );
    let pool = || {
        PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with((*database.pool.connect_options()).clone())
    };
    let handed_over = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(Postgres)
        .projections(InMemory)
        .postgres_pools(PostgresPools {
            main: pool(),
            projection: pool(),
            history: pool(),
        })
        .module(mail_alone)
        .build()
        .await
        .unwrap();
    drop(handed_over);
    database.close().await;
}

/// G-44: a rollback to the first release is open until the second writes a task of its new version: before it, both
/// builds start; after it, the first does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_is_open_until_the_new_release_writes_a_task_of_a_new_version() {
    let database = Database::new().await;
    put_task(&database, "record_ticket", 1, "completed", 5).await;
    drop(new_release(&database).build().await.unwrap());
    let second = || {
        Cqrsx::from_lookup("SHOP", variables(url(&database), "unused".into()))
            .defaults(SHOP)
            .event_store(Postgres)
            .projections(InMemory)
            .module(box_office)
            .module(wallets_of_both_versions)
    };
    drop(second().build().await.unwrap());
    drop(new_release(&database).build().await.unwrap());
    put_task(&database, "record_ticket", 2, "pending", 0).await;
    let refused = new_release(&database).build().await.err().unwrap();
    assert_eq!(the_refusal(&refused)[0].format.to_string(), "record_ticket v2");
    drop(second().build().await.unwrap());
    database.close().await;
}

/// G-44: a schema without the index of the failed tasks refuses the build as the configuration, with the code 78.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_without_the_index_of_the_failed_tasks_refuses_the_build_as_the_configuration() {
    let database = Database::new().await;
    sqlx::raw_sql("DROP INDEX transactional_outbox_failed_idx")
        .execute(&database.pool)
        .await
        .unwrap();
    let refused = new_release(&database).build().await.err().unwrap();
    assert!(
        matches!(
            &refused,
            BuildError::Postgres(PostgresOpenError::Schema {
                table: "transactional_outbox",
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(refused.cause(), FailureCause::Configuration);
    assert!(
        refused.to_string().ends_with(
            "no index on (task_type, task_version, finished_at DESC) where status = 'failed' \
                 and failure_cause <> 'handler_failure'"
        ),
        "{refused}"
    );
    database.close().await;
}
