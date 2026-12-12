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
};
use cqrsx_framework::{
    Cqrsx,
    build::BuildError,
    memory::InMemory,
    module::Module,
    postgres::{Postgres, PostgresPools},
    process::{FailureCause, ServeError},
    setup::{Setup, SetupError},
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

/// The booking as a build of the first release knows it, and no other: the format `seat_booked` v1 only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "seat_booked", version = 1)]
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
