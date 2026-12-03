//! Going back to the release before: possible until the new release writes its first event of the
//! new version, closed after it.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::command::CommandError;
use release_1::{
    box_office::domain::{ConcertEvent, events::BookingCancelled},
    journal_report::{all_readable, journal_report},
};
use support::{Database, release_one, release_two};

/// Release 2 runs and writes only an event that has no new version, and a snapshot of its own:
/// release 1 reads the whole journal, takes its place again, does not use that snapshot and serves
/// the old concert and the new one, in euros.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_before_the_first_event_of_the_new_version() {
    let database = Database::new().await;
    let one = release_one::node(&database).await;
    release_one::announce(&one.cqrsx, "p", "Radiohead")
        .await
        .unwrap();
    release_one::book(&one.cqrsx, "p", "B4", "fox")
        .await
        .unwrap();
    drop(one);

    let two = release_two::node_snapshotting(&database, 1).await;
    release_two::announce(&two.cqrsx, "q", "Portishead")
        .await
        .unwrap();
    assert_eq!(
        database.snapshot("q").await,
        Some((
            "v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1".to_owned(),
            1,
            1
        )),
        "release 2 left a snapshot of its format"
    );
    drop(two);

    let one = release_one::node(&database).await;
    let checks = one.cqrsx.check_journals().await.unwrap();
    assert!(all_readable(&checks), "{}", journal_report(&checks));
    assert_eq!(checks[0].events, 3);

    release_one::book(&one.cqrsx, "q", "A1", "owl")
        .await
        .unwrap();
    assert_eq!(
        database.snapshot("q").await,
        Some(("v1|ConcertAnnounced.1;SeatBooked.1".to_owned(), 2, 2)),
        "release 1 read the history, not the snapshot of release 2, and wrote its own over it"
    );
    let cancelled = release_one::cancel(&one.cqrsx, "p", "B4").await.unwrap();
    assert_eq!(
        cancelled.events[0].payload,
        ConcertEvent::BookingCancelled(BookingCancelled {
            seat: "B4".into(),
            fan: "fox".into(),
            refund: 80,
        })
    );
}

/// Release 2 wrote an event of version 2: release 1 does not read it, the check names it, and the
/// concert is closed to release 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_after_the_first_event_of_the_new_version_is_closed() {
    let database = Database::new().await;
    let two = release_two::node(&database).await;
    release_two::announce(&two.cqrsx, "r", "Radiohead")
        .await
        .unwrap();
    release_two::book(&two.cqrsx, "r", "A1", "owl")
        .await
        .unwrap();
    drop(two);

    let one = release_one::node(&database).await;
    let checks = one.cqrsx.check_journals().await.unwrap();
    assert_eq!(checks.len(), 1);
    let check = &checks[0];
    assert!(!check.is_readable());
    assert_eq!(check.unreadable, 1);
    assert_eq!(check.first_unreadable.len(), 1);
    let event = &check.first_unreadable[0];
    assert_eq!(
        (
            event.aggregate_id.as_str(),
            event.sequence,
            event.event_type.as_str()
        ),
        ("r", 2, "SeatBooked")
    );
    assert_eq!((event.event_version, event.kind), (2, "unknown_format"));
    assert!(journal_report(&checks).contains("r #2 SeatBooked v2: unknown_format"));
    assert!(!all_readable(&checks));

    assert!(matches!(
        release_one::book(&one.cqrsx, "r", "B4", "fox").await,
        Err(CommandError::Unavailable)
    ));
}
