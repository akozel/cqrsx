//! A release that changes the meaning of an event goes out over the database of the release before.
#![allow(clippy::unwrap_used)]
mod support;

use release_2::box_office::{
    application::views::concert_hall::ConcertHallView,
    domain::{ConcertEvent, events::BookingCancelled},
};
use support::{Database, rebuild_concert_halls, release_one, release_two};

/// The release goes out in the order the typical-scenario page gives: the journal is checked, the
/// old release stops, the new one starts. Its first commands read the history of the old one
/// through the step of each event, its tasks of the old version run through the handler that stays,
/// and its view takes the new shape by a rebuild.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_changes_an_event_is_rolled_out() {
    let database = Database::new().await;

    // Release 1: a concert, a booking with a snapshot, one receipt sent, one task left in the queue.
    let one = release_one::node(&database).await;
    release_one::announce(&one.cqrsx, "radiohead", "Radiohead")
        .await
        .unwrap();
    release_one::book(&one.cqrsx, "radiohead", "B4", "fox")
        .await
        .unwrap();
    assert_eq!(
        database.snapshot("radiohead").await,
        Some(("v1|ConcertAnnounced.1;SeatBooked.1".to_owned(), 1, 2)),
        "a snapshot after the second event, labelled with the formats release 1 reads"
    );
    assert_eq!(one.cqrsx.run_tasks().await.unwrap(), 1);
    assert_eq!(
        one.sent.all(),
        [("radiohead".to_owned(), "B4".to_owned(), 80)]
    );
    release_one::book(&one.cqrsx, "radiohead", "A1", "owl")
        .await
        .unwrap();
    one.cqrsx.catch_up().await.unwrap();
    let hall = one
        .cqrsx
        .view::<release_1::box_office::application::views::concert_hall::ConcertHallView>();
    let hall = hall.get(&"radiohead").await.unwrap().unwrap();
    assert_eq!(hall.view.revenue, 200);
    drop(one);
    assert_eq!(
        database.tasks().await,
        [(1, "completed".to_owned()), (1, "pending".to_owned())]
    );

    // Release 2: the journal is readable before anything is written.
    let two = release_two::node(&database).await;
    let checks = two.cqrsx.check_journals().await.unwrap();
    assert_eq!(checks.len(), 1);
    let check = &checks[0];
    assert_eq!(check.aggregate_type, "Concert");
    assert_eq!(check.events, 3);
    let formats: Vec<_> = check
        .formats
        .iter()
        .map(|format| {
            (
                format.event_type.as_str(),
                format.event_version,
                format.events,
            )
        })
        .collect();
    assert_eq!(formats, [("ConcertAnnounced", 1, 1), ("SeatBooked", 1, 2)]);
    assert!(check.is_readable());

    // The cancellation reads the history through the step: 80 euros are 8000 cents.
    let cancelled = release_two::cancel(&two.cqrsx, "radiohead", "B4")
        .await
        .unwrap();
    assert_eq!(
        cancelled.events[0].payload,
        ConcertEvent::BookingCancelled(BookingCancelled {
            seat: "B4".into(),
            fan: "fox".into(),
            refund_cents: 8_000,
        })
    );
    assert_eq!(
        database.snapshot("radiohead").await,
        Some((
            "v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.2"
                .to_owned(),
            2,
            4
        )),
        "the commit that cancelled wrote the snapshot of release 2"
    );

    // A seat at the new price: the event of version 2 and the task of version 2.
    let booked = release_two::book(&two.cqrsx, "radiohead", "C3", "panda")
        .await
        .unwrap();
    assert_eq!(booked.tasks.len(), 1);

    // The tasks: the one of release 1 through the handler of version 1, the new one through version 2.
    assert_eq!(two.cqrsx.run_tasks().await.unwrap(), 2);
    let mut sent = two.sent.all();
    sent.sort();
    assert_eq!(
        sent,
        [
            ("radiohead".to_owned(), "A1".to_owned(), 12_000),
            ("radiohead".to_owned(), "C3".to_owned(), 1_250),
        ]
    );
    assert!(
        database
            .tasks()
            .await
            .iter()
            .all(|(_, status)| status == "completed")
    );

    // The view: its documents have the shape of release 1; the rebuild gives them the new one.
    rebuild_concert_halls(&two.cqrsx).await;
    let hall = two
        .cqrsx
        .view::<ConcertHallView>()
        .get(&"radiohead")
        .await
        .unwrap()
        .unwrap();
    let seats: Vec<_> = hall
        .view
        .seats
        .iter()
        .map(|(seat, entry)| (seat.as_str(), entry.price_cents))
        .collect();
    assert_eq!(seats, [("A1", 12_000), ("C3", 1_250)]);
    assert_eq!(hall.view.revenue_cents, 13_250);
    let verification = two.cqrsx.views().verify("concert_halls").await.unwrap();
    assert!(verification.differences.is_empty(), "{verification:?}");
}
