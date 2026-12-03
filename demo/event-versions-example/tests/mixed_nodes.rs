//! Nodes of both releases at work over one database.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::command::CommandError;
use release_2::box_office::domain::ConcertError;
use support::{Database, release_one, release_two};

/// What a node of the old release does while a node of the new one writes: a concert with an event
/// of version 2 is closed to it, a concert without one is served by both, and a task of version 2 waits
/// for a node that has its handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nodes_of_both_releases_over_one_database() {
    let database = Database::new().await;
    let one = release_one::node(&database).await;
    let two = release_two::node(&database).await;

    // Concert X: release 2 writes an event of version 2, and release 1 cannot read the concert.
    release_one::announce(&one.cqrsx, "x", "Radiohead")
        .await
        .unwrap();
    release_one::book(&one.cqrsx, "x", "B4", "fox")
        .await
        .unwrap();
    release_two::book(&two.cqrsx, "x", "A1", "owl")
        .await
        .unwrap();
    assert!(matches!(
        release_one::book(&one.cqrsx, "x", "B1", "panda").await,
        Err(CommandError::Unavailable)
    ));

    // Concert Y has no event of version 2: release 2 reads it, and a refused command writes nothing.
    release_one::announce(&one.cqrsx, "y", "Portishead")
        .await
        .unwrap();
    release_one::book(&one.cqrsx, "y", "B1", "fox")
        .await
        .unwrap();
    release_one::book(&one.cqrsx, "y", "B2", "owl")
        .await
        .unwrap();
    let before = database.snapshot("y").await;
    assert_eq!(
        before
            .as_ref()
            .map(|(format, _, last)| (format.as_str(), *last)),
        Some(("v1|ConcertAnnounced.1;SeatBooked.1", 2))
    );
    let refused = release_two::book(&two.cqrsx, "y", "B1", "panda").await;
    assert!(matches!(
        refused,
        Err(CommandError::Rejected(ConcertError::SeatTaken { .. }))
    ));
    assert_eq!(
        database.snapshot("y").await,
        before,
        "the snapshot of release 1 is untouched"
    );
    release_one::book(&one.cqrsx, "y", "B3", "panda")
        .await
        .unwrap();

    // The task of version 2 that release 2 planned for X stays in the queue of release 1.
    let version_two = async || {
        let tasks = database.tasks().await;
        tasks
            .into_iter()
            .filter(|(version, _)| *version == 2)
            .collect::<Vec<_>>()
    };
    assert_eq!(version_two().await, [(2, "pending".to_owned())]);
    one.cqrsx.run_tasks().await.unwrap();
    assert_eq!(
        version_two().await,
        [(2, "pending".to_owned())],
        "release 1 has no handler of version 2"
    );
    let mut sent = one.sent.all();
    sent.sort();
    let sent: Vec<_> = sent
        .iter()
        .map(|(c, s, sum)| (c.as_str(), s.as_str(), *sum))
        .collect();
    assert_eq!(
        sent,
        [
            ("x", "B4", 80),
            ("y", "B1", 80),
            ("y", "B2", 80),
            ("y", "B3", 80)
        ],
        "release 1 sends the receipts of its own version"
    );
    assert_eq!(two.cqrsx.run_tasks().await.unwrap(), 1);
    assert_eq!(version_two().await, [(2, "completed".to_owned())]);
    assert_eq!(two.sent.all(), [("x".to_owned(), "A1".to_owned(), 12_000)]);
}
