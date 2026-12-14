//! Release 2 on the history release 1 left: the journal of `metallica` and `dino` as it lies in
//! `../db/` (the events, the snapshot, the pending task of the seat E2), written into a journal in memory
//! and continued by the code of release 2. A task, a command and a view of release 2 meet events,
//! a snapshot and a task of version 1.
//!
//! Release 1 sold row E at 50 euros, and Dino holds E1 and E2 at that price. Release 2 sells the same row
//! at 50.90. The tests say what the business expects of such a change: what was sold stays as it was sold.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::{
    domain::command::CommandId,
    journal::{repository::EventRepository, snapshot::SerializedSnapshot},
    memory::task_queue::TaskStatus,
    task::NewTask,
    testing::stored::stored_history,
};
use cqrsx_framework::Cqrsx;
use std::{sync::Arc, time::Duration};
use support::{Mailbox, book, box_office, cancel, events, fan_id};
use ticketing_example::{
    concert::{
        application::views::concert_hall::ConcertHallView,
        domain::{Concert, ConcertCommand, ConcertEvent},
    },
    fan::{
        application::{record_ticket::RecordTicketV1, views::fan_wallet::FanWalletView},
        domain::{Fan, FanEvent},
    },
    shared::domain::{ConcertId, venue::VENUE},
};

/// The events of `metallica` as release 1 stored them (`../db/postgres/20-history.sql`).
const METALLICA: &[(&str, i32, &str)] = &[
    (
        "ConcertAnnounced",
        1,
        r#"{"artist":"Metallica","city":"Tbilisi","date":"2027-06-12","capacity":40}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E5","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E6","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E7","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E8","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bced58893257","price":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E5","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","cancellation_id":"01a2491d-19e2-751d-93d7-bceecbab2be7","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E6","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","cancellation_id":"01a2491d-19e2-751d-93d7-bcef13872e37","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E7","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","cancellation_id":"01a2491d-19e2-751d-93d7-bcf025b47662","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E8","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bced58893257","cancellation_id":"01a2491d-19e2-751d-93d7-bcf17e8c993b","refund":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E1","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E2","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf30a012b02","price":50}"#,
    ),
];

/// The events of `dino` as release 1 stored them.
const DINO: &[(&str, i32, &str)] = &[
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","concert_id":"metallica","seat":"E5","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","concert_id":"metallica","seat":"E6","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","concert_id":"metallica","seat":"E7","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bced58893257","concert_id":"metallica","seat":"E8","price":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","cancellation_id":"01a2491d-19e2-751d-93d7-bceecbab2be7","concert_id":"metallica","seat":"E5","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","cancellation_id":"01a2491d-19e2-751d-93d7-bcef13872e37","concert_id":"metallica","seat":"E6","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","cancellation_id":"01a2491d-19e2-751d-93d7-bcf025b47662","concert_id":"metallica","seat":"E7","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bced58893257","cancellation_id":"01a2491d-19e2-751d-93d7-bcf17e8c993b","concert_id":"metallica","seat":"E8","refund":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","concert_id":"metallica","seat":"E1","price":50}"#,
    ),
];

/// The state release 1 snapshotted after the tenth event of `metallica`.
const SNAPSHOT_OF_RELEASE_1: &str = r#"{"info":{"artist":"Metallica","city":"Tbilisi","date":"2027-06-12"},"bookings":{"E1":{"fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","price":50}}}"#;

/// What was left in the queue when release 1 stopped: `record_ticket` of version 1 for the seat E2.
fn pending_task() -> NewTask {
    let task = NewTask::try_new(RecordTicketV1 {
        booking_id: "01a2491d-19e2-751d-93d7-bcf30a012b02".parse().unwrap(),
        concert_id: "metallica".parse().unwrap(),
        seat: VENUE.seat("E2").unwrap().id,
        price: 50,
        fan_id: "dino".parse().unwrap(),
    })
    .unwrap();
    task.with_metadata([
        ("command_id", "01a2491d-1ec5-71b2-9fdf-c91047645d1b"),
        ("correlation_id", "01a2491d-1ec5-71b2-9fdf-c91047645d1b"),
    ])
}

fn metallica() -> ConcertId {
    "metallica".parse().unwrap()
}

/// The box office of release 2 over what release 1 left: the journal of `metallica`, ten events with their
/// snapshot, then the eleventh with its task still pending, and the journal of `dino`.
async fn release_2_over_the_history_of_release_1(mailbox: &Arc<Mailbox>) -> Cqrsx {
    let cqrsx = box_office(mailbox).await;
    let journal = cqrsx.journal().unwrap();
    let concert_rows = stored_history::<Concert>("metallica", METALLICA);
    let snapshot = SerializedSnapshot {
        aggregate_id: "metallica".into(),
        last_sequence: 10,
        revision: 1,
        format: "v1|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1".into(),
        payload: SNAPSHOT_OF_RELEASE_1.into(),
    };
    journal
        .persist::<Concert>(&concert_rows[..10], Some(snapshot))
        .await
        .unwrap();
    journal
        .persist_with_tasks::<Concert>(&concert_rows[10..], None, &[pending_task()])
        .await
        .unwrap();
    journal
        .persist::<Fan>(&stored_history::<Fan>("dino", DINO), None)
        .await
        .unwrap();
    cqrsx
}

/// Runs the tasks until none is left, the clock moving on between the rounds as their policies ask.
async fn run_the_tasks(cqrsx: &Cqrsx) {
    while cqrsx.run_tasks().await.unwrap() > 0 {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
}

async fn execute(cqrsx: &Cqrsx, command: ConcertCommand) {
    cqrsx
        .execute::<Concert>(&metallica(), CommandId::generate(), command)
        .await
        .unwrap();
}

/// The facts of `metallica`, oldest first, as the code of release 2 reads them.
async fn facts(cqrsx: &Cqrsx) -> Vec<ConcertEvent> {
    events::<Concert>(cqrsx, &metallica())
        .await
        .into_iter()
        .map(|envelope| envelope.payload)
        .collect()
}

fn price_today(seat: &str) -> u64 {
    VENUE.seat(seat).unwrap().price_cents
}

#[tokio::test(start_paused = true)]
async fn release_2_continues_the_history_of_release_1() {
    let mailbox = Mailbox::delivering();
    let cqrsx = release_2_over_the_history_of_release_1(&mailbox).await;
    let journal = cqrsx.journal().unwrap();

    // The task of version 1 runs on the handler of version 1: the ticket of E2 is recorded in cents.
    let queue = cqrsx.outbox().unwrap();
    assert_eq!(queue.tasks().len(), 1);
    while cqrsx.run_tasks().await.unwrap() > 0 {}
    let ledger = journal.events::<Fan>("dino").await.unwrap();
    assert_eq!(
        ledger.len(),
        10,
        "the ticket of E2 is the tenth event of dino"
    );
    let recorded = &ledger[9];
    assert_eq!(
        (recorded.event_type.as_str(), recorded.event_version),
        ("TicketRecorded", 2),
        "the handler of version 1 wrote the event of version 2"
    );
    let ledger = events::<Fan>(&cqrsx, &fan_id("dino")).await;
    let FanEvent::TicketRecorded(recorded) = &ledger[9].payload else {
        panic!("the tenth event of dino is not a ticket")
    };
    assert_eq!(recorded.price_cents, 5_000);
    let statuses: Vec<_> = queue.tasks().iter().map(|task| task.status).collect();
    assert!(
        statuses
            .iter()
            .all(|status| *status == TaskStatus::Completed),
        "{statuses:?}"
    );
    let v1 = queue
        .tasks()
        .into_iter()
        .find(|task| task.entry.task.format().to_string() == "record_ticket v1")
        .unwrap();
    assert_eq!(v1.status, TaskStatus::Completed);

    // A command of release 2 on the concert of release 1: the booking made at 50 euros is refunded
    // in cents.
    execute(&cqrsx, cancel("E1", "dino")).await;
    let history = journal.events::<Concert>("metallica").await.unwrap();
    let last = history.last().unwrap();
    assert_eq!(
        (last.event_type.as_str(), last.event_version),
        ("BookingCancelled", 2)
    );
    let Some(ConcertEvent::BookingCancelled(cancelled)) = facts(&cqrsx).await.pop() else {
        panic!("the last event of metallica is not a cancellation")
    };
    assert_eq!(cancelled.refund_cents, 5_000);

    let snapshot = journal
        .snapshot::<Concert>("metallica")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            snapshot.format.as_str(),
            snapshot.last_sequence,
            snapshot.revision
        ),
        (
            "v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1;BookingCancelled.2",
            12,
            2
        )
    );

    // The refund is mailed, in euros and cents.
    run_the_tasks(&cqrsx).await;
    assert!(
        mailbox
            .subjects()
            .contains(&"Refund of 50.00 EUR for metallica, seat E1".to_owned()),
        "{:?}",
        mailbox.subjects()
    );

    // The views of release 2 read what release 1 built and what release 2 adds.
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx
        .view::<ConcertHallView>()
        .get(&metallica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((hall.view.sold, hall.view.revenue_cents), (1, Some(5_000)));
    let wallet = cqrsx
        .view::<FanWalletView>()
        .get(&fan_id("dino"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (wallet.view.active, wallet.view.spent_cents),
        (1, Some(5_000))
    );
}

/// A ticket keeps the price it was sold at. Dino bought E1 at 50 euros; row E now costs 50.90. The refund of
/// E1 is the 50 euros Dino paid, and the same seat, free again, is sold to Fox at the new price.
#[tokio::test(start_paused = true)]
async fn a_ticket_sold_by_release_1_is_refunded_at_the_price_paid() {
    let mailbox = Mailbox::delivering();
    let cqrsx = release_2_over_the_history_of_release_1(&mailbox).await;
    assert_eq!(price_today("E1"), 5_090);

    execute(&cqrsx, cancel("E1", "dino")).await;
    execute(&cqrsx, book("E1", "fox")).await;

    let facts = facts(&cqrsx).await;
    let [
        ..,
        ConcertEvent::BookingCancelled(cancelled),
        ConcertEvent::SeatBooked(booked),
    ] = facts.as_slice()
    else {
        panic!("a cancellation and a booking end the history: {facts:?}")
    };
    assert_eq!(cancelled.refund_cents, 5_000, "what Dino paid");
    assert_eq!(booked.price_cents, 5_090, "what the seat costs today");
    assert_eq!(booked.seat, cancelled.seat);

    run_the_tasks(&cqrsx).await;
    assert!(
        mailbox
            .subjects()
            .contains(&"Refund of 50.00 EUR for metallica, seat E1".to_owned()),
        "{:?}",
        mailbox.subjects()
    );
}

/// A ticket sold at the new price is refunded to the cent: Fox books D1 at 50.90 and gets 50.90 back.
#[tokio::test(start_paused = true)]
async fn a_ticket_sold_by_release_2_is_refunded_to_the_cent() {
    let mailbox = Mailbox::delivering();
    let cqrsx = release_2_over_the_history_of_release_1(&mailbox).await;

    execute(&cqrsx, book("D1", "fox")).await;
    execute(&cqrsx, cancel("D1", "fox")).await;

    let facts = facts(&cqrsx).await;
    let [
        ..,
        ConcertEvent::SeatBooked(booked),
        ConcertEvent::BookingCancelled(cancelled),
    ] = facts.as_slice()
    else {
        panic!("a booking and its cancellation end the history: {facts:?}")
    };
    assert_eq!((booked.price_cents, cancelled.refund_cents), (5_090, 5_090));

    run_the_tasks(&cqrsx).await;
    assert!(
        mailbox
            .subjects()
            .contains(&"Refund of 50.90 EUR for metallica, seat D1".to_owned()),
        "{:?}",
        mailbox.subjects()
    );
}

/// One total counts the tickets of both releases: two seats at 50 euros and one at 50.90 make 150.90, and
/// every seat keeps the price it was sold at.
#[tokio::test(start_paused = true)]
async fn the_totals_count_the_tickets_of_both_releases() {
    let mailbox = Mailbox::delivering();
    let cqrsx = release_2_over_the_history_of_release_1(&mailbox).await;

    execute(&cqrsx, book("D1", "fox")).await;
    run_the_tasks(&cqrsx).await;
    cqrsx.catch_up().await.unwrap();

    let hall = cqrsx
        .view::<ConcertHallView>()
        .get(&metallica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((hall.view.sold, hall.view.revenue_cents), (3, Some(15_090)));
    let prices: Vec<_> = hall
        .view
        .seats
        .iter()
        .map(|(seat, entry)| (seat.to_string(), entry.price_cents))
        .collect();
    assert_eq!(
        prices,
        [
            ("D1".to_owned(), Some(5_090)),
            ("E1".to_owned(), Some(5_000)),
            ("E2".to_owned(), Some(5_000)),
        ]
    );
    for (fan, tickets, spent) in [("dino", 2, 10_000), ("fox", 1, 5_090)] {
        let wallet = cqrsx
            .view::<FanWalletView>()
            .get(&fan_id(fan))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (wallet.view.active, wallet.view.spent_cents),
            (tickets, Some(spent)),
            "the wallet of {fan}"
        );
    }
}

/// What release 1 wrote is never rewritten. Release 2 books, cancels and books again on the same concert, and
/// the rows of release 1 stay as they were: version 1, the same JSON. Everything new comes after them.
#[tokio::test(start_paused = true)]
async fn release_2_leaves_the_events_of_release_1_as_they_were_written() {
    let mailbox = Mailbox::delivering();
    let cqrsx = release_2_over_the_history_of_release_1(&mailbox).await;
    let journal = cqrsx.journal().unwrap();

    for command in [book("D1", "fox"), cancel("E1", "dino"), book("E1", "fox")] {
        execute(&cqrsx, command).await;
    }
    run_the_tasks(&cqrsx).await;

    let concert = journal.events::<Concert>("metallica").await.unwrap();
    let ledger = journal.events::<Fan>("dino").await.unwrap();
    for (rows, written_by_release_1) in [(&concert, METALLICA), (&ledger, DINO)] {
        let (old, new) = rows.split_at(written_by_release_1.len());
        let kept: Vec<_> = old
            .iter()
            .map(|row| {
                (
                    row.event_type.as_str(),
                    row.event_version,
                    row.payload.as_str(),
                )
            })
            .collect();
        assert_eq!(kept, written_by_release_1);
        assert!(!new.is_empty() && new.iter().all(|row| row.event_version == 2));
    }
}

/// The history of this file is the one the databases of the example start with: every event and the snapshot
/// stand in `../db/postgres/20-history.sql` as they stand here.
#[test]
fn the_history_is_the_one_the_databases_start_with() {
    let dump = include_str!("../../db/postgres/20-history.sql");
    for (event_type, _, payload) in METALLICA.iter().chain(DINO) {
        assert!(
            dump.contains(&format!("'{payload}'")),
            "{event_type}: {payload}"
        );
    }
    assert!(dump.contains(&format!("'{SNAPSHOT_OF_RELEASE_1}'")));
}
