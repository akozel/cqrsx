//! Step 2, a view: the box office gets its hall. A projection processor follows the journal and
//! folds the events of a concert into one document; a query reads the document, never the journal.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::domain::command::CommandId;
use cqrsx_framework::{
    Cqrsx,
    memory::InMemory,
    module::Module,
    setup::{Setup, SetupError},
};
use support::{announce, book, cancel, concert_id, fan_id};
use ticketing_example::concert::{
    application::views::concert_hall::ConcertHallView,
    domain::{Concert, ConcertRules},
};

/// The module of this step: the aggregate and its view.
fn concert(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("concert")
        .aggregate::<Concert>(ConcertRules { ticket_limit: 4 })
        .view::<ConcertHallView, Concert>())
}

async fn box_office() -> Cqrsx {
    Cqrsx::from_lookup("TICKETING", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(concert)
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn the_hall_is_the_fold_of_the_events_of_its_concert() {
    let cqrsx = box_office().await;
    let concert = concert_id();
    for command in [
        announce(),
        book("A1", "fox"),
        book("B4", "panda"),
        cancel("B4", "panda"),
    ] {
        cqrsx
            .execute::<Concert>(&concert, CommandId::generate(), command)
            .await
            .unwrap();
    }

    // The commands have answered; the view follows the journal on its own.
    let before = cqrsx.view::<ConcertHallView>().get(&concert).await.unwrap();
    assert!(
        before.is_none(),
        "in memory the processors start with the first `catch_up`"
    );
    cqrsx.catch_up().await.unwrap();

    let hall = cqrsx
        .view::<ConcertHallView>()
        .get(&concert)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hall.last_sequence, 4,
        "the document holds the first four events of the concert"
    );
    assert_eq!(hall.view.artist, "Radiohead");
    assert_eq!(
        (hall.view.capacity, hall.view.sold, hall.view.revenue_cents),
        (40, 1, Some(12_000))
    );
    let holders: Vec<_> = hall
        .view
        .seats
        .values()
        .map(|seat| seat.fan_id.clone())
        .collect();
    assert_eq!(holders, [fan_id("fox")], "the cancelled seat is free again");
}

#[tokio::test]
async fn a_concert_nobody_announced_has_no_hall() {
    let cqrsx = box_office().await;
    cqrsx.catch_up().await.unwrap();
    assert!(
        cqrsx
            .view::<ConcertHallView>()
            .get(&concert_id())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        cqrsx
            .view::<ConcertHallView>()
            .list()
            .await
            .unwrap()
            .is_empty()
    );
}
