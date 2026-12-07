//! Step 3, tasks: the whole box office. A booked seat travels to the fan's ledger and to the
//! mailbox through two tasks, each committed with the event it follows; a mail service that refuses
//! is tried again after a pause.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::domain::command::CommandId;
use std::time::Duration;
use support::{Mailbox, announce, book, box_office, cancel, concert_id, events, fan_id};
use ticketing_example::{
    concert::{application::views::concert_hall::ConcertHallView, domain::Concert},
    fan::{
        application::views::fan_wallet::FanWalletView,
        domain::{Fan, TicketState},
    },
};

#[tokio::test(start_paused = true)]
async fn a_booked_seat_reaches_the_wallet_and_the_mailbox() {
    let mailbox = Mailbox::refusing(2);
    let cqrsx = box_office(&mailbox).await;
    let concert = concert_id();
    cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), announce())
        .await
        .unwrap();
    let booked = cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), book("B4", "fox"))
        .await;
    let booking = booked.unwrap().events[0].command_id;

    // The ledger records the ticket, which plans the e-mail; its first attempt is refused.
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 2);
    assert!(mailbox.subjects().is_empty());
    // The e-mail waits the pauses of its policy: a second, then two.
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 0, "nothing is due yet");
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        1,
        "the second attempt is refused too"
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 1);
    assert_eq!(
        mailbox.subjects(),
        ["Your e-ticket: radiohead-2026-11-21, seat B4"]
    );

    cqrsx.catch_up().await.unwrap();
    let wallet = cqrsx
        .view::<FanWalletView>()
        .get(&fan_id("fox"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (wallet.view.active, wallet.view.spent_cents),
        (1, Some(8_000))
    );

    // The chain reads by its ids: the ledger's event continues the chain the booking started.
    let ledger = events::<Fan>(&cqrsx, &fan_id("fox")).await;
    assert_eq!(ledger[0].correlation_id, booking);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_booking_is_refunded() {
    let mailbox = Mailbox::delivering();
    let cqrsx = box_office(&mailbox).await;
    let concert = concert_id();
    for command in [announce(), book("B4", "fox")] {
        cqrsx
            .execute::<Concert>(&concert, CommandId::generate(), command)
            .await
            .unwrap();
    }
    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "the ticket is recorded and mailed"
    );

    cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), cancel("B4", "fox"))
        .await
        .unwrap();
    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "the cancellation is recorded and refunded"
    );

    assert_eq!(
        mailbox.subjects(),
        [
            "Your e-ticket: radiohead-2026-11-21, seat B4",
            "Refund of 80.00 EUR for radiohead-2026-11-21, seat B4"
        ]
    );
    cqrsx.catch_up().await.unwrap();
    let wallet = cqrsx
        .view::<FanWalletView>()
        .get(&fan_id("fox"))
        .await
        .unwrap()
        .unwrap();
    let states: Vec<_> = wallet
        .view
        .tickets
        .values()
        .map(|ticket| ticket.state)
        .collect();
    assert_eq!(states, [TicketState::Cancelled]);
    assert_eq!((wallet.view.active, wallet.view.spent_cents), (0, Some(0)));
    let hall = cqrsx
        .view::<ConcertHallView>()
        .get(&concert)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hall.view.sold, 0);
}

#[tokio::test(start_paused = true)]
async fn a_rejected_command_starts_nothing() {
    let mailbox = Mailbox::delivering();
    let cqrsx = box_office(&mailbox).await;
    let concert = concert_id();
    for command in [announce(), book("B4", "fox")] {
        cqrsx
            .execute::<Concert>(&concert, CommandId::generate(), command)
            .await
            .unwrap();
    }
    let rejected = cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), book("B4", "panda"))
        .await;
    assert!(rejected.is_err());

    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "only Fox's booking planned tasks"
    );
    cqrsx.catch_up().await.unwrap();
    assert!(
        cqrsx
            .view::<FanWalletView>()
            .get(&fan_id("panda"))
            .await
            .unwrap()
            .is_none()
    );
}
