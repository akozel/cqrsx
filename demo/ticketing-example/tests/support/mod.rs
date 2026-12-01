//! What the tests of the steps share: the box office in memory, the commands of a scenario and a
//! mail service that refuses before it delivers.
#![allow(dead_code, clippy::unwrap_used)]
use async_trait::async_trait;
use chrono::NaiveDate;
use cqrsx_core::{
    domain::{aggregate::Aggregate, event::EventEnvelope},
    journal::{AggregateStore, store::EventSourcedStore},
    mutex::lock,
};
use cqrsx_framework::{Cqrsx, memory::InMemory};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use ticketing_example::{
    DEFAULTS, concert,
    concert::domain::{
        ConcertCommand,
        commands::{AnnounceConcert, BookSeat, CancelBooking},
    },
    fan,
    shared::{
        application::mail::{Mail, MailRefused, MailService, Mailer},
        domain::{ConcertId, FanId},
    },
};
use uuid::Uuid;

/// The whole box office as `main.rs` registers it, with its stores in memory and `mailbox` instead
/// of the module's mail service: a test's `provide` wins.
pub async fn box_office(mailbox: &Arc<Mailbox>) -> Cqrsx {
    let mailer: Arc<Mailer> = mailbox.clone();
    Cqrsx::from_lookup("TICKETING", |_| None)
        .defaults(DEFAULTS)
        .event_store(InMemory)
        .projections(InMemory)
        .module(concert::module)
        .module(fan::module)
        .provide(mailer)
        .build()
        .await
        .unwrap()
}

/// The events of the aggregate `id`, oldest first, read from the journal in memory.
pub async fn events<A: Aggregate + 'static>(cqrsx: &Cqrsx, id: &A::Id) -> Vec<EventEnvelope<A>> {
    let store = EventSourcedStore::<_, A>::new(cqrsx.journal().unwrap().clone());
    store.load_events(&id.to_string()).await.unwrap()
}

pub fn concert_id() -> ConcertId {
    "radiohead-2026-11-21".parse().unwrap()
}

pub fn fan_id(id: &str) -> FanId {
    id.parse().unwrap()
}

pub fn announce() -> ConcertCommand {
    ConcertCommand::AnnounceConcert(AnnounceConcert {
        artist: "Radiohead".into(),
        city: "Tbilisi".into(),
        date: NaiveDate::from_ymd_opt(2026, 11, 21).unwrap(),
    })
}

/// A booking of `seat` for `fan`, under a new booking id.
pub fn book(seat: &str, fan: &str) -> ConcertCommand {
    ConcertCommand::BookSeat(BookSeat {
        seat: seat.into(),
        fan_id: fan_id(fan),
        fan_name: fan.to_uppercase(),
        booking_id: Uuid::now_v7(),
    })
}

/// A cancellation of the booking of `seat` by `fan`, under a new cancellation id.
pub fn cancel(seat: &str, fan: &str) -> ConcertCommand {
    ConcertCommand::CancelBooking(CancelBooking {
        seat: seat.into(),
        fan_id: fan_id(fan),
        cancellation_id: Uuid::now_v7(),
    })
}

/// A mail service that refuses its first e-mails and delivers the rest, an id sent again only once.
#[derive(Debug, Default)]
pub struct Mailbox {
    refusals: AtomicUsize,
    delivered: Mutex<Vec<Mail>>,
}

impl Mailbox {
    /// A mail service that delivers every e-mail.
    pub fn delivering() -> Arc<Self> {
        Arc::default()
    }

    /// A mail service that refuses `refusals` e-mails before it delivers.
    pub fn refusing(refusals: usize) -> Arc<Self> {
        let mailbox = Self::default();
        mailbox.refusals.store(refusals, Ordering::SeqCst);
        Arc::new(mailbox)
    }

    /// The subjects of the delivered e-mails, in the order they came.
    pub fn subjects(&self) -> Vec<String> {
        let delivered = lock(&self.delivered, "mailbox.delivered");
        delivered.iter().map(|mail| mail.subject.clone()).collect()
    }
}

#[async_trait]
impl MailService for Mailbox {
    async fn send(&self, mail: Mail) -> Result<(), MailRefused> {
        let refuse = |left: usize| left.checked_sub(1);
        if self
            .refusals
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, refuse)
            .is_ok()
        {
            return Err(MailRefused("try again later".into()));
        }
        let mut delivered = lock(&self.delivered, "mailbox.delivered");
        if !delivered.iter().any(|sent| sent.id == mail.id) {
            delivered.push(mail);
        }
        Ok(())
    }
}
