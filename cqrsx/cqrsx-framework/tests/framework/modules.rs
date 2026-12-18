//! The modules of the framework's tests: a box office whose bookings go into the fans' wallets by a step of a chain, whose
//! recorded tickets are mailed through a dependency, with a view of the halls; written with the macros.
use cqrsx_core::{
    command::{
        CommandError,
        causation::{COMMAND_ID, CORRELATION_ID},
    },
    domain::{
        aggregate::Aggregate,
        command::{Command, Decide},
        event::{EventEnvelope, Events, event},
        rejection::Rejection,
    },
    reactions::{Decided, Reactions, Then},
    task::{
        policy::{RetryPause, TaskPolicy},
        task,
    },
    view::View,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use cqrsx_framework::{
    module::Module,
    setup::{Setup, SetupError},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Show {
    pub(crate) seats: BTreeMap<String, String>,
}

/// The booking as the box office first stored it: the fan under `holder`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[event(name = "seat_booked", version = 1, test = false)]
pub(crate) struct SeatBookedV1 {
    pub(crate) seat: String,
    pub(crate) holder: String,
    pub(crate) booking_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "seat_booked", version = 2, previous = SeatBookedV1, test = false)]
pub(crate) struct SeatBooked {
    pub(crate) seat: String,
    pub(crate) fan: String,
    pub(crate) booking_id: Uuid,
}

impl From<SeatBookedV1> for SeatBooked {
    fn from(first: SeatBookedV1) -> Self {
        Self {
            seat: first.seat,
            fan: first.holder,
            booking_id: first.booking_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
pub(crate) enum ShowEvent {
    SeatBooked(SeatBooked),
}

/// A booking, identified by its `booking_id`.
#[derive(Clone, Debug, Command)]
pub(crate) struct BookSeat {
    pub(crate) seat: String,
    pub(crate) fan: String,
    pub(crate) booking_id: Uuid,
}

#[derive(Debug, PartialEq, thiserror::Error, Rejection)]
pub(crate) enum ShowError {
    #[error("seat {seat} is taken")]
    SeatTaken { seat: String },
}

impl Aggregate for Show {
    const TYPE: &'static str = "show";
    type Id = String;
    type Command = BookSeat;
    type Event = ShowEvent;
    type Rejection = ShowError;
    type Rules = ();

    fn apply(&mut self, ShowEvent::SeatBooked(booked): ShowEvent) {
        self.seats.insert(booked.seat, booked.fan);
    }
}

impl Decide<Show> for BookSeat {
    fn decide(self, show: &Show, _: &()) -> Result<ShowEvent, ShowError> {
        if show.seats.contains_key(&self.seat) {
            return Err(ShowError::SeatTaken { seat: self.seat });
        }
        Ok(ShowEvent::SeatBooked(SeatBooked {
            seat: self.seat,
            fan: self.fan,
            booking_id: self.booking_id,
        }))
    }
}

/// A booked seat goes into the fan's wallet.
impl Reactions for Show {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            ShowEvent::SeatBooked(booked) => then.task(RecordTicket {
                fan: booked.fan.clone(),
                seat: booked.seat.clone(),
            }),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Wallet {
    pub(crate) tickets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "ticket_recorded", version = 1, test = false)]
pub(crate) struct TicketRecorded {
    pub(crate) seat: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
pub(crate) enum WalletEvent {
    TicketRecorded(TicketRecorded),
}

#[derive(Clone, Debug, Command)]
pub(crate) struct Record {
    pub(crate) seat: String,
}

#[derive(Debug, PartialEq, thiserror::Error, Rejection)]
pub(crate) enum WalletError {
    #[error("ticket {seat} is recorded already")]
    AlreadyRecorded { seat: String },
}

impl Aggregate for Wallet {
    const TYPE: &'static str = "wallet";
    type Id = String;
    type Command = Record;
    type Event = WalletEvent;
    type Rejection = WalletError;
    type Rules = ();

    fn apply(&mut self, WalletEvent::TicketRecorded(recorded): WalletEvent) {
        self.tickets.push(recorded.seat);
    }
}

impl Decide<Wallet> for Record {
    fn decide(self, wallet: &Wallet, _: &()) -> Result<WalletEvent, WalletError> {
        if wallet.tickets.contains(&self.seat) {
            return Err(WalletError::AlreadyRecorded { seat: self.seat });
        }
        Ok(WalletEvent::TicketRecorded(TicketRecorded { seat: self.seat }))
    }
}

/// A recorded ticket is mailed to its fan; the metadata of the task names the template of the letter.
impl Reactions for Wallet {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            WalletEvent::TicketRecorded(recorded) => then.with_metadata([("template", "ticket")]).task(MailTicket {
                to: decided.aggregate_id.clone(),
                seat: recorded.seat.clone(),
            }),
        }
    }
}

/// The step of the chain: the ticket goes into the fan's wallet.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_ticket", version = 1)]
pub(crate) struct RecordTicket {
    pub(crate) fan: String,
    pub(crate) seat: String,
}

/// Records the ticket. A task delivered again runs its command under the same id: a duplicate, which is done.
#[task_handler]
pub(crate) async fn record_ticket(task: RecordTicket, command: TaskCommand) -> TaskResult {
    command.execute::<Wallet>(&task.fan, Record { seat: task.seat }).await.into()
}

/// The e-mail of a ticket to a fan.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "mail_ticket", version = 1)]
pub(crate) struct MailTicket {
    pub(crate) to: String,
    pub(crate) seat: String,
}

pub(crate) trait MailService: Send + Sync {
    fn send(&self, to: &str, seat: &str);
}

/// The handlers' dependency: the mail service, by this type.
pub(crate) type Mailer = dyn MailService;

#[derive(Default)]
pub(crate) struct Outbox(pub(crate) Mutex<Vec<String>>);

impl MailService for Outbox {
    fn send(&self, to: &str, seat: &str) {
        self.0.lock().unwrap().push(format!("{to}:{seat}"));
    }
}

#[task_handler]
pub(crate) async fn mail_ticket(task: MailTicket, mail: &Mailer) -> TaskResult {
    mail.send(&task.to, &task.seat);
    TaskResult::done()
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Hall {
    pub(crate) seats: BTreeMap<String, String>,
}

impl View<Show> for Hall {
    const NAME: &'static str = "halls";

    fn apply(&mut self, event: &EventEnvelope<Show>) {
        let ShowEvent::SeatBooked(booked) = &event.payload;
        self.seats.insert(booked.seat.clone(), booked.fan.clone());
    }
}

/// The budget of both policies without `ATTEMPTS`.
const ATTEMPTS: NonZeroU16 = NonZeroU16::new(3).unwrap();

/// The box office: the shows and their halls.
pub(crate) fn box_office(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("box_office").aggregate::<Show>(()).view::<Hall, Show>())
}

/// The wallets: the step (a second between attempts) and the e-mail (backing off from a second to eight), both with
/// the budget of `ATTEMPTS`, and a mail service of their own.
pub(crate) fn wallets(setup: &Setup) -> Result<Module, SetupError> {
    let attempts = setup.env("ATTEMPTS", ATTEMPTS)?;
    let step = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), attempts);
    let mail = TaskPolicy::new(RetryPause::backoff(Duration::from_secs(1), Duration::from_secs(8)), attempts);
    let mailer: Arc<Mailer> = Arc::new(Outbox::default());
    Ok(Module::new("wallets")
        .aggregate::<Wallet>(())
        .provide(mailer)
        .task(record_ticket, step)
        .task(mail_ticket, mail))
}

/// H2, H3: a repeated command id changes nothing the read side holds. Books A1 as command `booking_id` and lets the halls
/// catch up; repeats the command, with another seat, through both entry points, and lets them catch up again: every
/// repeat is a duplicate of the booking's event, and the document of the hall, the position of the checkpoint and the count of
/// the events it delivered are as before. With `operation-utils` the verification of the halls finds no difference.
pub(crate) async fn repeat_a_booking_and_find_the_halls_unchanged(cqrsx: &cqrsx_framework::Cqrsx) {
    let booking_id = Uuid::now_v7();
    let book = |seat: &str| BookSeat {
        seat: seat.into(),
        fan: "fox".into(),
        booking_id,
    };
    cqrsx
        .execute::<Show>(&"s-dup".into(), booking_id.into(), book("A1"))
        .await
        .unwrap();
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx.view::<Hall>().get(&"s-dup").await.unwrap().unwrap();
    let checkpoints = |rows: Vec<cqrsx_core::projection::checkpoint::CheckpointStatus>| {
        rows.into_iter()
            .map(|row| (row.projection, row.position, row.delivered))
            .collect::<Vec<_>>()
    };
    let before = checkpoints(cqrsx.views().status().await.unwrap());
    assert_eq!(before.len(), 1);
    assert_eq!(hall.last_sequence, 1);

    for seat in ["A2", "A3"] {
        assert_eq!(
            cqrsx
                .execute::<Show>(&"s-dup".into(), booking_id.into(), book(seat))
                .await
                .unwrap_err(),
            CommandError::Duplicate { sequence: 1 }
        );
        assert_eq!(
            cqrsx
                .with_metadata([("trace_id", "t-1")])
                .execute::<Show>(&"s-dup".into(), booking_id.into(), book(seat))
                .await
                .unwrap_err(),
            CommandError::Duplicate { sequence: 1 }
        );
    }
    cqrsx.catch_up().await.unwrap();
    assert_eq!(
        cqrsx.view::<Hall>().get(&"s-dup").await.unwrap().unwrap(),
        hall,
        "the document of the hall"
    );
    assert_eq!(checkpoints(cqrsx.views().status().await.unwrap()), before, "the checkpoint");
    assert_eq!(cqrsx.views().lag("halls").await.unwrap(), 0);
    #[cfg(feature = "operation-utils")]
    assert_eq!(cqrsx.views().verify("halls").await.unwrap().differences, []);
}

/// H2, H3 for a repeat older than the snapshot. Books S1 as command `booking_id`, then as many other seats as the
/// framework's snapshot interval, each a command of its own, so that the snapshot of the show passes the booking's
/// event and the load of a repeat does not read it; lets the halls catch up. Repeats the booking through
/// `Cqrsx::execute` with the same seat, which the rules refuse (its own first run took it), and with a free seat, which is
/// decided, its task planned by the reactions and its write refused. Both are the duplicate of the booking's event; the
/// document of the hall, the checkpoint, the lag and the outbox (`outbox_tasks` counts its tasks) are as before; with
/// `operation-utils` the verification of the halls finds no difference.
pub(crate) async fn repeat_a_booking_older_than_the_snapshot_and_find_the_halls_and_the_outbox_unchanged(
    cqrsx: &cqrsx_framework::Cqrsx,
    outbox_tasks: impl AsyncFn() -> usize,
) {
    let every: usize = cqrsx.settings().description()["SHOP_SNAPSHOT_EVERY"].parse().unwrap();
    let book = |seat: &str, booking_id: Uuid| BookSeat {
        seat: seat.into(),
        fan: "heron".into(),
        booking_id,
    };
    let show = "s-old".to_owned();
    let booking_id = Uuid::now_v7();
    cqrsx
        .execute::<Show>(&show, booking_id.into(), book("S1", booking_id))
        .await
        .unwrap();
    for seat in 2..=every + 1 {
        let other = Uuid::now_v7();
        cqrsx
            .execute::<Show>(&show, other.into(), book(&format!("S{seat}"), other))
            .await
            .unwrap();
    }
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx.view::<Hall>().get(&show).await.unwrap().unwrap();
    assert_eq!(
        hall.last_sequence,
        every + 1,
        "the snapshot at {every} is past the booking's event"
    );
    let checkpoints = |rows: Vec<cqrsx_core::projection::checkpoint::CheckpointStatus>| {
        rows.into_iter()
            .map(|row| (row.projection, row.position, row.delivered))
            .collect::<Vec<_>>()
    };
    let before = checkpoints(cqrsx.views().status().await.unwrap());
    let tasks = outbox_tasks().await;

    for (seat, why) in [("S1", "refused by the rules"), ("Z9", "decided and refused by the write")] {
        assert_eq!(
            cqrsx
                .execute::<Show>(&show, booking_id.into(), book(seat, booking_id))
                .await
                .unwrap_err(),
            CommandError::Duplicate { sequence: 1 },
            "a repeat {why}"
        );
    }
    cqrsx.catch_up().await.unwrap();
    assert_eq!(
        cqrsx.view::<Hall>().get(&show).await.unwrap().unwrap(),
        hall,
        "the document of the hall"
    );
    assert_eq!(checkpoints(cqrsx.views().status().await.unwrap()), before, "the checkpoint");
    assert_eq!(cqrsx.views().lag("halls").await.unwrap(), 0);
    assert_eq!(outbox_tasks().await, tasks, "no task of the repeat's decision");
    #[cfg(feature = "operation-utils")]
    assert_eq!(cqrsx.views().verify("halls").await.unwrap().differences, []);
}

/// A task a store holds, as plain values: what the walk of a chain reads on every store.
pub(crate) struct TaskRow {
    pub(crate) task_type: String,
    pub(crate) id: Uuid,
    pub(crate) payload: serde_json::Value,
    pub(crate) metadata: serde_json::Value,
}

/// An event a store holds, as plain values.
pub(crate) struct EventRow {
    pub(crate) aggregate_type: String,
    pub(crate) command_id: Uuid,
    pub(crate) correlation_id: Uuid,
}

/// F5: the chain of a booking read back by two ids, from the e-mail of fox to the first command. The e-mail's task names
/// the command that planned it by its `command_id`, which is the id of the step's task; the wallet's event with that
/// `command_id` is the command of the step and names the chain by its `correlation_id`; the event whose `command_id` is
/// the chain is the booking, which starts it. Returns the id of the booking.
pub(crate) fn walk_the_chain_from_the_mail_to_the_booking(tasks: &[TaskRow], events: &[EventRow]) -> Uuid {
    let id_of = |metadata: &serde_json::Value, key: &str| -> Uuid { metadata[key].as_str().unwrap().parse().unwrap() };
    let mails: Vec<_> = tasks
        .iter()
        .filter(|task| task.task_type == "mail_ticket" && task.payload["to"] == "fox")
        .collect();
    let [mail] = &mails[..] else {
        panic!("one e-mail to fox");
    };
    let (step_id, chain) = (id_of(&mail.metadata, COMMAND_ID), id_of(&mail.metadata, CORRELATION_ID));

    let recorded: Vec<_> = events.iter().filter(|event| event.command_id == step_id).collect();
    let [recorded] = &recorded[..] else {
        panic!("one event written by the step's command");
    };
    assert_eq!(recorded.aggregate_type, Wallet::TYPE);
    assert_eq!(recorded.correlation_id, chain, "the step's command continues the chain");

    let step = tasks.iter().find(|task| task.id == step_id).unwrap();
    assert_eq!(
        step.task_type, "record_ticket",
        "the command id of the e-mail is the id of the step's task"
    );
    assert_eq!(
        id_of(&step.metadata, CORRELATION_ID),
        chain,
        "the step's task is in the chain"
    );

    let booking: Vec<_> = events.iter().filter(|event| event.command_id == chain).collect();
    let [booking] = &booking[..] else {
        panic!("one event written by the first command of the chain");
    };
    assert_eq!(booking.aggregate_type, Show::TYPE);
    assert_eq!(
        booking.correlation_id, booking.command_id,
        "the first command starts the chain"
    );
    assert_eq!(
        id_of(&step.metadata, COMMAND_ID),
        booking.command_id,
        "the booking planned the step"
    );
    booking.command_id
}
