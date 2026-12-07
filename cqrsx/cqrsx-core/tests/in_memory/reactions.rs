//! Reactions end to end in memory: a process across two aggregates written as their reactions, with the policy of
//! every task type, the order and the ids of several tasks of one format, a delayed task, metadata of the
//! application kept next to a task's body, and a redelivered step that publishes nothing twice.
use cqrsx_core::{
    command::{
        CommandError, causation::Causation, executor::StoreCommandExecutor, locks::LockLimits, metadata::CommandMetadata,
        retry::AggregateConflictRetryPolicy,
    },
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::Events,
    },
    journal::store::EventSourcedStore,
    memory::event_repository::MemoryEventRepository,
    reactions::{Decided, Reactions, ReactionsPlanner, Then},
    task::{
        DEFAULT_MAX_ATTEMPTS, NewTask, TaskSchedule,
        attempt::TaskAttempt,
        format::TaskFormat,
        policy::{Policies, RetryPause, TaskPolicy},
        task,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::HashMap, num::NonZeroU16, time::Duration};

/// The box office of one show: a seat goes to one fan.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Show {
    seats: HashMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum ShowEvent {
    Booked { seat: String, fan: String },
}

impl Events for ShowEvent {
    fn event_type(&self) -> &'static str {
        "booked"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Clone, Debug)]
struct Book {
    seat: String,
    fan: String,
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("seat taken")]
struct SeatTaken;

impl Aggregate for Show {
    const TYPE: &'static str = "show";
    type Id = String;
    type Command = Book;
    type Event = ShowEvent;
    type Rejection = SeatTaken;
    type Rules = ();

    fn apply(&mut self, ShowEvent::Booked { seat, fan }: ShowEvent) {
        self.seats.insert(seat, fan);
    }
}

impl Decide<Show> for Book {
    fn decide(self, show: &Show, _: &()) -> Result<ShowEvent, SeatTaken> {
        let Book { seat, fan } = self;
        if show.seats.contains_key(&seat) {
            return Err(SeatTaken);
        }
        Ok(ShowEvent::Booked { seat, fan })
    }
}

/// A fan's wallet: every ticket once, so a redelivered step is refused.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Wallet {
    tickets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum WalletEvent {
    Recorded { ticket: String },
}

impl Events for WalletEvent {
    fn event_type(&self) -> &'static str {
        "recorded"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("already recorded")]
struct AlreadyRecorded;

impl Aggregate for Wallet {
    const TYPE: &'static str = "wallet";
    type Id = String;
    type Command = String;
    type Event = WalletEvent;
    type Rejection = AlreadyRecorded;
    type Rules = ();

    fn apply(&mut self, WalletEvent::Recorded { ticket }: WalletEvent) {
        self.tickets.push(ticket);
    }
}

impl Decide<Wallet> for String {
    fn decide(self, wallet: &Wallet, _: &()) -> Result<WalletEvent, AlreadyRecorded> {
        if wallet.tickets.contains(&self) {
            return Err(AlreadyRecorded);
        }
        Ok(WalletEvent::Recorded { ticket: self })
    }
}

/// Step one of the delivery: a booked seat goes into the fan's wallet.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_in_wallet", version = 1)]
struct RecordInWallet {
    fan: String,
    ticket: String,
}

/// Step two: the ticket is mailed.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "mail_ticket", version = 1)]
struct MailTicket {
    to: String,
    ticket: String,
}

/// An hour later the fan is reminded; no policy names it.
#[derive(Debug, Serialize, Deserialize)]
#[task(name = "remind", version = 1)]
struct Remind {
    ticket: String,
}

/// The box office's part of the delivery: the booked seat goes into the fan's wallet.
impl Reactions for Show {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            ShowEvent::Booked { seat, fan } => then.task(RecordInWallet {
                fan: fan.clone(),
                ticket: format!("{}/{seat}", decided.aggregate_id),
            }),
        }
    }
}

/// The wallet's part: the ticket is mailed to the fan and, as a copy (so says the task's metadata), to the box office,
/// and the fan reminded an hour later.
impl Reactions for Wallet {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            WalletEvent::Recorded { ticket } => {
                then.task(MailTicket {
                    to: decided.aggregate_id.clone(),
                    ticket: ticket.clone(),
                });
                then.with_metadata([("copy_of", decided.aggregate_id.as_str())])
                    .task(MailTicket {
                        to: "box-office".into(),
                        ticket: ticket.clone(),
                    });
                then.task_after(Duration::from_secs(3600), Remind { ticket: ticket.clone() });
            }
        }
    }
}

/// Steps wait a second and get six attempts, mails back off and get three; reminders are not registered and keep the
/// framework's defaults.
fn policies() -> Policies {
    let step = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), NonZeroU16::new(6).unwrap());
    let mail = TaskPolicy::new(
        RetryPause::backoff(Duration::from_secs(1), Duration::from_secs(8)),
        NonZeroU16::new(3).unwrap(),
    );
    Policies::builder()
        .task::<RecordInWallet>(step)
        .task::<MailTicket>(mail)
        .build()
        .unwrap()
}

/// What the task runtime would hand the wallet step: a claim of `task`.
fn claim(task: &NewTask, number: i32) -> TaskAttempt {
    TaskAttempt::try_new(
        task.id(),
        task.format().clone(),
        task.payload().clone(),
        task.metadata().clone(),
        number,
    )
    .unwrap()
}

/// The wallet step: the task's payload becomes the wallet's command, which has the id of the task and continues its
/// chain; its causation and the tasks the wallet's reactions planned.
async fn record_in_wallet(
    wallets: &StoreCommandExecutor<Wallet, EventSourcedStore<MemoryEventRepository, Wallet>>,
    attempt: &TaskAttempt,
) -> Result<(Causation, Vec<NewTask>), CommandError<AlreadyRecorded>> {
    let step: RecordInWallet = serde_json::from_value(attempt.payload().clone()).unwrap();
    let (command_id, metadata) = (CommandId::from(attempt.task_id()), CommandMetadata::from_task(attempt));
    let causation = Causation {
        command_id,
        correlation_id: metadata.correlation_id().unwrap(),
    };
    let report = wallets
        .execute_with_metadata(&step.fan, command_id, step.ticket, metadata)
        .await?;
    Ok((causation, report.tasks))
}

#[tokio::test]
async fn reactions_plan_across_two_aggregates_with_the_policy_of_each_task_type() {
    let journal = MemoryEventRepository::default();
    let shows = StoreCommandExecutor::<Show, _>::new(
        EventSourcedStore::new(journal.clone()),
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    )
    .with_task_planner(ReactionsPlanner::<Show>::new(policies()));
    let wallets = StoreCommandExecutor::<Wallet, _>::new(
        EventSourcedStore::new(journal.clone()),
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    )
    .with_task_planner(ReactionsPlanner::<Wallet>::new(policies()));

    let command_id = CommandId::generate();
    let root = Causation {
        command_id,
        correlation_id: command_id,
    };
    let book = Book {
        seat: "A1".into(),
        fan: "fox".into(),
    };
    let booking = shows.execute(&"gig-1".into(), command_id, book).await.unwrap();
    let [step] = &booking.tasks[..] else {
        panic!("one step per booking: {:?}", booking.tasks);
    };
    assert_eq!(step.id(), root.task_id(Show::TYPE, "gig-1", step.format(), 0));
    assert_eq!(step.payload(), &json!({ "fan": "fox", "ticket": "gig-1/A1" }));
    assert_eq!((step.max_attempts().get(), step.schedule()), (6, &TaskSchedule::now()));

    let delivery = claim(step, 1);
    let (chain, follow_ups) = record_in_wallet(&wallets, &delivery).await.unwrap();
    let mail = TaskFormat::of::<MailTicket>();
    let remind = TaskFormat::of::<Remind>();
    assert_eq!(
        follow_ups.iter().map(NewTask::id).collect::<Vec<_>>(),
        [
            chain.task_id(Wallet::TYPE, "fox", &mail, 0),
            chain.task_id(Wallet::TYPE, "fox", &mail, 1),
            chain.task_id(Wallet::TYPE, "fox", &remind, 0),
        ],
        "the tasks in the order of the reaction's calls, numbered per format"
    );
    assert_eq!(
        follow_ups
            .iter()
            .map(|task| (task.payload().clone(), task.metadata()["copy_of"].clone()))
            .collect::<Vec<_>>(),
        [
            (json!({ "to": "fox", "ticket": "gig-1/A1" }), json!(null)),
            (json!({ "to": "box-office", "ticket": "gig-1/A1" }), json!("fox")),
            (json!({ "ticket": "gig-1/A1" }), json!(null)),
        ],
        "the metadata of the application stays out of the body, next to the causation"
    );
    assert_eq!(
        follow_ups
            .iter()
            .map(|task| (task.max_attempts().get(), task.schedule().clone()))
            .collect::<Vec<_>>(),
        [
            (3, TaskSchedule::now()),
            (3, TaskSchedule::now()),
            (
                DEFAULT_MAX_ATTEMPTS.get(),
                TaskSchedule::after(Duration::from_secs(3600)).unwrap()
            )
        ],
        "the budget of each type's policy; a type without one keeps the framework's"
    );
    for task in &follow_ups {
        assert_eq!(
            task.metadata()["correlation_id"],
            json!(root.correlation_id),
            "the chain keeps its correlation"
        );
        assert_eq!(
            task.metadata()["command_id"],
            json!(step.id()),
            "planned by the command of the step"
        );
    }

    // The runtime delivers the step again (a lease expired): the command has the id of the step, so it is a duplicate
    // and nothing more is published.
    assert_eq!(
        record_in_wallet(&wallets, &claim(step, 2)).await.map(|(_, tasks)| tasks),
        Err(CommandError::Duplicate { sequence: 1 })
    );
    assert_eq!((journal.outbox::<Show>().len(), journal.outbox::<Wallet>().len()), (1, 3));
}
