//! The command of a task end to end in memory: it has the id of its task, so a task delivered again applies its command
//! once and answers done; another task with the same content is another command; the chain of ids reads from the
//! command id and the correlation id; a rejected command writes nothing, so the next delivery decides again.
use cqrsx_core::{
    command::{
        causation::Causation,
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::Events,
        rejection::Rejection,
    },
    journal::{repository::EventRepository, serialized_event::SerializedEvent, store::EventSourcedStore},
    memory::event_repository::MemoryEventRepository,
    task::{NewTask, attempt::TaskAttempt, format::TaskFormat, task},
    worker::{
        TaskResult, adapter::boxed::BoxedTaskAdapter, context::TaskCommand, dispatcher::TaskDispatcher, handlers::TaskHandlers,
        task_handler,
    },
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

/// The box office of a show: books seats and plans, for every booking, one task to a wallet and one to a mailbox.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Show;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Booked {
    seat: String,
    fan: String,
}

impl Events for Booked {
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

impl Decide<Show> for Book {
    fn decide(self, _: &Show, _: &()) -> Result<Booked, Closed> {
        Ok(Booked {
            seat: self.seat,
            fan: self.fan,
        })
    }
}

impl Aggregate for Show {
    const TYPE: &'static str = "show";
    type Id = String;
    type Command = Book;
    type Event = Booked;
    type Rejection = Closed;
    type Rules = ();

    fn apply(&mut self, _: Booked) {}
}

/// A fan's wallet. It has no rule against a repeat: a command applied twice would write two events, so only the
/// command id keeps a task delivered twice from doing it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Wallet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Recorded {
    ticket: String,
}

impl Events for Recorded {
    fn event_type(&self) -> &'static str {
        "recorded"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Clone, Debug)]
struct Record(String);

impl Decide<Wallet> for Record {
    fn decide(self, _: &Wallet, _: &()) -> Result<Recorded, Closed> {
        Ok(Recorded { ticket: self.0 })
    }
}

impl Aggregate for Wallet {
    const TYPE: &'static str = "wallet";
    type Id = String;
    type Command = Record;
    type Event = Recorded;
    type Rejection = Closed;
    type Rules = ();

    fn apply(&mut self, _: Recorded) {}
}

/// A fan's mailbox: delivers a ticket only while it is open.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Mailbox {
    open: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum MailboxEvent {
    Opened,
    Delivered { ticket: String },
}

impl Events for MailboxEvent {
    fn event_type(&self) -> &'static str {
        match self {
            Self::Opened => "opened",
            Self::Delivered { .. } => "delivered",
        }
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Clone, Debug)]
enum MailboxCommand {
    Open,
    Deliver(String),
}

#[derive(Debug, thiserror::Error, Rejection)]
enum Closed {
    #[error("the mailbox is closed")]
    MailboxClosed,
}

impl Decide<Mailbox> for MailboxCommand {
    fn decide(self, mailbox: &Mailbox, _: &()) -> Result<MailboxEvent, Closed> {
        match self {
            Self::Open => Ok(MailboxEvent::Opened),
            Self::Deliver(ticket) if mailbox.open => Ok(MailboxEvent::Delivered { ticket }),
            Self::Deliver(_) => Err(Closed::MailboxClosed),
        }
    }
}

impl Aggregate for Mailbox {
    const TYPE: &'static str = "mailbox";
    type Id = String;
    type Command = MailboxCommand;
    type Event = MailboxEvent;
    type Rejection = Closed;
    type Rules = ();

    fn apply(&mut self, event: MailboxEvent) {
        self.open |= event == MailboxEvent::Opened;
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_in_wallet", version = 1)]
struct RecordInWallet {
    fan: String,
    ticket: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "notify", version = 1)]
struct Notify {
    fan: String,
    ticket: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "mail_ticket", version = 1)]
struct MailTicket {
    ticket: String,
}

/// After a booking: the ticket goes into the wallet and the mailbox of the fan.
struct AfterBooking;

impl TaskPlanner<Show> for AfterBooking {
    fn plan(&self, decision: &Decision<'_, Show>) -> Result<Vec<NewTask>, TaskPlanError> {
        let Booked { seat, fan } = decision.event;
        let ticket = format!("{}/{seat}", decision.aggregate_id);
        Ok(vec![
            NewTask::try_new(RecordInWallet {
                fan: fan.clone(),
                ticket: ticket.clone(),
            })?,
            NewTask::try_new(Notify {
                fan: fan.clone(),
                ticket,
            })?,
        ])
    }
}

/// After a recorded ticket: it is mailed.
struct AfterRecording;

impl TaskPlanner<Wallet> for AfterRecording {
    fn plan(&self, decision: &Decision<'_, Wallet>) -> Result<Vec<NewTask>, TaskPlanError> {
        Ok(vec![NewTask::try_new(MailTicket {
            ticket: decision.event.ticket.clone(),
        })?])
    }
}

/// The one command of the task: the ticket goes into the wallet.
#[task_handler]
async fn record_in_wallet(task: RecordInWallet, command: TaskCommand) -> TaskResult {
    command.execute::<Wallet>(&task.fan, Record(task.ticket)).await.into()
}

/// The one command of the task: the ticket goes into the mailbox, which refuses it while closed.
#[task_handler]
async fn notify_fan(task: Notify, command: TaskCommand) -> TaskResult {
    command
        .execute::<Mailbox>(&task.fan, MailboxCommand::Deliver(task.ticket))
        .await
        .into()
}

type Executor<A> = StoreCommandExecutor<A, EventSourcedStore<MemoryEventRepository, A>>;

/// The box office, the wallets and the mailboxes over one journal, and the dispatcher of the two handlers.
struct Stand {
    journal: MemoryEventRepository,
    shows: Executor<Show>,
    mailboxes: Arc<Executor<Mailbox>>,
    dispatcher: TaskDispatcher<BoxedTaskAdapter>,
}

fn executor<A: Aggregate<Rules = ()> + 'static>(journal: &MemoryEventRepository) -> Executor<A> {
    StoreCommandExecutor::new(
        EventSourcedStore::new(journal.clone()),
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    )
}

fn stand() -> Stand {
    let journal = MemoryEventRepository::default();
    let wallets = Arc::new(executor::<Wallet>(&journal).with_task_planner(AfterRecording));
    let mailboxes = Arc::new(executor::<Mailbox>(&journal));
    let dispatcher = TaskHandlers::new()
        .handler(record_in_wallet)
        .handler(notify_fan)
        .executor::<Wallet, _>(wallets)
        .executor::<Mailbox, _>(mailboxes.clone())
        .build()
        .unwrap();
    Stand {
        shows: executor::<Show>(&journal).with_task_planner(AfterBooking),
        journal,
        mailboxes,
        dispatcher,
    }
}

impl Stand {
    /// Books the seat `A1` for the fan `fox` with the command `command_id`; the tasks of the booking in the order of
    /// the plan: the wallet's, the mailbox's.
    async fn book(&self, command_id: CommandId) -> Vec<NewTask> {
        let book = Book {
            seat: "A1".into(),
            fan: "fox".into(),
        };
        let report = self.shows.execute(&"gig-1".into(), command_id, book).await.unwrap();
        assert_eq!(report.tasks.len(), 2);
        report.tasks
    }

    async fn open_mailbox(&self) {
        self.mailboxes
            .execute(&"fox".into(), CommandId::generate(), MailboxCommand::Open)
            .await
            .unwrap();
    }

    /// The runtime's delivery of `task`, the `number`-th attempt, answered by its handler.
    async fn deliver(&self, task: &NewTask, number: i32) -> TaskResult {
        self.dispatcher
            .dispatch(Arc::new(claim(task, number)), Duration::ZERO)
            .await
            .expect("the task reads as a task of its handler")
    }

    /// The events of `A` `id` in the journal, after the checks every scenario ends with: the numbers run 1..N without
    /// a gap and no command id is there twice.
    async fn events<A: Aggregate>(&self, id: &str) -> Vec<SerializedEvent> {
        let events = self.journal.events::<A>(id).await.unwrap();
        let numbers: Vec<usize> = events.iter().map(|event| event.sequence).collect();
        assert_eq!(numbers, (1..=events.len()).collect::<Vec<_>>(), "the numbers of {}", A::TYPE);
        let mut ids: Vec<_> = events.iter().map(|event| event.command_id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), events.len(), "one event per command id on {}", A::TYPE);
        events
    }
}

/// `task` as the runtime claims it, for the `number`-th time.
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

#[tokio::test]
async fn a_task_delivered_twice_applies_its_command_once_and_answers_done_both_times() {
    let stand = stand();
    let [record, _] = &stand.book(CommandId::generate()).await[..] else {
        panic!("two tasks per booking");
    };
    assert_eq!(stand.deliver(record, 1).await, TaskResult::Done);
    assert_eq!(stand.deliver(record, 2).await, TaskResult::Done);
    let events = stand.events::<Wallet>("fox").await;
    assert_eq!(
        events.iter().map(|event| event.command_id).collect::<Vec<_>>(),
        [CommandId::from(record.id())],
        "one event, written by the command of the task"
    );
    assert_eq!(
        stand.journal.outbox::<Wallet>().len(),
        1,
        "the task of the wallet's event is published once"
    );
    assert_eq!(stand.events::<Show>("gig-1").await.len(), 1);
}

#[tokio::test]
async fn one_event_plans_two_tasks_for_two_aggregates_and_each_delivered_twice_leaves_one_event_on_each() {
    let stand = stand();
    stand.open_mailbox().await;
    let tasks = stand.book(CommandId::generate()).await;
    for task in &tasks {
        assert_eq!(stand.deliver(task, 1).await, TaskResult::Done);
        assert_eq!(stand.deliver(task, 2).await, TaskResult::Done);
    }
    assert_eq!(stand.events::<Wallet>("fox").await.len(), 1);
    let mailbox = stand.events::<Mailbox>("fox").await;
    assert_eq!(
        mailbox.iter().map(|event| event.event_type.as_str()).collect::<Vec<_>>(),
        ["opened", "delivered"]
    );
    assert_eq!(mailbox[1].command_id, CommandId::from(tasks[1].id()));
}

#[tokio::test]
async fn another_task_with_the_same_content_is_another_command_and_is_applied() {
    let stand = stand();
    let [record, _] = &stand.book(CommandId::generate()).await[..] else {
        panic!("two tasks per booking");
    };
    assert_eq!(stand.deliver(record, 1).await, TaskResult::Done);
    let twin = TaskAttempt::try_new(
        Uuid::now_v7(),
        record.format().clone(),
        record.payload().clone(),
        record.metadata().clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        stand.dispatcher.dispatch(Arc::new(twin.clone()), Duration::ZERO).await,
        Ok(TaskResult::Done)
    );
    let events = stand.events::<Wallet>("fox").await;
    assert_eq!(
        events.iter().map(|event| event.command_id).collect::<Vec<_>>(),
        [CommandId::from(record.id()), CommandId::from(twin.task_id())]
    );
}

#[tokio::test]
async fn the_event_of_a_task_command_names_the_task_and_the_chain_and_its_tasks_name_the_task_as_their_command() {
    let stand = stand();
    let root = CommandId::generate();
    let [record, _] = &stand.book(root).await[..] else {
        panic!("two tasks per booking");
    };
    assert_eq!(record.metadata()["command_id"], root.to_string());
    assert_eq!(record.metadata()["correlation_id"], root.to_string());
    assert_eq!(stand.deliver(record, 1).await, TaskResult::Done);

    let [event] = &stand.events::<Wallet>("fox").await[..] else {
        panic!("one event");
    };
    assert_eq!((event.command_id, event.correlation_id), (CommandId::from(record.id()), root));
    let [mail] = &stand.journal.outbox::<Wallet>()[..] else {
        panic!("one task");
    };
    let mail = &mail.task;
    assert_eq!(
        mail.metadata(),
        &serde_json::json!({ "command_id": record.id(), "correlation_id": root })
    );
    let causation = Causation {
        command_id: CommandId::from(record.id()),
        correlation_id: root,
    };
    assert_eq!(
        mail.id(),
        causation.task_id(Wallet::TYPE, "fox", &TaskFormat::of::<MailTicket>(), 0)
    );
}

#[tokio::test]
async fn a_rejected_command_of_a_task_writes_nothing_and_the_next_delivery_decides_again() {
    let stand = stand();
    let [_, notify] = &stand.book(CommandId::generate()).await[..] else {
        panic!("two tasks per booking");
    };
    assert_eq!(stand.deliver(notify, 1).await, TaskResult::fail("mailbox_closed"));
    assert!(stand.events::<Mailbox>("fox").await.is_empty(), "a rejection writes nothing");

    stand.open_mailbox().await;
    assert_eq!(stand.deliver(notify, 2).await, TaskResult::Done);
    let mailbox = stand.events::<Mailbox>("fox").await;
    assert_eq!(mailbox.len(), 2, "opened, then delivered");
    assert_eq!(mailbox[1].command_id, CommandId::from(notify.id()));
    assert_eq!(stand.deliver(notify, 3).await, TaskResult::Done);
    assert_eq!(stand.events::<Mailbox>("fox").await.len(), 2, "and once");
}
