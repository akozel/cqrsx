//! The command of a task over the journal in memory and in PostgreSQL: it has the id of its task, so a task delivered
//! again applies its command once and answers done, another task with the same content is another command, and the
//! same scenario leaves the same journal on every store. The wallet has no rule against a repeat, so only the command id
//! keeps a task delivered twice from writing two events.
use super::*;
use cqrsx::{
    command::{
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    domain::rejection::Rejection,
    memory::event_repository::MemoryEventRepository,
    task::attempt::TaskAttempt,
    worker::{adapter::boxed::BoxedTaskAdapter, context::TaskCommand, handlers::TaskHandlers, task_handler},
};

/// A fan's wallet: records tickets, any ticket any number of times.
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
    fn event_version(&self) -> &'static str {
        "1"
    }
}

#[derive(Clone, Debug)]
struct Record(String);

#[derive(Debug, thiserror::Error, Rejection)]
enum EmptyTicket {
    #[error("the ticket is empty")]
    Empty,
}

impl Decide<Wallet> for Record {
    fn decide(self, _: &Wallet, _: &()) -> Result<Recorded, EmptyTicket> {
        if self.0.is_empty() {
            return Err(EmptyTicket::Empty);
        }
        Ok(Recorded { ticket: self.0 })
    }
}

impl Aggregate for Wallet {
    const TYPE: &'static str = "task_command_wallet";
    type Id = String;
    type Command = Record;
    type Event = Recorded;
    type Rejection = EmptyTicket;
    type Rules = ();

    fn apply(&mut self, _: Recorded) {}
}

#[derive(Debug, Serialize, Deserialize, Task)]
#[task(name = "record_in_wallet", version = 1)]
struct RecordInWallet {
    fan: String,
    ticket: String,
}

#[derive(Debug, Serialize, Deserialize, Task)]
#[task(name = "mail_ticket", version = 1)]
struct MailTicket {
    ticket: String,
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

fn step(fan: &str) -> NewTask {
    NewTask::try_new(RecordInWallet {
        fan: fan.to_owned(),
        ticket: "A1".to_owned(),
    })
    .unwrap()
}

/// `task` as the runtime claims it, for the `number`-th time.
fn claim(task: &NewTask, number: i32) -> Arc<TaskAttempt> {
    Arc::new(
        TaskAttempt::try_new(
            task.id(),
            task.format().clone(),
            task.payload().clone(),
            task.metadata().clone(),
            number,
        )
        .unwrap(),
    )
}

/// What a store holds after the scenario, with the commands named by the tasks that ran them.
#[derive(Debug, PartialEq)]
struct Outcome {
    /// The answer of every delivery, in order.
    answers: Vec<(&'static str, TaskResult)>,
    /// `(aggregate, sequence, task)` of every event, by aggregate in order.
    events: Vec<(String, usize, &'static str)>,
}

/// The wallets over `repository`, the follow-up task of a recorded ticket planned when the store has an outbox.
fn wallets<R: EventRepository + Clone + 'static>(
    repository: &R,
    with_outbox: bool,
) -> StoreCommandExecutor<Wallet, EventSourcedStore<R, Wallet>> {
    let executor = StoreCommandExecutor::new(
        EventSourcedStore::new(repository.clone()),
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    );
    if with_outbox {
        executor.with_task_planner(AfterRecording)
    } else {
        executor
    }
}

fn dispatcher<R: EventRepository + Clone + 'static>(repository: &R, with_outbox: bool) -> TaskDispatcher<BoxedTaskAdapter> {
    TaskHandlers::new()
        .handler(record_in_wallet)
        .executor::<Wallet, _>(Arc::new(wallets(repository, with_outbox)))
        .build()
        .unwrap()
}

/// The events of the wallet `id`, after the invariants every scenario ends with (C1, C2): the numbers run 1..N without a
/// gap and no command id is there twice.
async fn wallet_events(repository: &impl EventRepository, id: &str) -> Vec<SerializedEvent> {
    let events = repository.events::<Wallet>(id).await.unwrap();
    let numbers: Vec<usize> = events.iter().map(|event| event.sequence).collect();
    assert_eq!(numbers, (1..=events.len()).collect::<Vec<_>>(), "the numbers of {id}");
    let commands: HashSet<CommandId> = events.iter().map(|event| event.command_id).collect();
    assert_eq!(commands.len(), events.len(), "one event per command id on {id}");
    events
}

/// F1, F4: the tasks of three fans, each delivered twice, then a twin of the first. `follow_ups` reads the follow-up
/// tasks the store's outbox holds as `(aggregate, sequence)`, none for a store without an outbox.
async fn the_scenario_of_tasks_delivered_again<R: EventRepository + Clone + 'static>(
    repository: &R,
    with_outbox: bool,
    follow_ups: impl AsyncFn() -> Vec<(String, usize)>,
) -> Outcome {
    let dispatcher = dispatcher(repository, with_outbox);
    let mut answers = Vec::new();
    let mut names = HashMap::new();
    let (fox, owl, panda) = (step("fox"), step("owl"), step("panda"));
    for (name, fan, task) in [("fox", "fox", &fox), ("owl", "owl", &owl), ("panda", "panda", &panda)] {
        names.insert(CommandId::from(task.id()), name);
        // F1: the task delivered twice, the second time as the runtime redelivers it after a lost acknowledgement.
        answers.push((name, dispatcher.dispatch(claim(task, 1), Duration::ZERO).await));
        answers.push((name, dispatcher.dispatch(claim(task, 2), Duration::ZERO).await));
        assert_eq!(
            wallet_events(repository, fan).await.len(),
            1,
            "{name}: one event, though delivered twice"
        );
    }
    // F4: another task with the same content is another command.
    let twin = step("fox");
    names.insert(CommandId::from(twin.id()), "twin of fox");
    answers.push(("twin of fox", dispatcher.dispatch(claim(&twin, 1), Duration::ZERO).await));
    answers.push(("twin of fox", dispatcher.dispatch(claim(&twin, 2), Duration::ZERO).await));

    let mut events = Vec::new();
    for id in ["fox", "owl", "panda"] {
        for event in wallet_events(repository, id).await {
            events.push((event.aggregate_id, event.sequence, names[&event.command_id]));
        }
    }
    let mut follow_ups = follow_ups().await;
    follow_ups.sort();
    let planned: Vec<(String, usize)> = events.iter().map(|(id, sequence, _)| (id.clone(), *sequence)).collect();
    if with_outbox {
        assert_eq!(
            follow_ups, planned,
            "one follow-up task per event, though its task came twice"
        );
    } else {
        assert!(follow_ups.is_empty());
    }
    Outcome { answers, events }
}

#[tokio::test]
async fn a_task_delivered_twice_applies_its_command_once_and_answers_done_in_memory_and_in_both_postgres_repositories() {
    let memory = MemoryEventRepository::default();
    let in_memory = the_scenario_of_tasks_delivered_again(&memory, true, async || {
        memory
            .outbox::<Wallet>()
            .into_iter()
            .map(|entry| (entry.aggregate_id, entry.aggregate_sequence))
            .collect()
    })
    .await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    let in_postgres =
        the_scenario_of_tasks_delivered_again(&PostgresEventRepository::new(plain.pool.clone()), false, async || Vec::new())
            .await;
    let in_postgres_with_outbox = the_scenario_of_tasks_delivered_again(
        &PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone()),
        true,
        async || {
            let rows: Vec<(String, i64)> =
                sqlx::query_as("SELECT aggregate_id, aggregate_sequence FROM transactional_outbox WHERE aggregate_type = $1")
                    .bind(Wallet::TYPE)
                    .fetch_all(&with_outbox.pool)
                    .await
                    .unwrap();
            rows.into_iter()
                .map(|(id, sequence)| (id, usize::try_from(sequence).unwrap()))
                .collect()
        },
    )
    .await;

    let done = |names: &[&'static str]| -> Vec<(&'static str, TaskResult)> {
        names.iter().map(|name| (*name, TaskResult::Done)).collect()
    };
    let expected = Outcome {
        answers: done(&["fox", "fox", "owl", "owl", "panda", "panda", "twin of fox", "twin of fox"]),
        events: vec![
            ("fox".to_owned(), 1, "fox"),
            ("fox".to_owned(), 2, "twin of fox"),
            ("owl".to_owned(), 1, "owl"),
            ("panda".to_owned(), 1, "panda"),
        ],
    };
    assert_eq!(in_memory, expected);
    assert_eq!(in_postgres, expected);
    assert_eq!(in_postgres_with_outbox, expected);
    plain.close().await;
    with_outbox.close().await;
}
