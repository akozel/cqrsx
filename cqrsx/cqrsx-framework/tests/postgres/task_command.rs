//! The command of a task over the journal in memory and in PostgreSQL: it has the id of its task, so a task delivered
//! again applies its command once and answers done, another task with the same content is another command, and the
//! same scenario leaves the same journal on every store. The wallet has no rule against a repeat, so only the command id
//! keeps a task delivered twice from writing two events.
use super::support::held::{Counted, Held, Pause, finished};
use super::support::lost_acknowledgements::LostAcknowledgements;
use super::*;
use cqrsx_core::{
    command::{
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    domain::rejection::Rejection,
    memory::event_repository::MemoryEventRepository,
    task::{attempt::TaskAttempt, task},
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
    fn event_version(&self) -> i32 {
        1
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

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "record_in_wallet", version = 1)]
struct RecordInWallet {
    fan: String,
    ticket: String,
}

#[derive(Debug, Serialize, Deserialize)]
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
    answers: Vec<(&'static str, Result<TaskResult, UnreadableTask>)>,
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

    let done = |names: &[&'static str]| -> Vec<(&'static str, Result<TaskResult, UnreadableTask>)> {
        names.iter().map(|name| (*name, Ok(TaskResult::Done))).collect()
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

/// A task delivered again while its first delivery still runs on another node (its lease ran out): both run the command
/// under the id of the task at once. The first delivery stands before its write while the second applies the command;
/// the write of the first is refused, its lookup finds the task's command and it is done too, without a retry. The
/// wallet holds one event, the outbox one follow-up task. `follow_ups` reads them as in the scenario above.
async fn deliveries_on_two_nodes_at_once<R: EventRepository + Clone + 'static>(
    repository: &R,
    with_outbox: bool,
    follow_ups: impl AsyncFn() -> Vec<(String, usize)>,
) {
    let task = step("fox");
    let pause = Pause::Commit(1);
    let held = Held::<R, Wallet>::new(repository, 10, 3, (), &[pause]);
    let first_node = Arc::new(
        TaskHandlers::new()
            .handler(record_in_wallet)
            .executor::<Wallet, _>(held.executor())
            .build()
            .unwrap(),
    );
    let second_node = dispatcher(repository, with_outbox);
    let first = tokio::spawn({
        let attempt = claim(&task, 1);
        async move { first_node.dispatch(attempt, Duration::ZERO).await }
    });
    held.reached(pause).await;
    assert_eq!(
        second_node.dispatch(claim(&task, 2), Duration::ZERO).await,
        Ok(TaskResult::Done)
    );
    held.release(pause);
    assert_eq!(
        finished(first).await,
        Ok(TaskResult::Done),
        "the delivery that lost the race is done"
    );
    assert_eq!(
        held.calls(),
        Counted {
            loads: 1,
            lookups: 1,
            commits: 1
        },
        "one attempt: the refused write and its lookup"
    );
    let events = wallet_events(repository, "fox").await;
    let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
    assert_eq!(commands, [CommandId::from(task.id())]);
    let expected: Vec<(String, usize)> = if with_outbox {
        vec![("fox".to_owned(), 1)]
    } else {
        Vec::new()
    };
    assert_eq!(follow_ups().await, expected, "the follow-up task of the one event");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_delivered_on_two_nodes_at_once_applies_its_command_once_and_both_deliveries_are_done_in_every_journal() {
    let memory = MemoryEventRepository::default();
    deliveries_on_two_nodes_at_once(&memory, true, async || {
        memory
            .outbox::<Wallet>()
            .into_iter()
            .map(|entry| (entry.aggregate_id, entry.aggregate_sequence))
            .collect()
    })
    .await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    deliveries_on_two_nodes_at_once(&PostgresEventRepository::new(plain.pool.clone()), false, async || Vec::new()).await;
    deliveries_on_two_nodes_at_once(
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
    plain.close().await;
    with_outbox.close().await;
}

/// A fan's album: a ticket goes in once, a ticket the album holds is refused.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Album {
    tickets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Pasted {
    ticket: String,
}

impl Events for Pasted {
    fn event_type(&self) -> &'static str {
        "pasted"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Clone, Debug)]
struct Paste(String);

#[derive(Debug, thiserror::Error, Rejection)]
enum InTheAlbum {
    #[error("the ticket is in the album")]
    Already,
}

impl Decide<Album> for Paste {
    fn decide(self, album: &Album, _: &()) -> Result<Pasted, InTheAlbum> {
        if album.tickets.contains(&self.0) {
            return Err(InTheAlbum::Already);
        }
        Ok(Pasted { ticket: self.0 })
    }
}

impl Aggregate for Album {
    const TYPE: &'static str = "task_command_album";
    type Id = String;
    type Command = Paste;
    type Event = Pasted;
    type Rejection = InTheAlbum;
    type Rules = ();

    fn apply(&mut self, event: Pasted) {
        self.tickets.push(event.ticket);
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "paste_in_album", version = 1)]
struct PasteInAlbum {
    fan: String,
    ticket: String,
}

/// After a pasted ticket: it is mailed.
struct AfterPasting;

impl TaskPlanner<Album> for AfterPasting {
    fn plan(&self, decision: &Decision<'_, Album>) -> Result<Vec<NewTask>, TaskPlanError> {
        Ok(vec![NewTask::try_new(MailTicket {
            ticket: decision.event.ticket.clone(),
        })?])
    }
}

/// The one command of the task: the ticket goes into the album, which has no rule against a delivery made again.
#[task_handler]
async fn paste_in_album(task: PasteInAlbum, command: TaskCommand) -> TaskResult {
    command.execute::<Album>(&task.fan, Paste(task.ticket)).await.into()
}

/// The handlers of the wallets and the albums over `repository`, snapshots every second event, the follow-up task of
/// every event planned when the store has an outbox.
fn snapshotting_dispatcher<R: EventRepository + Clone + 'static>(
    repository: &R,
    with_outbox: bool,
) -> TaskDispatcher<BoxedTaskAdapter> {
    let every = std::num::NonZeroUsize::new(2).unwrap();
    let retry = AggregateConflictRetryPolicy::default;
    let wallets = StoreCommandExecutor::new(
        EventSourcedStore::<_, Wallet>::new(repository.clone()).with_snapshots(every),
        (),
        retry(),
        LockLimits::default(),
    );
    let albums = StoreCommandExecutor::new(
        EventSourcedStore::<_, Album>::new(repository.clone()).with_snapshots(every),
        (),
        retry(),
        LockLimits::default(),
    );
    let (wallets, albums) = if with_outbox {
        (
            wallets.with_task_planner(AfterRecording),
            albums.with_task_planner(AfterPasting),
        )
    } else {
        (wallets, albums)
    };
    TaskHandlers::new()
        .handler(record_in_wallet)
        .handler(paste_in_album)
        .executor::<Wallet, _>(Arc::new(wallets))
        .executor::<Album, _>(Arc::new(albums))
        .build()
        .unwrap()
}

/// A task delivered again late, after two more tasks of its fan moved the snapshot of the fan's aggregate past the event
/// of its first delivery: the load does not read that event, so the command is decided again. In the wallet it passes
/// the rules and its write (which carries the next snapshot) is refused; in the album the rules refuse it, the ticket
/// being there. Either way the lookup of the task's id makes it the duplicate: both deliveries are done, the aggregate
/// holds one event of the task, and no second follow-up task is published. `follow_ups` reads the follow-up tasks of both
/// aggregate types as `(aggregate, sequence)`.
async fn the_scenario_of_a_late_delivery<R: EventRepository + Clone + 'static>(
    repository: &R,
    with_outbox: bool,
    follow_ups: impl AsyncFn() -> Vec<(String, usize)>,
) {
    let dispatcher = snapshotting_dispatcher(repository, with_outbox);
    let wallet = |ticket: &str| {
        NewTask::try_new(RecordInWallet {
            fan: "late-wallet".to_owned(),
            ticket: ticket.to_owned(),
        })
        .unwrap()
    };
    let album = |ticket: &str| {
        NewTask::try_new(PasteInAlbum {
            fan: "late-album".to_owned(),
            ticket: ticket.to_owned(),
        })
        .unwrap()
    };
    for (id, tasks) in [
        ("late-wallet", [wallet("A1"), wallet("B1"), wallet("C1")]),
        ("late-album", [album("A1"), album("B1"), album("C1")]),
    ] {
        for task in &tasks {
            assert_eq!(
                dispatcher.dispatch(claim(task, 1), Duration::ZERO).await,
                Ok(TaskResult::Done),
                "{id}"
            );
        }
        let events_of = async || -> Vec<CommandId> {
            let events = if id == "late-wallet" {
                wallet_events(repository, id).await
            } else {
                repository.events::<Album>(id).await.unwrap()
            };
            events.iter().map(|event| event.command_id).collect()
        };
        let snapshot = if id == "late-wallet" {
            repository.snapshot::<Wallet>(id).await.unwrap()
        } else {
            repository.snapshot::<Album>(id).await.unwrap()
        };
        assert_eq!(
            snapshot.map(|snapshot| snapshot.last_sequence),
            Some(2),
            "{id}: the snapshot is past the first event"
        );
        let (journal, published) = (events_of().await, follow_ups().await);
        // The first task again, as the runtime redelivers it after a lost acknowledgement.
        assert_eq!(
            dispatcher.dispatch(claim(&tasks[0], 2), Duration::ZERO).await,
            Ok(TaskResult::Done),
            "{id}: the late delivery is done"
        );
        assert_eq!(events_of().await, journal, "{id}: no event of the late delivery");
        assert_eq!(
            journal[0],
            CommandId::from(tasks[0].id()),
            "{id}: the event of the first delivery"
        );
        assert_eq!(follow_ups().await, published, "{id}: no second follow-up task");
    }
    let mut published = follow_ups().await;
    published.sort();
    let expected: Vec<(String, usize)> = if with_outbox {
        ["late-album", "late-wallet"]
            .into_iter()
            .flat_map(|id| (1..=3).map(move |sequence| (id.to_owned(), sequence)))
            .collect()
    } else {
        Vec::new()
    };
    assert_eq!(published, expected, "one follow-up task per event");
}

#[tokio::test]
async fn a_task_delivered_again_after_the_snapshot_passed_its_event_is_done_and_writes_nothing_in_every_journal() {
    let memory = MemoryEventRepository::default();
    the_scenario_of_a_late_delivery(&memory, true, async || {
        let mut tasks: Vec<(String, usize)> = memory
            .outbox::<Wallet>()
            .into_iter()
            .chain(memory.outbox::<Album>())
            .map(|entry| (entry.aggregate_id, entry.aggregate_sequence))
            .collect();
        tasks.sort();
        tasks
    })
    .await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    the_scenario_of_a_late_delivery(&PostgresEventRepository::new(plain.pool.clone()), false, async || Vec::new()).await;
    the_scenario_of_a_late_delivery(
        &PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone()),
        true,
        async || {
            let rows: Vec<(String, i64)> = sqlx::query_as(
                "SELECT aggregate_id, aggregate_sequence FROM transactional_outbox WHERE aggregate_type IN ($1, $2) \
             ORDER BY aggregate_id, aggregate_sequence",
            )
            .bind(Wallet::TYPE)
            .bind(Album::TYPE)
            .fetch_all(&with_outbox.pool)
            .await
            .unwrap();
            rows.into_iter()
                .map(|(id, sequence)| (id, usize::try_from(sequence).unwrap()))
                .collect()
        },
    )
    .await;
    plain.close().await;
    with_outbox.close().await;
}

/// Round 3, item 4 for a task: the first delivery's command reaches PostgreSQL and its acknowledgement is lost, so the
/// handler answers a retry (`unavailable`) though the event and its follow-up task are written; the delivery after it
/// is the duplicate of that event and done, and nothing more is written.
async fn a_delivery_whose_acknowledgement_is_lost<R: EventRepository + Clone + 'static>(
    pool: &PgPool,
    repository: &R,
    with_outbox: bool,
) {
    let fan = if with_outbox { "lost-outbox" } else { "lost-plain" };
    let task = step(fan);
    let lying = dispatcher(
        &LostAcknowledgements {
            inner: repository.clone(),
        },
        with_outbox,
    );
    assert_eq!(
        lying.dispatch(claim(&task, 1), Duration::ZERO).await,
        Ok(TaskResult::retry("unavailable")),
        "{fan}: the outcome of the write is unknown"
    );
    let follow_ups = async || -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM transactional_outbox WHERE aggregate_id = $1")
            .bind(fan)
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let written = (wallet_events(repository, fan).await.len(), follow_ups().await);
    assert_eq!(
        written,
        (1, i64::from(with_outbox)),
        "{fan}: the event and its follow-up task are written"
    );
    assert_eq!(
        dispatcher(repository, with_outbox)
            .dispatch(claim(&task, 2), Duration::ZERO)
            .await,
        Ok(TaskResult::Done),
        "{fan}: the delivery after it"
    );
    assert_eq!(
        (wallet_events(repository, fan).await.len(), follow_ups().await),
        written,
        "{fan}: nothing more"
    );
}

#[tokio::test]
async fn a_task_whose_command_lost_its_acknowledgement_is_done_on_the_next_delivery_in_both_postgres_repositories() {
    let db = Database::new().await;
    a_delivery_whose_acknowledgement_is_lost(&db.pool, &PostgresEventRepository::new(db.pool.clone()), false).await;
    a_delivery_whose_acknowledgement_is_lost(&db.pool, &PostgresEventRepositoryWithOutbox::new(db.pool.clone()), true).await;
    db.close().await;
}
