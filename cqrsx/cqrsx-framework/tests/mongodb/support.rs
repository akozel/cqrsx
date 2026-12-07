//! The fixtures of the MongoDB suite: a ledger with its balance view, processors whose views and checkpoint
//! live in MongoDB, commands over any journal, and the waits for the read side to catch up.
use chrono::{SubsecRound, Utc};
use cqrsx_core::{
    command::{executor::StoreCommandExecutor, locks::LockLimits},
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::{EventEnvelope, Events},
    },
    journal::{repository::EventRepository, store::EventSourcedStore, wakeup::CommitWakeup},
    memory::event_repository::MemoryEventRepository,
    projection::{
        checkpoint::{CheckpointKey, CheckpointStatus, CheckpointStore},
        processor::{
            ProjectionProcessor,
            config::{DeliveryLimits, ProcessorConfig},
            observer::{Applied, Failed, LeaseChange, ProjectionObserver, RebuildPhase, Rebuilt},
        },
    },
    view::{View, projection::ViewProjection, repository::ViewRepository},
};
use cqrsx_framework::mongodb::{checkpoint_store::MongoDbCheckpointStore, view_repository::MongoDbViewRepository};
use mongodb::Database;
use serde::{Deserialize, Serialize};
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Ledger(pub(crate) Vec<i32>);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Delta(pub(crate) i32);

impl Events for Delta {
    fn event_type(&self) -> &'static str {
        "delta"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Debug, thiserror::Error)]
#[error("never")]
pub(crate) struct Never;

impl Aggregate for Ledger {
    const TYPE: &'static str = "ledger";
    type Id = String;
    type Command = i32;
    type Event = Delta;
    type Rejection = Never;
    type Rules = ();

    fn apply(&mut self, event: Delta) {
        self.0.push(event.0);
    }
}

impl Decide<Ledger> for i32 {
    fn decide(self, _: &Ledger, _: &()) -> Result<Delta, Never> {
        Ok(Delta(self))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Balance {
    pub(crate) total: i64,
    pub(crate) history: Vec<(usize, i32)>,
}

impl View<Ledger> for Balance {
    const NAME: &'static str = NAME;
    fn apply(&mut self, event: &EventEnvelope<Ledger>) {
        self.total += i64::from(event.payload.0);
        self.history.push((event.sequence, event.payload.0));
    }
}

/// The projection's name: its collection and its checkpoint.
pub(crate) const NAME: &str = "balances";

pub(crate) fn key() -> CheckpointKey {
    CheckpointKey::new(NAME, Ledger::TYPE)
}

pub(crate) fn views(database: &Database) -> MongoDbViewRepository<Balance, Ledger> {
    MongoDbViewRepository::new(database)
}

/// The history `1..=values` of one ledger, event `n` adding `n`.
pub(crate) fn history(id: &str, values: usize) -> Vec<EventEnvelope<Ledger>> {
    (1..=values)
        .map(|sequence| EventEnvelope {
            aggregate_id: id.to_owned(),
            sequence,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: Delta(sequence as i32),
            metadata: Default::default(),
        })
        .collect()
}

/// What a processor reported, one line per report.
#[derive(Default)]
pub(crate) struct Recording(Mutex<Vec<String>>);

impl Recording {
    fn push(&self, event: String) {
        self.0.lock().unwrap().push(event);
    }

    pub(crate) fn count(&self, prefix: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.starts_with(prefix))
            .count()
    }
}

impl ProjectionObserver for Recording {
    fn applied(&self, report: &Applied<'_>) {
        self.push(format!("applied:{}:{}", report.aggregate_id, report.last_sequence));
    }
    fn failed(&self, report: &Failed<'_>) {
        self.push(format!("failed:{}:{}", report.handler, report.category));
    }
    fn rebuilt(&self, report: &Rebuilt<'_>) {
        self.push(format!("rebuilt:{}:{:?}", report.aggregate_id, report.reason));
    }
    fn rebuild_phase(&self, event: RebuildPhase) {
        self.push(format!("rebuild:{event:?}"));
    }
    fn lease(&self, event: LeaseChange) {
        self.push(format!("lease:{event:?}"));
    }
}

pub(crate) fn config() -> ProcessorConfig {
    ProcessorConfig::builder()
        .poll_interval(Duration::from_millis(50))
        .page_size(100)
        .lease(Duration::from_secs(1))
        .delivery_limits(DeliveryLimits::default())
        .retry(Duration::from_millis(50), Duration::from_millis(200))
        .build()
        .unwrap()
}

/// A running processor of [`NAME`].
pub(crate) struct Node {
    task: JoinHandle<()>,
    shutdown: CancellationToken,
}

impl Node {
    /// Starts a processor of [`NAME`] over `journal` whose views and checkpoint live in `database`.
    pub(crate) fn start<R: EventRepository + 'static>(
        journal: Arc<R>,
        database: &Database,
        owner: &str,
        observer: &Arc<Recording>,
        wakeup: &CommitWakeup,
    ) -> Self {
        let projection = Arc::new(ViewProjection::new(Arc::new(views(database))));
        let processor = ProjectionProcessor::new(
            NAME,
            journal,
            Arc::new(MongoDbCheckpointStore::new(database)),
            projection,
            config(),
        )
        .with_owner(owner)
        .with_observer(observer.clone())
        .with_commit_wakeup(wakeup.clone());
        let shutdown = CancellationToken::new();
        Self {
            task: tokio::spawn(processor.run(shutdown.clone())),
            shutdown,
        }
    }

    pub(crate) async fn stop(self) {
        self.shutdown.cancel();
        self.task.await.unwrap();
    }
}

/// Runs `per_key` commands on every key, the keys at once and the commands of one key in order; command
/// `n` of a key adds `n`.
pub(crate) async fn commit_all<C, F>(keys: &[&str], per_key: i32, commit: C)
where
    C: Fn(String, i32) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + Send,
{
    let mut commands = JoinSet::new();
    for id in keys {
        let (commit, id) = (commit.clone(), (*id).to_owned());
        commands.spawn(async move {
            for value in 1..=per_key {
                commit(id.clone(), value).await;
            }
        });
    }
    while let Some(result) = commands.join_next().await {
        result.unwrap();
    }
}

type LedgerStore = EventSourcedStore<MemoryEventRepository, Ledger>;

/// Commands over an in-memory journal that wake its processors.
pub(crate) fn mem_ledgers(
    journal: &MemoryEventRepository,
    wakeup: &CommitWakeup,
) -> Arc<StoreCommandExecutor<Ledger, LedgerStore>> {
    Arc::new(
        StoreCommandExecutor::new(
            EventSourcedStore::new(journal.clone()),
            (),
            Default::default(),
            LockLimits::default(),
        )
        .with_commit_wakeup(wakeup.clone()),
    )
}

/// The fold of the key's whole history, `None` without a history.
pub(crate) async fn fold<R: EventRepository>(journal: &R, id: &str) -> Option<Balance> {
    let events = journal.events::<Ledger>(id).await.unwrap();
    if events.is_empty() {
        return None;
    }
    let mut balance = Balance::default();
    for event in events {
        balance.apply(&EventEnvelope::try_from(event).unwrap());
    }
    Some(balance)
}

/// Waits until the checkpoint stands at the journal's head and every view equals the fold of its history.
pub(crate) async fn caught_up<R: EventRepository>(journal: &R, database: &Database, keys: &[&str]) -> CheckpointStatus {
    let (checkpoints, views) = (MongoDbCheckpointStore::new(database), views(database));
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = checkpoints.status(Some(NAME)).await.unwrap().pop();
            let head = journal.head::<Ledger>().await.unwrap();
            if let Some(status) = status
                && status.position == head
            {
                let mut same = true;
                for id in keys {
                    same &= views.load(id).await.unwrap().map(|stored| stored.view) == fold(journal, id).await;
                }
                if same {
                    return status;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the processor catches up with the journal")
}

/// Waits until `condition` holds.
pub(crate) async fn until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} never happened"));
}
