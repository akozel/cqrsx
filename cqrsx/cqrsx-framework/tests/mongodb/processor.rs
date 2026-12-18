//! The projection processor with its read side in MongoDB: the views and the checkpoint next to each other,
//! the journal in memory.
use crate::support::{
    Balance, Ledger, NAME, Never, Node, Recording, caught_up, commit_all, config, history, key, mem_ledgers, until, views,
};
use cqrsx_core::{
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::{EventEnvelope, Events, event},
    },
    journal::{repository::EventRepository, serialized_event::SerializedEvent, wakeup::CommitWakeup},
    memory::event_repository::MemoryEventRepository,
    projection::{
        checkpoint::{CheckpointStore, RebuildReply},
        processor::ProjectionProcessor,
    },
    view::{View, projection::ViewProjection, repository::ViewRepository},
};
use cqrsx_fixtures::mongo::Mongo;
use cqrsx_framework::mongodb::{
    checkpoint_store::{MongoDbCheckpointStore, PROJECTION_CHECKPOINTS_COLLECTION},
    view_repository::MongoDbViewRepository,
};
use mongodb::bson::Document;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

/// Commits `per_key` commands on every key through the in-memory journal.
async fn commit(journal: &MemoryEventRepository, wakeup: &CommitWakeup, keys: &[&str], per_key: i32) {
    let executor = mem_ledgers(journal, wakeup);
    commit_all(keys, per_key, move |id, value| {
        let executor = executor.clone();
        async move {
            executor.execute(&id, CommandId::generate(), value).await.unwrap();
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forty_commands_over_five_ledgers_reach_the_mongo_views_in_order() {
    let mongo = Mongo::start().await;
    let (journal, observer, wakeup) = (
        MemoryEventRepository::default(),
        Arc::new(Recording::default()),
        CommitWakeup::new(),
    );
    let node = Node::start(Arc::new(journal.clone()), &mongo.database, "node-a", &observer, &wakeup);
    let keys = ["l1", "l2", "l3", "l4", "l5"];
    commit(&journal, &wakeup, &keys, 8).await;
    let status = caught_up(&journal, &mongo.database, &keys).await;
    assert_eq!(
        (status.delivered, status.owner.as_deref(), status.failures),
        (40, Some("node-a"), 0)
    );
    for id in keys {
        let balance = views(&mongo.database).load(id).await.unwrap().unwrap().view;
        assert_eq!(balance.history, (1..=8).map(|n| (n, n as i32)).collect::<Vec<_>>());
    }
    node.stop().await;
    let after = MongoDbCheckpointStore::new(&mongo.database)
        .status(Some(NAME))
        .await
        .unwrap()
        .remove(0);
    assert_eq!((after.owner, after.position), (None, status.position), "released on stop");
    assert_eq!((observer.count("lease:Acquired"), observer.count("lease:Released")), (1, 1));
    mongo.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuild_under_concurrent_commits_ends_in_the_fold_of_the_journal() {
    let mongo = Mongo::start().await;
    let (journal, observer, wakeup) = (
        MemoryEventRepository::default(),
        Arc::new(Recording::default()),
        CommitWakeup::new(),
    );
    let node = Node::start(Arc::new(journal.clone()), &mongo.database, "node-a", &observer, &wakeup);
    let keys = ["l1", "l2", "l3", "l4", "l5"];
    commit(&journal, &wakeup, &keys, 4).await;
    caught_up(&journal, &mongo.database, &keys).await;
    let store = MongoDbCheckpointStore::new(&mongo.database);
    assert_eq!(
        store.request_rebuild(&key(), Duration::ZERO).await.unwrap(),
        RebuildReply::Accepted
    );
    commit(&journal, &wakeup, &keys, 4).await;
    let status = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = caught_up(&journal, &mongo.database, &keys).await;
            if status.rebuild_cursor.is_none() && status.rebuilt == 5 {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the rebuild finishes");
    assert_eq!(status.delivered, 40);
    assert_eq!(
        (observer.count("rebuild:Started"), observer.count("rebuild:Finished")),
        (1, 1)
    );
    assert!(observer.count("rebuilt:") >= 5);
    assert_eq!(observer.count("failed:"), 0);
    node.stop().await;
    mongo.close().await;
}

/// The read side dropped as a whole, as a wipe of the read side does: the documents first, the checkpoint
/// after them. The processor loses its row, registers it again and reads the journal from the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wipe_of_both_collections_is_healed_by_a_full_self_rebuild() {
    let mongo = Mongo::start().await;
    let (journal, observer, wakeup) = (
        MemoryEventRepository::default(),
        Arc::new(Recording::default()),
        CommitWakeup::new(),
    );
    let node = Node::start(Arc::new(journal.clone()), &mongo.database, "node-a", &observer, &wakeup);
    let keys = ["l1", "l2", "l3"];
    commit(&journal, &wakeup, &keys, 3).await;
    caught_up(&journal, &mongo.database, &keys).await;
    mongo.database.collection::<Document>(NAME).drop().await.unwrap();
    mongo
        .database
        .collection::<Document>(PROJECTION_CHECKPOINTS_COLLECTION)
        .drop()
        .await
        .unwrap();
    until("the lost lease", || observer.count("lease:Lost") == 1).await;
    until("the second claim", || observer.count("lease:Acquired") == 2).await;
    commit(&journal, &wakeup, &keys, 1).await;
    let status = caught_up(&journal, &mongo.database, &keys).await;
    assert_eq!(
        (status.delivered, status.failures),
        (12, 0),
        "the journal was read again from the start"
    );
    let first: Balance = views(&mongo.database).load("l1").await.unwrap().unwrap().view;
    assert_eq!(first.history, [(1, 1), (2, 2), (3, 3), (4, 1)]);
    assert_eq!(observer.count("failed:"), 0);
    node.stop().await;
    mongo.close().await;
}

/// The delta of the next release of the code: version 2, `{"value": n}`; it reads the version before.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[event(name = "delta", version = 1, test = false)]
struct DeltaV1(i32);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "delta", version = 2, previous = DeltaV1, test = false)]
struct DeltaV2 {
    value: i32,
}

impl From<DeltaV1> for DeltaV2 {
    fn from(delta: DeltaV1) -> Self {
        Self { value: delta.0 }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum LedgerNextEvent {
    Delta(DeltaV2),
}

/// The ledger of the next release: the type of the previous one with the events of the next.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct LedgerNext;

impl Aggregate for LedgerNext {
    const TYPE: &'static str = Ledger::TYPE;
    type Id = String;
    type Command = ();
    type Event = LedgerNextEvent;
    type Rejection = Never;
    type Rules = ();
    fn apply(&mut self, _: LedgerNextEvent) {}
}

impl Decide<LedgerNext> for () {
    fn decide(self, _: &LedgerNext, _: &()) -> Result<LedgerNextEvent, Never> {
        Err(Never)
    }
}

/// The view of the next release: the name and the documents of the previous one, over the events of the next.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct BalanceNext {
    total: i64,
    history: Vec<(usize, i32)>,
}

impl View<LedgerNext> for BalanceNext {
    const NAME: &'static str = NAME;
    fn apply(&mut self, event: &EventEnvelope<LedgerNext>) {
        let LedgerNextEvent::Delta(DeltaV2 { value }) = &event.payload;
        self.total += i64::from(*value);
        self.history.push((event.sequence, *value));
    }
}

/// A node whose code cannot read the events of the next release gives the row back; a node of the next release takes it,
/// reads the event and moves the checkpoint. The row after: the next release owns it, at the head, without failures.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_view_passes_to_the_node_that_reads_the_event_on_mongodb() {
    let mongo = Mongo::start().await;
    let (journal, previous, next, wakeup) = (
        MemoryEventRepository::default(),
        Arc::new(Recording::default()),
        Arc::new(Recording::default()),
        CommitWakeup::new(),
    );
    let previous_node = Node::start(Arc::new(journal.clone()), &mongo.database, "previous", &previous, &wakeup);
    let keys = ["l1", "l2"];
    commit(&journal, &wakeup, &keys, 3).await;
    caught_up(&journal, &mongo.database, &keys).await;

    // The next release writes an event the previous one cannot read.
    let mut event = SerializedEvent::try_from(&history("l3", 1)[0]).unwrap();
    event.event_version = 2;
    event.payload = serde_json::json!({ "value": 7 }).to_string();
    journal.persist::<Ledger>(&[event], None).await.unwrap();
    wakeup.wake();
    until("the previous node gives the row back", || {
        previous.count("lease:Released") >= 1
    })
    .await;
    assert!(previous.count("failed:journal:deserialization") >= 1);

    let projection = Arc::new(ViewProjection::new(Arc::new(
        MongoDbViewRepository::<BalanceNext, LedgerNext>::new(&mongo.database),
    )));
    let next_node = ProjectionProcessor::<LedgerNext, _, _>::new(
        NAME,
        Arc::new(journal.clone()),
        Arc::new(MongoDbCheckpointStore::new(&mongo.database)),
        projection,
        config(),
    )
    .with_owner("next")
    .with_observer(next.clone())
    .with_commit_wakeup(wakeup.clone());
    let stop_next = CancellationToken::new();
    let next_node = tokio::spawn(next_node.run(stop_next.clone()));
    let store = MongoDbCheckpointStore::new(&mongo.database);
    let head = journal.head::<Ledger>().await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = store.status(Some(NAME)).await.unwrap().remove(0);
            if status.owner.as_deref() == Some("next") && status.position == head {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the next release takes the row and reads the event");
    assert_eq!((status.failures, status.last_error), (0, None));
    let views = MongoDbViewRepository::<BalanceNext, LedgerNext>::new(&mongo.database);
    assert_eq!(views.load("l3").await.unwrap().unwrap().view.history, [(1, 7)]);

    // The previous node goes on asking for the row, finds it taken and does not stop.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(store.status(Some(NAME)).await.unwrap()[0].owner.as_deref(), Some("next"));
    previous_node.stop().await;
    stop_next.cancel();
    next_node.await.unwrap();
    assert_eq!(next.count("lease:Acquired"), 1);
    assert_eq!(next.count("failed:"), 0);
    mongo.close().await;
}
