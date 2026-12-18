//! A view passes between two releases of the code: the previous release cannot read an event the next one writes, gives the
//! row of the checkpoint back for the pause, and the next release takes it. Both releases name one aggregate type and one
//! view over one journal and one store of checkpoints; each has the store of documents of its own types.
use crate::projection::support::{Balance, delta};
use crate::support::ledger::{Delta, Ledger};
use cqrsx_core::{
    domain::{
        aggregate::Aggregate,
        command::Decide,
        event::{EventEnvelope, Events, event},
    },
    journal::{feed::Position, repository::EventRepository, serialized_event::SerializedEvent},
    memory::{
        checkpoint_store::MemoryCheckpointStore, event_repository::MemoryEventRepository, view_repository::MemoryViewRepository,
    },
    projection::{
        checkpoint::{CheckpointKey, CheckpointStatus, CheckpointStore},
        processor::{
            ProjectionProcessor,
            config::ProcessorConfig,
            observer::{Applied, Failed, LeaseChange, ProjectionObserver, RebuildPhase, RebuildReason, Rebuilt},
        },
    },
    view::{View, projection::ViewProjection, repository::ViewRepository},
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// The delta as the next release writes it: `{"value": n}`, version 3; it reads the versions before.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[event(name = "delta", version = 3, previous = Delta, test = false)]
struct DeltaV3 {
    value: i64,
}
impl From<Delta> for DeltaV3 {
    fn from(delta: Delta) -> Self {
        Self {
            value: i64::from(delta.0),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
enum LedgerEventNext {
    Delta(DeltaV3),
}

#[derive(Debug, thiserror::Error)]
#[error("the stand never decides")]
struct Never;

/// The ledger of the next release: the type of the previous release, with the events of the next.
#[derive(Debug, Default, Serialize, Deserialize)]
struct LedgerNext;
impl Aggregate for LedgerNext {
    const TYPE: &'static str = Ledger::TYPE;
    type Id = String;
    type Command = ();
    type Event = LedgerEventNext;
    type Rejection = Never;
    type Rules = ();
    fn apply(&mut self, _: LedgerEventNext) {}
}
impl Decide<LedgerNext> for () {
    fn decide(self, _: &LedgerNext, _: &()) -> Result<LedgerEventNext, Never> {
        Err(Never)
    }
}

/// The view of the next release: the name of the previous one, the events of the next.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct BalanceNext {
    total: i64,
}
impl View<LedgerNext> for BalanceNext {
    const NAME: &'static str = Balance::NAME;
    fn apply(&mut self, event: &EventEnvelope<LedgerNext>) {
        let LedgerEventNext::Delta(DeltaV3 { value }) = &event.payload;
        self.total += value;
    }
}

/// What one node saw, in order.
#[derive(Default)]
struct Seen {
    log: Mutex<Vec<String>>,
}
impl Seen {
    fn all(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
    fn count(&self, line: &str) -> usize {
        self.log.lock().unwrap().iter().filter(|seen| seen.as_str() == line).count()
    }
    fn say(&self, line: String) {
        self.log.lock().unwrap().push(line);
    }
}
impl ProjectionObserver for Seen {
    fn applied(&self, report: &Applied<'_>) {
        self.say(format!("applied {}#{}", report.aggregate_id, report.last_sequence));
    }
    fn failed(&self, report: &Failed<'_>) {
        let unread = report.unread.map_or(String::new(), |(format, kind)| {
            format!(" unread={} v{} {kind}", format.event_type, format.event_version)
        });
        self.say(format!("failed {}{unread}", report.category));
    }
    fn rebuilt(&self, report: &Rebuilt<'_>) {
        let why = if report.reason == RebuildReason::Healed {
            "healed"
        } else {
            "requested"
        };
        self.say(format!("rebuilt {} events={} {why}", report.aggregate_id, report.events));
    }
    fn rebuild_phase(&self, phase: RebuildPhase) {
        let phase = match phase {
            RebuildPhase::Started { .. } => "started",
            RebuildPhase::Progress { .. } => "progress",
            RebuildPhase::Finished { .. } => "finished",
            RebuildPhase::Interrupted => "interrupted",
        };
        self.say(format!("rebuild {phase}"));
    }
    fn lease(&self, change: LeaseChange) {
        let change = match change {
            LeaseChange::Acquired => "acquired",
            LeaseChange::Lost => "lost",
            LeaseChange::Released => "released",
        };
        self.say(format!("lease {change}"));
    }
}

const POLL: Duration = Duration::from_millis(100);
const LEASE: Duration = Duration::from_secs(3);
/// The pause between the events of a key of a paced rebuild.
const PACE: Duration = Duration::from_secs(1);

struct Node {
    seen: Arc<Seen>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Node {
    async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap();
    }
}

struct Stand {
    journal: MemoryEventRepository,
    checkpoints: Arc<MemoryCheckpointStore>,
    previous_documents: Arc<MemoryViewRepository<Balance, Ledger>>,
    next_documents: Arc<MemoryViewRepository<BalanceNext, LedgerNext>>,
}

impl Stand {
    fn new() -> Self {
        Self {
            journal: MemoryEventRepository::default(),
            checkpoints: Arc::default(),
            previous_documents: Arc::default(),
            next_documents: Arc::default(),
        }
    }

    /// One event of `aggregate_id` as the previous release writes it.
    async fn stored(&self, aggregate_id: &str, sequence: usize, value: i32) {
        self.journal
            .persist::<Ledger>(&[delta(aggregate_id, sequence, value)], None)
            .await
            .unwrap();
    }

    /// One event of `aggregate_id` as the next release writes it: version 3, which the previous release does not read.
    async fn stored_by_the_next_release(&self, aggregate_id: &str, sequence: usize, value: i32) {
        let mut event: SerializedEvent = delta(aggregate_id, sequence, value);
        event.event_version = 3;
        event.payload = serde_json::json!({ "value": value }).to_string();
        self.journal.persist::<Ledger>(&[event], None).await.unwrap();
    }

    fn config() -> ProcessorConfig {
        ProcessorConfig::builder()
            .poll_interval(POLL)
            .lease(LEASE)
            .retry(POLL, POLL * 4)
            .rebuild_keys(1)
            .build()
            .unwrap()
    }

    /// A node of the previous release, which feeds the view until it is stopped.
    fn previous_node(&self, owner: &str) -> Node {
        let projection = Arc::new(ViewProjection::new(self.previous_documents.clone()));
        let seen = Arc::new(Seen::default());
        let processor = ProjectionProcessor::<Ledger, _, _>::new(
            Balance::NAME,
            Arc::new(self.journal.clone()),
            self.checkpoints.clone(),
            projection,
            Self::config(),
        )
        .with_owner(owner)
        .with_observer(seen.clone());
        let stop = CancellationToken::new();
        Node {
            seen,
            stop: stop.clone(),
            task: tokio::spawn(processor.run(stop)),
        }
    }

    /// A node of the next release.
    fn next_node(&self, owner: &str) -> Node {
        let projection = Arc::new(ViewProjection::new(self.next_documents.clone()));
        let seen = Arc::new(Seen::default());
        let processor = ProjectionProcessor::<LedgerNext, _, _>::new(
            BalanceNext::NAME,
            Arc::new(self.journal.clone()),
            self.checkpoints.clone(),
            projection,
            Self::config(),
        )
        .with_owner(owner)
        .with_observer(seen.clone());
        let stop = CancellationToken::new();
        Node {
            seen,
            stop: stop.clone(),
            task: tokio::spawn(processor.run(stop)),
        }
    }

    async fn status(&self) -> CheckpointStatus {
        self.checkpoints.status(Some(Balance::NAME)).await.unwrap().remove(0)
    }

    async fn previous_total(&self, aggregate_id: &str) -> Option<i64> {
        self.previous_documents
            .load(aggregate_id)
            .await
            .unwrap()
            .map(|stored| stored.view.total)
    }

    async fn next_total(&self, aggregate_id: &str) -> Option<i64> {
        self.next_documents
            .load(aggregate_id)
            .await
            .unwrap()
            .map(|stored| stored.view.total)
    }

    async fn request_rebuild(&self, pace: Duration) {
        let key = CheckpointKey::new(Balance::NAME, Ledger::TYPE);
        self.checkpoints.request_rebuild(&key, pace).await.unwrap();
    }

    async fn head(&self) -> Position {
        self.journal.head::<Ledger>().await.unwrap()
    }

    /// The ledgers `a` (four events) and `b` (two) fed by a node of the previous release, then an event of `z` that only
    /// the next release reads. Returns the previous node.
    async fn with_an_event_the_previous_release_does_not_read(&self) -> Node {
        for sequence in 1..=4 {
            self.stored("a", sequence, 10).await;
        }
        for sequence in 1..=2 {
            self.stored("b", sequence, 10).await;
        }
        let previous = self.previous_node("previous");
        tokio::time::sleep(POLL * 5).await;
        assert_eq!(
            (self.previous_total("a").await, self.previous_total("b").await),
            (Some(40), Some(20))
        );
        self.stored_by_the_next_release("z", 1, 7).await;
        previous
    }
}

/// The main case: the previous node cannot read the event, records the failure and gives the row back; the next node takes
/// it at its next poll, reads the event and moves the checkpoint. The previous node is not stopped.
#[tokio::test(start_paused = true)]
async fn the_view_passes_to_the_node_that_reads_the_event() {
    let stand = Stand::new();
    let previous = stand.with_an_event_the_previous_release_does_not_read().await;
    tokio::time::sleep(POLL * 3).await; // the previous node has read the event and given the row back
    assert!(previous.seen.count("lease released") >= 1);
    let next = stand.next_node("next");
    tokio::time::sleep(LEASE).await;

    let status = stand.status().await;
    println!("previous: {:#?}\nnext: {:#?}", previous.seen.all(), next.seen.all());
    assert_eq!(
        status.owner.as_deref(),
        Some("next"),
        "the row passed to the node that reads the event"
    );
    assert_eq!(stand.next_total("z").await, Some(7));
    assert_eq!(
        (status.position, status.failures, status.last_error),
        (stand.head().await, 0, None)
    );
    assert!(
        previous
            .seen
            .all()
            .contains(&"failed deserialization unread=delta v3 unknown_format".to_owned())
    );
    assert!(!previous.task.is_finished(), "the previous node is not stopped");

    // The previous node goes on asking for the row and finds it taken.
    tokio::time::sleep(LEASE * 5).await;
    assert_eq!(stand.status().await.owner.as_deref(), Some("next"));
    assert_eq!(previous.seen.count("lease released"), previous.seen.count("lease acquired"));
    previous.stop().await;
    next.stop().await;
}

/// A paced rebuild runs on the previous node and cannot end there: it stops at the key of the event the node does not
/// read. The next node takes the row between two pages and ends the rebuild from the key the previous node recorded.
#[tokio::test(start_paused = true)]
async fn a_node_that_reads_the_event_takes_over_a_rebuild_the_old_node_cannot_end() {
    let stand = Stand::new();
    let previous = stand.with_an_event_the_previous_release_does_not_read().await;
    stand.request_rebuild(PACE).await;
    tokio::time::sleep(POLL * 5).await; // the previous node started the rebuild and is busy with `a`
    let next = stand.next_node("next");
    tokio::time::sleep(Duration::from_secs(30)).await;

    let status = stand.status().await;
    println!("previous: {:#?}\nnext: {:#?}", previous.seen.all(), next.seen.all());
    assert_eq!(status.owner.as_deref(), Some("next"));
    assert_eq!(
        previous.seen.count("rebuilt a events=4 requested"),
        1,
        "the previous node finished the key it was rebuilding"
    );
    assert_eq!(
        next.seen.count("rebuilt a events=4 requested"),
        0,
        "and the next node went on after it"
    );
    assert_eq!(next.seen.count("rebuilt b events=2 requested"), 1);
    assert_eq!(next.seen.count("rebuilt z events=1 requested"), 1);
    assert_eq!(next.seen.count("rebuild finished"), 1);
    assert_eq!(previous.seen.count("rebuild finished"), 0);
    assert_eq!(stand.previous_total("a").await, Some(40));
    assert_eq!(
        (stand.next_total("b").await, stand.next_total("z").await),
        (Some(20), Some(7))
    );
    assert_eq!((status.failures, status.last_error, status.rebuild_cursor), (0, None, None));
    previous.stop().await;
    next.stop().await;
}
