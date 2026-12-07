//! A view whose documents are of another shape: a rebuild replaces them without decoding them and refuses to write a
//! document the view does not read back; a live event heals a document that does not decode only while the view is
//! rebuilt.
use crate::support::ledger::{Delta, Ledger, LedgerEvent};
use chrono::DateTime;
use cqrsx_core::{
    domain::{aggregate::Aggregate, command::CommandId, event::EventEnvelope},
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
use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// The view of the present release reads `total`. A value marked `of_the_old_release` is written as the old release
/// wrote it, `{"sum": …}`: the way a test stores a document of another shape.
#[derive(Debug, Default, PartialEq, Deserialize)]
pub struct Balance {
    pub total: i64,
    #[serde(skip)]
    pub of_the_old_release: bool,
}
impl Serialize for Balance {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut document = serializer.serialize_struct("Balance", 1)?;
        document.serialize_field(if self.of_the_old_release { "sum" } else { "total" }, &self.total)?;
        document.end()
    }
}
impl View<Ledger> for Balance {
    const NAME: &'static str = "balances";
    fn apply(&mut self, event: &EventEnvelope<Ledger>) {
        let LedgerEvent::Delta(Delta(value)) = event.payload;
        self.total += i64::from(value);
    }
}

/// A view with a defect: it writes `sum` and reads `total`, so no document it stored reads back.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Broken {
    #[serde(rename(serialize = "sum", deserialize = "total"))]
    pub total: i64,
}
impl View<Ledger> for Broken {
    const NAME: &'static str = "broken";
    fn apply(&mut self, event: &EventEnvelope<Ledger>) {
        let LedgerEvent::Delta(Delta(value)) = event.payload;
        self.total += i64::from(value);
    }
}

#[derive(Default)]
struct Seen {
    log: Mutex<Vec<String>>,
}
impl Seen {
    fn lines(&self, with: &str) -> Vec<String> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains(with))
            .cloned()
            .collect()
    }
}
impl ProjectionObserver for Seen {
    fn applied(&self, report: &Applied<'_>) {
        self.log
            .lock()
            .unwrap()
            .push(format!("applied {}#{}", report.aggregate_id, report.last_sequence));
    }
    fn failed(&self, report: &Failed<'_>) {
        let unread = report.unread.map_or(String::new(), |(format, kind)| {
            format!(" unread={} v{} {kind}", format.event_type, format.event_version)
        });
        self.log
            .lock()
            .unwrap()
            .push(format!("FAILED {:?} {}{unread}", report.aggregate_id, report.category));
    }
    fn rebuilt(&self, report: &Rebuilt<'_>) {
        let why = if report.reason == RebuildReason::Healed {
            "healed"
        } else {
            "requested"
        };
        self.log
            .lock()
            .unwrap()
            .push(format!("rebuilt {} events={} {why}", report.aggregate_id, report.events));
    }
    fn rebuild_phase(&self, phase: RebuildPhase) {
        let phase = match phase {
            RebuildPhase::Started { .. } => "started",
            RebuildPhase::Progress { .. } => "progress",
            RebuildPhase::Finished { .. } => "finished",
            RebuildPhase::Interrupted => "interrupted",
        };
        self.log.lock().unwrap().push(format!("rebuild {phase}"));
    }
    fn lease(&self, change: LeaseChange) {
        let change = match change {
            LeaseChange::Acquired => "acquired",
            LeaseChange::Lost => "lost",
            LeaseChange::Released => "released",
        };
        self.log.lock().unwrap().push(format!("lease {change}"));
    }
}

const POLL: Duration = Duration::from_millis(100);

struct Stand<V: View<Ledger>> {
    journal: MemoryEventRepository,
    checkpoints: Arc<MemoryCheckpointStore>,
    documents: Arc<MemoryViewRepository<V, Ledger>>,
    seen: Arc<Seen>,
    stop: CancellationToken,
    node: tokio::task::JoinHandle<()>,
}

impl<V: View<Ledger> + PartialEq + 'static> Stand<V> {
    /// A processor of the view `V` that rebuilds one key per page.
    fn start() -> Self {
        let journal = MemoryEventRepository::default();
        let checkpoints: Arc<MemoryCheckpointStore> = Arc::default();
        let documents: Arc<MemoryViewRepository<V, Ledger>> = Arc::default();
        let seen = Arc::new(Seen::default());
        let config = ProcessorConfig::builder()
            .poll_interval(POLL)
            .retry(POLL, POLL * 4)
            .rebuild_keys(1)
            .build()
            .unwrap();
        let projection = Arc::new(ViewProjection::new(documents.clone()));
        let processor =
            ProjectionProcessor::<Ledger, _, _>::new(V::NAME, Arc::new(journal.clone()), checkpoints.clone(), projection, config)
                .with_observer(seen.clone());
        let stop = CancellationToken::new();
        let node = tokio::spawn(processor.run(stop.clone()));
        Self {
            journal,
            checkpoints,
            documents,
            seen,
            stop,
            node,
        }
    }

    async fn event(&self, aggregate_id: &str, sequence: usize, delta: i32) {
        let command_id = CommandId::generate();
        let event = SerializedEvent::try_from(&EventEnvelope::<Ledger> {
            aggregate_id: aggregate_id.into(),
            sequence,
            command_id,
            correlation_id: command_id,
            recorded_at: DateTime::UNIX_EPOCH,
            payload: LedgerEvent::Delta(Delta(delta)),
            metadata: HashMap::new(),
        })
        .unwrap();
        self.journal.persist::<Ledger>(&[event], None).await.unwrap();
    }

    async fn status(&self) -> CheckpointStatus {
        self.checkpoints.status(Some(V::NAME)).await.unwrap().remove(0)
    }

    async fn request_rebuild(&self, pace: Duration) {
        let key = CheckpointKey::new(V::NAME, Ledger::TYPE);
        self.checkpoints.request_rebuild(&key, pace).await.unwrap();
    }

    async fn stop(self) {
        self.stop.cancel();
        self.node.await.unwrap();
    }
}

/// The documents of `a` and `z` as the old release left them, after the events the journal already has.
async fn two_ledgers_with_documents_of_the_old_release() -> Stand<Balance> {
    let stand = Stand::<Balance>::start();
    for sequence in 1..=3 {
        stand.event("a", sequence, 10).await;
    }
    stand.event("z", 1, 10).await;
    tokio::time::sleep(POLL * 5).await;
    stand
        .documents
        .put(
            "a",
            9,
            3,
            &Balance {
                total: 30,
                of_the_old_release: true,
            },
        )
        .unwrap();
    stand
        .documents
        .put(
            "z",
            9,
            1,
            &Balance {
                total: 10,
                of_the_old_release: true,
            },
        )
        .unwrap();
    assert!(
        stand.documents.load("z").await.is_err(),
        "the document of the old release does not decode"
    );
    stand.seen.log.lock().unwrap().clear();
    stand
}

/// No rebuild runs: a document that does not decode is a failure of the view, as it is today. Nothing rewrites the
/// document, and the row of the checkpoint says what stands.
#[tokio::test(start_paused = true)]
async fn outside_a_rebuild_a_document_of_another_shape_is_a_failure_of_the_view() {
    let stand = two_ledgers_with_documents_of_the_old_release().await;
    stand.event("z", 2, 10).await;
    tokio::time::sleep(POLL * 20).await;

    let status = stand.status().await;
    assert!(stand.seen.lines("rebuilt").is_empty(), "nothing is healed outside a rebuild");
    assert!(!stand.seen.lines("FAILED").is_empty());
    assert!(
        !stand.seen.lines("lease released").is_empty(),
        "a document that does not decode gives the row back"
    );
    assert!(status.failures > 0);
    assert_eq!(status.last_error.as_deref(), Some("balances: deserialization"));
    assert!(
        stand.documents.load("z").await.is_err(),
        "the document is as the old release left it"
    );
    stand.stop().await;
}

/// A document the code of this release does not read is a failure that another code may not have: the owner records it
/// and gives the row back for the pause, outside a rebuild of the view, and takes it again after.
#[tokio::test(start_paused = true)]
async fn a_document_that_does_not_decode_gives_the_row_back() {
    let stand = two_ledgers_with_documents_of_the_old_release().await;
    stand.event("z", 2, 10).await;
    tokio::time::sleep(POLL * 20).await;

    let lines = stand.seen.lines("");
    let at = |prefix: &str| lines.iter().position(|line| line.starts_with(prefix)).unwrap();
    assert!(
        at("FAILED") < at("lease released") && at("lease released") < at("lease acquired"),
        "{lines:?}"
    );
    assert_eq!(
        stand.status().await.position,
        Position::new(4),
        "stands before the event of `z`"
    );
    stand.stop().await;
}

/// A document that does not decode is no event of the journal that the journal could not read: the failure names no
/// format, in the report of the observer and in the row of the checkpoint.
#[tokio::test(start_paused = true)]
async fn a_document_that_does_not_decode_is_a_failure_without_a_format() {
    let stand = two_ledgers_with_documents_of_the_old_release().await;
    stand.event("z", 2, 10).await;
    tokio::time::sleep(POLL * 20).await;

    let failures = stand.seen.lines("FAILED");
    assert_eq!(
        failures.first().map(String::as_str),
        Some("FAILED Some(\"z\") deserialization")
    );
    assert!(failures.iter().all(|line| !line.contains("unread")), "{failures:?}");
    let status = stand.status().await;
    assert_eq!(status.last_error.as_deref(), Some("balances: deserialization"));
    stand.stop().await;
}

/// The rebuild of the view runs, one key per page, with a pace: it is busy with `a` when an event of `z` comes. The
/// document of `z` does not decode and the rebuild has not reached it: the event rebuilds its key and is counted as
/// applied. No failure is recorded, and when the rebuild ends every document reads.
#[tokio::test(start_paused = true)]
async fn while_the_view_is_rebuilt_a_live_event_heals_the_document_the_rebuild_has_not_reached() {
    let stand = two_ledgers_with_documents_of_the_old_release().await;
    stand.request_rebuild(POLL * 10).await;
    tokio::time::sleep(POLL * 3).await; // the rebuild started and waits between the events of `a`
    assert_eq!(stand.seen.lines("rebuild"), ["rebuild started"]);

    stand.event("z", 2, 10).await;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(stand.seen.lines("healed"), ["rebuilt z events=2 healed"]);
    assert_eq!(
        stand.documents.load("z").await.unwrap().map(|stored| stored.view),
        Some(Balance {
            total: 20,
            of_the_old_release: false
        })
    );

    tokio::time::sleep(POLL * 100).await;
    let status = stand.status().await;
    assert_eq!(
        stand.seen.lines("rebuild").last().map(String::as_str),
        Some("rebuild finished")
    );
    assert!(stand.seen.lines("FAILED").is_empty());
    assert_eq!((status.failures, status.last_error), (0, None));
    assert_eq!(
        stand.documents.load("a").await.unwrap().map(|stored| stored.view),
        Some(Balance {
            total: 30,
            of_the_old_release: false
        })
    );
    assert_eq!(
        stand.documents.load("z").await.unwrap().map(|stored| stored.view),
        Some(Balance {
            total: 20,
            of_the_old_release: false
        })
    );
    stand.stop().await;
}

/// A view that does not read back what it writes. Its second event fails (the document does not decode), as today.
/// The rebuild then refuses to write a document the view does not read back: the failure is of the rebuild and is
/// recorded, and no event is answered by a rebuild of its key, round after round.
#[tokio::test(start_paused = true)]
async fn a_view_that_does_not_read_back_its_document_fails_its_rebuild_and_is_not_healed_in_a_loop() {
    let stand = Stand::<Broken>::start();
    stand.event("a", 1, 10).await;
    tokio::time::sleep(POLL * 5).await;
    stand.event("a", 2, 10).await;
    tokio::time::sleep(POLL * 5).await;
    assert_eq!(
        stand.seen.lines("FAILED").first().map(String::as_str),
        Some("FAILED Some(\"a\") deserialization")
    );

    stand.request_rebuild(Duration::ZERO).await;
    for sequence in 3..=6 {
        stand.event("a", sequence, 10).await;
        tokio::time::sleep(POLL * 10).await;
    }
    let status = stand.status().await;
    assert!(
        stand.seen.lines("rebuilt").is_empty(),
        "no rebuild of the key succeeds, so none repeats"
    );
    assert!(stand.seen.lines("rebuild finished").is_empty());
    assert!(status.failures > 1);
    assert!(
        !stand.seen.lines("lease released").is_empty(),
        "every failure to decode gives the row back"
    );
    assert!(status.last_error.is_some_and(|error| error.ends_with("deserialization")));
    stand.stop().await;
}

/// A rebuild of the whole view over documents that all are of another shape: it replaces them without decoding them
/// and ends; no failure is recorded on the way.
#[tokio::test(start_paused = true)]
async fn a_full_rebuild_ends_when_every_document_is_of_another_shape() {
    let stand = Stand::<Balance>::start();
    let keys = ["a", "b", "c", "d"];
    for key in keys {
        for sequence in 1..=2 {
            stand.event(key, sequence, 10).await;
        }
    }
    tokio::time::sleep(POLL * 5).await;
    for key in keys {
        stand
            .documents
            .put(
                key,
                9,
                2,
                &Balance {
                    total: 20,
                    of_the_old_release: true,
                },
            )
            .unwrap();
        assert!(
            stand.documents.load(key).await.is_err(),
            "the document of the old release does not decode"
        );
    }
    stand.seen.log.lock().unwrap().clear();

    stand.request_rebuild(Duration::ZERO).await;
    tokio::time::sleep(POLL * 20).await;

    assert_eq!(
        stand.seen.lines("rebuild").last().map(String::as_str),
        Some("rebuild finished")
    );
    assert!(stand.seen.lines("FAILED").is_empty());
    let status = stand.status().await;
    assert_eq!((status.failures, status.last_error), (0, None));
    for key in keys {
        assert_eq!(
            stand.documents.load(key).await.unwrap().map(|stored| stored.view),
            Some(Balance {
                total: 20,
                of_the_old_release: false
            })
        );
    }
    stand.stop().await;
}
