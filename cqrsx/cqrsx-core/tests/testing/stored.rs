//! The tools that write stored events and snapshots by hand, on the example application: the formats of the ledger's
//! delta, a history of the old release under a snapshot of it, and a step that reads the envelope of the row.
use crate::support::ledger::*;
use chrono::{DateTime, TimeZone, Utc};
use cqrsx_core::{
    command::CommandExecutor,
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::{EventEnvelope, Events, Step, Stored, event},
    },
    journal::{AggregateStore, repository::EventRepository, snapshot::SerializedSnapshot, store::EventSourcedStore},
    memory::event_repository::MemoryEventRepository,
    task::task,
    testing::{
        command_executor::TestCommandExecutor,
        stored::{
            TaskSample, assert_event_roundtrip, assert_event_sample, assert_event_upcast, assert_every_task_format_has_a_sample,
            assert_snapshot_sample, stored_event, stored_history, stored_task,
        },
    },
    worker::{TaskResult, handlers::TaskHandlers, task_handler},
};
use serde::{Deserialize, Serialize};
use std::{convert::Infallible, num::NonZeroUsize};

const DELTA_V1: &str = r#"{"amount":50}"#;
const DELTA_V2: &str = "50";

#[test]
fn every_stored_format_of_the_ledger_reads_as_the_current_event() {
    assert_event_sample::<DeltaV1>(DELTA_V1);
    assert_event_roundtrip::<Delta>(DELTA_V2);
    // The meaning of the step: the amount of the first release is the value of the second.
    assert_event_upcast::<Delta>(DELTA_V1, DELTA_V2);
    assert_eq!(
        stored_event::<LedgerEvent>("delta", 1, DELTA_V1).unwrap(),
        stored_event::<LedgerEvent>("delta", 2, DELTA_V2).unwrap(),
    );
    assert_snapshot_sample::<Ledger>(
        1,
        &[("delta", 1, DELTA_V1), ("delta", 2, DELTA_V2)],
        r#"{"balance":100,"history":[50,50]}"#,
    );
}

#[tokio::test]
async fn a_history_of_the_old_release_with_its_snapshot_is_decided_by_the_new_meaning() {
    let journal = MemoryEventRepository::default();
    let history = stored_history::<Ledger>("ledger-1", &[("delta", 1, DELTA_V1)]);
    // The snapshot the old release left: its state is of another meaning, the balance is not what the history folds into.
    let snapshot = SerializedSnapshot {
        aggregate_id: "ledger-1".into(),
        payload: r#"{"balance":0,"history":[0]}"#.into(),
        last_sequence: 1,
        revision: 1,
        format: "v1|delta.1".into(),
    };
    journal.persist::<Ledger>(&history, Some(snapshot)).await.unwrap();
    let store = EventSourcedStore::<_, Ledger>::new(journal).with_snapshots(NonZeroUsize::new(100).unwrap());
    let executor = TestCommandExecutor::<Ledger, _>::configured(store, Services::default(), |executor| executor);

    // By the snapshot the balance is 0 and the command is refused; by the history it is 50 and the command is decided.
    executor
        .execute(&"ledger-1".to_owned(), CommandId::generate(), Command::Adjust(-20))
        .await
        .unwrap();
    let state = executor.store().load_aggregate("ledger-1").await.unwrap().aggregate;
    assert_eq!(
        state,
        Ledger {
            balance: 30,
            history: vec![50, -20]
        }
    );
}

/// An event whose step reads the envelope of the row: the time and a metadata value of the stored event.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[event(name = "DoorsClosed", version = 1, test = false)]
struct DoorsClosedV1 {
    by: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[event(name = "DoorsClosed", version = 2, previous = DoorsClosedV1, test = false)]
struct DoorsClosed {
    by: String,
    at: DateTime<Utc>,
    shift: Option<String>,
}

impl Step<DoorsClosedV1> for DoorsClosed {
    fn step(v1: DoorsClosedV1, stored: &Stored<'_>) -> Self {
        Self {
            by: v1.by,
            at: stored.recorded_at,
            shift: stored.metadata.get("shift").cloned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
enum HallEvent {
    DoorsClosed(DoorsClosed),
}

enum Never {}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Hall {
    closed: Vec<DoorsClosed>,
}

impl Aggregate for Hall {
    const TYPE: &'static str = "hall";
    type Id = String;
    type Command = Never;
    type Event = HallEvent;
    type Rejection = Infallible;
    type Rules = ();
    fn apply(&mut self, event: HallEvent) {
        let HallEvent::DoorsClosed(closed) = event;
        self.closed.push(closed);
    }
}

impl Decide<Hall> for Never {
    fn decide(self, _: &Hall, _: &()) -> Result<HallEvent, Infallible> {
        match self {}
    }
}

#[test]
fn a_step_that_reads_the_envelope_is_checked_on_a_stored_row() {
    let mut rows = stored_history::<Hall>("hall-1", &[("DoorsClosed", 1, r#"{"by":"anna"}"#)]);
    let closed_at = Utc.with_ymd_and_hms(2026, 12, 2, 22, 30, 0).unwrap();
    rows[0].recorded_at = closed_at;
    rows[0].metadata = r#"{"shift":"night"}"#.to_owned();
    let envelope = EventEnvelope::<Hall>::try_from(rows.remove(0)).unwrap();
    assert_eq!(
        envelope.payload,
        HallEvent::DoorsClosed(DoorsClosed {
            by: "anna".into(),
            at: closed_at,
            shift: Some("night".into()),
        })
    );
}

/// The first release of a task: the price is in euros.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[task(name = "refund", version = 1)]
struct RefundV1 {
    price: u32,
}

/// The second release of the same task: the amount is in cents.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[task(name = "refund", version = 2)]
struct RefundV2 {
    cents: u32,
}

impl From<RefundV1> for RefundV2 {
    fn from(v1: RefundV1) -> Self {
        Self { cents: v1.price * 100 }
    }
}

#[task_handler]
async fn refund_v1(_: RefundV1) -> TaskResult {
    TaskResult::done()
}

#[task_handler]
async fn refund_v2(_: RefundV2) -> TaskResult {
    TaskResult::done()
}

const REFUND_V1: &str = r#"{"price":80}"#;
const REFUND_V2: &str = r#"{"cents":8000}"#;

#[test]
fn the_samples_of_both_versions_of_a_task_fit_its_handlers_and_read_as_the_same_task() {
    let dispatcher = TaskHandlers::new().handler(refund_v1).handler(refund_v2).build().unwrap();
    assert_every_task_format_has_a_sample(
        dispatcher.formats(),
        &[
            TaskSample::of::<RefundV1>("refund", 1, REFUND_V1),
            TaskSample::of::<RefundV2>("refund", 2, REFUND_V2),
        ],
    );
    // The meaning of the step: 80 euros are 8000 cents.
    assert_eq!(
        RefundV2::from(stored_task::<RefundV1>("refund", 1, REFUND_V1).unwrap()),
        stored_task::<RefundV2>("refund", 2, REFUND_V2).unwrap(),
    );
}
