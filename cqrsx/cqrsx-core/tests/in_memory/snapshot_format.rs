//! The format of a snapshot on two releases of one application: the version of the state and the versions of the events
//! (the first half), the formats the state folds (the second half), and the snapshot a commit writes after a load that
//! did not use the stored one. A release is a set of types with the `Aggregate::TYPE` of the other, over one journal in
//! memory, each node with a store of its own.
use cqrsx_core::{
    command::{CommandError, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy},
    domain::{aggregate::Aggregate, command::CommandId},
    journal::{
        AggregateStore, PersistenceError,
        feed::{FeedEntry, Position},
        repository::{EventRepository, StoredFormat},
        serialized_event::SerializedEvent,
        snapshot::SerializedSnapshot,
        store::EventSourcedStore,
    },
    memory::event_repository::MemoryEventRepository,
};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

#[derive(Debug, thiserror::Error)]
#[error("refused")]
pub struct Refused;

/// The journal in memory that records how many events every load read after its snapshot and every snapshot written:
/// the last event, the revision and the format of each.
#[derive(Clone, Default)]
struct Counting {
    inner: MemoryEventRepository,
    loads: Arc<Mutex<Vec<usize>>>,
    snapshots: Arc<Mutex<Vec<(usize, usize, String)>>>,
}

impl Counting {
    fn over(journal: &MemoryEventRepository) -> Self {
        Self {
            inner: journal.clone(),
            ..Self::default()
        }
    }
    fn last_load(&self) -> usize {
        *self.loads.lock().unwrap().last().unwrap()
    }
    fn snapshots(&self) -> Vec<(usize, usize, String)> {
        self.snapshots.lock().unwrap().clone()
    }
}

impl EventRepository for Counting {
    async fn events<A: Aggregate>(&self, id: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.inner.events::<A>(id).await
    }
    async fn events_after<A: Aggregate>(&self, id: &str, after: usize) -> Result<Vec<SerializedEvent>, PersistenceError> {
        let events = self.inner.events_after::<A>(id, after).await?;
        self.loads.lock().unwrap().push(events.len());
        Ok(events)
    }
    async fn snapshot<A: Aggregate>(&self, id: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        self.inner.snapshot::<A>(id).await
    }
    async fn sequence_of_command<A: Aggregate>(&self, id: &str, command: CommandId) -> Result<Option<usize>, PersistenceError> {
        self.inner.sequence_of_command::<A>(id, command).await
    }
    async fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot: Option<SerializedSnapshot>,
    ) -> Result<(), PersistenceError> {
        if let Some(snapshot) = &snapshot {
            let written = (snapshot.last_sequence, snapshot.revision, snapshot.format.clone());
            self.snapshots.lock().unwrap().push(written);
        }
        self.inner.persist::<A>(events, snapshot).await
    }
    async fn feed_after<A: Aggregate>(&self, after: Position, limit: usize) -> Result<Vec<FeedEntry>, PersistenceError> {
        self.inner.feed_after::<A>(after, limit).await
    }
    async fn head<A: Aggregate>(&self) -> Result<Position, PersistenceError> {
        self.inner.head::<A>().await
    }
    async fn aggregate_ids_after<A: Aggregate>(&self, after: &str, limit: usize) -> Result<Vec<String>, PersistenceError> {
        self.inner.aggregate_ids_after::<A>(after, limit).await
    }
    async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
        self.inner.stored_formats::<A>().await
    }
}

/// A node of a release: its executor, and its store to read the state a load builds.
struct Node<A: Aggregate> {
    executor: StoreCommandExecutor<A, EventSourcedStore<Counting, A>>,
    store: EventSourcedStore<Counting, A>,
    journal: Counting,
}

impl<A: Aggregate<Rules = ()> + Send + Sync + 'static> Node<A> {
    /// A node over `journal` that keeps a snapshot every `every` events.
    fn over(journal: &MemoryEventRepository, every: usize) -> Self {
        let journal = Counting::over(journal);
        let store = EventSourcedStore::<_, A>::new(journal.clone()).with_snapshots(NonZeroUsize::new(every).unwrap());
        let executor = StoreCommandExecutor::new(
            store.clone(),
            (),
            AggregateConflictRetryPolicy::default(),
            LockLimits::default(),
        );
        Self {
            executor,
            store,
            journal,
        }
    }

    /// The state a load builds now.
    async fn state(&self) -> A {
        self.store.load_aggregate(&id()).await.unwrap().aggregate
    }
}

fn id() -> String {
    "radiohead".to_owned()
}

/// Whether the node takes the command: `false` is `Unavailable`, the answer of a load that could not read the history.
macro_rules! takes {
    ($node:expr, $command:expr) => {
        match $node.executor.execute(&id(), CommandId::generate(), $command).await {
            Ok(_) => true,
            Err(CommandError::Unavailable) => false,
            Err(other) => panic!("{other:?}"),
        }
    };
}

// ---------------------------------------------------------------------------------------------------------------
// A hall: the old release books seats; the new one also moves them, counts the moves and the bookings in the state.

mod old_hall {
    use super::*;
    use cqrsx_core::domain::{
        command::Decide,
        event::{Events, event},
    };
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "SeatBooked", version = 1, test = false)]
    pub struct SeatBooked {
        pub seat: String,
        pub fan: String,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    pub enum HallEvent {
        SeatBooked(SeatBooked),
    }
    #[derive(Debug, Default, Clone, Serialize, Deserialize)]
    pub struct Hall {
        pub seats: BTreeMap<String, String>,
    }
    #[derive(Debug, Clone)]
    pub struct Book(pub &'static str, pub &'static str);
    impl Decide<Hall> for Book {
        fn decide(self, _: &Hall, _: &()) -> Result<HallEvent, Refused> {
            Ok(HallEvent::SeatBooked(SeatBooked {
                seat: self.0.into(),
                fan: self.1.into(),
            }))
        }
    }
    impl Aggregate for Hall {
        const TYPE: &'static str = "hall";
        type Id = String;
        type Command = Book;
        type Event = HallEvent;
        type Rejection = Refused;
        type Rules = ();
        fn apply(&mut self, event: HallEvent) {
            let HallEvent::SeatBooked(SeatBooked { seat, fan }) = event;
            self.seats.insert(seat, fan);
        }
    }
}

/// The new release: a fan may move to another seat. The state counts the moves and the bookings in fields that old
/// snapshots lack. `STATE_VERSION` is the version of the state the release declares.
mod new_hall {
    use super::*;
    use cqrsx_core::domain::{
        command::Decide,
        event::{Events, event},
    };
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "SeatBooked", version = 1, test = false)]
    pub struct SeatBooked {
        pub seat: String,
        pub fan: String,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "SeatMoved", version = 1, test = false)]
    pub struct SeatMoved {
        pub from: String,
        pub to: String,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    pub enum HallEvent {
        SeatBooked(SeatBooked),
        SeatMoved(SeatMoved),
    }
    #[derive(Debug, Default, Clone, Serialize, Deserialize)]
    pub struct Hall<const STATE_VERSION: i32> {
        pub seats: BTreeMap<String, String>,
        #[serde(default)]
        pub moves: u32,
        #[serde(default)]
        pub booked: u32,
    }
    #[derive(Debug, Clone)]
    pub enum Command {
        Book(&'static str, &'static str),
        Move(&'static str, &'static str),
    }
    impl<const STATE_VERSION: i32> Decide<Hall<STATE_VERSION>> for Command {
        fn decide(self, _: &Hall<STATE_VERSION>, _: &()) -> Result<HallEvent, Refused> {
            Ok(match self {
                Self::Book(seat, fan) => HallEvent::SeatBooked(SeatBooked {
                    seat: seat.into(),
                    fan: fan.into(),
                }),
                Self::Move(from, to) => HallEvent::SeatMoved(SeatMoved {
                    from: from.into(),
                    to: to.into(),
                }),
            })
        }
    }
    impl<const STATE_VERSION: i32> Aggregate for Hall<STATE_VERSION> {
        const TYPE: &'static str = "hall";
        const STATE_VERSION: i32 = STATE_VERSION;
        type Id = String;
        type Command = Command;
        type Event = HallEvent;
        type Rejection = Refused;
        type Rules = ();
        fn apply(&mut self, event: HallEvent) {
            match event {
                HallEvent::SeatBooked(SeatBooked { seat, fan }) => {
                    self.seats.insert(seat, fan);
                    self.booked += 1;
                }
                HallEvent::SeatMoved(SeatMoved { from, to }) => {
                    if let Some(fan) = self.seats.remove(&from) {
                        self.seats.insert(to, fan);
                    }
                    self.moves += 1;
                }
            }
        }
    }
}

/// The new node books a seat and moves it; then the old node gets a command of the same hall. The snapshot of the new
/// node names `SeatMoved`, which the old node does not read: it replays the history and refuses the hall, whether the
/// event lies above its snapshot (no snapshot yet, every 100) or under it (every 1). The move is counted, and the new
/// field of the state is whole without a raised version of the state.
#[tokio::test]
async fn the_old_node_refuses_a_hall_whose_snapshot_folds_an_event_it_does_not_read() {
    for every in [1, 100] {
        let journal = MemoryEventRepository::default();
        let new_node = Node::<new_hall::Hall<1>>::over(&journal, every);
        assert!(takes!(new_node, new_hall::Command::Book("B4", "fox")));
        assert!(takes!(new_node, new_hall::Command::Move("B4", "C1")));
        if every == 1 {
            assert_eq!(new_node.journal.snapshots().last().unwrap().2, "v1|SeatBooked.1;SeatMoved.1");
        }

        let old_node = Node::<old_hall::Hall>::over(&journal, every);
        assert!(!takes!(old_node, old_hall::Book("A1", "owl")), "every {every}");
        let new_state = new_node.state().await;
        assert_eq!((new_state.moves, new_state.booked), (1, 1), "every {every}");
    }
}

/// A hall without an event of the new type: the old node uses the snapshot the new node wrote, the new node uses the
/// snapshot the old node wrote, and neither reads an event a snapshot folds.
#[tokio::test]
async fn a_hall_without_the_new_event_keeps_its_snapshots_for_both_releases() {
    let journal = MemoryEventRepository::default();
    let new_node = Node::<new_hall::Hall<1>>::over(&journal, 1);
    let old_node = Node::<old_hall::Hall>::over(&journal, 1);

    assert!(takes!(new_node, new_hall::Command::Book("B4", "fox")));
    assert!(takes!(old_node, old_hall::Book("A1", "owl")));
    assert_eq!(
        old_node.journal.last_load(),
        0,
        "the old node used the snapshot of the new one"
    );
    assert_eq!(old_node.journal.snapshots(), [(2, 2, "v1|SeatBooked.1".to_owned())]);
    let new_state = new_node.state().await;
    assert_eq!(new_state.seats.len(), 2);
    assert_eq!(
        new_node.journal.last_load(),
        0,
        "the new node used the snapshot of the old one"
    );
}

/// A new field of the state, counted from an event that is not new: the old node reads the snapshot of the new one (the
/// formats are the same), drops the field and writes its own, and the new node reads that and counts no booking of
/// those under it. The history is right and the state is not: the version of the state is what prevents it.
#[tokio::test]
async fn a_new_field_of_the_state_is_lost_through_the_snapshot_of_an_older_node_unless_the_state_version_is_raised() {
    // The one version of the state for both releases: the field is lost. Pins the known consequence of the rule.
    let journal = MemoryEventRepository::default();
    let new_node = Node::<new_hall::Hall<1>>::over(&journal, 1);
    let old_node = Node::<old_hall::Hall>::over(&journal, 1);
    assert!(takes!(new_node, new_hall::Command::Book("B4", "fox")));
    assert!(takes!(old_node, old_hall::Book("A1", "owl")));
    assert_eq!(
        old_node.journal.last_load(),
        0,
        "the old node used the snapshot of the new one"
    );
    assert_eq!(
        new_node.state().await.booked,
        0,
        "pins the WRONG count: two seats were booked"
    );

    // The new release raised the version of the state: the old node does not use the snapshot of the new one and
    // replays the history, and the new node does not use the snapshot of the old one.
    let journal = MemoryEventRepository::default();
    let new_node = Node::<new_hall::Hall<2>>::over(&journal, 1);
    let old_node = Node::<old_hall::Hall>::over(&journal, 1);
    assert!(takes!(new_node, new_hall::Command::Book("B4", "fox")));
    assert!(takes!(old_node, old_hall::Book("A1", "owl")));
    assert_eq!(
        old_node.journal.last_load(),
        1,
        "the history, not the snapshot of the new node"
    );
    assert_eq!(new_node.state().await.booked, 2);
}

// ---------------------------------------------------------------------------------------------------------------
// A ledger: the amounts were euros and are cents. The release that brings the old payments up to cents is a module
// made by the macro, with the factor of its step and the version of its state.

/// The old release: amounts in euros.
mod euros {
    use super::*;
    use cqrsx_core::domain::{
        command::Decide,
        event::{Events, event},
    };
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Paid", version = 1, test = false)]
    pub struct Paid {
        pub seat: String,
        pub euros: u64,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Noted", version = 1, test = false)]
    pub struct Noted;
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Refunded", version = 1, test = false)]
    pub struct Refunded {
        pub seat: String,
        pub amount: u64,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    pub enum LedgerEvent {
        Paid(Paid),
        Noted(Noted),
        Refunded(Refunded),
    }
    #[derive(Debug, Default, Clone, Serialize, Deserialize)]
    pub struct Ledger {
        pub paid: BTreeMap<String, u64>,
    }
    #[derive(Debug, Clone)]
    pub enum Command {
        Pay(&'static str, u64),
        Note,
    }
    impl Decide<Ledger> for Command {
        fn decide(self, _: &Ledger, _: &()) -> Result<LedgerEvent, Refused> {
            Ok(match self {
                Self::Pay(seat, euros) => LedgerEvent::Paid(Paid {
                    seat: seat.into(),
                    euros,
                }),
                Self::Note => LedgerEvent::Noted(Noted),
            })
        }
    }
    impl Aggregate for Ledger {
        const TYPE: &'static str = "ledger";
        type Id = String;
        type Command = Command;
        type Event = LedgerEvent;
        type Rejection = Refused;
        type Rules = ();
        fn apply(&mut self, event: LedgerEvent) {
            match event {
                LedgerEvent::Paid(Paid { seat, euros }) => {
                    self.paid.insert(seat, euros);
                }
                LedgerEvent::Refunded(Refunded { seat, .. }) => {
                    self.paid.remove(&seat);
                }
                LedgerEvent::Noted(Noted) => {}
            }
        }
    }
}

/// A release whose `Paid` is version 2, in cents, brought up from version 1 (euros) by a step of `$factor` cents to
/// the euro, with the version `$state_version` of its state.
macro_rules! ledger_release {
    ($release:ident, $factor:literal, $state_version:literal) => {
        mod $release {
            use super::*;
            use cqrsx_core::domain::{
                command::Decide,
                event::{Events, event},
            };
            use serde::{Deserialize, Serialize};
            use std::collections::BTreeMap;

            #[derive(Debug, Clone, PartialEq, Deserialize)]
            #[event(name = "Paid", version = 1, test = false)]
            pub struct PaidInEuros {
                pub seat: String,
                pub euros: u64,
            }
            #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
            #[event(name = "Paid", version = 2, previous = PaidInEuros, test = false)]
            pub struct Paid {
                pub seat: String,
                pub cents: u64,
            }
            impl From<PaidInEuros> for Paid {
                fn from(old: PaidInEuros) -> Self {
                    Self {
                        seat: old.seat,
                        cents: old.euros * $factor,
                    }
                }
            }
            #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
            #[event(name = "Noted", version = 1, test = false)]
            pub struct Noted;
            #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
            #[event(name = "Refunded", version = 1, test = false)]
            pub struct Refunded {
                pub seat: String,
                pub amount: u64,
            }
            #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
            pub enum LedgerEvent {
                Paid(Paid),
                Noted(Noted),
                Refunded(Refunded),
            }
            #[derive(Debug, Default, Clone, Serialize, Deserialize)]
            pub struct Ledger {
                pub paid: BTreeMap<String, u64>,
            }
            // A release of the macro uses the commands the test gives it: the others stay unused.
            #[allow(dead_code)]
            #[derive(Debug, Clone)]
            pub enum Command {
                Pay(&'static str, u64),
                Refund(&'static str),
            }
            impl Decide<Ledger> for Command {
                fn decide(self, ledger: &Ledger, _: &()) -> Result<LedgerEvent, Refused> {
                    match self {
                        Self::Pay(seat, cents) => Ok(LedgerEvent::Paid(Paid {
                            seat: seat.into(),
                            cents,
                        })),
                        Self::Refund(seat) => {
                            let amount = *ledger.paid.get(seat).ok_or(Refused)?;
                            Ok(LedgerEvent::Refunded(Refunded {
                                seat: seat.into(),
                                amount,
                            }))
                        }
                    }
                }
            }
            impl Aggregate for Ledger {
                const TYPE: &'static str = "ledger";
                const STATE_VERSION: i32 = $state_version;
                type Id = String;
                type Command = Command;
                type Event = LedgerEvent;
                type Rejection = Refused;
                type Rules = ();
                fn apply(&mut self, event: LedgerEvent) {
                    match event {
                        LedgerEvent::Paid(Paid { seat, cents }) => {
                            self.paid.insert(seat, cents);
                        }
                        LedgerEvent::Refunded(Refunded { seat, .. }) => {
                            self.paid.remove(&seat);
                        }
                        LedgerEvent::Noted(Noted) => {}
                    }
                }
            }
        }
    };
}

ledger_release!(cents, 100, 1);
// A release whose step was wrong (a factor of ten), and the one that corrects it, which raises the state's version.
ledger_release!(wrong_step, 10, 1);
ledger_release!(corrected_step, 100, 2);

/// The old release took 80 euros and wrote a snapshot. The new release refunds the seat: its first half of the format
/// differs, so it does not use that snapshot, reads the payment through the step and refunds 8000 cents. It writes a
/// snapshot of its own at once. The old node then meets an event of version 2 and refuses the ledger.
#[tokio::test]
async fn a_new_version_of_an_event_makes_the_new_release_replay_and_the_old_node_refuse() {
    let journal = MemoryEventRepository::default();
    let old_node = Node::<euros::Ledger>::over(&journal, 2);
    assert!(takes!(old_node, euros::Command::Pay("B4", 80)));
    assert!(takes!(old_node, euros::Command::Note));
    assert_eq!(old_node.journal.snapshots(), [(2, 1, "v1|Paid.1;Noted.1".to_owned())]);

    let new_node = Node::<cents::Ledger>::over(&journal, 2);
    let report = new_node
        .executor
        .execute(&id(), CommandId::generate(), cents::Command::Refund("B4"))
        .await
        .unwrap();
    assert_eq!(
        report.events[0].payload,
        cents::LedgerEvent::Refunded(cents::Refunded {
            seat: "B4".into(),
            amount: 8000
        })
    );
    assert_eq!(new_node.journal.last_load(), 2, "the whole history, through the step");
    assert_eq!(
        new_node.journal.snapshots(),
        [(3, 2, "v1;Paid.2|Paid.1;Noted.1;Refunded.1".to_owned())],
        "the first commit after the replay writes the snapshot, though 3 is no multiple of 2"
    );

    // The next command of the new node uses its own snapshot; the one after it is due by the interval.
    assert!(takes!(new_node, cents::Command::Pay("C1", 5000)));
    assert_eq!(
        new_node.journal.last_load(),
        0,
        "its own snapshot, written by the commit before"
    );
    assert!(
        !takes!(old_node, euros::Command::Note),
        "the old node does not read `Paid` of version 2"
    );
}

/// A rollback before the first event of the new version: the new release wrote only an event without a new version
/// and its snapshot, with the amounts in cents. The old release does not use that snapshot and counts the amounts as
/// it wrote them: 30 euros, not 3000.
#[tokio::test]
async fn a_rollback_before_the_first_event_of_the_new_version_does_not_use_the_snapshot_of_the_new_release() {
    let journal = MemoryEventRepository::default();
    let old_node = Node::<euros::Ledger>::over(&journal, 2);
    assert!(takes!(old_node, euros::Command::Pay("B4", 80)));
    assert!(takes!(old_node, euros::Command::Pay("A1", 30)));

    // The new release replays (another first half) and its commit writes the snapshot in cents.
    let new_node = Node::<cents::Ledger>::over(&journal, 2);
    let report = new_node
        .executor
        .execute(&id(), CommandId::generate(), cents::Command::Refund("B4"))
        .await
        .unwrap();
    assert_eq!(
        report.events[0].payload,
        cents::LedgerEvent::Refunded(cents::Refunded {
            seat: "B4".into(),
            amount: 8000
        })
    );
    let stored = journal.snapshot::<cents::Ledger>(&id()).await.unwrap().unwrap();
    assert_eq!(
        (stored.payload.as_str(), stored.last_sequence),
        (r#"{"paid":{"A1":3000}}"#, 3)
    );

    // Back on the old release: the history holds no event of version 2, so it is read, and from the journal.
    assert!(takes!(old_node, euros::Command::Note));
    assert_eq!(
        old_node.journal.last_load(),
        3,
        "the whole history: the snapshot of the new release is not used"
    );
    let stored = journal.snapshot::<euros::Ledger>(&id()).await.unwrap().unwrap();
    assert_eq!(
        (stored.payload.as_str(), stored.last_sequence),
        (r#"{"paid":{"A1":30}}"#, 4),
        "euros, as the old release counts them"
    );
}

/// A snapshot of the same format is used: the load reads no event after it, and the state is the snapshot's.
#[tokio::test]
async fn a_snapshot_of_the_same_format_is_used_and_no_event_under_it_is_read() {
    let journal = MemoryEventRepository::default();
    let node = Node::<cents::Ledger>::over(&journal, 1);
    assert!(takes!(node, cents::Command::Pay("B4", 8000)));
    assert!(takes!(node, cents::Command::Pay("A1", 3000)));
    assert!(takes!(node, cents::Command::Refund("B4")));
    // The second and the third command found a snapshot of their own format and nothing after it.
    assert_eq!(node.journal.last_load(), 0);
    assert_eq!(
        node.journal.snapshots().last(),
        Some(&(3, 3, "v1;Paid.2|Paid.2;Refunded.1".to_owned()))
    );
    // A fresh node of the same release does not read the three events either: the state comes from the snapshot.
    let restarted = Node::<cents::Ledger>::over(&journal, 1);
    let state = restarted.state().await;
    assert_eq!(restarted.journal.last_load(), 0);
    assert_eq!(state.paid.len(), 1);
    assert_eq!(state.paid.get("A1"), Some(&3000));
}

/// A payment of 80 euros lies in the journal as version 1. The release `wrong_step` reads it through its step (ten
/// cents to the euro) and writes a snapshot, which holds 800 cents; then the release `$corrected` refunds the payment.
/// The refund should be 8000 cents.
macro_rules! refund_after_the_step_was_corrected {
    ($corrected:ident) => {{
        let journal = MemoryEventRepository::default();
        journal
            .persist::<wrong_step::Ledger>(&[paid_in_euros("B4", 80)], None)
            .await
            .unwrap();
        let wrong = Node::<wrong_step::Ledger>::over(&journal, 2);
        assert!(takes!(wrong, wrong_step::Command::Pay("A1", 5)));
        assert_eq!(wrong.journal.snapshots(), [(2, 1, "v1;Paid.2|Paid.1;Paid.2".to_owned())]);

        let corrected = Node::<$corrected::Ledger>::over(&journal, 2);
        let report = corrected
            .executor
            .execute(&id(), CommandId::generate(), $corrected::Command::Refund("B4"))
            .await
            .unwrap();
        report.events[0].payload.clone()
    }};
}

/// The corrected release has the same versions of events as the wrong one, so the first half of its snapshots is the
/// same and it trusts the state the wrong step built: 800. With the version of the state raised the history is read
/// through the corrected step: 8000.
#[tokio::test]
async fn a_corrected_step_rebuilds_the_state_only_with_a_raised_state_version() {
    let refund = refund_after_the_step_was_corrected!(cents);
    assert_eq!(
        refund,
        cents::LedgerEvent::Refunded(cents::Refunded {
            seat: "B4".into(),
            amount: 800
        }),
        "pins the WRONG refund: the state of the wrong step is trusted"
    );
    let refund = refund_after_the_step_was_corrected!(corrected_step);
    assert_eq!(
        refund,
        corrected_step::LedgerEvent::Refunded(corrected_step::Refunded {
            seat: "B4".into(),
            amount: 8000
        })
    );
}

fn paid_in_euros(seat: &str, euros: u64) -> SerializedEvent {
    let command_id = CommandId::generate();
    SerializedEvent {
        aggregate_id: id(),
        sequence: 1,
        aggregate_type: "ledger".into(),
        event_type: "Paid".into(),
        event_version: 1,
        command_id,
        correlation_id: command_id,
        recorded_at: chrono::DateTime::UNIX_EPOCH,
        payload: format!(r#"{{"seat":"{seat}","euros":{euros}}}"#),
        metadata: "{}".into(),
    }
}
