use super::*;
use cqrsx_core::command::{CommandError, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy};

#[tokio::test]
async fn snapshot_conflict_rolls_back_single_events_and_batches() {
    let db = Database::new().await;
    let repo = PostgresEventRepository::new(db.pool.clone());
    repo.persist::<Ledger>(
        &[event_for("a", 1, 4)],
        Some(SerializedSnapshot {
            aggregate_id: "a".into(),
            payload: json!([4]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
    )
    .await
    .unwrap();
    let before = database_state(&db.pool).await;
    for events in [vec![event_for("a", 2, 6)], vec![event_for("a", 2, 6), event_for("a", 3, 8)]] {
        assert!(matches!(
            repo.persist::<Ledger>(
                &events,
                Some(SerializedSnapshot {
                    aggregate_id: "a".into(),
                    payload: json!([4, 6]).to_string(),
                    last_sequence: 3,
                    revision: 3,
                    format: "v1|delta.1".into(),
                })
            )
            .await,
            Err(PersistenceError::Conflict)
        ));
        assert_eq!(database_state(&db.pool).await, before);
    }
    db.close().await;
}

#[tokio::test]
async fn snapshot_watermark_retains_tail_across_boundaries() {
    snapshot_histories(false).await;
}

#[tokio::test]
async fn snapshot_framework_commands_restore_the_full_history() {
    snapshot_histories(true).await;
}

async fn snapshot_histories(through_framework: bool) {
    let db = Database::new().await;
    for interval in [1, 2, 25] {
        for initial in [0, 3] {
            for count in [interval - 1, interval, interval + 1, interval * 3 + 1] {
                let id = format!("history-{interval}-{initial}-{count}");
                let repo = PostgresEventRepository::new(db.pool.clone());
                let seed: Vec<_> = (1..=initial).map(|i| event_for(&id, i, i as i32)).collect();
                repo.persist::<Ledger>(&seed, None).await.unwrap();
                let mut expected: Vec<i32> = (1..=initial as i32).collect();
                let mut watermark = 0;
                let mut version = 0;
                for size in [count, 1, interval + 2] {
                    let first = expected.len();
                    let changes: Vec<_> = (first + 1..=first + size).map(|i| i as i32).collect();
                    // A command commits one event of an aggregate: every change is a commit of its own, through the
                    // framework or straight to the store.
                    let commits: Vec<Vec<i32>> = changes.iter().map(|change| vec![*change]).collect();
                    for changes in commits {
                        let before = expected.len();
                        let store = EventSourcedStore::<_, Ledger>::new(PostgresEventRepository::new(db.pool.clone()))
                            .with_snapshots(std::num::NonZeroUsize::new(interval).unwrap());
                        if through_framework {
                            cqrsx_core::command::executor::StoreCommandExecutor::new(
                                store,
                                (),
                                cqrsx_core::command::retry::AggregateConflictRetryPolicy::default(),
                                cqrsx_core::command::locks::LockLimits::default(),
                            )
                            .execute(&id, CommandId::generate(), changes[0])
                            .await
                            .unwrap();
                        } else {
                            let context = store.load_aggregate(&id).await.unwrap();
                            store
                                .commit(changes.iter().map(|v| Delta(*v)).collect(), context, stamp(), &[])
                                .await
                                .unwrap();
                        }
                        expected.extend(changes);
                        if let Some(boundary) = (before + 1..=expected.len()).rfind(|n| n % interval == 0) {
                            watermark = boundary;
                            version += 1;
                        }
                        let snapshot = repo.snapshot::<Ledger>(&id).await.unwrap();
                        if watermark == 0 {
                            assert_eq!(snapshot, None);
                        } else {
                            assert_eq!(
                                snapshot,
                                Some(SerializedSnapshot {
                                    aggregate_id: id.clone(),
                                    payload: json!(&expected[..watermark]).to_string(),
                                    last_sequence: watermark,
                                    revision: version,
                                    format: "v1|delta.1".into(),
                                })
                            );
                        }
                        let store = EventSourcedStore::<_, Ledger>::new(PostgresEventRepository::new(db.pool.clone()))
                            .with_snapshots(std::num::NonZeroUsize::new(interval).unwrap());
                        let restored = store.load_aggregate(&id).await.unwrap();
                        let replay = EventSourcedStore::<_, Ledger>::new(PostgresEventRepository::new(db.pool.clone()))
                            .load_aggregate(&id)
                            .await
                            .unwrap();
                        assert_eq!(restored.aggregate.0, expected);
                        assert_eq!(replay.aggregate.0, expected);
                        assert_eq!(restored.last_sequence, expected.len());
                    }
                }
            }
        }
    }
    db.close().await;
}

#[tokio::test]
async fn incompatible_snapshot_falls_back_to_complete_history_in_postgres() {
    let db = Database::new().await;
    let repo = PostgresEventRepository::new(db.pool.clone());
    let events: Vec<_> = (1..=3).map(|i| event_for("legacy-snapshot", i, i as i32)).collect();
    repo.persist::<Ledger>(
        &events,
        Some(SerializedSnapshot {
            aggregate_id: "legacy-snapshot".into(),
            payload: json!({"legacy":"incompatible"}).to_string(),
            last_sequence: 3,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
    )
    .await
    .unwrap();
    let store = EventSourcedStore::<_, Ledger>::new(repo).with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
    let context = store.load_aggregate("legacy-snapshot").await.unwrap();
    assert_eq!(context.aggregate, Ledger(vec![1, 2, 3]));
    assert_eq!(context.last_sequence, 3);
    assert_eq!(context.snapshot_revision, Some(1));
    assert_eq!(context.aggregate_id, "legacy-snapshot");
    store.commit(vec![Delta(4)], context, stamp(), &[]).await.unwrap();
    let recovered = store.load_aggregate("legacy-snapshot").await.unwrap();
    assert_eq!(recovered.aggregate.0, [1, 2, 3, 4]);
    assert_eq!(recovered.snapshot_revision, Some(2));
    assert_eq!(recovered.last_sequence, 4);
    db.close().await;
}

#[tokio::test]
async fn both_adapters_use_explicit_snapshot_watermarks_for_insert_and_update() {
    let db = Database::new().await;
    for outbox in [false, true] {
        let id = format!("explicit-{outbox}");
        let repo = PostgresEventRepository::new(db.pool.clone());
        repo.persist::<Ledger>(&[event_for(&id, 1, 1)], None).await.unwrap();
        for sequence in [2, 3] {
            let update = Some(SerializedSnapshot {
                aggregate_id: id.clone(),
                payload: json!((1..sequence).collect::<Vec<_>>()).to_string(),
                last_sequence: sequence - 1,
                revision: sequence - 1,
                format: "v1|delta.1".into(),
            });
            let events = [event_for(&id, sequence, sequence as i32)];
            if outbox {
                PostgresEventRepositoryWithOutbox::new(db.pool.clone())
                    .persist::<Ledger>(&events, update)
                    .await
                    .unwrap();
            } else {
                repo.persist::<Ledger>(&events, update).await.unwrap();
            }
            let restored = EventSourcedStore::<_, Ledger>::new(PostgresEventRepository::new(db.pool.clone()))
                .with_snapshots(std::num::NonZeroUsize::new(2).unwrap())
                .load_aggregate(&id)
                .await
                .unwrap();
            assert_eq!(restored.aggregate.0, (1..=sequence as i32).collect::<Vec<_>>());
            assert_eq!(restored.last_sequence, sequence);
        }
    }
    db.close().await;
}

#[tokio::test]
async fn both_repositories_write_and_read_the_format_of_a_snapshot() {
    let db = Database::new().await;
    for outbox in [false, true] {
        let id = format!("format-{outbox}");
        let repo = PostgresEventRepository::new(db.pool.clone());
        let persist = |events: Vec<SerializedEvent>, snapshot: SerializedSnapshot| {
            let pool = db.pool.clone();
            async move {
                if outbox {
                    PostgresEventRepositoryWithOutbox::new(pool)
                        .persist::<Ledger>(&events, Some(snapshot))
                        .await
                } else {
                    PostgresEventRepository::new(pool)
                        .persist::<Ledger>(&events, Some(snapshot))
                        .await
                }
            }
        };
        let column = || async {
            sqlx::query_scalar::<_, String>("SELECT format FROM snapshots WHERE aggregate_type = $1 AND aggregate_id = $2")
                .bind(Ledger::TYPE)
                .bind(&id)
                .fetch_one(&db.pool)
                .await
                .unwrap()
        };
        // The insert: revision 1.
        let inserted = SerializedSnapshot {
            aggregate_id: id.clone(),
            payload: json!([1]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        };
        persist(vec![event_for(&id, 1, 1)], inserted.clone()).await.unwrap();
        assert_eq!(repo.snapshot::<Ledger>(&id).await.unwrap(), Some(inserted));
        assert_eq!(column().await, "v1|delta.1");
        // The update: revision 2 rewrites the format with the rest of the row.
        let updated = SerializedSnapshot {
            aggregate_id: id.clone(),
            payload: json!([1, 2]).to_string(),
            last_sequence: 2,
            revision: 2,
            format: "v2;delta.2|delta.1;delta.2".into(),
        };
        persist(vec![event_for(&id, 2, 2)], updated.clone()).await.unwrap();
        assert_eq!(repo.snapshot::<Ledger>(&id).await.unwrap(), Some(updated));
        assert_eq!(column().await, "v2;delta.2|delta.1;delta.2");
    }
    db.close().await;
}

/// Types of two releases of one application, with one `Aggregate::TYPE`: the first writes amounts in euros, the second
/// in cents, through a step from version 1 of `Paid`. The hall is the second kind of change: a new type of event.
mod releases {
    use super::*;
    use cqrsx_core::domain::event::{Events, event};
    use std::collections::BTreeMap;

    #[derive(Debug, thiserror::Error)]
    #[error("refused")]
    pub struct Refused;

    pub(super) mod euros {
        use super::*;

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Paid", version = 1, test = false)]
        pub(crate) struct Paid {
            pub(crate) seat: String,
            pub(crate) euros: u64,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Noted", version = 1, test = false)]
        pub(crate) struct Noted;
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Refunded", version = 1, test = false)]
        pub(crate) struct Refunded {
            pub(crate) seat: String,
            pub(crate) amount: u64,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
        pub(crate) enum LedgerEvent {
            Paid(Paid),
            Noted(Noted),
            Refunded(Refunded),
        }
        #[derive(Debug, Default, Clone, Serialize, Deserialize)]
        pub(crate) struct Ledger {
            pub(crate) paid: BTreeMap<String, u64>,
        }
        #[derive(Debug, Clone)]
        pub(crate) enum Command {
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
            const TYPE: &'static str = "release_ledger";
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

    pub(super) mod cents {
        use super::*;

        #[derive(Debug, Clone, PartialEq, Deserialize)]
        #[event(name = "Paid", version = 1, test = false)]
        pub(crate) struct PaidInEuros {
            pub(crate) seat: String,
            pub(crate) euros: u64,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Paid", version = 2, previous = PaidInEuros, test = false)]
        pub(crate) struct Paid {
            pub(crate) seat: String,
            pub(crate) cents: u64,
        }
        impl From<PaidInEuros> for Paid {
            fn from(old: PaidInEuros) -> Self {
                Self {
                    seat: old.seat,
                    cents: old.euros * 100,
                }
            }
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Noted", version = 1, test = false)]
        pub(crate) struct Noted;
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "Refunded", version = 1, test = false)]
        pub(crate) struct Refunded {
            pub(crate) seat: String,
            pub(crate) amount: u64,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
        pub(crate) enum LedgerEvent {
            Paid(Paid),
            Noted(Noted),
            Refunded(Refunded),
        }
        #[derive(Debug, Default, Clone, Serialize, Deserialize)]
        pub(crate) struct Ledger {
            pub(crate) paid: BTreeMap<String, u64>,
        }
        #[derive(Debug, Clone)]
        pub(crate) enum Command {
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
            const TYPE: &'static str = "release_ledger";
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

    pub(super) mod old_hall {
        use super::*;

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "SeatBooked", version = 1, test = false)]
        pub(crate) struct SeatBooked {
            pub(crate) seat: String,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
        pub(crate) enum HallEvent {
            SeatBooked(SeatBooked),
        }
        #[derive(Debug, Default, Clone, Serialize, Deserialize)]
        pub(crate) struct Hall {
            pub(crate) seats: BTreeMap<String, u32>,
        }
        #[derive(Debug, Clone)]
        pub(crate) struct Book(pub(crate) &'static str);
        impl Decide<Hall> for Book {
            fn decide(self, _: &Hall, _: &()) -> Result<HallEvent, Refused> {
                Ok(HallEvent::SeatBooked(SeatBooked { seat: self.0.into() }))
            }
        }
        impl Aggregate for Hall {
            const TYPE: &'static str = "release_hall";
            type Id = String;
            type Command = Book;
            type Event = HallEvent;
            type Rejection = Refused;
            type Rules = ();
            fn apply(&mut self, event: HallEvent) {
                let HallEvent::SeatBooked(SeatBooked { seat }) = event;
                self.seats.insert(seat, 1);
            }
        }
    }

    /// The new release adds the event `SeatMoved` and a count of the moves to the state.
    pub(super) mod new_hall {
        use super::*;

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "SeatBooked", version = 1, test = false)]
        pub(crate) struct SeatBooked {
            pub(crate) seat: String,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[event(name = "SeatMoved", version = 1, test = false)]
        pub(crate) struct SeatMoved {
            pub(crate) from: String,
            pub(crate) to: String,
        }
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
        pub(crate) enum HallEvent {
            SeatBooked(SeatBooked),
            SeatMoved(SeatMoved),
        }
        #[derive(Debug, Default, Clone, Serialize, Deserialize)]
        pub(crate) struct Hall {
            pub(crate) seats: BTreeMap<String, u32>,
            #[serde(default)]
            pub(crate) moves: u32,
        }
        #[derive(Debug, Clone)]
        pub(crate) enum Command {
            Book(&'static str),
            Move(&'static str, &'static str),
        }
        impl Decide<Hall> for Command {
            fn decide(self, _: &Hall, _: &()) -> Result<HallEvent, Refused> {
                Ok(match self {
                    Self::Book(seat) => HallEvent::SeatBooked(SeatBooked { seat: seat.into() }),
                    Self::Move(from, to) => HallEvent::SeatMoved(SeatMoved {
                        from: from.into(),
                        to: to.into(),
                    }),
                })
            }
        }
        impl Aggregate for Hall {
            const TYPE: &'static str = "release_hall";
            type Id = String;
            type Command = Command;
            type Event = HallEvent;
            type Rejection = Refused;
            type Rules = ();
            fn apply(&mut self, event: HallEvent) {
                match event {
                    HallEvent::SeatBooked(SeatBooked { seat }) => {
                        self.seats.insert(seat, 1);
                    }
                    HallEvent::SeatMoved(SeatMoved { from, to }) => {
                        self.seats.remove(&from);
                        self.seats.insert(to, 1);
                        self.moves += 1;
                    }
                }
            }
        }
    }
}

/// Runs the commands of a release as a node of its own: the store over a repository, with a snapshot every `every`
/// events.
fn node<R, A>(repository: R, every: usize) -> StoreCommandExecutor<A, EventSourcedStore<R, A>>
where
    R: EventRepository + Clone + 'static,
    A: Aggregate<Rules = ()> + 'static,
{
    StoreCommandExecutor::new(
        EventSourcedStore::<_, A>::new(repository).with_snapshots(std::num::NonZeroUsize::new(every).unwrap()),
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    )
}

/// Whether the node takes the command: `false` is `Unavailable`, the answer of a load that could not read the history.
macro_rules! takes {
    ($node:expr, $id:expr, $command:expr) => {
        match $node.execute($id, CommandId::generate(), $command).await {
            Ok(_) => true,
            Err(CommandError::Unavailable) => false,
            Err(other) => panic!("{other:?}"),
        }
    };
}

/// The scenarios of a new version of an event, a rollback and a new type of event on the repository `make` builds.
async fn the_scenarios_of_the_formats<R>(make: impl Fn() -> R, tag: &str)
where
    R: EventRepository + Clone + 'static,
{
    use releases::{cents, euros, new_hall, old_hall};
    let repository = make();

    // A new version of an event: the old release took 80 euros and wrote a snapshot; the new one replays through the
    // step, refunds 8000 cents and writes its own snapshot with the same commit; the old node then refuses.
    let id = format!("{tag}-new-version");
    let old = node::<_, euros::Ledger>(make(), 2);
    assert!(takes!(old, &id, euros::Command::Pay("B4", 80)));
    assert!(takes!(old, &id, euros::Command::Note));
    let stored = repository.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
    assert_eq!(
        (stored.last_sequence, stored.revision, stored.format.as_str()),
        (2, 1, "v1|Paid.1;Noted.1")
    );
    let new = node::<_, cents::Ledger>(make(), 2);
    let report = new
        .execute(&id, CommandId::generate(), cents::Command::Refund("B4"))
        .await
        .unwrap();
    assert_eq!(
        report.events[0].payload,
        cents::LedgerEvent::Refunded(cents::Refunded {
            seat: "B4".into(),
            amount: 8000
        })
    );
    let stored = repository.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
    assert_eq!(
        (stored.last_sequence, stored.revision, stored.format.as_str()),
        (3, 2, "v1;Paid.2|Paid.1;Noted.1;Refunded.1"),
        "the first commit after the replay writes the snapshot, though 3 is no multiple of 2"
    );
    assert!(takes!(new, &id, cents::Command::Pay("C1", 5000)));
    assert!(
        !takes!(old, &id, euros::Command::Note),
        "the old node does not read `Paid` of version 2"
    );

    // A rollback: the new release wrote a snapshot in cents and no event of a new version; the old release does not
    // use it and counts the amounts as it wrote them.
    let id = format!("{tag}-rollback");
    assert!(takes!(old, &id, euros::Command::Pay("B4", 80)));
    assert!(takes!(old, &id, euros::Command::Pay("A1", 30)));
    new.execute(&id, CommandId::generate(), cents::Command::Refund("B4"))
        .await
        .unwrap();
    let stored = repository.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
    assert_eq!(
        (stored.payload.as_str(), stored.last_sequence),
        (r#"{"paid":{"A1":3000}}"#, 3)
    );
    assert!(takes!(old, &id, euros::Command::Note));
    let stored = repository.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
    assert_eq!(
        (stored.payload.as_str(), stored.last_sequence, stored.revision),
        (r#"{"paid":{"A1":30}}"#, 4, 3),
        "euros, as the old release counts them"
    );

    // A new type of event under the snapshot: the old node does not use it, reads the history and refuses; the new
    // field of the state is whole.
    let id = format!("{tag}-hall");
    let new = node::<_, new_hall::Hall>(make(), 1);
    assert!(takes!(new, &id, new_hall::Command::Book("B4")));
    assert!(takes!(new, &id, new_hall::Command::Move("B4", "C1")));
    let stored = repository.snapshot::<new_hall::Hall>(&id).await.unwrap().unwrap();
    assert_eq!(stored.format, "v1|SeatBooked.1;SeatMoved.1");
    let old = node::<_, old_hall::Hall>(make(), 1);
    assert!(!takes!(old, &id, old_hall::Book("A1")));
    let state = EventSourcedStore::<_, new_hall::Hall>::new(make())
        .with_snapshots(std::num::NonZeroUsize::new(1).unwrap())
        .load_aggregate(&id)
        .await
        .unwrap()
        .aggregate;
    assert_eq!((state.moves, state.seats.len()), (1, 1));
}

#[tokio::test]
async fn the_format_of_a_snapshot_decides_its_use_on_both_repositories() {
    let db = Database::new().await;
    the_scenarios_of_the_formats(|| PostgresEventRepository::new(db.pool.clone()), "plain").await;
    the_scenarios_of_the_formats(|| PostgresEventRepositoryWithOutbox::new(db.pool.clone()), "outbox").await;
    db.close().await;
}

/// The nodes of two releases commit events of one aggregate: by turns, then in the same instants. Each commit writes a
/// snapshot under the next revision, no write fails on a revision, and the row carries the format of a writer.
async fn two_releases_write_one_aggregate<R>(make: impl Fn() -> R, tag: &str)
where
    R: EventRepository + Clone + Send + Sync + 'static,
{
    use releases::{cents, euros};
    let id = format!("{tag}-mixed");
    let (old_half, new_half) = ("v1|", "v1;Paid.2|");
    let reader = make();
    let old = node::<_, euros::Ledger>(make(), 1);
    let new = node::<_, cents::Ledger>(make(), 1);
    for (turn, seat) in ["S0", "S1", "S2", "S3"].into_iter().enumerate() {
        assert!(takes!(old, &id, euros::Command::Pay(seat, 10)));
        let stored = reader.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
        assert_eq!((stored.revision, stored.last_sequence), (2 * turn + 1, 2 * turn + 1));
        assert!(stored.format.starts_with(old_half), "{}", stored.format);

        new.execute(&id, CommandId::generate(), cents::Command::Refund(seat))
            .await
            .unwrap();
        let stored = reader.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
        assert_eq!((stored.revision, stored.last_sequence), (2 * turn + 2, 2 * turn + 2));
        assert!(stored.format.starts_with(new_half), "{}", stored.format);
    }
    // In the same instants: a payment of the old release and a refund of the new one on each round. The refund is
    // taken or refused by what the payment has done by then; no write is lost, and every commit that wrote an event
    // wrote its snapshot under the next revision.
    for round in 0..8 {
        let seat = ["S0", "S1", "S2", "S3"][round % 4];
        let barrier = Arc::new(Barrier::new(2));
        let mut writers = JoinSet::new();
        let (old, new) = (node::<_, euros::Ledger>(make(), 1), node::<_, cents::Ledger>(make(), 1));
        let (writer_id, writer_barrier) = (id.clone(), barrier.clone());
        writers.spawn(async move {
            writer_barrier.wait().await;
            old.execute(&writer_id, CommandId::generate(), euros::Command::Pay(seat, 10))
                .await
                .is_ok()
        });
        let writer_id = id.clone();
        writers.spawn(async move {
            barrier.wait().await;
            match new
                .execute(&writer_id, CommandId::generate(), cents::Command::Refund(seat))
                .await
            {
                Ok(_) | Err(CommandError::Rejected(_)) => true,
                Err(other) => panic!("{other:?}"),
            }
        });
        while let Some(result) = writers.join_next().await {
            assert!(result.unwrap(), "round {round}");
        }
        let stored = reader.snapshot::<euros::Ledger>(&id).await.unwrap().unwrap();
        let events = reader.events::<euros::Ledger>(&id).await.unwrap().len();
        assert_eq!(stored.last_sequence, events, "round {round}");
        assert_eq!(
            stored.revision, events,
            "one snapshot per commit, each under the next revision"
        );
        assert!(
            stored.format.starts_with(old_half) || stored.format.starts_with(new_half),
            "{}",
            stored.format
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_stores_of_different_formats_replace_each_others_snapshots_under_the_next_revision() {
    let db = Database::new().await;
    two_releases_write_one_aggregate(|| PostgresEventRepository::new(db.pool.clone()), "plain").await;
    two_releases_write_one_aggregate(|| PostgresEventRepositoryWithOutbox::new(db.pool.clone()), "outbox").await;
    db.close().await;
}
