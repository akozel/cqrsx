use std::collections::HashMap;
use {
    chrono::{SubsecRound, Utc},
    cqrsx_core::command::metadata::CommandMetadata,
    cqrsx_core::command::{CommandError, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy},
    cqrsx_core::domain::command::CommandId,
    cqrsx_core::domain::event::EventEnvelope,
    cqrsx_core::journal::AggregateStore,
    cqrsx_core::journal::repository::EventRepository,
    cqrsx_core::journal::serialized_event::SerializedEvent,
    cqrsx_core::journal::store::EventSourcedStore,
    cqrsx_core::memory::event_repository::MemoryEventRepository,
};

mod snapshots {
    use super::*;
    use proptest::prelude::*;
    use {crate::support::ledger::*, crate::support::property_config};
    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_snapshot_histories_match_prefix_model(interval in 1usize..26, initial in 0usize..8, framework in any::<bool>(), batches in prop::collection::vec(prop::collection::vec(0i32..30,0..12),1..20)) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let repo=MemoryEventRepository::default();
                let mut model=vec![1;initial];
                let seed:Vec<_>=model.iter().enumerate().map(|(i,v)|SerializedEvent::try_from(&EventEnvelope::<Ledger>{aggregate_id:"history".into(),sequence:i+1,command_id:CommandId::generate(),correlation_id:CommandId::generate(),recorded_at:Utc::now().trunc_subsecs(6),payload:LedgerEvent::Delta(Delta(*v)),metadata:HashMap::new()}).unwrap()).collect();
                repo.persist::<Ledger>(&seed,None).await.unwrap();
                let (mut watermark,mut version)=(0,0);
                for batch in batches {
                    // A command commits one event of an aggregate: every value is a commit of its own, through the
                    // framework or straight to the store.
                    let commits:Vec<Vec<i32>>=batch.iter().map(|v|vec![*v]).collect();
                    for batch in commits {
                        let before=model.len();
                        let store=EventSourcedStore::<_,Ledger>::new(repo.clone()).with_snapshots(std::num::NonZeroUsize::new(interval).unwrap());
                        if framework { StoreCommandExecutor::new(store,Services::default(),AggregateConflictRetryPolicy::default(),LockLimits::default()).execute(&"history".into(),CommandId::generate(),Command::Adjust(batch[0])).await.unwrap(); }
                        else { let context=store.load_aggregate("history").await.unwrap(); store.commit(batch.iter().map(|v|LedgerEvent::Delta(Delta(*v))).collect(), context, crate::support::stamp(HashMap::new()), &[]).await.unwrap(); }
                        model.extend(batch);
                        let boundaries:Vec<_>=(before+1..=model.len()).filter(|n|n%interval==0).collect();
                        if let Some(last)=boundaries.last() { watermark = *last;version+=1; }
                        let snapshot=repo.snapshot::<Ledger>("history").await.unwrap();
                        if watermark==0 { assert!(snapshot.is_none()); } else { let snapshot=snapshot.unwrap(); assert_eq!(serde_json::from_str::<serde_json::Value>(&snapshot.payload).unwrap(),serde_json::json!({"history":&model[..watermark], "balance":model[..watermark].iter().map(|v|i64::from(*v)).sum::<i64>()})); assert_eq!(snapshot.last_sequence,watermark);assert_eq!(snapshot.revision,version); }
                        let restored=EventSourcedStore::<_,Ledger>::new(repo.clone()).with_snapshots(std::num::NonZeroUsize::new(interval).unwrap()).load_aggregate("history").await.unwrap();
                        let replay=EventSourcedStore::<_,Ledger>::new(repo.clone()).load_aggregate("history").await.unwrap();
                        assert_eq!(restored.aggregate.history,model);assert_eq!(replay.aggregate.history,model);
                        assert_eq!(restored.aggregate.balance,model.iter().map(|v|i64::from(*v)).sum::<i64>());
                        assert_eq!(restored.last_sequence,model.len());
                    }
                }
            });
        }
    }
}
mod memory {
    use super::*;
    use proptest::prelude::*;
    use {crate::support::ledger::*, crate::support::property_config};

    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_command_histories_match_independent_balance_model(
            history in prop::collection::vec((0usize..3, -20i32..21, ".{0,12}"), 0..45)
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let store = EventSourcedStore::<_, Ledger>::new(MemoryEventRepository::default());
                let framework = StoreCommandExecutor::new(store.clone(), Services::default(), AggregateConflictRetryPolicy::default(), LockLimits::default());
                let mut balances = [0i64; 3];
                let mut accepted: [Vec<i32>; 3] = Default::default();
                let mut metadata_history: [Vec<HashMap<String,String>>; 3] = Default::default();
                let mut command_ids: [Vec<CommandId>; 3] = Default::default();
                for (id, delta, trace) in history {
                    let key = format!("account-{id}");
                    let candidate = balances[id] + i64::from(delta);
                    let valid = candidate >= 0;
                    let metadata = HashMap::from([("trace".into(), trace)]);
                    let command_id = CommandId::generate();
                    let result = framework.execute_with_metadata(&key, command_id, Command::Adjust(delta), CommandMetadata::default().with_entries(metadata.clone())).await;
                    if valid {
                        result.unwrap(); balances[id] = candidate;
                        metadata_history[id].push(metadata);
                        command_ids[id].push(command_id);
                        accepted[id].push(delta);
                    } else { assert!(matches!(result, Err(CommandError::Rejected(Rejected)))); }
                    for other in 0..3 {
                        let other_key = format!("account-{other}");
                        let context = store.load_aggregate(&other_key).await.unwrap();
                        assert_eq!(context.aggregate.balance, balances[other]);
                        assert_eq!(context.aggregate.history, accepted[other]);
                        assert_eq!(context.last_sequence, accepted[other].len());
                        let envelopes = store.load_events(&other_key).await.unwrap();
                        for (i, envelope) in envelopes.iter().enumerate() {
                            assert_eq!(envelope.aggregate_id, other_key); assert_eq!(envelope.sequence, i+1);
                            assert_eq!(envelope.payload, LedgerEvent::Delta(Delta(accepted[other][i])));
                            assert_eq!(envelope.metadata, metadata_history[other][i]);
                            assert_eq!((envelope.command_id, envelope.correlation_id), (command_ids[other][i], command_ids[other][i]));
                        }
                    }
                }
            });
        }
    }
}

mod chain {
    use super::*;
    use crate::projection::support::{Logged, delta, old_delta, panicking_delta};
    use crate::support::ledger::{Command, Delta, Ledger, LedgerEvent, Services};
    use std::num::NonZeroUsize;

    async fn journal() -> MemoryEventRepository {
        let repo = MemoryEventRepository::default();
        repo.persist::<Ledger>(&[old_delta("k", 1), delta("k", 2, 5)], None)
            .await
            .unwrap();
        repo
    }

    #[tokio::test]
    async fn a_store_reads_an_event_of_an_older_version_as_the_current_one_in_the_aggregate_and_the_event_list() {
        let store = EventSourcedStore::<_, Ledger>::new(journal().await);
        let events = store.load_events("k").await.unwrap();
        assert_eq!(
            events
                .iter()
                .map(|event| (event.sequence, event.payload.clone()))
                .collect::<Vec<_>>(),
            [(1, LedgerEvent::Delta(Delta(0))), (2, LedgerEvent::Delta(Delta(5)))]
        );
        let context = store.load_aggregate("k").await.unwrap();
        assert_eq!(
            (context.aggregate.balance, context.aggregate.history.clone()),
            (5, vec![0, 5])
        );
    }

    #[tokio::test]
    async fn a_panic_of_a_step_fails_the_command_of_its_aggregate_and_no_other() {
        let logged = Logged::capture();
        let repo = MemoryEventRepository::default();
        repo.persist::<Ledger>(&[panicking_delta("broken", 1), delta("sound", 1, 5)], None)
            .await
            .unwrap();
        let executor = StoreCommandExecutor::new(
            EventSourcedStore::<_, Ledger>::new(repo.clone()),
            Services::default(),
            AggregateConflictRetryPolicy::default(),
            LockLimits::default(),
        );
        let result = executor
            .execute(&"broken".to_owned(), CommandId::generate(), Command::Adjust(1))
            .await;
        assert_eq!(result, Err(CommandError::Unavailable));
        executor
            .execute(&"sound".to_owned(), CommandId::generate(), Command::Adjust(1))
            .await
            .unwrap();
        let lines = logged.lines();
        let failed: Vec<&String> = lines
            .iter()
            .filter(|line| line.contains("command execution failed"))
            .collect();
        assert_eq!(failed.len(), 1, "{lines:?}");
        for field in ["decode=\"panic\"", "event_type=\"delta\"", "event_version=1"] {
            assert!(failed[0].contains(field), "missing {field}: {failed:?}");
        }
        assert_eq!(repo.events::<Ledger>("sound").await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_cloned_store_reads_the_same_journal_and_keeps_its_policy() {
        let store = EventSourcedStore::<_, Ledger>::new(journal().await).with_snapshots(NonZeroUsize::new(3).unwrap());
        let clone = store.clone();
        assert_eq!(format!("{clone:?}"), format!("{store:?}"));
        assert!(format!("{clone:?}").contains("Every(3)"));
        assert_eq!(clone.load_aggregate("k").await.unwrap().aggregate.history, [0, 5]);
        // A commit through the clone is visible through the original: one journal.
        let context = clone.load_aggregate("k").await.unwrap();
        clone
            .commit(
                vec![LedgerEvent::Delta(Delta(2))],
                context,
                crate::support::stamp(HashMap::new()),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(store.load_aggregate("k").await.unwrap().aggregate.history, [0, 5, 2]);
    }
}

mod versions {
    use super::*;
    use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
    use cqrsx_core::journal::PersistenceError;

    /// An event written by hand whose version is zero, which no store keeps.
    #[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Unversioned;
    impl Events for Unversioned {
        fn event_type(&self) -> &'static str {
            "unversioned"
        }
        fn event_version(&self) -> i32 {
            0
        }
    }

    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Shelf;
    struct Shelve;
    #[derive(Debug, thiserror::Error)]
    #[error("never rejected")]
    struct NeverRejected;
    impl Aggregate for Shelf {
        const TYPE: &'static str = "shelf";
        type Id = String;
        type Command = Shelve;
        type Event = Unversioned;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: Unversioned) {}
    }
    impl Decide<Shelf> for Shelve {
        fn decide(self, _: &Shelf, _: &()) -> Result<Unversioned, NeverRejected> {
            Ok(Unversioned)
        }
    }

    #[tokio::test]
    async fn a_commit_of_an_event_whose_version_is_not_positive_is_refused_and_writes_nothing() {
        let repo = MemoryEventRepository::default();
        let store = EventSourcedStore::<_, Shelf>::new(repo.clone());
        let context = store.load_aggregate("s").await.unwrap();
        let result = store
            .commit(vec![Unversioned], context, crate::support::stamp(HashMap::new()), &[])
            .await;
        assert!(matches!(result, Err(PersistenceError::Unexpected(_))));
        assert!(repo.events::<Shelf>("s").await.unwrap().is_empty());
    }
}
