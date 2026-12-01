//! The event repository and the aggregate store over it on a real database: whole batches, snapshot revisions,
//! commits read back, upcasters, and a repository without an outbox.
use super::support::Database;
use crate::{CommandId, Delta, Ledger, SubsecRound, Utc, event_for, stamp};
use cqrsx_core::domain::aggregate::Aggregate;
use cqrsx_core::journal::{
    AggregateStore, PersistenceError, repository::EventRepository, serialized_event::SerializedEvent,
    snapshot::SerializedSnapshot, store::EventSourcedStore, upcaster::NumericVersionUpcaster,
};
use cqrsx_framework::postgres::event_repository::PostgresEventRepository;
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;

// Characterization of the open snapshot issue, not the desired future contract.
// Change this expectation when repairing doc/known_issues/cqrs_snapshot_event_reapplication.md.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct History {
    entries: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Appended(i32);

impl cqrsx_core::domain::event::Events for Appended {
    fn event_type(&self) -> &'static str {
        "Appended"
    }
    fn event_version(&self) -> &'static str {
        "1"
    }
}

impl Aggregate for History {
    const TYPE: &'static str = "snapshot_reapplication_characterization";
    type Id = String;
    type Command = i32;
    type Event = Appended;
    type Rejection = std::convert::Infallible;
    type Rules = ();

    fn apply(&mut self, event: Appended) {
        self.entries.push(event.0);
    }
}

impl cqrsx_core::domain::command::Decide<History> for i32 {
    fn decide(self, _: &History, _: &()) -> Result<Appended, std::convert::Infallible> {
        Ok(Appended(self))
    }
}

#[tokio::test]
async fn snapshot_command_applies_one_event_once() {
    let db = Database::new().await;
    let executor = crate::support::executor::<History>(&db.pool, 1, ());
    executor.execute(&"history".into(), CommandId::generate(), 7).await.unwrap();
    let store = EventSourcedStore::<_, History>::new(PostgresEventRepository::new(db.pool.clone()))
        .with_snapshots(std::num::NonZeroUsize::MIN);
    assert_eq!(store.load_events("history").await.unwrap().len(), 1);
    let context = store.load_aggregate("history").await.unwrap();
    assert_eq!(context.last_sequence, 1);
    assert_eq!(context.snapshot_revision, Some(1));
    assert_eq!(context.aggregate.entries, vec![7]);
    db.close().await;
}

/// A batch is written whole or not at all: one event of it on a taken sequence refuses the others with it.
#[tokio::test]
async fn a_batch_with_one_taken_sequence_writes_none_of_its_events() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    let ledger = uuid::Uuid::new_v4().to_string();
    assert!(repository.events::<Ledger>(&ledger).await.unwrap().is_empty());

    let history = [event_for(&ledger, 1, 10), event_for(&ledger, 2, -3)];
    repository.persist::<Ledger>(&history, None).await.unwrap();
    assert_eq!(repository.events::<Ledger>(&ledger).await.unwrap(), history);

    // Sequence 3 is free, sequence 2 is not.
    let overlapping = [event_for(&ledger, 3, 5), event_for(&ledger, 2, 8)];
    let refused = repository.persist::<Ledger>(&overlapping, None).await.unwrap_err();
    assert!(matches!(refused, PersistenceError::Conflict), "{refused}");
    assert_eq!(repository.events::<Ledger>(&ledger).await.unwrap(), history);
    db.close().await;
}

#[tokio::test]
async fn events_after_every_watermark_share_one_prepared_statement() {
    let db = Database::new().await;
    // One connection: every read below runs in the session whose prepared statements are listed.
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(db.pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let repository = PostgresEventRepository::new(pool.clone());
    let id = uuid::Uuid::new_v4().to_string();
    let events: Vec<_> = (1..=12).map(|sequence| event_for(&id, sequence, 1)).collect();
    repository.persist::<Ledger>(&events, None).await.unwrap();
    for after in 0..10 {
        let found = repository.events_after::<Ledger>(&id, after).await.unwrap();
        let sequences: Vec<_> = found.iter().map(|event| event.sequence).collect();
        assert_eq!(
            sequences,
            ((after + 1)..=12).collect::<Vec<_>>(),
            "exclusive lower bound {after}"
        );
    }
    // A watermark spliced into the text would leave one statement per watermark here.
    let prepared: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_prepared_statements
          WHERE statement LIKE '%sequence > %' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(prepared, 1);
    let bound: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_prepared_statements
          WHERE statement LIKE '%AND sequence > $3%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(bound, 1);
    pool.close().await;
    db.close().await;
}

/// Revision 1 creates the snapshot of an aggregate, each later revision replaces the one just before it; a revision
/// written over another than its predecessor is a conflict that leaves the stored snapshot as it was.
#[tokio::test]
async fn a_snapshot_revision_replaces_only_its_predecessor() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    let ledger = uuid::Uuid::new_v4().to_string();
    assert_eq!(repository.snapshot::<Ledger>(&ledger).await.unwrap(), None);
    let snapshot = |revision: usize, state: Ledger| SerializedSnapshot {
        aggregate_id: ledger.clone(),
        payload: serde_json::to_string(&state).unwrap(),
        last_sequence: 0,
        revision,
    };

    let created = snapshot(1, Ledger(vec![2, 3]));
    let replaced = snapshot(2, Ledger(vec![2, 3, -1]));
    for written in [&created, &replaced] {
        repository.persist::<Ledger>(&[], Some(written.clone())).await.unwrap();
        assert_eq!(repository.snapshot::<Ledger>(&ledger).await.unwrap().as_ref(), Some(written));
    }

    // Another revision 2 expects revision 1 in the table, which revision 2 has replaced already.
    let stale = repository
        .persist::<Ledger>(&[], Some(snapshot(2, Ledger(vec![9]))))
        .await
        .unwrap_err();
    assert!(matches!(stale, PersistenceError::Conflict), "{stale}");
    assert_eq!(repository.snapshot::<Ledger>(&ledger).await.unwrap(), Some(replaced));
    db.close().await;
}

/// Each commit of the store lands in PostgreSQL behind the ones before it, and the next load replays all of them.
#[tokio::test]
async fn every_commit_extends_the_history_the_next_load_replays() {
    let db = Database::new().await;
    let store = EventSourcedStore::<_, Ledger>::new(PostgresEventRepository::new(db.pool.clone()));
    let ledger = uuid::Uuid::new_v4().to_string();
    assert!(store.load_events(&ledger).await.unwrap().is_empty());

    let deltas = [4, -1, 9];
    for (committed, delta) in deltas.into_iter().enumerate() {
        let context = store.load_aggregate(&ledger).await.unwrap();
        assert_eq!(context.last_sequence, committed);
        assert_eq!(context.aggregate, Ledger(deltas[..committed].to_vec()));
        store.commit(vec![Delta(delta)], context, stamp(), &[]).await.unwrap();
        assert_eq!(store.load_events(&ledger).await.unwrap().len(), committed + 1);
    }
    let loaded = store.load_aggregate(&ledger).await.unwrap();
    assert_eq!((loaded.last_sequence, loaded.aggregate), (3, Ledger(deltas.to_vec())));
    db.close().await;
}

/// A label whose event is at version 2; version 1 of the event named its field `title`. The versions have one
/// component, as an upcaster writes its target version as given.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
struct Label {
    text: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Labelled {
    text: String,
}

impl cqrsx_core::domain::event::Events for Labelled {
    fn event_type(&self) -> &'static str {
        "labelled"
    }
    fn event_version(&self) -> &'static str {
        "2"
    }
}

impl Aggregate for Label {
    const TYPE: &'static str = "upcast_label";
    type Id = String;
    type Command = String;
    type Event = Labelled;
    type Rejection = std::convert::Infallible;
    type Rules = ();

    fn apply(&mut self, event: Labelled) {
        self.text = event.text;
    }
}

impl cqrsx_core::domain::command::Decide<Label> for String {
    fn decide(self, _: &Label, _: &()) -> Result<Labelled, std::convert::Infallible> {
        Ok(Labelled { text: self })
    }
}

/// An event stored in an older format reaches the aggregate through the store's upcaster, which gives it the current
/// version and shape.
#[tokio::test]
async fn an_upcaster_turns_a_stored_old_event_into_the_one_the_aggregate_applies() {
    let db = Database::new().await;
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, \
         correlation_id, recorded_at, payload, metadata) \
         VALUES ($1, 'legacy', 1, 'labelled', '1', gen_random_uuid(), gen_random_uuid(), now(), $2, '{}')",
    )
    .bind(Label::TYPE)
    .bind(json!({"title": "draft"}))
    .execute(&db.pool)
    .await
    .unwrap();
    let title_to_text =
        NumericVersionUpcaster::try_new("labelled", "2", Box::new(|old: Value| json!({"text": old["title"]}))).unwrap();
    let store = EventSourcedStore::<_, Label>::new(PostgresEventRepository::new(db.pool.clone()))
        .with_upcasters(vec![Box::new(title_to_text)]);

    let context = store.load_aggregate("legacy").await.unwrap();
    assert_eq!(context.aggregate.text, "draft");
    assert_eq!((context.last_sequence, context.snapshot_revision), (1, None));
    db.close().await;
}

#[tokio::test]
async fn a_repository_without_an_outbox_refuses_tasks_before_any_statement() {
    let pool = PgPoolOptions::new().connect_lazy("postgres://localhost/unused").unwrap();
    let repository = PostgresEventRepository::new(pool.clone());
    let event = SerializedEvent {
        aggregate_id: "a".into(),
        sequence: 1,
        aggregate_type: "history".into(),
        event_type: "delta".into(),
        event_version: "1".into(),
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: serde_json::json!(1).to_string(),
        metadata: serde_json::json!({}).to_string(),
    };
    let task = cqrsx_core::task::NewTask::from_payload(
        cqrsx_core::task::format::TaskFormat::try_new("notify", 1).unwrap(),
        serde_json::json!({}),
    )
    .unwrap();
    let error = repository
        .persist_with_tasks::<History>(&[event], None, &[task])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no outbox"), "{error}");
    assert_eq!(pool.size(), 0, "no connection was opened");
    pool.close().await;
}
