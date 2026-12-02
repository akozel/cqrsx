//! Rows of events and snapshots written straight into the tables, as another writer of the same schema leaves them:
//! they keep their formats when read back, load from the snapshot and its tail, and the next commit continues them.
use super::support::{Database, parse_json};
use cqrsx_core::{
    command::metadata::CommandMetadata,
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::Events,
    },
    journal::{AggregateStore, repository::EventRepository, store::EventSourcedStore},
};
use cqrsx_framework::postgres::event_repository::PostgresEventRepository;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;
use uuid::Uuid;

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct State {
    pub value: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Event {
    ValueSet { value: i64 },
}

impl Events for Event {
    fn event_type(&self) -> &'static str {
        "ValueSet"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

impl Aggregate for State {
    const TYPE: &'static str = "stored_journal";
    type Id = String;
    type Command = i64;
    type Event = Event;
    type Rejection = std::convert::Infallible;
    type Rules = ();
    fn apply(&mut self, event: Event) {
        let Event::ValueSet { value } = event;
        self.value = value;
    }
}
impl Decide<State> for i64 {
    fn decide(self, _: &State, _: &()) -> Result<Event, std::convert::Infallible> {
        Ok(Event::ValueSet { value: self })
    }
}

#[tokio::test]
async fn stored_rows_keep_their_formats_load_from_snapshot_and_tail_and_continue() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/stored_journal.json")).unwrap();
    let db = Database::new().await;
    for event in fixture["events"].as_array().unwrap() {
        sqlx::query("INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, metadata) VALUES ($1,$2,$3,$4,$5,gen_random_uuid(),gen_random_uuid(),now(),$6,$7)")
            .bind(event["aggregate_type"].as_str().unwrap())
            .bind(event["aggregate_id"].as_str().unwrap())
            .bind(event["sequence"].as_i64().unwrap())
            .bind(event["event_type"].as_str().unwrap())
            .bind(i32::try_from(event["event_version"].as_i64().unwrap()).unwrap())
            .bind(&event["payload"]).bind(&event["metadata"])
            .execute(&db.pool).await.unwrap();
    }
    for snapshot in fixture["snapshots"].as_array().unwrap() {
        sqlx::query(
            "INSERT INTO snapshots (aggregate_type, aggregate_id, last_sequence, revision, format, payload) VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(snapshot["aggregate_type"].as_str().unwrap())
        .bind(snapshot["aggregate_id"].as_str().unwrap())
        .bind(snapshot["last_sequence"].as_i64().unwrap())
        .bind(snapshot["revision"].as_i64().unwrap())
        .bind(snapshot["format"].as_str().unwrap())
        .bind(&snapshot["payload"])
        .execute(&db.pool)
        .await
        .unwrap();
    }
    for (id, value, sequence, snapshot) in [("old", 30, 3, 1), ("shared", 40, 4, 2), ("local", 7, 3, 1)] {
        let repository = PostgresEventRepository::new(db.pool.clone());
        let stored = repository.events::<State>(id).await.unwrap();
        for event in stored {
            let found = json!({"aggregate_type":event.aggregate_type,"aggregate_id":event.aggregate_id,"sequence":event.sequence,"event_type":event.event_type,"event_version":event.event_version,"payload":parse_json(&event.payload),"metadata":parse_json(&event.metadata)});
            let expected = fixture["events"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["aggregate_id"] == id && e["sequence"] == found["sequence"])
                .unwrap();
            assert_eq!(&found, expected);
        }
        let store = EventSourcedStore::<_, State>::new(repository).with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
        let context = store.load_aggregate(id).await.unwrap();
        assert_eq!(context.aggregate.value, value);
        assert_eq!(context.last_sequence, sequence);
        assert_eq!(context.snapshot_revision, Some(snapshot));
        assert_eq!(store.load_events(id).await.unwrap().len(), sequence);
        let events_only = EventSourcedStore::<_, State>::new(PostgresEventRepository::new(db.pool.clone()));
        assert_eq!(events_only.load_aggregate(id).await.unwrap().aggregate.value, value);
    }
    let store = EventSourcedStore::<_, State>::new(PostgresEventRepository::new(db.pool.clone()))
        .with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
    let framework = cqrsx_core::command::executor::StoreCommandExecutor::new(
        store,
        (),
        cqrsx_core::command::retry::AggregateConflictRetryPolicy::default(),
        cqrsx_core::command::locks::LockLimits::default(),
    );
    let command_id = CommandId::generate();
    framework
        .execute_with_metadata(
            &"old".into(),
            command_id,
            50,
            CommandMetadata::default().with_entries([("origin", "next-commit")]),
        )
        .await
        .unwrap();
    let row = sqlx::query("SELECT * FROM events WHERE aggregate_id = 'old' AND sequence = 4")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("aggregate_type"), State::TYPE);
    assert_eq!(row.get::<String, _>("event_type"), "ValueSet");
    assert_eq!(row.get::<i32, _>("event_version"), 1);
    assert_eq!(row.get::<Value, _>("payload"), json!({"ValueSet":{"value":50}}));
    assert_eq!(row.get::<Value, _>("metadata"), json!({"origin":"next-commit"}));
    assert_eq!(row.get::<Uuid, _>("command_id"), Uuid::from(command_id));
    assert_eq!(row.get::<Uuid, _>("correlation_id"), Uuid::from(command_id));
    let store = EventSourcedStore::<_, State>::new(PostgresEventRepository::new(db.pool.clone()))
        .with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
    let context = store.load_aggregate("old").await.unwrap();
    assert_eq!(context.aggregate.value, 50);
    assert_eq!(context.last_sequence, 4);
    assert_eq!(context.snapshot_revision, Some(2));
    db.close().await;
}
