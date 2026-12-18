//! The saved history of one aggregate: error categories of both adapters, ids and types kept apart, decoding
//! and the chain of versions on load.
use super::*;
use cqrsx_core::diagnostics::StorageFailure;
use cqrsx_framework::postgres::event_repository::PostgresEventRepository;

/// The driver's own error inside the `StorageFailure` that wraps it.
fn driver_error<'e>(error: &'e (dyn std::error::Error + Send + Sync + 'static)) -> Option<&'e sqlx::Error> {
    error.downcast_ref::<StorageFailure>()?.cause().downcast_ref::<sqlx::Error>()
}

fn assert_sql_error(error: &PersistenceError, decode: bool) {
    match (error, decode) {
        (PersistenceError::Unexpected(source), false) | (PersistenceError::Deserialization(source), true) => {
            assert!(driver_error(&**source).is_some())
        }
        _ => panic!("incorrect history error category: {error:?}"),
    }
}

#[tokio::test]
async fn both_adapters_report_missing_tables_and_row_decode_failures() {
    let db = Database::new().await;
    for decode in [false, true] {
        if decode {
            sqlx::raw_sql(EVENT_STORE_SCHEMA).execute(&db.pool).await.unwrap();
            PostgresEventRepository::new(db.pool.clone())
                .persist::<TestAggregate>(&[event("fault", 1)], None)
                .await
                .unwrap();
            sqlx::raw_sql("ALTER TABLE events RENAME TO valid_events; CREATE VIEW events AS SELECT aggregate_type,aggregate_id,sequence,event_type,event_version,command_id,correlation_id,recorded_at,payload,NULL::json AS metadata FROM valid_events").execute(&db.pool).await.unwrap();
        } else {
            sqlx::query("DROP TABLE events").execute(&db.pool).await.unwrap();
        }
        let plain = PostgresEventRepository::new(db.pool.clone())
            .events::<TestAggregate>("fault")
            .await;
        assert_sql_error(&plain.unwrap_err(), decode);
        let outbox = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
            .events::<TestAggregate>("fault")
            .await;
        assert_sql_error(&outbox.unwrap_err(), decode);
    }
    db.close().await;
}

mod contracts {
    use super::*;
    use cqrsx_core::domain::event::event;

    /// The renaming of a thing as the journal first stored it: `{"title": …}`.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "renamed", version = 1, test = false)]
    struct RenamedV1 {
        title: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "renamed", version = 2, previous = RenamedV1, test = false)]
    struct Renamed {
        text: String,
    }

    impl From<RenamedV1> for Renamed {
        fn from(v1: RenamedV1) -> Self {
            Self { text: v1.title }
        }
    }

    /// A unit struct: its payload is `null`.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "opened", version = 1, test = false)]
    struct Opened;

    /// Tuple structs: their payload is a number and a string.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "counted", version = 1, test = false)]
    struct Counted(i64);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "labelled", version = 1, test = false)]
    struct Labelled(String);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    enum ChainedEvent {
        Renamed(Renamed),
        Opened(Opened),
        Counted(Counted),
        Labelled(Labelled),
    }

    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Chained {
        events: Vec<ChainedEvent>,
    }

    impl Aggregate for Chained {
        const TYPE: &'static str = "chained_history";
        type Id = String;
        type Command = ();
        type Event = ChainedEvent;
        type Rejection = Rejected;
        type Rules = ();
        fn apply(&mut self, event: ChainedEvent) {
            self.events.push(event);
        }
    }

    impl Decide<Chained> for () {
        fn decide(self, _: &Chained, _: &()) -> Result<ChainedEvent, Rejected> {
            Ok(ChainedEvent::Opened(Opened))
        }
    }

    /// An event of version 1 inserted by hand loads as the current version through `repository`, beside events of the
    /// other shapes written by the store; the `json` column keeps and returns `null`, a number and a string.
    async fn reads_as_the_current_version<R: EventRepository>(pool: &PgPool, repository: R, id: &str) {
        sqlx::query(
            "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, \
             correlation_id, recorded_at, payload, metadata) \
             VALUES ($1, $2, 1, 'renamed', 1, $3, $3, now(), $4::json, '{}'::json)",
        )
        .bind(Chained::TYPE)
        .bind(id)
        .bind(Uuid::new_v4())
        .bind(r#"{"title":"draft"}"#)
        .execute(pool)
        .await
        .unwrap();
        let store = EventSourcedStore::<_, Chained>::new(repository);
        let written = [
            ChainedEvent::Opened(Opened),
            ChainedEvent::Counted(Counted(-7)),
            ChainedEvent::Labelled(Labelled("gate".into())),
        ];
        for event in &written {
            let context = store.load_aggregate(id).await.unwrap();
            store.commit(vec![event.clone()], context, stamp(), &[]).await.unwrap();
        }
        let expected: Vec<ChainedEvent> = [ChainedEvent::Renamed(Renamed { text: "draft".into() })]
            .into_iter()
            .chain(written)
            .collect();
        let loaded: Vec<ChainedEvent> = store
            .load_events(id)
            .await
            .unwrap()
            .into_iter()
            .map(|envelope| envelope.payload)
            .collect();
        assert_eq!(loaded, expected);
        assert_eq!(store.load_aggregate(id).await.unwrap().aggregate.events, expected);
        let stored: Vec<String> = sqlx::query_scalar(
            "SELECT payload::text FROM events WHERE aggregate_type = $1 AND aggregate_id = $2 ORDER BY sequence",
        )
        .bind(Chained::TYPE)
        .bind(id)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(stored, [r#"{"title":"draft"}"#, "null", "-7", r#""gate""#]);
        sqlx::query("UPDATE events SET event_version = 999 WHERE aggregate_type = $1 AND aggregate_id = $2")
            .bind(Chained::TYPE)
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        assert!(matches!(
            store.load_aggregate(id).await,
            Err(cqrsx_core::journal::PersistenceError::Deserialization(_))
        ));
    }

    #[tokio::test]
    async fn a_stored_event_of_an_older_version_loads_as_the_current_one_through_both_repositories() {
        let db = Database::new().await;
        reads_as_the_current_version(&db.pool, PostgresEventRepository::new(db.pool.clone()), "plain").await;
        reads_as_the_current_version(&db.pool, PostgresEventRepositoryWithOutbox::new(db.pool.clone()), "outbox").await;
        db.close().await;
    }
    #[tokio::test]
    async fn histories_keep_ids_and_types_apart_and_a_broken_row_fails_the_load() {
        let db = Database::new().await;
        let repo = PostgresEventRepository::new(db.pool.clone());
        assert!(repo.events::<Ledger>("empty").await.unwrap().is_empty());
        let mut expected = HashMap::new();
        for id in ["one", "two"] {
            let events: Vec<_> = (1..=5).map(|i| event_for(id, i, i as i32)).collect();
            repo.persist::<Ledger>(&events, None).await.unwrap();
            expected.insert(id.to_owned(), events);
        }
        repo.persist::<OtherLedger>(&[event_for("one", 1, 999)], None).await.unwrap();
        for id in ["one", "two"] {
            assert_eq!(repo.events::<Ledger>(id).await.unwrap(), expected[id]);
            assert_eq!(repo.events_after::<Ledger>(id, 3).await.unwrap(), expected[id][3..]);
        }
        assert_eq!(
            repo.events::<OtherLedger>("one").await.unwrap()[0].aggregate_type,
            OtherLedger::TYPE
        );
        sqlx::query("UPDATE events SET payload = '{}'::json WHERE aggregate_type=$1 AND aggregate_id='one' AND sequence=2")
            .bind(Ledger::TYPE)
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(matches!(
            EventSourcedStore::<_, Ledger>::new(repo).load_aggregate("one").await,
            Err(cqrsx_core::journal::PersistenceError::Deserialization(_))
        ));
        db.close().await;
    }
}
