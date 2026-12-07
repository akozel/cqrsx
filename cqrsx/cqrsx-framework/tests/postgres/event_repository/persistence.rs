use super::*;
use cqrsx_core::journal::feed::Position;

#[tokio::test]
async fn statement_and_deferred_commit_failures_restore_full_database_state() {
    let db = Database::new().await;
    let repo = PostgresEventRepository::new(db.pool.clone());
    repo.persist::<Ledger>(
        &[event_for("existing", 1, 4)],
        Some(SerializedSnapshot {
            aggregate_id: "existing".into(),
            payload: json!([4]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
    )
    .await
    .unwrap();
    // A second event that violates a CHECK must roll back the first event too.
    sqlx::query("ALTER TABLE events ADD CONSTRAINT reject_payload CHECK (payload::text <> '99')")
        .execute(&db.pool)
        .await
        .unwrap();
    let before = database_state(&db.pool).await;
    assert!(matches!(
        repo.persist::<Ledger>(&[event_for("batch", 1, 2), event_for("batch", 2, 99)], None)
            .await,
        Err(PersistenceError::Unexpected(_))
    ));
    assert_eq!(database_state(&db.pool).await, before);
    sqlx::query("ALTER TABLE snapshots ADD CONSTRAINT reject_snapshot CHECK (payload::text <> '[99]')")
        .execute(&db.pool)
        .await
        .unwrap();
    for (id, version, sequence) in [("new", 1, 1), ("existing", 2, 2)] {
        assert!(
            repo.persist::<Ledger>(
                &[event_for(id, sequence, 3)],
                Some(SerializedSnapshot {
                    aggregate_id: id.into(),
                    payload: json!([99]).to_string(),
                    last_sequence: version,
                    revision: version,
                    format: "v1|delta.1".into(),
                })
            )
            .await
            .is_err()
        );
        assert_eq!(database_state(&db.pool).await, before);
    }
    sqlx::raw_sql("CREATE FUNCTION reject_event_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='deferred failure'; END $$; CREATE CONSTRAINT TRIGGER reject_event_commit AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_event_commit();").execute(&db.pool).await.unwrap();
    for snapshot in [
        None,
        Some(SerializedSnapshot {
            aggregate_id: String::from("deferred"),
            payload: json!([3]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
        Some(SerializedSnapshot {
            aggregate_id: "existing".into(),
            payload: json!([4, 3]).to_string(),
            last_sequence: 2,
            revision: 2,
            format: "v1|delta.1".into(),
        }),
    ] {
        let id = snapshot.as_ref().map_or("deferred", |s| s.aggregate_id.as_str());
        let sequence = if id == "existing" { 2 } else { 1 };
        assert!(matches!(
            repo.persist::<Ledger>(&[event_for(id, sequence, 3)], snapshot).await,
            Err(PersistenceError::Unexpected(_))
        ));
        assert_eq!(database_state(&db.pool).await, before);
    }
    for snapshot in [
        None,
        Some(SerializedSnapshot {
            aggregate_id: String::from("deferred"),
            payload: json!([3]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
        Some(SerializedSnapshot {
            aggregate_id: String::from("existing"),
            payload: json!([4, 3]).to_string(),
            last_sequence: 2,
            revision: 2,
            format: "v1|delta.1".into(),
        }),
    ] {
        let id = snapshot.as_ref().map_or("deferred", |s| s.aggregate_id.as_str());
        let sequence = if id == "existing" { 2 } else { 1 };
        let result = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
            .persist_with_tasks::<Ledger>(&[event_for(id, sequence, 3)], snapshot, &[new_task()])
            .await;
        let Err(PersistenceError::Unexpected(error)) = result else {
            panic!("deferred COMMIT failure must remain technical")
        };
        let sqlx::Error::Database(error) = error
            .downcast_ref::<cqrsx_core::diagnostics::StorageFailure>()
            .unwrap()
            .cause()
            .downcast_ref::<sqlx::Error>()
            .unwrap()
        else {
            panic!("retain SQLSTATE cause")
        };
        assert_eq!(error.code().as_deref(), Some("40001"));
        assert_eq!(database_state(&db.pool).await, before);
    }
    sqlx::query("DROP TRIGGER reject_event_commit ON events")
        .execute(&db.pool)
        .await
        .unwrap();
    repo.persist::<Ledger>(&[event_for("usable", 1, 1)], None).await.unwrap();
    db.close().await;
}

#[tokio::test]
async fn cancellation_while_blocked_rolls_back_and_pool_can_be_reused() {
    let db = Database::new().await;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(db.pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let before = database_state(&db.pool).await;
    let mut lock = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE snapshots IN SHARE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let repository = PostgresEventRepository::new(pool.clone());
    let mut task = tokio::spawn(async move {
        repository
            .persist::<Ledger>(
                &[event_for("cancelled", 1, 1)],
                Some(SerializedSnapshot {
                    aggregate_id: "cancelled".into(),
                    payload: json!([1]).to_string(),
                    last_sequence: 1,
                    revision: 1,
                    format: "v1|delta.1".into(),
                }),
            )
            .await
    });
    wait_for_blocked_queries(&db.pool, "INSERT INTO snapshots", 1).await;
    task.abort();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), &mut task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    lock.commit().await.unwrap();
    // Acquiring the only connection waits for SQLx's queued rollback to finish.
    sqlx::query("SELECT 1").execute(&pool).await.unwrap();
    assert_eq!(database_state(&db.pool).await, before);
    PostgresEventRepository::new(pool.clone())
        .persist::<Ledger>(&[event_for("next", 1, 2)], None)
        .await
        .unwrap();
    pool.close().await;
    db.close().await;
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn bigint_sequences_and_snapshot_versions_round_trip_without_narrowing() {
    let db = Database::new().await;
    let repo = PostgresEventRepository::new(db.pool.clone());
    for sequence in [i32::MAX as usize, i32::MAX as usize + 1, i64::MAX as usize] {
        let id = format!("number-{sequence}");
        let event = event_for(&id, sequence, 1);
        repo.persist::<Ledger>(
            std::slice::from_ref(&event),
            Some(SerializedSnapshot {
                aggregate_id: id.clone(),
                payload: json!([1]).to_string(),
                last_sequence: sequence,
                revision: 1,
                format: "v1|delta.1".into(),
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            repo.events::<Ledger>(&id).await.unwrap().as_slice(),
            std::slice::from_ref(&event)
        );
        assert_eq!(repo.events_after::<Ledger>(&id, sequence - 1).await.unwrap(), [event]);
        assert!(repo.events_after::<Ledger>(&id, sequence).await.unwrap().is_empty());
        let snapshot = repo.snapshot::<Ledger>(&id).await.unwrap().unwrap();
        assert_eq!(snapshot.last_sequence, sequence);
        // Seed only the previous version, without constructing an enormous history.
        sqlx::query("UPDATE snapshots SET revision=$1 WHERE aggregate_id=$2")
            .bind(i64::try_from(sequence - 1).unwrap())
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
        repo.persist::<Ledger>(
            &[],
            Some(SerializedSnapshot {
                aggregate_id: id.clone(),
                payload: json!([2]).to_string(),
                last_sequence: sequence,
                revision: sequence,
                format: "v1|delta.1".into(),
            }),
        )
        .await
        .unwrap();
        assert_eq!(repo.snapshot::<Ledger>(&id).await.unwrap().unwrap().revision, sequence);
    }
    let before = database_state(&db.pool).await;
    assert!(matches!(
        repo.persist::<Ledger>(
            &[event_for("zero-version", 1, 1)],
            Some(SerializedSnapshot {
                aggregate_id: "zero-version".into(),
                payload: json!([]).to_string(),
                last_sequence: 0,
                revision: 0,
                format: "v1|delta.1".into(),
            })
        )
        .await,
        Err(PersistenceError::Unexpected(_))
    ));
    assert_eq!(database_state(&db.pool).await, before);
    let overflow = i64::MAX as usize + 1;
    for sequence in [overflow, usize::MAX] {
        for events in [
            vec![event_for("invalid", sequence, 1)],
            vec![event_for("invalid", 1, 1), event_for("invalid", sequence, 2)],
        ] {
            assert!(matches!(
                repo.persist::<Ledger>(&events, None).await,
                Err(PersistenceError::Unexpected(_))
            ));
            assert_eq!(database_state(&db.pool).await, before);
        }
        assert!(matches!(
            repo.persist::<Ledger>(
                &[event_for("invalid", 1, 1)],
                Some(SerializedSnapshot {
                    aggregate_id: "invalid".into(),
                    payload: json!([]).to_string(),
                    last_sequence: sequence,
                    revision: sequence,
                    format: "v1|delta.1".into(),
                })
            )
            .await,
            Err(PersistenceError::Unexpected(_))
        ));
        assert!(matches!(
            repo.events_after::<Ledger>("invalid", sequence).await,
            Err(PersistenceError::Unexpected(_))
        ));
        assert_eq!(database_state(&db.pool).await, before);
    }
    db.close().await;
}

#[tokio::test]
async fn the_event_repository_tells_its_conflicts_from_unrelated_unique_constraints() {
    let db = Database::new().await;
    sqlx::raw_sql("CREATE UNIQUE INDEX unrelated_event ON events (event_type); CREATE UNIQUE INDEX unrelated_snapshot ON snapshots ((payload::text));").execute(&db.pool).await.unwrap();
    let repo = PostgresEventRepository::new(db.pool.clone());
    let snapshot = |id: &str| {
        Some(SerializedSnapshot {
            aggregate_id: id.into(),
            payload: json!([1]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        })
    };
    repo.persist::<Ledger>(&[event_for("one", 1, 1)], snapshot("one"))
        .await
        .unwrap();
    // A write without a snapshot that breaks any unique key of `events` writes nothing and is a conflict.
    assert!(matches!(
        repo.persist::<Ledger>(&[event_for("two", 1, 2)], None).await,
        Err(PersistenceError::Conflict)
    ));
    assert!(matches!(
        repo.persist::<Ledger>(&[event_for("one", 1, 1)], None).await,
        Err(PersistenceError::Conflict)
    ));
    sqlx::query("DROP INDEX unrelated_event").execute(&db.pool).await.unwrap();
    assert!(matches!(
        repo.persist::<Ledger>(&[event_for("two", 1, 2)], snapshot("two")).await,
        Err(PersistenceError::Unexpected(_))
    ));
    assert!(repo.events::<Ledger>("two").await.unwrap().is_empty());
    assert!(matches!(
        repo.persist::<Ledger>(&[event_for("one", 2, 2)], snapshot("one")).await,
        Err(PersistenceError::Conflict)
    ));
    assert_eq!(repo.events::<Ledger>("one").await.unwrap(), [event_for("one", 1, 1)]);
    assert_eq!(repo.snapshot::<Ledger>("one").await.unwrap().unwrap().revision, 1);
    sqlx::query("DROP INDEX unrelated_snapshot").execute(&db.pool).await.unwrap();
    db.close().await;
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn every_out_of_range_write_field_is_rejected_before_acquiring_a_connection() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .unwrap();
    pool.close().await;
    let repo = PostgresEventRepository::new(pool);
    let event = |sequence| SerializedEvent {
        aggregate_id: "range".into(),
        sequence,
        aggregate_type: Ledger::TYPE.into(),
        event_type: "event".into(),
        event_version: 1,
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: serde_json::json!({}).to_string(),
        metadata: serde_json::json!({}).to_string(),
    };
    let overflow = i64::MAX as usize + 1;
    for (events, snapshot) in [
        (vec![event(1), event(overflow)], None),
        (
            vec![event(1)],
            Some(SerializedSnapshot {
                aggregate_id: "range".into(),
                payload: serde_json::json!({}).to_string(),
                last_sequence: overflow,
                revision: 1,
                format: "v1|delta.1".into(),
            }),
        ),
        (
            vec![event(1)],
            Some(SerializedSnapshot {
                aggregate_id: "range".into(),
                payload: serde_json::json!({}).to_string(),
                last_sequence: 1,
                revision: overflow,
                format: "v1|delta.1".into(),
            }),
        ),
    ] {
        assert!(
            matches!(repo.persist::<Ledger>(&events,snapshot).await,Err(PersistenceError::Unexpected(source)) if source.is::<std::num::TryFromIntError>())
        );
    }
}

#[tokio::test]
async fn the_command_id_the_chain_and_the_time_of_an_event_are_columns_that_every_read_returns_unchanged() {
    let db = Database::new().await;
    let repo = PostgresEventRepository::new(db.pool.clone());
    let event = SerializedEvent {
        aggregate_id: "stamped".into(),
        sequence: 1,
        aggregate_type: Ledger::TYPE.into(),
        event_type: "delta".into(),
        event_version: 1,
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: json!(5).to_string(),
        metadata: json!({"tenant": "acme", "trace_id": "t-1"}).to_string(),
    };
    repo.persist::<Ledger>(std::slice::from_ref(&event), None).await.unwrap();
    assert_eq!(repo.events::<Ledger>("stamped").await.unwrap(), std::slice::from_ref(&event));
    assert_eq!(
        repo.events_after::<Ledger>("stamped", 0).await.unwrap(),
        std::slice::from_ref(&event)
    );
    let feed = repo.feed_after::<Ledger>(Position::START, 10).await.unwrap();
    assert_eq!(
        feed.into_iter().map(|entry| entry.event).collect::<Vec<_>>(),
        std::slice::from_ref(&event)
    );
    let stored = sqlx::query("SELECT command_id, correlation_id, recorded_at, metadata::jsonb AS metadata FROM events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(stored.get::<Uuid, _>("command_id"), Uuid::from(event.command_id));
    assert_eq!(stored.get::<Uuid, _>("correlation_id"), Uuid::from(event.correlation_id));
    assert_eq!(stored.get::<DateTime<Utc>, _>("recorded_at"), event.recorded_at);
    assert_eq!(
        stored.get::<Value, _>("metadata"),
        json!({"tenant": "acme", "trace_id": "t-1"}),
        "the metadata column holds the application's map and nothing else"
    );
    db.close().await;
}

/// The JSON of an event, of its metadata and of a snapshot is stored as the core wrote it, on both write paths and on the
/// insert and the update of a snapshot: bound as text and cast to `json`, it is checked and kept. A `jsonb` on the way
/// would sort the keys and add spaces.
#[tokio::test]
async fn the_json_text_is_stored_and_read_back_as_written_on_both_write_paths() {
    let db = Database::new().await;
    let payload = r#"{"zeta":1,"alpha":{"b":2,"a":3}}"#;
    let metadata = r#"{"trace":"t-1","tenant":"acme"}"#;
    let state = r#"{"zeta":[1,2],"alpha":"x"}"#;
    let written = |id: &str, sequence: usize| SerializedEvent {
        payload: payload.to_owned(),
        metadata: metadata.to_owned(),
        ..event(id, sequence)
    };
    let snapshot = |id: &str, revision: usize| SerializedSnapshot {
        aggregate_id: id.to_owned(),
        payload: state.to_owned(),
        last_sequence: revision,
        revision,
        format: "v1|recorded.1".into(),
    };
    let repo = PostgresEventRepository::new(db.pool.clone());
    let outbox = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    for revision in [1, 2] {
        repo.persist::<TestAggregate>(&[written("plain", revision)], Some(snapshot("plain", revision)))
            .await
            .unwrap();
        outbox
            .persist_with_tasks::<TestAggregate>(
                &[written("outbox", revision)],
                Some(snapshot("outbox", revision)),
                &[new_task()],
            )
            .await
            .unwrap();
    }
    for id in ["plain", "outbox"] {
        let stored: Vec<(String, String)> =
            sqlx::query_as("SELECT payload::text, metadata::text FROM events WHERE aggregate_id = $1 ORDER BY sequence")
                .bind(id)
                .fetch_all(&db.pool)
                .await
                .unwrap();
        assert_eq!(
            stored,
            vec![(payload.to_owned(), metadata.to_owned()); 2],
            "the events of {id}"
        );
        let stored_state: String = sqlx::query_scalar("SELECT payload::text FROM snapshots WHERE aggregate_id = $1")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(stored_state, state, "the snapshot of {id}");
        let read: Vec<(String, String)> = repo
            .events::<TestAggregate>(id)
            .await
            .unwrap()
            .into_iter()
            .map(|event| (event.payload, event.metadata))
            .collect();
        assert_eq!(read, stored, "the events of {id} read back as written");
        assert_eq!(repo.snapshot::<TestAggregate>(id).await.unwrap().unwrap().payload, state);
    }
    db.close().await;
}
