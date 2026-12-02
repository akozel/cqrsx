use super::*;

#[tokio::test]
async fn outbox_snapshot_conflict_publishes_no_orphan_task() {
    let db = Database::new().await;
    let repo = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    repo.persist::<Ledger>(
        &[event_for("a", 1, 10)],
        Some(SerializedSnapshot {
            aggregate_id: "a".into(),
            payload: json!([10]).to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|delta.1".into(),
        }),
    )
    .await
    .unwrap();
    let before = database_state(&db.pool).await;
    let task = new_task();
    let result = repo
        .persist_with_tasks::<Ledger>(
            &[event_for("a", 2, 20)],
            Some(SerializedSnapshot {
                aggregate_id: "a".into(),
                payload: json!([10, 20]).to_string(),
                last_sequence: 3,
                revision: 3,
                format: "v1|delta.1".into(),
            }),
            &[task],
        )
        .await;
    assert!(matches!(result, Err(PersistenceError::Conflict)));
    assert_eq!(
        database_state(&db.pool).await,
        before,
        "snapshot conflict must not publish orphan tasks"
    );
    db.close().await;
}

#[tokio::test]
async fn an_event_conflict_rolls_back_an_otherwise_valid_snapshot_update_and_tasks() {
    let db = Database::new().await;
    let reader = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    reader
        .persist::<TestAggregate>(
            &[event("rollback-snapshot", 1)],
            Some(SerializedSnapshot {
                aggregate_id: "rollback-snapshot".into(),
                payload: json!({"state": "initial"}).to_string(),
                last_sequence: 1,
                revision: 1,
                format: "v1|recorded.1".into(),
            }),
        )
        .await
        .unwrap();
    reader
        .persist::<TestAggregate>(&[event("rollback-snapshot", 2)], None)
        .await
        .unwrap();
    let before = reader.snapshot::<TestAggregate>("rollback-snapshot").await.unwrap();
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let repository_tasks = vec![new_task()];
    let result = repository
        .persist_with_tasks::<TestAggregate>(
            &[event("rollback-snapshot", 2)],
            Some(SerializedSnapshot {
                aggregate_id: "rollback-snapshot".into(),
                payload: json!({"state": "uncommitted"}).to_string(),
                last_sequence: 2,
                revision: 2,
                format: "v1|recorded.1".into(),
            }),
            &repository_tasks,
        )
        .await;
    assert!(matches!(result, Err(PersistenceError::Conflict)));
    assert_eq!(reader.snapshot::<TestAggregate>("rollback-snapshot").await.unwrap(), before);
    assert_eq!(reader.events::<TestAggregate>("rollback-snapshot").await.unwrap().len(), 2);
    let task_count: i64 = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(task_count, 0);
    db.close().await;
}

#[tokio::test]
async fn rolls_back_events_and_outbox_when_snapshot_lock_is_stale() {
    let database = Database::new().await;
    let repository = PostgresEventRepositoryWithOutbox::new(database.pool.clone());
    let initial_snapshot = json!({ "state": "initial" });

    repository
        .persist::<StreamAggregate>(
            &[serialized_event(1, "first")],
            Some(SerializedSnapshot {
                aggregate_id: AGGREGATE_ID.to_owned(),
                payload: initial_snapshot.to_string(),
                last_sequence: 1,
                revision: 1,
                format: "v1|recorded.1".into(),
            }),
        )
        .await
        .expect("initial snapshot must persist");
    let result = repository
        .persist::<StreamAggregate>(
            &[serialized_event(2, "second")],
            Some(SerializedSnapshot {
                aggregate_id: AGGREGATE_ID.to_owned(),
                payload: json!({ "state": "stale" }).to_string(),
                last_sequence: 3,
                revision: 3,
                format: "v1|recorded.1".into(),
            }),
        )
        .await;

    assert!(matches!(result, Err(PersistenceError::Conflict)));
    assert_eq!(row_count(&database.pool, "events").await, 1);
    assert_eq!(row_count(&database.pool, "transactional_outbox").await, 0);
    assert_eq!(
        repository
            .snapshot::<StreamAggregate>(AGGREGATE_ID)
            .await
            .expect("snapshot must load"),
        Some(SerializedSnapshot {
            aggregate_id: AGGREGATE_ID.to_owned(),
            payload: initial_snapshot.to_string(),
            last_sequence: 1,
            revision: 1,
            format: "v1|recorded.1".into(),
        })
    );

    database.close().await;
}

#[tokio::test]
async fn a_conflict_is_recognised_by_the_table_whatever_the_keys_are_called() {
    let db = Database::new().await;
    sqlx::raw_sql(
        "ALTER TABLE events RENAME CONSTRAINT events_pkey TO pk_events; ALTER TABLE snapshots RENAME CONSTRAINT snapshots_pkey TO pk_snapshots",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let repo = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let first_snapshot = |sequence: usize| SerializedSnapshot {
        aggregate_id: "a".into(),
        payload: json!([sequence]).to_string(),
        last_sequence: sequence,
        revision: 1,
        format: "v1|delta.1".into(),
    };
    // The taken event key, with a first snapshot: the event insert raises the unique violation.
    repo.persist::<Ledger>(&[event_for("a", 1, 10)], None).await.unwrap();
    assert!(matches!(
        repo.persist_with_tasks::<Ledger>(&[event_for("a", 1, 20)], Some(first_snapshot(1)), &[new_task()])
            .await,
        Err(PersistenceError::Conflict)
    ));
    // The taken snapshot key, with a free event key: only the snapshot insert raises the unique violation.
    sqlx::query(
        "INSERT INTO snapshots (aggregate_type, aggregate_id, last_sequence, revision, format, payload) VALUES ($1, 'a', 2, 1, 'v1|delta.1', '[]')",
    )
    .bind(Ledger::TYPE)
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(matches!(
        repo.persist_with_tasks::<Ledger>(&[event_for("a", 2, 30)], Some(first_snapshot(2)), &[new_task()])
            .await,
        Err(PersistenceError::Conflict)
    ));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 1, "both losers rolled back");
    db.close().await;
}
