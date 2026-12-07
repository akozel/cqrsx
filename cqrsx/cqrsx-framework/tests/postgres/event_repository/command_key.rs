//! The unique key of the journal over a command of an aggregate: the same writes give the same answers and the same
//! journal in memory and in PostgreSQL, a refused write leaves nothing behind, and the event of a command is found by
//! one indexed query.
use super::*;
use cqrsx_core::memory::event_repository::MemoryEventRepository;

/// A command id of a name: the same in every run, so that two journals can be compared.
fn command(n: u128) -> CommandId {
    CommandId::from(Uuid::from_u128(n))
}

/// The event `sequence` of aggregate `id`, written by `command_id`.
fn by(command_id: CommandId, id: &str, sequence: usize) -> SerializedEvent {
    SerializedEvent {
        command_id,
        ..event_for(id, sequence, 1)
    }
}

/// How a write ended, by kind: the answers of two stores are compared, not their texts.
fn outcome(result: &Result<(), PersistenceError>) -> &'static str {
    match *result {
        Ok(()) => "written",
        Err(PersistenceError::Conflict) => "conflict",
        Err(_) => "failed",
    }
}

/// What a journal answered to the scenario and what it holds afterwards.
#[derive(Debug, PartialEq)]
struct Journal {
    answers: Vec<(&'static str, String)>,
    /// `(type, aggregate, sequence, command)` of every event, by type and aggregate in order.
    events: Vec<(&'static str, String, usize, CommandId)>,
}

/// The one scenario of the unique key (C2, C8), run over every repository.
async fn the_scenario_of_the_unique_key(repository: &impl EventRepository) -> Journal {
    let (x, y, z, w) = (command(1), command(2), command(3), command(4));
    let mut answers = Vec::new();
    // A command of its own on an aggregate is written once.
    answers.push((
        "x writes a:1",
        outcome(&repository.persist::<Ledger>(&[by(x, "a", 1)], None).await).to_owned(),
    ));
    // The same command again on the same aggregate, at another sequence: refused.
    answers.push((
        "x again on a:2",
        outcome(&repository.persist::<Ledger>(&[by(x, "a", 2)], None).await).to_owned(),
    ));
    // The same command on another aggregate, and on an aggregate of another type with the same id: written.
    answers.push((
        "x on b:1",
        outcome(&repository.persist::<Ledger>(&[by(x, "b", 1)], None).await).to_owned(),
    ));
    answers.push((
        "x on a:1 of the other type",
        outcome(&repository.persist::<OtherLedger>(&[by(x, "a", 1)], None).await).to_owned(),
    ));
    // The taken sequence still conflicts, for any command.
    answers.push((
        "w on a:1",
        outcome(&repository.persist::<Ledger>(&[by(w, "a", 1)], None).await).to_owned(),
    ));
    answers.push((
        "z writes c:1",
        outcome(&repository.persist::<Ledger>(&[by(z, "c", 1)], None).await).to_owned(),
    ));
    // The lookup.
    for (what, found) in [
        ("x of a", repository.sequence_of_command::<Ledger>("a", x).await),
        ("x of b", repository.sequence_of_command::<Ledger>("b", x).await),
        ("y of c", repository.sequence_of_command::<Ledger>("c", y).await),
        ("z of c", repository.sequence_of_command::<Ledger>("c", z).await),
        ("w of a", repository.sequence_of_command::<Ledger>("a", w).await),
        (
            "x of an aggregate without events",
            repository.sequence_of_command::<Ledger>("d", x).await,
        ),
        (
            "x of a in the other type",
            repository.sequence_of_command::<OtherLedger>("a", x).await,
        ),
        (
            "x of b in the other type",
            repository.sequence_of_command::<OtherLedger>("b", x).await,
        ),
    ] {
        answers.push((what, format!("{:?}", found.unwrap())));
    }
    let mut events = Vec::new();
    for id in ["a", "b", "c", "d"] {
        for event in repository.events::<Ledger>(id).await.unwrap() {
            events.push((Ledger::TYPE, event.aggregate_id, event.sequence, event.command_id));
        }
        for event in repository.events::<OtherLedger>(id).await.unwrap() {
            events.push((OtherLedger::TYPE, event.aggregate_id, event.sequence, event.command_id));
        }
    }
    Journal { answers, events }
}

#[tokio::test]
async fn the_memory_journal_and_both_postgres_repositories_keep_one_event_of_an_aggregate_per_command_alike() {
    let in_memory = the_scenario_of_the_unique_key(&MemoryEventRepository::default()).await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    let in_postgres = the_scenario_of_the_unique_key(&PostgresEventRepository::new(plain.pool.clone())).await;
    let in_postgres_with_outbox =
        the_scenario_of_the_unique_key(&PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone())).await;

    let expected = Journal {
        answers: vec![
            ("x writes a:1", "written".into()),
            ("x again on a:2", "conflict".into()),
            ("x on b:1", "written".into()),
            ("x on a:1 of the other type", "written".into()),
            ("w on a:1", "conflict".into()),
            ("z writes c:1", "written".into()),
            ("x of a", "Some(1)".into()),
            ("x of b", "Some(1)".into()),
            ("y of c", "None".into()),
            ("z of c", "Some(1)".into()),
            ("w of a", "None".into()),
            ("x of an aggregate without events", "None".into()),
            ("x of a in the other type", "Some(1)".into()),
            ("x of b in the other type", "None".into()),
        ],
        events: vec![
            (Ledger::TYPE, "a".into(), 1, command(1)),
            (OtherLedger::TYPE, "a".into(), 1, command(1)),
            (Ledger::TYPE, "b".into(), 1, command(1)),
            (Ledger::TYPE, "c".into(), 1, command(3)),
        ],
    };
    assert_eq!(in_memory, expected);
    assert_eq!(in_postgres, expected);
    assert_eq!(in_postgres_with_outbox, expected);
    plain.close().await;
    with_outbox.close().await;
}

/// Two events of one command in one write (C8): refused as a conflict with nothing written, the first of them included.
async fn two_events_of_one_command_conflict(repository: &impl EventRepository) -> Journal {
    let y = command(2);
    let answers = vec![(
        "y writes c:1 and c:2",
        outcome(&repository.persist::<Ledger>(&[by(y, "c", 1), by(y, "c", 2)], None).await).to_owned(),
    )];
    let events = repository
        .events::<Ledger>("c")
        .await
        .unwrap()
        .into_iter()
        .map(|event| (Ledger::TYPE, event.aggregate_id, event.sequence, event.command_id))
        .collect();
    Journal { answers, events }
}

#[tokio::test]
async fn two_events_of_one_command_in_one_write_conflict_in_memory_and_in_postgres_and_write_nothing() {
    let expected = Journal {
        answers: vec![("y writes c:1 and c:2", "conflict".into())],
        events: vec![],
    };
    assert_eq!(
        two_events_of_one_command_conflict(&MemoryEventRepository::default()).await,
        expected
    );
    let db = Database::new().await;
    let before = database_state(&db.pool).await;
    assert_eq!(
        two_events_of_one_command_conflict(&PostgresEventRepository::new(db.pool.clone())).await,
        expected
    );
    assert_eq!(database_state(&db.pool).await, before);
    // The repository with an outbox writes one event at a time and refuses a batch before any write.
    let with_outbox = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    assert_eq!(
        two_events_of_one_command_conflict(&with_outbox).await.answers,
        [("y writes c:1 and c:2", "failed".to_owned())]
    );
    assert_eq!(database_state(&db.pool).await, before);
    db.close().await;
}

/// A write that repeats a command of its aggregate leaves nothing behind: no event, no snapshot (a first one or the
/// next version), no task.
async fn a_repeated_command_writes_nothing(repository: &impl EventRepository, pool: &PgPool, tasks: &[NewTask]) {
    let snapshot = |last_sequence: usize, revision: usize| SerializedSnapshot {
        aggregate_id: "a".into(),
        payload: json!([last_sequence]).to_string(),
        last_sequence,
        revision,
        format: "v1|delta.1".into(),
    };
    let x = command(1);
    let write = |event, snapshot_update, tasks: &[NewTask]| {
        let tasks = tasks.to_vec();
        async move {
            outcome(
                &repository
                    .persist_with_tasks::<Ledger>(&[event], snapshot_update, &tasks)
                    .await,
            )
        }
    };
    assert_eq!(write(by(x, "a", 1), None, &[]).await, "written");
    let before = database_state(pool).await;
    // Without a snapshot, then with the first snapshot.
    assert_eq!(write(by(x, "a", 2), None, tasks).await, "conflict");
    assert_eq!(database_state(pool).await, before, "no snapshot");
    assert_eq!(write(by(x, "a", 2), Some(snapshot(2, 1)), tasks).await, "conflict");
    assert_eq!(database_state(pool).await, before, "a first snapshot");
    // With the update of a snapshot that stands.
    assert_eq!(write(by(command(2), "a", 2), Some(snapshot(2, 1)), &[]).await, "written");
    let before = database_state(pool).await;
    assert_eq!(write(by(x, "a", 3), Some(snapshot(3, 2)), tasks).await, "conflict");
    assert_eq!(database_state(pool).await, before, "the next version of a snapshot");
    assert_eq!(write(by(command(3), "a", 3), Some(snapshot(3, 2)), tasks).await, "written");
}

#[tokio::test]
async fn a_repeated_command_writes_no_event_snapshot_or_task_in_either_postgres_repository() {
    let db = Database::new().await;
    a_repeated_command_writes_nothing(&PostgresEventRepository::new(db.pool.clone()), &db.pool, &[]).await;
    db.close().await;
    let db = Database::new().await;
    a_repeated_command_writes_nothing(
        &PostgresEventRepositoryWithOutbox::new(db.pool.clone()),
        &db.pool,
        &[new_task()],
    )
    .await;
    db.close().await;
}

#[tokio::test]
async fn the_event_of_a_command_is_found_below_the_snapshot_and_on_its_own_aggregate_only() {
    let db = Database::new().await;
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let store = EventSourcedStore::<_, Ledger>::new(repository.clone()).with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
    let mut commands = Vec::new();
    for value in [1, 2, 3] {
        let context = store.load_aggregate("a").await.unwrap();
        let stamp = stamp();
        commands.push(stamp.command_id);
        store.commit(vec![Delta(value)], context, stamp, &[]).await.unwrap();
    }
    assert_eq!(repository.snapshot::<Ledger>("a").await.unwrap().unwrap().last_sequence, 2);
    for (index, command_id) in commands.iter().enumerate() {
        let expected = Some(index + 1);
        assert_eq!(store.sequence_of_command("a", *command_id).await.unwrap(), expected);
        assert_eq!(
            repository.sequence_of_command::<Ledger>("a", *command_id).await.unwrap(),
            expected
        );
        assert_eq!(
            PostgresEventRepository::new(db.pool.clone())
                .sequence_of_command::<Ledger>("a", *command_id)
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            store.sequence_of_command("b", *command_id).await.unwrap(),
            None,
            "another aggregate"
        );
        assert_eq!(
            repository.sequence_of_command::<OtherLedger>("a", *command_id).await.unwrap(),
            None,
            "another type with the same id"
        );
    }
    assert_eq!(store.sequence_of_command("a", CommandId::generate()).await.unwrap(), None);
    db.close().await;
}

/// The lookup is one read of the index of the commands, not a scan, over a journal of some size.
#[tokio::test]
async fn the_lookup_of_a_command_reads_the_unique_index() {
    let db = Database::new().await;
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, \
         correlation_id, recorded_at, payload, metadata) \
         SELECT 'contract_ledger', 'ledger-' || (n / 100), n % 100, 'delta', 1, gen_random_uuid(), gen_random_uuid(), \
                now(), '1', '{}' \
           FROM generate_series(1, 20000) AS n",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE events").execute(&db.pool).await.unwrap();
    let (id, command_id): (String, Uuid) =
        sqlx::query_as("SELECT aggregate_id, command_id FROM events WHERE aggregate_type = 'contract_ledger' LIMIT 1 OFFSET 777")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let plan: Value = sqlx::query_scalar(&format!(
        "EXPLAIN (FORMAT JSON) SELECT sequence FROM events \
         WHERE aggregate_type = 'contract_ledger' AND aggregate_id = '{id}' AND command_id = '{command_id}'"
    ))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let text = plan.to_string();
    assert!(text.contains("events_command_idx"), "{text}");
    assert!(!text.contains("Seq Scan"), "{text}");
    db.close().await;
}
