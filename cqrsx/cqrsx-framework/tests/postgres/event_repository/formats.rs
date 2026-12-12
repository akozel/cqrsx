//! The stored formats of a journal: the same answer in memory and in PostgreSQL, in the order of the port, from what is
//! committed, in databases of every collation.
use super::*;
use cqrsx_core::memory::event_repository::MemoryEventRepository;
use proptest::{
    collection::vec,
    test_runner::{Config, TestRunner},
};
use sqlx::postgres::PgConnectOptions;
use std::{collections::BTreeSet, sync::Mutex};

/// A stub of an aggregate type: only its name matters to the journal.
macro_rules! stub_aggregates {
    ($($name:ident = $type:literal),*) => {$(
        #[derive(Clone, Default, Serialize, Deserialize)]
        struct $name;
        impl Aggregate for $name {
            const TYPE: &'static str = $type;
            type Id = String;
            type Command = Noop;
            type Event = Delta;
            type Rejection = Rejected;
            type Rules = ();
            fn apply(&mut self, _: Delta) {}
        }
        impl Decide<$name> for Noop {
            fn decide(self, _: &$name, _: &()) -> Result<Delta, Rejected> {
                Ok(Delta(0))
            }
        }
    )*};
}

struct Noop;
stub_aggregates!(
    Concert = "concert",
    ConcertHall = "concert_hall",
    Conc = "conc",
    Zeta = "zeta"
);

/// The names of T9: cases, prefixes, an underscore, a letter outside ASCII, another alphabet.
const NAMES: [&str; 8] = ["seat", "seat_booked", "Seat", "SEAT", "a_b", "ab", "Äpfel", "место"];

fn format(event_type: &str, event_version: i32) -> StoredFormat {
    StoredFormat {
        event_type: event_type.to_owned(),
        event_version,
    }
}

fn formats(of: &[(&str, i32)]) -> Vec<StoredFormat> {
    of.iter()
        .map(|&(event_type, event_version)| format(event_type, event_version))
        .collect()
}

/// An event of `A` of an aggregate of its own, written under the format given.
fn event_of<A: Aggregate>(event_type: &str, event_version: i32) -> SerializedEvent {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    SerializedEvent {
        aggregate_id: format!("aggregate-{}", NEXT.fetch_add(1, Ordering::SeqCst)),
        sequence: 1,
        aggregate_type: A::TYPE.to_owned(),
        event_type: event_type.to_owned(),
        event_version,
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: json!(0).to_string(),
        metadata: json!({}).to_string(),
    }
}

/// Writes `times` events of `A` under each format given, each event of an aggregate of its own.
async fn write<A: Aggregate>(repository: &impl EventRepository, of: &[(&str, i32)], times: usize) {
    for &(event_type, event_version) in of {
        for _ in 0..times {
            repository
                .persist::<A>(&[event_of::<A>(event_type, event_version)], None)
                .await
                .unwrap();
        }
    }
}

/// The names of T9 at version 1, with the versions of T6 for `seat`, in the order by bytes.
fn the_order_of_the_port() -> Vec<StoredFormat> {
    formats(&[
        ("SEAT", 1),
        ("Seat", 1),
        ("a_b", 1),
        ("ab", 1),
        ("seat", 1),
        ("seat", 2),
        ("seat", 10),
        ("seat_booked", 1),
        ("Äpfel", 1),
        ("место", 1),
    ])
}

/// The names of T9 and two more versions of `seat`, in no order.
fn the_names_of_t9() -> Vec<(&'static str, i32)> {
    let mut every: Vec<(&str, i32)> = NAMES.iter().map(|&name| (name, 1)).collect();
    every.extend([("seat", 2), ("seat", 10)]);
    every
}

/// The cases T1 to T10 over a journal that `fresh` gives empty each time.
async fn the_cases_of_the_stored_formats<R: EventRepository>(fresh: impl AsyncFn() -> R) {
    // T1: an empty journal.
    let journal = fresh().await;
    assert!(journal.stored_formats::<Concert>().await.unwrap().is_empty(), "T1");

    // T2: events of other types only.
    let journal = fresh().await;
    write::<ConcertHall>(&journal, &[("seat", 1)], 2).await;
    assert!(journal.stored_formats::<Concert>().await.unwrap().is_empty(), "T2");

    // T3: one format; several types with several versions, each once whatever the number of events.
    let journal = fresh().await;
    write::<Concert>(&journal, &[("seat", 1)], 1).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("seat", 1)]),
        "T3 one"
    );
    write::<Concert>(&journal, &[("seat", 2), ("hall", 1), ("hall", 3), ("seat", 1)], 2).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("hall", 1), ("hall", 3), ("seat", 1), ("seat", 2)]),
        "T3"
    );

    // T4: five hundred events of one format between two other formats.
    let journal = fresh().await;
    write::<Concert>(&journal, &[("a", 1)], 1).await;
    write::<Concert>(&journal, &[("m", 1)], 500).await;
    write::<Concert>(&journal, &[("z", 1)], 1).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("a", 1), ("m", 1), ("z", 1)]),
        "T4"
    );

    // T5: a format of one event: the first in the order, in the middle and the last.
    let journal = fresh().await;
    write::<Concert>(&journal, &[("a", 1), ("m", 1), ("z", 9)], 1).await;
    write::<Concert>(&journal, &[("b", 1), ("n", 1)], 5).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("a", 1), ("b", 1), ("m", 1), ("n", 1), ("z", 9)]),
        "T5"
    );

    // T6: versions with a gap, not from one, and 10 after 2.
    let journal = fresh().await;
    write::<Concert>(
        &journal,
        &[("gap", 3), ("gap", 1), ("late", 6), ("late", 5), ("ten", 10), ("ten", 2)],
        1,
    )
    .await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("gap", 1), ("gap", 3), ("late", 5), ("late", 6), ("ten", 2), ("ten", 10)]),
        "T6"
    );

    // T7: one event name in two types, with different versions.
    let journal = fresh().await;
    write::<Concert>(&journal, &[("seat", 1), ("seat", 2)], 1).await;
    write::<ConcertHall>(&journal, &[("seat", 3)], 1).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("seat", 1), ("seat", 2)]),
        "T7 concert"
    );
    assert_eq!(
        journal.stored_formats::<ConcertHall>().await.unwrap(),
        formats(&[("seat", 3)]),
        "T7 hall"
    );

    // T8: types whose names are prefixes of each other.
    let journal = fresh().await;
    write::<Conc>(&journal, &[("a", 1)], 1).await;
    write::<Concert>(&journal, &[("b", 1), ("b", 2)], 1).await;
    write::<ConcertHall>(&journal, &[("c", 1)], 1).await;
    write::<Zeta>(&journal, &[("d", 1)], 1).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        formats(&[("b", 1), ("b", 2)]),
        "T8"
    );

    // T9: names that differ by case, by a prefix, by an underscore, outside ASCII: by bytes.
    let journal = fresh().await;
    write::<Concert>(&journal, &the_names_of_t9(), 2).await;
    assert_eq!(
        journal.stored_formats::<Concert>().await.unwrap(),
        the_order_of_the_port(),
        "T9"
    );

    // T10: two hundred formats of one type.
    let journal = fresh().await;
    let mut expected = Vec::new();
    for name in (0..20).map(|n| format!("event_{n:02}")) {
        for version in 1..=10 {
            write::<Concert>(&journal, &[(&name, version)], 1).await;
            expected.push(format(&name, version));
        }
    }
    expected.sort();
    let found = journal.stored_formats::<Concert>().await.unwrap();
    assert_eq!(found.len(), 200, "T10");
    assert_eq!(found, expected, "T10");
}

/// Both repositories of PostgreSQL, the plain one and the one that writes the outbox with the events.
#[tokio::test]
async fn the_journal_in_postgres_lists_its_stored_formats() {
    let db = Database::new().await;
    the_cases_of_the_stored_formats(async || {
        sqlx::raw_sql("TRUNCATE events").execute(&db.pool).await.unwrap();
        PostgresEventRepository::new(db.pool.clone())
    })
    .await;
    the_cases_of_the_stored_formats(async || {
        sqlx::raw_sql("TRUNCATE events").execute(&db.pool).await.unwrap();
        PostgresEventRepositoryWithOutbox::new(db.pool.clone())
    })
    .await;
    db.close().await;
}

#[tokio::test]
async fn the_journal_in_memory_lists_its_stored_formats_as_postgres_does() {
    the_cases_of_the_stored_formats(async || MemoryEventRepository::default()).await;
}

/// The journal in a database of every collation the formats are read under: the default of the fixture (libc
/// `en_US.utf8`), `C`, ICU `en-US` and ICU `und-u-ks-level2`, each a database of its own in the container of `db` with the
/// canonical schema. The pools of the new databases are the caller's to close.
async fn journals_of_every_collation(db: &Database) -> Vec<(&'static str, PgPool)> {
    let options = db.pool.connect_options().as_ref().clone();
    let mut journals = vec![("default", db.pool.clone())];
    for (name, collation) in [
        ("in_c", "LOCALE 'C'"),
        ("in_icu", "LOCALE_PROVIDER icu ICU_LOCALE 'en-US' LOCALE 'en_US.utf8'"),
        (
            "in_icu_level2",
            "LOCALE_PROVIDER icu ICU_LOCALE 'und-u-ks-level2' LOCALE 'en_US.utf8'",
        ),
    ] {
        sqlx::raw_sql(&format!(
            "CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' {collation}"
        ))
        .execute(&db.pool)
        .await
        .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(PgConnectOptions::clone(&options).database(name))
            .await
            .unwrap();
        sqlx::raw_sql(EVENT_STORE_SCHEMA).execute(&pool).await.unwrap();
        journals.push((name, pool));
    }
    journals
}

/// Closes the pools `journals_of_every_collation` opened, which the container of `db` does not close.
async fn close_the_journals(journals: Vec<(&'static str, PgPool)>) {
    for (name, pool) in journals {
        if name != "default" {
            pool.close().await;
        }
    }
}

/// The three types of the random journal of T11, by index.
const KINDS: [&str; 3] = [Concert::TYPE, ConcertHall::TYPE, Zeta::TYPE];

async fn formats_of(kind: usize, repository: &impl EventRepository) -> Vec<StoredFormat> {
    match kind {
        0 => repository.stored_formats::<Concert>().await.unwrap(),
        1 => repository.stored_formats::<ConcertHall>().await.unwrap(),
        _ => repository.stored_formats::<Zeta>().await.unwrap(),
    }
}

async fn write_row(repository: &impl EventRepository, (kind, name, version): (usize, usize, i32)) {
    let one = [(NAMES[name], version)];
    match kind {
        0 => write::<Concert>(repository, &one, 1).await,
        1 => write::<ConcertHall>(repository, &one, 1).await,
        _ => write::<Zeta>(repository, &one, 1).await,
    }
}

/// T11 (and P6 with it): for a random journal the answer of PostgreSQL is the distinct formats of the table sorted in the
/// process, and the journal in memory answers the same. The random journals go in turn to a database of every collation.
#[test]
fn the_stored_formats_equal_the_distinct_formats_of_a_random_journal() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let db = runtime.block_on(Database::new());
    let journals = runtime.block_on(journals_of_every_collation(&db));
    let case = AtomicUsize::new(0);
    let config = Config {
        cases: 48,
        max_shrink_iters: 0,
        failure_persistence: None,
        ..Config::default()
    };
    let rows = (0..KINDS.len(), 0..NAMES.len(), 1..=12_i32);
    TestRunner::new(config)
        .run(&vec(rows, 0..=80), |journal| {
            let (database, pool) = &journals[case.fetch_add(1, Ordering::SeqCst) % journals.len()];
            runtime.block_on(async {
                sqlx::raw_sql("TRUNCATE events").execute(pool).await.unwrap();
                let postgres = PostgresEventRepository::new(pool.clone());
                let memory = MemoryEventRepository::default();
                for &row in &journal {
                    write_row(&postgres, row).await;
                    write_row(&memory, row).await;
                }
                for (kind, aggregate_type) in KINDS.iter().enumerate() {
                    let mut distinct: Vec<(String, i32)> =
                        sqlx::query_as("SELECT DISTINCT event_type, event_version FROM events WHERE aggregate_type = $1")
                            .bind(aggregate_type)
                            .fetch_all(pool)
                            .await
                            .unwrap();
                    distinct.sort();
                    let expected: Vec<StoredFormat> = distinct.iter().map(|(name, version)| format(name, *version)).collect();
                    assert_eq!(
                        formats_of(kind, &postgres).await,
                        expected,
                        "{aggregate_type} in postgres ({database}), {journal:?}"
                    );
                    assert_eq!(
                        formats_of(kind, &memory).await,
                        expected,
                        "{aggregate_type} in memory, {journal:?}"
                    );
                }
            });
            Ok(())
        })
        .unwrap();
    assert_eq!(case.load(Ordering::SeqCst), 48, "every case ran, twelve to a collation");
    runtime.block_on(close_the_journals(journals));
    runtime.block_on(db.close());
}

/// An event of `aggregate_type` written by SQL on `connection`, under the format given.
async fn insert_by_sql(connection: &mut sqlx::PgConnection, aggregate_type: &str, event_type: &str, event_version: i32) {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id,
                             recorded_at, payload, metadata)
         VALUES ($1, gen_random_uuid()::text, 1, $2, $3, gen_random_uuid(), gen_random_uuid(), now(), '{}', '{}')",
    )
    .bind(aggregate_type)
    .bind(event_type)
    .bind(event_version)
    .execute(connection)
    .await
    .unwrap();
}

/// P1: the format of an event in an open transaction is not in the answer; a commit puts it there.
#[tokio::test]
async fn an_open_transaction_does_not_show_its_format_and_a_commit_does() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    write::<Concert>(&repository, &[("seat", 1)], 1).await;
    let mut writer = db.pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut *writer).await.unwrap();
    insert_by_sql(&mut writer, Concert::TYPE, "booked", 1).await;
    assert_eq!(repository.stored_formats::<Concert>().await.unwrap(), formats(&[("seat", 1)]));
    sqlx::raw_sql("COMMIT").execute(&mut *writer).await.unwrap();
    assert_eq!(
        repository.stored_formats::<Concert>().await.unwrap(),
        formats(&[("booked", 1), ("seat", 1)])
    );
    drop(writer);
    db.close().await;
}

/// P2: three thousand rolled-back events of the first format of the index and one of a middle and of the last format
/// leave no format and hide none of the committed ones.
#[tokio::test]
async fn rolled_back_events_leave_no_format_and_hide_no_other() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    write::<Concert>(&repository, &[("b", 1), ("n", 1), ("y", 1), ("zz", 1)], 1).await;
    let mut writer = db.pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut *writer).await.unwrap();
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id,
                             recorded_at, payload, metadata)
         SELECT 'concert', 'rolled-back-' || n, 1, 'a', 1, gen_random_uuid(), gen_random_uuid(), now(), '{}', '{}'
           FROM generate_series(1, 3000) AS n",
    )
    .execute(&mut *writer)
    .await
    .unwrap();
    insert_by_sql(&mut writer, Concert::TYPE, "m", 1).await;
    insert_by_sql(&mut writer, Concert::TYPE, "zzz", 1).await;
    sqlx::raw_sql("ROLLBACK").execute(&mut *writer).await.unwrap();
    drop(writer);
    assert_eq!(
        repository.stored_formats::<Concert>().await.unwrap(),
        formats(&[("b", 1), ("n", 1), ("y", 1), ("zz", 1)])
    );
    db.close().await;
}

/// P3: four writers commit fifty new formats each, one transaction a format, while a reader reads the formats over and
/// over: a read holds every format committed before it began, no format that was not begun when it ended, in order and
/// without a repeat.
#[tokio::test]
async fn formats_committed_before_a_read_are_all_in_its_answer() {
    const WRITERS: usize = 4;
    const PER_WRITER: usize = 50;
    let db = Database::new().await;
    let pool = pool_with(&db, PgPoolOptions::new().max_connections(8), StatementTimeout::Default).await;
    let repository = PostgresEventRepository::new(pool.clone());
    let begun = Arc::new(Mutex::new(BTreeSet::new()));
    let committed = Arc::new(Mutex::new(BTreeSet::new()));
    let finished = Arc::new(AtomicUsize::new(0));
    let name = |number: usize| format!("format_{number:03}");
    let mut writers = JoinSet::new();
    for writer in 0..WRITERS {
        let (pool, begun, committed, finished) = (pool.clone(), begun.clone(), committed.clone(), finished.clone());
        writers.spawn(async move {
            for number in (writer * PER_WRITER)..((writer + 1) * PER_WRITER) {
                begun.lock().unwrap().insert(number);
                let mut transaction = pool.begin().await.unwrap();
                insert_by_sql(&mut transaction, Concert::TYPE, &name(number), 1).await;
                transaction.commit().await.unwrap();
                committed.lock().unwrap().insert(number);
            }
            finished.fetch_add(1, Ordering::SeqCst);
        });
    }
    let mut reads = 0;
    while reads < 200 || finished.load(Ordering::SeqCst) < WRITERS {
        let before = committed.lock().unwrap().clone();
        let answer = repository.stored_formats::<Concert>().await.unwrap();
        let after = begun.lock().unwrap().clone();
        let mut sorted = answer.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(answer, sorted, "in order, without a repeat");
        let seen: BTreeSet<StoredFormat> = answer.into_iter().collect();
        for number in &before {
            assert!(
                seen.contains(&format(&name(*number), 1)),
                "{} was committed before the read",
                name(*number)
            );
        }
        let known: BTreeSet<StoredFormat> = after.iter().map(|number| format(&name(*number), 1)).collect();
        assert!(
            seen.is_subset(&known),
            "a format nobody had begun to write: {:?}",
            seen.difference(&known)
        );
        reads += 1;
    }
    while let Some(done) = writers.join_next().await {
        done.unwrap();
    }
    assert_eq!(
        repository.stored_formats::<Concert>().await.unwrap().len(),
        WRITERS * PER_WRITER
    );
    pool.close().await;
    db.close().await;
}

/// P6 and P10: a database of the collation `C` and two of ICU, the second one not telling cases apart, give the list of the
/// port; `Seat` and `seat` are two formats in each, because the default collation of a database is deterministic.
#[tokio::test]
async fn the_stored_formats_are_the_same_in_databases_of_other_collations() {
    let db = Database::new().await;
    let journals = journals_of_every_collation(&db).await;
    for (name, pool) in &journals {
        let repository = PostgresEventRepository::new(pool.clone());
        write::<Concert>(&repository, &the_names_of_t9(), 1).await;
        assert_eq!(
            repository.stored_formats::<Concert>().await.unwrap(),
            the_order_of_the_port(),
            "{name}"
        );
    }
    close_the_journals(journals).await;
    db.close().await;
}

/// P8: a role that may only select from `events` reads the formats.
#[tokio::test]
async fn a_role_that_only_selects_events_reads_the_stored_formats() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    write::<Concert>(&repository, &[("seat", 1), ("seat", 2)], 1).await;
    sqlx::raw_sql(
        "CREATE ROLE format_reader LOGIN PASSWORD 'format_reader'; \
         GRANT USAGE ON SCHEMA public TO format_reader; \
         GRANT SELECT ON events TO format_reader;",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .username("format_reader")
        .password("format_reader");
    let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let reader = PostgresEventRepository::new(pool.clone());
    assert_eq!(
        reader.stored_formats::<Concert>().await.unwrap(),
        formats(&[("seat", 1), ("seat", 2)])
    );
    pool.close().await;
    db.close().await;
}

/// P9: a pool that is closed, a statement that runs past its timeout, a connection that breaks during the read and a
/// table that is not there are errors of the storage, of the category the other reads of the repository report for the
/// same failures, never an answer.
#[tokio::test]
async fn a_failed_read_of_the_stored_formats_is_a_storage_error() {
    let db = Database::new().await;
    let seeded = PostgresEventRepository::new(db.pool.clone());
    write::<Concert>(&seeded, &[("seat", 1)], 1).await;

    let closed = pool_with(&db, PgPoolOptions::new().max_connections(1), StatementTimeout::Default).await;
    let repository = PostgresEventRepository::new(closed.clone());
    closed.close().await;
    let error = repository.stored_formats::<Concert>().await.unwrap_err();
    assert!(matches!(error, PersistenceError::Unexpected(_)), "closed pool: {error:?}");
    assert!(matches!(
        repository.events::<Concert>("a").await,
        Err(PersistenceError::Unexpected(_))
    ));

    let slow = pool_with(
        &db,
        PgPoolOptions::new().max_connections(1),
        StatementTimeout::Custom(Duration::from_millis(200)),
    )
    .await;
    let repository = PostgresEventRepository::new(slow.clone());
    let mut holder = db.pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN; LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let error = repository.stored_formats::<Concert>().await.unwrap_err();
    assert!(matches!(error, PersistenceError::Unexpected(_)), "timeout: {error:?}");
    assert!(matches!(
        repository.events::<Concert>("a").await,
        Err(PersistenceError::Unexpected(_))
    ));
    slow.close().await;

    // The read waits for the lock of the table; its connection is then terminated by the server.
    let broken = pool_with(&db, PgPoolOptions::new().max_connections(1), StatementTimeout::Default).await;
    let repository = PostgresEventRepository::new(broken.clone());
    let read = tokio::spawn(async move { repository.stored_formats::<Concert>().await });
    let waiting = "SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%WITH RECURSIVE format%'";
    let reader: i32 = loop {
        // The holder asks: a connection of the database's pool could wait for the lock of the table itself.
        if let Some(pid) = sqlx::query_scalar(waiting).fetch_optional(&mut *holder).await.unwrap() {
            break pid;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(reader)
        .fetch_one(&mut *holder)
        .await
        .unwrap();
    assert!(terminated);
    let error = read.await.unwrap().unwrap_err();
    assert!(
        matches!(error, PersistenceError::Unexpected(_)),
        "broken connection: {error:?}"
    );
    sqlx::raw_sql("ROLLBACK").execute(&mut *holder).await.unwrap();
    drop(holder);
    broken.close().await;

    sqlx::raw_sql("ALTER TABLE events RENAME TO events_gone")
        .execute(&db.pool)
        .await
        .unwrap();
    let repository = PostgresEventRepository::new(db.pool.clone());
    let error = repository.stored_formats::<Concert>().await.unwrap_err();
    assert!(matches!(error, PersistenceError::Unexpected(_)), "no table: {error:?}");
    db.close().await;
}
