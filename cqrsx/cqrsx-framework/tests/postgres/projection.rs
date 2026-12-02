use super::support::Database;
use crate::{CommandId, Delta, Ledger, SubsecRound, Utc};
use cqrsx_core::domain::event::EventEnvelope;
use cqrsx_core::view::View;
use cqrsx_core::view::repository::StoredView;
use cqrsx_core::view::repository::ViewMeta;
use cqrsx_core::view::repository::ViewRepository;
use cqrsx_framework::postgres::view_repository::PostgresViewRepository;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Every delta of one ledger in the order the view applied them, in the table `ledger_deltas`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct LedgerDeltas {
    deltas: Vec<i32>,
}

impl View<Ledger> for LedgerDeltas {
    const NAME: &'static str = "ledger_deltas";
    fn apply(&mut self, event: &EventEnvelope<Ledger>) {
        self.deltas.push(event.payload.0);
    }
}

/// A document of the view holding `deltas`.
fn deltas(deltas: impl IntoIterator<Item = i32>) -> LedgerDeltas {
    LedgerDeltas {
        deltas: deltas.into_iter().collect(),
    }
}

/// A view whose table nobody created.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Unprovisioned;

impl View<Ledger> for Unprovisioned {
    const NAME: &'static str = "missing";
    fn apply(&mut self, _: &EventEnvelope<Ledger>) {}
}

/// A view whose table holds `revision` as `integer` and `payload` as `text`: other types than the repository reads.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Mistyped;

impl View<Ledger> for Mistyped {
    const NAME: &'static str = "mistyped_view";
    fn apply(&mut self, _: &EventEnvelope<Ledger>) {}
}

async fn create_view(pool: &sqlx::PgPool) {
    sqlx::raw_sql("CREATE TABLE ledger_deltas (view_id text PRIMARY KEY, revision bigint NOT NULL, last_sequence bigint NOT NULL CHECK (last_sequence >= 0), payload json NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
}

/// Revision 0 inserts a document, every later write replaces the revision it read and raises it by one; a load returns
/// the view, a stored load also its revision and last sequence.
#[tokio::test]
async fn each_write_of_a_document_raises_its_revision_by_one() {
    let db = Database::new().await;
    create_view(&db.pool).await;
    let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
    let printed = format!("{repo:?}");
    assert!(
        printed.starts_with(r#"PostgresViewRepository { insert_sql: "INSERT INTO "#),
        "{printed}"
    );
    assert!(
        printed.contains(r#"", pool: Pool { size: "#),
        "the pool is printed last: {printed}"
    );
    let ledger = "ledger-7";
    // The revision each write read, the last sequence it reached and the document it wrote.
    for (read, last_sequence, view) in [(0, 1, deltas([4])), (1, 2, deltas([4, -2]))] {
        repo.update_view(view.clone(), ViewMeta::new(ledger.to_owned(), read, last_sequence))
            .await
            .unwrap();
        let expected = StoredView {
            id: ledger.to_owned(),
            revision: read + 1,
            last_sequence,
            view: view.clone(),
        };
        assert_eq!(repo.load_stored(ledger).await.unwrap(), Some(expected));
        assert_eq!(repo.load(ledger).await.unwrap(), Some(view));
    }
    db.close().await;
}

#[tokio::test]
async fn stress_optimistic_view_create_and_update_has_one_winner() {
    use super::support::repository::{finish_writers, wait_for_writers};
    use cqrsx_core::journal::PersistenceError;
    use tokio::task::JoinSet;
    let db = Database::new().await;
    create_view(&db.pool).await;
    for version in [0, 1] {
        for writers in [2, 4, 8] {
            for round in 0..32 {
                let id = format!("view-{version}-{writers}-{round}");
                let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
                if version == 1 {
                    repo.update_view(LedgerDeltas::default(), ViewMeta::new(id.clone(), 0, 0))
                        .await
                        .unwrap();
                }
                let mut lock = db.pool.begin().await.unwrap();
                sqlx::query("LOCK TABLE ledger_deltas IN SHARE MODE")
                    .execute(&mut *lock)
                    .await
                    .unwrap();
                let mut tasks = JoinSet::new();
                for writer in 0..writers {
                    let pool = db.pool.clone();
                    let id = id.clone();
                    tasks.spawn(async move {
                        let view = deltas([i32::try_from(writer).unwrap()]);
                        let result = PostgresViewRepository::<LedgerDeltas, Ledger>::new(pool)
                            .update_view(view.clone(), ViewMeta::new(id, version, 1))
                            .await;
                        (view, result)
                    });
                }
                wait_for_writers(
                    &db.pool,
                    if version == 0 {
                        "INSERT INTO ledger_deltas"
                    } else {
                        "UPDATE ledger_deltas"
                    },
                    writers,
                    &mut tasks,
                )
                .await;
                lock.commit().await.unwrap();
                let mut winners = Vec::new();
                let mut conflicts = 0;
                for (view, result) in finish_writers(&mut tasks).await {
                    match result {
                        Ok(()) => winners.push(view),
                        Err(PersistenceError::Conflict) => conflicts += 1,
                        other => panic!("unexpected view result: {other:?}"),
                    }
                }
                assert_eq!(winners.len(), 1, "{id}");
                assert_eq!(conflicts, writers - 1);
                let stored = repo.load_stored(&id).await.unwrap().unwrap();
                assert_eq!(stored.view, winners[0]);
                assert_eq!((stored.revision, stored.last_sequence), (version + 1, 1));
                assert_eq!(stored.id, id);
            }
        }
    }
    db.close().await;
}

/// Case 8 of the contiguity rule on a real database: writers of nested prefixes of one aggregate's history
/// race for one document; whoever loses the optimistic check rereads and applies only what the winner left.
#[tokio::test]
async fn stress_two_writers_of_one_document_converge() {
    use super::support::repository::{finish_writers, wait_for_writers};
    use cqrsx_core::{
        domain::event::EventEnvelope,
        journal::{repository::EventRepository, serialized_event::SerializedEvent},
        projection::EventHandler,
        view::projection::ViewProjection,
    };
    use cqrsx_framework::postgres::event_repository::PostgresEventRepository;
    let db = Database::new().await;
    create_view(&db.pool).await;
    for initial in [0usize, 1] {
        for writers in [2usize, 4] {
            for round in 0..16 {
                let id = format!("converge-{initial}-{writers}-{round}");
                let repository = Arc::new(PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone()));
                // One history of `total` events; writer `w` delivers the prefix `initial+1 ..= initial+2+w`.
                let total = initial + writers + 1;
                let source: Vec<EventEnvelope<Ledger>> = (1..=total)
                    .map(|sequence| EventEnvelope {
                        aggregate_id: id.clone(),
                        sequence,
                        command_id: CommandId::generate(),
                        correlation_id: CommandId::generate(),
                        recorded_at: Utc::now().trunc_subsecs(6),
                        payload: Delta(i32::try_from(sequence).unwrap()),
                        metadata: Default::default(),
                    })
                    .collect();
                PostgresEventRepository::new(db.pool.clone())
                    .persist::<Ledger>(
                        &source
                            .iter()
                            .map(|e| SerializedEvent::try_from(e).unwrap())
                            .collect::<Vec<_>>(),
                        None,
                    )
                    .await
                    .unwrap();
                if initial == 1 {
                    ViewProjection::new(repository.clone())
                        .handle(&id, &source[..1])
                        .await
                        .unwrap();
                }
                let mut lock = db.pool.begin().await.unwrap();
                sqlx::query("LOCK TABLE ledger_deltas IN SHARE MODE")
                    .execute(&mut *lock)
                    .await
                    .unwrap();
                let mut tasks = tokio::task::JoinSet::new();
                for writer in 0..writers {
                    let projection = ViewProjection::new(repository.clone());
                    let batch = source[initial..initial + 2 + writer].to_vec();
                    let id = id.clone();
                    tasks.spawn(async move { projection.handle(&id, &batch).await });
                }
                wait_for_writers(
                    &db.pool,
                    if initial == 0 {
                        "INSERT INTO ledger_deltas"
                    } else {
                        "UPDATE ledger_deltas"
                    },
                    writers as i64,
                    &mut tasks,
                )
                .await;
                lock.commit().await.unwrap();
                for result in finish_writers(&mut tasks).await {
                    result.unwrap();
                }
                let stored = repository.load_stored(&id).await.unwrap().unwrap();
                let expected: Vec<i32> = source.iter().map(|e| e.payload.0).collect();
                assert_eq!(
                    stored.view.deltas, expected,
                    "{id}: the fold of the whole history, every event once"
                );
                assert_eq!(stored.last_sequence, total, "{id}");
                let versions = (initial as i64 + 1)..=((initial + writers) as i64);
                assert!(
                    versions.contains(&stored.revision),
                    "{id}: version {} outside {versions:?}",
                    stored.revision
                );
                assert_eq!(
                    PostgresEventRepository::new(db.pool.clone())
                        .events::<Ledger>(&id)
                        .await
                        .unwrap()
                        .len(),
                    total
                );
            }
        }
    }
    db.close().await;
}

#[tokio::test]
async fn missing_and_corrupt_views_and_sql_failures_are_explicit() {
    use cqrsx_core::journal::PersistenceError;
    let db = Database::new().await;
    create_view(&db.pool).await;
    let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
    assert_eq!(repo.load("missing").await.unwrap(), None);
    assert!(repo.load_stored("missing").await.unwrap().is_none());
    sqlx::query("INSERT INTO ledger_deltas VALUES ('broken', 1, 0, '{}')")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(repo.load("broken").await, Err(PersistenceError::Deserialization(_))));
    assert!(matches!(
        repo.load_stored("broken").await,
        Err(PersistenceError::Deserialization(_))
    ));
    let missing = PostgresViewRepository::<Unprovisioned, Ledger>::new(db.pool.clone());
    assert!(matches!(missing.load("a").await, Err(PersistenceError::Unexpected(_))));
    assert!(matches!(missing.load_stored("a").await, Err(PersistenceError::Unexpected(_))));
    assert!(matches!(missing.load_meta("a").await, Err(PersistenceError::Unexpected(_))));
    assert!(matches!(
        missing.update_view(Unprovisioned, ViewMeta::new("a".into(), 0, 0)).await,
        Err(PersistenceError::Unexpected(_))
    ));
    #[cfg(target_pointer_width = "64")]
    {
        // A `last_sequence` beyond `bigint` is refused before the statement.
        assert!(matches!(
            repo.update_view(LedgerDeltas::default(), ViewMeta::new("too-far".into(), 0, usize::MAX))
                .await,
            Err(PersistenceError::Unexpected(_))
        ));
        assert!(repo.load("too-far").await.unwrap().is_none());
    }
    db.close().await;
}

/// A document of another shape (what an earlier release of the view wrote) cannot be decoded, but its row still has
/// its revision and its last event: what a rebuild needs of the document it replaces.
#[tokio::test]
async fn the_meta_of_a_document_that_does_not_decode_is_read_from_its_row() {
    use cqrsx_core::journal::PersistenceError;
    let db = Database::new().await;
    create_view(&db.pool).await;
    let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
    assert_eq!(repo.load_meta("a").await.unwrap(), None);
    sqlx::query("INSERT INTO ledger_deltas VALUES ('a', 7, 3, '{\"sum\": 3}')")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(repo.load_meta("a").await.unwrap(), Some(ViewMeta::new("a".into(), 7, 3)));
    assert!(matches!(repo.load("a").await, Err(PersistenceError::Deserialization(_))));
    db.close().await;
}

/// A table whose columns have other types than the repository reads fails every read with a `Deserialization` error,
/// as a payload that is no view does, instead of panicking in the handler of the projection or in a query.
#[tokio::test]
async fn columns_of_other_types_are_deserialization_errors_not_panics() {
    use cqrsx_core::journal::PersistenceError;
    let db = Database::new().await;
    sqlx::raw_sql(
        "CREATE TABLE mistyped_view (view_id text PRIMARY KEY, revision integer NOT NULL, last_sequence bigint NOT NULL, payload text NOT NULL);
         INSERT INTO mistyped_view VALUES ('a', 1, 0, 'null')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let repo = PostgresViewRepository::<Mistyped, Ledger>::new(db.pool.clone());
    assert!(matches!(repo.load("a").await, Err(PersistenceError::Deserialization(_))));
    assert!(matches!(
        repo.load_stored("a").await,
        Err(PersistenceError::Deserialization(_))
    ));
    assert!(matches!(repo.load_meta("a").await, Err(PersistenceError::Deserialization(_))));
    assert!(matches!(repo.list().await, Err(PersistenceError::Deserialization(_))));
    assert!(matches!(
        repo.range("a", "b").await,
        Err(PersistenceError::Deserialization(_))
    ));
    db.close().await;
}

#[tokio::test]
async fn unrelated_view_uniqueness_is_technical_and_stale_versions_are_conflicts() {
    use cqrsx_core::journal::PersistenceError;
    let db = Database::new().await;
    create_view(&db.pool).await;
    sqlx::query("CREATE UNIQUE INDEX unrelated_view ON ledger_deltas ((payload::text))")
        .execute(&db.pool)
        .await
        .unwrap();
    let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
    repo.update_view(LedgerDeltas::default(), ViewMeta::new("one".into(), 0, 1))
        .await
        .unwrap();
    assert!(matches!(
        repo.update_view(LedgerDeltas::default(), ViewMeta::new("two".into(), 0, 1))
            .await,
        Err(PersistenceError::Unexpected(_))
    ));
    assert!(matches!(
        repo.update_view(LedgerDeltas::default(), ViewMeta::new("one".into(), 0, 1))
            .await,
        Err(PersistenceError::Conflict)
    ));
    let other = deltas([-6]);
    repo.update_view(other.clone(), ViewMeta::new("two".into(), 0, 1))
        .await
        .unwrap();
    assert!(matches!(
        repo.update_view(LedgerDeltas::default(), ViewMeta::new("two".into(), 1, 1))
            .await,
        Err(PersistenceError::Unexpected(_))
    ));
    assert!(matches!(
        repo.update_view(other.clone(), ViewMeta::new("two".into(), 9, 1)).await,
        Err(PersistenceError::Conflict)
    ));
    assert!(matches!(
        repo.update_view(other.clone(), ViewMeta::new("two".into(), i64::MAX, 1))
            .await,
        Err(PersistenceError::Unexpected(_))
    ));
    let stored = repo.load_stored("two").await.unwrap().unwrap();
    assert_eq!(stored.view, other);
    assert_eq!(stored.revision, 1);
    db.close().await;
}

/// The ids of every repository's ordering test: in the order of their bytes (`F` < `f`; `-` < `:` < `;` < `_` < `y`).
const IDS: [&str; 8] = [
    "Fox:muse-2027-01-16",
    "fox-2:radiohead-2026-11-21",
    "fox:muse-2027-01-16",
    "fox:radiohead-2026-11-21",
    "fox;",
    "fox_1:c-1",
    "foxy:c-1",
    "panda:c-1",
];

/// The column sorts by ICU's root collation, which orders the punctuation otherwise (`_` < `-` < `;` < `:`): the
/// queries order by the bytes of the ids all the same.
#[tokio::test]
async fn documents_are_listed_and_ranged_in_the_byte_order_of_their_ids() {
    use cqrsx_core::journal::PersistenceError;
    let db = Database::new().await;
    sqlx::raw_sql(r#"CREATE TABLE ledger_deltas (view_id text COLLATE "und-x-icu" PRIMARY KEY, revision bigint NOT NULL, last_sequence bigint NOT NULL CHECK (last_sequence >= 0), payload json NOT NULL)"#)
        .execute(&db.pool)
        .await
        .unwrap();
    let repo = PostgresViewRepository::<LedgerDeltas, Ledger>::new(db.pool.clone());
    assert!(repo.list().await.unwrap().is_empty());
    assert!(repo.range("fox:", "fox;").await.unwrap().is_empty());
    let view = |n: usize| deltas(1..=i32::try_from(n).unwrap());
    for (n, id) in IDS.iter().rev().enumerate() {
        repo.update_view(view(n), ViewMeta::new((*id).to_owned(), 0, n))
            .await
            .unwrap();
    }
    let by_column: Vec<String> = sqlx::query_scalar("SELECT view_id FROM ledger_deltas ORDER BY view_id")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_ne!(by_column, IDS, "the column's own order is not the order of the bytes");
    let ids = |stored: Vec<StoredView<LedgerDeltas>>| stored.into_iter().map(|stored| stored.id).collect::<Vec<_>>();
    assert_eq!(ids(repo.list().await.unwrap()), IDS);
    assert_eq!(
        ids(repo.range("fox:", "fox;").await.unwrap()),
        ["fox:muse-2027-01-16", "fox:radiohead-2026-11-21"]
    );
    // The lower bound is in, the upper one out; an empty or inverted range holds nothing.
    assert_eq!(ids(repo.range("fox;", "foxy:c-1").await.unwrap()), ["fox;", "fox_1:c-1"]);
    for (lower, upper) in [("fox;", "fox:"), ("fox;", "fox;"), ("zebra", "a")] {
        assert!(repo.range(lower, upper).await.unwrap().is_empty(), "{lower}..{upper}");
    }
    assert_eq!(
        repo.range("fox;", "fox_").await.unwrap(),
        [StoredView {
            id: "fox;".into(),
            revision: 1,
            last_sequence: 3,
            view: view(3),
        }]
    );
    // A row that is no view fails the listing and every range that holds it; a table nobody created fails both.
    sqlx::query("INSERT INTO ledger_deltas VALUES ('zz-broken', 1, 0, '{}')")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(repo.list().await, Err(PersistenceError::Deserialization(_))));
    assert!(matches!(
        repo.range("zz", "zz~").await,
        Err(PersistenceError::Deserialization(_))
    ));
    assert_eq!(ids(repo.range("F", "zz").await.unwrap()), IDS);
    let missing = PostgresViewRepository::<Unprovisioned, Ledger>::new(db.pool.clone());
    assert!(matches!(missing.list().await, Err(PersistenceError::Unexpected(_))));
    assert!(matches!(missing.range("a", "b").await, Err(PersistenceError::Unexpected(_))));
    db.close().await;
}

/// A view whose fields are in neither alphabetical nor `jsonb` order (shorter keys first): its document shows whether the
/// keys keep the order serde wrote.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Ordered {
    beta: u8,
    alpha: Vec<i32>,
    zz: bool,
}

impl View<Ledger> for Ordered {
    const NAME: &'static str = "ordered_view";
    fn apply(&mut self, _: &EventEnvelope<Ledger>) {}
}

/// The same document in a table whose `payload` is `jsonb`.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct OrderedInJsonb {
    beta: u8,
    alpha: Vec<i32>,
    zz: bool,
}

impl View<Ledger> for OrderedInJsonb {
    const NAME: &'static str = "ordered_jsonb_view";
    fn apply(&mut self, _: &EventEnvelope<Ledger>) {}
}

/// A document goes to the table as the JSON text serde wrote (bound as text, cast to `json`): a `json` column keeps it
/// as it is, the keys in the order of the fields, and a `jsonb` column takes it too; both read back the view.
#[tokio::test]
async fn a_document_is_stored_as_written_and_reads_back_from_json_and_jsonb() {
    let db = Database::new().await;
    for (table, column) in [("ordered_view", "json"), ("ordered_jsonb_view", "jsonb")] {
        sqlx::raw_sql(&format!(
            "CREATE TABLE {table} (view_id text PRIMARY KEY, revision bigint NOT NULL, last_sequence bigint NOT NULL, payload {column} NOT NULL)"
        ))
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let in_json = PostgresViewRepository::<Ordered, Ledger>::new(db.pool.clone());
    let in_jsonb = PostgresViewRepository::<OrderedInJsonb, Ledger>::new(db.pool.clone());
    let stored = || async {
        sqlx::query_scalar::<_, String>("SELECT payload::text FROM ordered_view WHERE view_id = 'a'")
            .fetch_one(&db.pool)
            .await
            .unwrap()
    };
    // Revision 0 inserts the document, revision 1 replaces it.
    for (revision, beta, last_sequence, text) in [
        (0, 3, 1, r#"{"beta":3,"alpha":[1,2],"zz":true}"#),
        (1, 4, 4, r#"{"beta":4,"alpha":[1,2],"zz":true}"#),
    ] {
        let meta = || ViewMeta::new("a".into(), revision, last_sequence);
        in_json
            .update_view(
                Ordered {
                    beta,
                    alpha: vec![1, 2],
                    zz: true,
                },
                meta(),
            )
            .await
            .unwrap();
        in_jsonb
            .update_view(
                OrderedInJsonb {
                    beta,
                    alpha: vec![1, 2],
                    zz: true,
                },
                meta(),
            )
            .await
            .unwrap();
        assert_eq!(stored().await, text, "revision {revision}");
    }
    assert_eq!(
        in_json.load("a").await.unwrap(),
        Some(Ordered {
            beta: 4,
            alpha: vec![1, 2],
            zz: true
        })
    );
    assert_eq!(
        in_jsonb.load("a").await.unwrap(),
        Some(OrderedInJsonb {
            beta: 4,
            alpha: vec![1, 2],
            zz: true
        })
    );
    let listed = in_jsonb.list().await.unwrap();
    assert_eq!((listed.len(), listed[0].revision, listed[0].last_sequence), (1, 2, 4));
    db.close().await;
}

#[path = "projection/checkpoints.rs"]
mod checkpoints;
#[path = "projection/processor.rs"]
mod processor;
