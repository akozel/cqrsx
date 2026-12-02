use super::{
    error::PostgresRepositoryError,
    event_repository::{decode_usize, encode_bigint, row_decode_error},
};
use cqrsx_core::{
    domain::aggregate::Aggregate,
    journal::PersistenceError,
    view::{
        View,
        repository::{StoredView, ViewMeta, ViewRepository},
    },
};
use sqlx::{Pool, Postgres, Row, postgres::PgRow, types::Json};
use std::{fmt, marker::PhantomData};

/// Stores serialized read-model views in a PostgreSQL table with optimistic revisions and the last applied
/// event of each document's aggregate.
pub struct PostgresViewRepository<V, A> {
    insert_sql: String,
    update_sql: String,
    select_sql: String,
    select_meta_sql: String,
    list_sql: String,
    range_sql: String,
    pool: Pool<Postgres>,
    _phantom: PhantomData<fn() -> (V, A)>,
}

// By hand: a derive would require the view and the aggregate to be `Debug`. The pool prints its size and options,
// never its URL.
impl<V, A> fmt::Debug for PostgresViewRepository<V, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresViewRepository")
            .field("insert_sql", &self.insert_sql)
            .field("update_sql", &self.update_sql)
            .field("select_sql", &self.select_sql)
            .field("select_meta_sql", &self.select_meta_sql)
            .field("list_sql", &self.list_sql)
            .field("range_sql", &self.range_sql)
            .field("pool", &self.pool)
            .finish()
    }
}

impl<V, A> PostgresViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    /// The documents of the view `V` over `pool`, in the table named after the view, [`View::NAME`]. The application
    /// creates the table before use, with this shape (`last_sequence` is the last applied event of the view's aggregate,
    /// see `ViewMeta`):
    ///
    /// ```sql
    /// CREATE TABLE totals (
    ///     view_id       text   PRIMARY KEY,
    ///     revision      bigint NOT NULL,
    ///     last_sequence bigint NOT NULL CHECK (last_sequence >= 0),
    ///     payload       json   NOT NULL
    /// );
    /// ```
    ///
    /// A `payload` of type `jsonb` works as well; `json` keeps the document as the view's serde wrote it and is
    /// checked once on the way in, where `jsonb` parses it again into its own form.
    ///
    /// `list` and `range` order the ids by their bytes (`COLLATE "C"`), whatever the collation of the column, as
    /// the other repositories do; a column declared `view_id text COLLATE "C" PRIMARY KEY` lets its index serve
    /// them.
    ///
    /// ```
    /// # mod example {
    /// # use cqrsx_core::{domain::{aggregate::Aggregate, command::Decide, event::{Events, EventEnvelope}}, view::View};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    /// # pub struct Counted;
    /// # impl Events for Counted {
    /// #     fn event_type(&self) -> &'static str { "counted" }
    /// #     fn event_version(&self) -> i32 { 1 }
    /// # }
    /// # #[derive(Debug, thiserror::Error)]
    /// # #[error("never")]
    /// # pub struct Never;
    /// # #[derive(Debug, Default, Clone, Serialize, Deserialize)]
    /// # pub struct Counter;
    /// # impl Aggregate for Counter {
    /// #     const TYPE: &'static str = "counter";
    /// #     type Id = String;
    /// #     type Command = ();
    /// #     type Event = Counted;
    /// #     type Rejection = Never;
    /// #     type Rules = ();
    /// #     fn apply(&mut self, _: Counted) {}
    /// # }
    /// # impl Decide<Counter> for () {
    /// #     fn decide(self, _: &Counter, _: &()) -> Result<Counted, Never> { Ok(Counted) }
    /// # }
    /// # #[derive(Debug, Default, Serialize, Deserialize)]
    /// # pub struct Total { pub count: usize }
    /// # impl View<Counter> for Total {
    /// #     const NAME: &'static str = "totals";
    /// #     fn apply(&mut self, _: &EventEnvelope<Counter>) { self.count += 1; }
    /// # }
    /// # }
    /// # use example::{Counter, Total};
    /// use cqrsx_framework::postgres::view_repository::PostgresViewRepository;
    /// use sqlx::PgPool;
    ///
    /// fn totals(pool: PgPool) -> PostgresViewRepository<Total, Counter> {
    ///     PostgresViewRepository::new(pool) // the table `totals`
    /// }
    /// ```
    pub fn new(pool: Pool<Postgres>) -> Self {
        let table = V::NAME;
        // The two writes bind the same first four values: the id, the new revision, the last applied event and the
        // document; the update also binds the revision it replaces ($5). The document is JSON text cast to `json`, as
        // the event repository writes its JSON (`SqlTexts` says why): a `json` column keeps it as written.
        Self {
            insert_sql: format!(
                "INSERT INTO {table} (view_id, revision, last_sequence, payload) VALUES ($1, $2, $3, $4::json) ON CONFLICT (view_id) DO NOTHING"
            ),
            update_sql: format!(
                "UPDATE {table} SET revision = $2, last_sequence = $3, payload = $4::json WHERE view_id = $1 AND revision = $5"
            ),
            select_sql: format!("SELECT revision, last_sequence, payload FROM {table} WHERE view_id = $1"),
            select_meta_sql: format!("SELECT revision, last_sequence FROM {table} WHERE view_id = $1"),
            list_sql: format!(r#"SELECT view_id, revision, last_sequence, payload FROM {table} ORDER BY view_id COLLATE "C""#),
            range_sql: format!(
                r#"SELECT view_id, revision, last_sequence, payload FROM {table} WHERE view_id COLLATE "C" >= $1 AND view_id COLLATE "C" < $2 ORDER BY view_id COLLATE "C""#
            ),
            pool,
            _phantom: PhantomData,
        }
    }

    /// The row of the document `view_id`, or `None` while the view has none.
    async fn row(&self, view_id: &str) -> Result<Option<PgRow>, PersistenceError> {
        let row = sqlx::query(&self.select_sql)
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        Ok(row)
    }
}

impl<V, A> ViewRepository<V, A> for PostgresViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    async fn load(&self, view_id: &str) -> Result<Option<V>, PersistenceError> {
        self.row(view_id).await?.as_ref().map(document).transpose()
    }

    async fn load_stored(&self, view_id: &str) -> Result<Option<StoredView<V>>, PersistenceError> {
        let Some(row) = self.row(view_id).await? else {
            return Ok(None);
        };
        Ok(Some(StoredView {
            id: view_id.to_owned(),
            revision: row.try_get("revision").map_err(row_decode_error)?,
            last_sequence: decode_usize(row.try_get("last_sequence").map_err(row_decode_error)?)?,
            view: document(&row)?,
        }))
    }

    /// The two columns of the row: the payload is not selected, so a document that does not decode still answers.
    async fn load_meta(&self, view_id: &str) -> Result<Option<ViewMeta>, PersistenceError> {
        let row = sqlx::query(&self.select_meta_sql)
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        row.map(|row| {
            Ok(ViewMeta::new(
                view_id.to_owned(),
                row.try_get("revision").map_err(row_decode_error)?,
                decode_usize(row.try_get("last_sequence").map_err(row_decode_error)?)?,
            ))
        })
        .transpose()
    }

    /// Revision 0 is a document not written yet: it is inserted, and a document another writer created first leaves
    /// the insert without a row. Any other revision is replaced only while it is still the stored one. No row written
    /// is [`PersistenceError::Conflict`], and the projection reloads the document.
    async fn update_view(&self, view: V, context: ViewMeta) -> Result<(), PersistenceError> {
        let next_revision = context
            .revision
            .checked_add(1)
            .ok_or_else(|| PersistenceError::Unexpected("view revision overflow".into()))?;
        let last_sequence = encode_bigint(context.last_sequence)?;
        let payload = serde_json::to_string(&view).map_err(PostgresRepositoryError::from)?;
        let statement = if context.revision == 0 {
            &self.insert_sql
        } else {
            &self.update_sql
        };
        let write = sqlx::query(statement)
            .bind(context.id)
            .bind(next_revision)
            .bind(last_sequence)
            .bind(payload);
        let write = if context.revision == 0 {
            write
        } else {
            write.bind(context.revision)
        };
        let written = write
            .execute(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?
            .rows_affected();
        if written == 0 {
            return Err(PersistenceError::Conflict);
        }
        Ok(())
    }

    async fn list(&self) -> Result<Vec<StoredView<V>>, PersistenceError> {
        let rows = sqlx::query(&self.list_sql)
            .fetch_all(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        rows.iter().map(stored_view).collect()
    }

    async fn range(&self, lower: &str, upper: &str) -> Result<Vec<StoredView<V>>, PersistenceError> {
        let rows = sqlx::query(&self.range_sql)
            .bind(lower)
            .bind(upper)
            .fetch_all(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        rows.iter().map(stored_view).collect()
    }
}

/// A row of `list` or `range`, decoded. A column the table lacks or holds in another type is a
/// `Deserialization` error, as is a payload that is no view.
fn stored_view<V: serde::de::DeserializeOwned>(row: &PgRow) -> Result<StoredView<V>, PersistenceError> {
    Ok(StoredView {
        id: row.try_get("view_id").map_err(row_decode_error)?,
        revision: row.try_get("revision").map_err(row_decode_error)?,
        last_sequence: decode_usize(row.try_get("last_sequence").map_err(row_decode_error)?)?,
        view: document(row)?,
    })
}

/// The document of a row, parsed straight from its `payload` column, `json` or `jsonb`.
fn document<V: serde::de::DeserializeOwned>(row: &PgRow) -> Result<V, PersistenceError> {
    let Json(view) = row.try_get::<Json<V>, _>("payload").map_err(row_decode_error)?;
    Ok(view)
}
