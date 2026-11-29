// Derived from postgres-es 0.5.0 (Apache-2.0), copyright upstream contributors.
// Modified for cqrsx; see doc/components.md#upstream-attribution and cqrsx-framework/licenses/.
use super::{
    error::PostgresRepositoryError,
    event_repository::{decode_usize, encode_bigint, row_decode_error},
};
use cqrsx::{
    domain::aggregate::Aggregate,
    journal::PersistenceError,
    view::{
        View,
        repository::{StoredView, ViewMeta, ViewRepository},
    },
};
use serde_json::Value;
use sqlx::{Pool, Postgres, Row, postgres::PgRow};
use std::{fmt, marker::PhantomData};

/// Stores serialized read-model views in a PostgreSQL table with optimistic revisions and the last applied
/// event of each document's aggregate.
pub struct PostgresViewRepository<V, A> {
    insert_sql: String,
    update_sql: String,
    select_sql: String,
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
    /// `list` and `range` order the ids by their bytes (`COLLATE "C"`), whatever the collation of the column, as
    /// the other repositories do; a column declared `view_id text COLLATE "C" PRIMARY KEY` lets its index serve
    /// them.
    ///
    /// ```
    /// # mod example {
    /// # use cqrsx::{domain::{aggregate::Aggregate, command::Decide, event::{Events, EventEnvelope}}, view::View};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    /// # pub struct Counted;
    /// # impl Events for Counted {
    /// #     fn event_type(&self) -> &'static str { "counted" }
    /// #     fn event_version(&self) -> &'static str { "1" }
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
        let table_name = V::NAME;
        let insert_sql = format!(
            "INSERT INTO {table_name} (payload, revision, last_sequence, view_id) VALUES ( $1, $2, $3, $4 ) ON CONFLICT (view_id) DO NOTHING"
        );
        let update_sql =
            format!("UPDATE {table_name} SET payload= $1 , revision= $2 , last_sequence= $3 WHERE view_id= $4 AND revision= $5");
        let select_sql = format!("SELECT revision, last_sequence, payload FROM {table_name} WHERE view_id= $1");
        let list_sql =
            format!(r#"SELECT view_id, revision, last_sequence, payload FROM {table_name} ORDER BY view_id COLLATE "C""#);
        let range_sql = format!(
            r#"SELECT view_id, revision, last_sequence, payload FROM {table_name} WHERE view_id COLLATE "C" >= $1 AND view_id COLLATE "C" < $2 ORDER BY view_id COLLATE "C""#
        );
        Self {
            insert_sql,
            update_sql,
            select_sql,
            list_sql,
            range_sql,
            pool,
            _phantom: PhantomData,
        }
    }
}

impl<V, A> ViewRepository<V, A> for PostgresViewRepository<V, A>
where
    V: View<A>,
    A: Aggregate,
{
    async fn load(&self, view_id: &str) -> Result<Option<V>, PersistenceError> {
        let row: Option<PgRow> = sqlx::query(&self.select_sql)
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        match row {
            None => Ok(None),
            Some(row) => {
                let view = serde_json::from_value(payload(&row)?)?;
                Ok(Some(view))
            }
        }
    }

    async fn load_stored(&self, view_id: &str) -> Result<Option<StoredView<V>>, PersistenceError> {
        let row: Option<PgRow> = sqlx::query(&self.select_sql)
            .bind(view_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        match row {
            None => Ok(None),
            Some(row) => {
                let revision = row.try_get("revision").map_err(row_decode_error)?;
                let last_sequence = decode_usize(row.try_get("last_sequence").map_err(row_decode_error)?)?;
                let view = serde_json::from_value(payload(&row)?)?;
                Ok(Some(StoredView {
                    id: view_id.to_owned(),
                    revision,
                    last_sequence,
                    view,
                }))
            }
        }
    }

    async fn update_view(&self, view: V, context: ViewMeta) -> Result<(), PersistenceError> {
        let sql = match context.revision {
            0 => &self.insert_sql,
            _ => &self.update_sql,
        };
        let revision = context
            .revision
            .checked_add(1)
            .ok_or_else(|| PersistenceError::Unexpected("view revision overflow".into()))?;
        let last_sequence = encode_bigint(context.last_sequence)?;
        let payload = serde_json::to_value(&view).map_err(PostgresRepositoryError::from)?;
        // The INSERT reads the first four binds, the UPDATE all five.
        let rows_affected = sqlx::query(sql.as_str())
            .bind(payload)
            .bind(revision)
            .bind(last_sequence)
            .bind(context.id)
            .bind(context.revision)
            .execute(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?
            .rows_affected();
        if rows_affected < 1 {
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
        view: serde_json::from_value(payload(row)?)?,
    })
}

/// The `payload` column of a row, as JSON.
fn payload(row: &PgRow) -> Result<Value, PersistenceError> {
    Ok(row.try_get("payload").map_err(row_decode_error)?)
}
