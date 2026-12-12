//! Event history and snapshot reads, including checked row decoding.
use super::{PostgresEventRepository, decode_count, decode_usize, encode_bigint, row_decode_error};
use crate::{postgres::error::PostgresRepositoryError, views::JournalTotals};
use chrono::{DateTime, Utc};
use cqrsx_core::{
    domain::{aggregate::Aggregate, command::CommandId},
    journal::{
        PersistenceError,
        feed::{FeedEntry, Position},
        repository::StoredFormat,
        serialized_event::SerializedEvent,
        snapshot::SerializedSnapshot,
    },
};
use futures::TryStreamExt;
use sqlx::{
    Executor, PgConnection, Postgres, Row,
    postgres::{PgArguments, PgRow},
    query::Query,
};
use std::num::ParseIntError;
use uuid::Uuid;

impl PostgresEventRepository {
    /// Counts the saved events of aggregate type `A` and the distinct aggregates holding them, in
    /// one query. Other aggregate types in the same table are not counted. It reads the whole journal of the type:
    /// give the repository a pool without a statement timeout.
    ///
    /// ```
    /// use cqrsx_core::{domain::aggregate::Aggregate, journal::PersistenceError};
    /// use cqrsx_framework::{postgres::event_repository::PostgresEventRepository, views::JournalTotals};
    ///
    /// async fn history_size<A: Aggregate>(repository: &PostgresEventRepository) -> Result<JournalTotals, PersistenceError> {
    ///     repository.totals::<A>().await
    /// }
    /// ```
    pub async fn totals<A: Aggregate>(&self) -> Result<JournalTotals, PersistenceError> {
        let row = sqlx::query(&self.sql.count_events)
            .bind(A::TYPE)
            .fetch_one(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        Ok(JournalTotals {
            events: decode_count(row.try_get("events").map_err(row_decode_error)?)?,
            aggregates: decode_count(row.try_get("aggregates").map_err(row_decode_error)?)?,
        })
    }

    /// Counts the events of aggregate type `A` above `after`, at most `cap` of them: how far a reader whose
    /// checkpoint stands at `after` is behind the journal. A position is a transaction id shared by the whole
    /// database, so the distance between two positions is not a number of events; this is. The count walks
    /// the feed index and stops at `cap`, which must be positive.
    ///
    /// ```
    /// use cqrsx_core::{domain::aggregate::Aggregate, journal::{PersistenceError, feed::Position}};
    /// use cqrsx_framework::{postgres::event_repository::PostgresEventRepository, settings::DEFAULT_PROJECTION_LAG_CAP};
    ///
    /// async fn lag<A: Aggregate>(repository: &PostgresEventRepository, checkpoint: Position) -> Result<u64, PersistenceError> {
    ///     repository.count_after::<A>(checkpoint, DEFAULT_PROJECTION_LAG_CAP.get()).await
    /// }
    /// ```
    pub async fn count_after<A: Aggregate>(&self, after: Position, cap: u64) -> Result<u64, PersistenceError> {
        if cap == 0 {
            return Err(PostgresRepositoryError::Unexpected("count cap must be positive".into()).into());
        }
        let cap = i64::try_from(cap).map_err(|error| PostgresRepositoryError::Unexpected(Box::new(error)))?;
        let row = sqlx::query(&self.sql.count_after)
            .bind(A::TYPE)
            .bind(after.to_string())
            .bind(cap)
            .fetch_one(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        Ok(decode_count(row.try_get("events").map_err(row_decode_error)?)?)
    }

    pub(super) async fn load_snapshot<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        let row = sqlx::query(&self.sql.select_snapshot)
            .bind(A::TYPE)
            .bind(aggregate_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        Ok(row.as_ref().map(decode_snapshot_row).transpose()?)
    }

    /// The sequence of the event of `command_id` on the aggregate, by the unique index on the command: one indexed query.
    pub(super) async fn find_command<A: Aggregate>(
        &self,
        aggregate_id: &str,
        command_id: CommandId,
    ) -> Result<Option<usize>, PersistenceError> {
        let Some(row) = sqlx::query(&self.sql.sequence_of_command)
            .bind(A::TYPE)
            .bind(aggregate_id)
            .bind(Uuid::from(command_id))
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?
        else {
            return Ok(None);
        };
        Ok(Some(decode_usize(row.try_get("sequence").map_err(row_decode_error)?)?))
    }

    /// Runs an event query whose arguments are bound already and decodes its rows in order.
    pub(super) async fn fetch_events(
        &self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.decode_rows(query, decode_event_row).await
    }

    /// One page of the journal of `A`: the events after `after` below the snapshot horizon, and the
    /// rest of the transaction a full page ended in, so a commit is never cut in two.
    pub(super) async fn feed_page<A: Aggregate>(
        &self,
        after: Position,
        limit: usize,
    ) -> Result<Vec<FeedEntry>, PersistenceError> {
        let page_limit = page_limit(limit)?;
        let mut page = self
            .decode_rows(
                sqlx::query(&self.sql.feed_page)
                    .bind(A::TYPE)
                    .bind(after.to_string())
                    .bind(page_limit),
                decode_feed_row,
            )
            .await?;
        if page.len() == limit
            && let Some(last) = page.last()
        {
            let tail = sqlx::query(&self.sql.feed_tail)
                .bind(A::TYPE)
                .bind(last.position.to_string())
                .bind(last.event.aggregate_id.clone())
                .bind(encode_bigint(last.event.sequence)?);
            page.extend(self.decode_rows(tail, decode_feed_row).await?);
        }
        Ok(page)
    }

    /// The greatest position written for `A`; `Position::START` without events.
    pub(super) async fn journal_head<A: Aggregate>(&self) -> Result<Position, PersistenceError> {
        let row = sqlx::query(&self.sql.head)
            .bind(A::TYPE)
            .fetch_optional(&self.pool)
            .await
            .map_err(PostgresRepositoryError::from)?;
        match row {
            None => Ok(Position::START),
            Some(row) => Ok(parse_position(
                &row.try_get::<String, _>("position").map_err(row_decode_error)?,
            )?),
        }
    }

    /// The aggregate ids of `A` above `after` in id order, at most `limit` of them.
    pub(super) async fn aggregate_ids_page<A: Aggregate>(
        &self,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, PersistenceError> {
        let page_limit = page_limit(limit)?;
        let query = sqlx::query(&self.sql.aggregate_ids_after)
            .bind(A::TYPE)
            .bind(after)
            .bind(page_limit);
        self.decode_rows(query, |row| row.try_get("aggregate_id").map_err(row_decode_error))
            .await
    }

    /// The stored formats of `A` by the index of the formats, one probe per format. The database returns them in the
    /// collation of its column; the port orders them by bytes, so they are sorted here.
    pub(super) async fn read_stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
        let query = sqlx::query(&self.sql.stored_formats).bind(A::TYPE);
        let mut formats = decode_rows_over(&self.pool, query, decode_format_row).await?;
        formats.sort_unstable();
        Ok(formats)
    }

    /// The stored formats of `A`, as [`stored_formats`](cqrsx_core::journal::repository::EventRepository::stored_formats)
    /// returns them, read over `connection` and not over the repository's pool: for a caller that holds a connection
    /// and must open no other (the build, right after the probe of the schema).
    pub(crate) async fn stored_formats_over<A: Aggregate>(
        &self,
        connection: &mut PgConnection,
    ) -> Result<Vec<StoredFormat>, PersistenceError> {
        let query = sqlx::query(&self.sql.stored_formats).bind(A::TYPE);
        let mut formats = decode_rows_over(connection, query, decode_format_row).await?;
        formats.sort_unstable();
        Ok(formats)
    }

    /// Runs `query` over the repository's pool and decodes each row with `decode` ([`decode_rows_over`]).
    async fn decode_rows<T>(
        &self,
        query: Query<'_, Postgres, PgArguments>,
        decode: impl Fn(&PgRow) -> Result<T, PostgresRepositoryError>,
    ) -> Result<Vec<T>, PersistenceError> {
        decode_rows_over(&self.pool, query, decode).await
    }
}

/// Runs `query` over `executor` and decodes each row with `decode` as it arrives, in the order of the result: the rows
/// are never held all at once, and the first row that does not decode ends the read with its error.
async fn decode_rows_over<'c, T>(
    executor: impl Executor<'c, Database = Postgres>,
    query: Query<'_, Postgres, PgArguments>,
    decode: impl Fn(&PgRow) -> Result<T, PostgresRepositoryError>,
) -> Result<Vec<T>, PersistenceError> {
    let mut rows = query.fetch(executor);
    let mut decoded = Vec::new();
    while let Some(row) = rows.try_next().await.map_err(PostgresRepositoryError::from)? {
        decoded.push(decode(&row)?);
    }
    Ok(decoded)
}

/// A journal page needs a positive limit that fits `bigint`, checked before any statement.
fn page_limit(limit: usize) -> Result<i64, PostgresRepositoryError> {
    if limit == 0 {
        return Err(PostgresRepositoryError::Unexpected("feed page limit must be positive".into()));
    }
    encode_bigint(limit)
}

pub(super) fn decode_feed_row(row: &PgRow) -> Result<FeedEntry, PostgresRepositoryError> {
    Ok(FeedEntry {
        position: parse_position(&row.try_get::<String, _>("position").map_err(row_decode_error)?)?,
        event: decode_event_row(row)?,
    })
}

/// An `xid8` travels as decimal text; anything else is a damaged row.
pub(super) fn parse_position(text: &str) -> Result<Position, PostgresRepositoryError> {
    text.parse()
        .map_err(|error: ParseIntError| PostgresRepositoryError::Deserialization(Box::new(error)))
}

pub(super) fn decode_event_row(row: &PgRow) -> Result<SerializedEvent, PostgresRepositoryError> {
    Ok(SerializedEvent {
        aggregate_id: row.try_get("aggregate_id").map_err(row_decode_error)?,
        sequence: decode_usize(row.try_get("sequence").map_err(row_decode_error)?)?,
        aggregate_type: row.try_get("aggregate_type").map_err(row_decode_error)?,
        event_type: row.try_get("event_type").map_err(row_decode_error)?,
        event_version: row.try_get("event_version").map_err(row_decode_error)?,
        command_id: CommandId::from(row.try_get::<Uuid, _>("command_id").map_err(row_decode_error)?),
        correlation_id: CommandId::from(row.try_get::<Uuid, _>("correlation_id").map_err(row_decode_error)?),
        recorded_at: row.try_get::<DateTime<Utc>, _>("recorded_at").map_err(row_decode_error)?,
        payload: row.try_get("payload").map_err(row_decode_error)?,
        metadata: row.try_get("metadata").map_err(row_decode_error)?,
    })
}

fn decode_format_row(row: &PgRow) -> Result<StoredFormat, PostgresRepositoryError> {
    Ok(StoredFormat {
        event_type: row.try_get("event_type").map_err(row_decode_error)?,
        event_version: row.try_get("event_version").map_err(row_decode_error)?,
    })
}

pub(super) fn decode_snapshot_row(row: &PgRow) -> Result<SerializedSnapshot, PostgresRepositoryError> {
    Ok(SerializedSnapshot {
        aggregate_id: row.try_get("aggregate_id").map_err(row_decode_error)?,
        payload: row.try_get("payload").map_err(row_decode_error)?,
        format: row.try_get("format").map_err(row_decode_error)?,
        last_sequence: decode_usize(row.try_get("last_sequence").map_err(row_decode_error)?)?,
        revision: decode_usize(row.try_get("revision").map_err(row_decode_error)?)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_and_page_limits_are_checked_before_any_statement() {
        assert_eq!(parse_position("42").unwrap(), Position::new(42));
        assert!(matches!(
            parse_position("x"),
            Err(PostgresRepositoryError::Deserialization(_))
        ));
        assert_eq!(page_limit(1).unwrap(), 1);
        assert!(matches!(
            page_limit(0),
            Err(PostgresRepositoryError::Unexpected(error)) if error.to_string() == "feed page limit must be positive"
        ));
        #[cfg(target_pointer_width = "64")]
        assert!(matches!(page_limit(usize::MAX), Err(PostgresRepositoryError::Unexpected(_))));
    }
}
