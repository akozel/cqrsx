//! Event/snapshot writes; each operation owns its complete transaction.
use super::{PostgresEventRepository, encode_bigint};
use crate::postgres::error::PostgresRepositoryError;
use cqrsx_core::{
    domain::aggregate::Aggregate,
    journal::{PersistenceError, serialized_event::SerializedEvent, snapshot::SerializedSnapshot},
};
use sqlx::{PgConnection, Postgres, postgres::PgArguments, query::Query};
use uuid::Uuid;

impl PostgresEventRepository {
    /// Writes `events` and the snapshot of the same commit in one transaction, or nothing: an event on a taken
    /// sequence or command id, or a snapshot whose revision is not the next one, is [`PersistenceError::Conflict`]
    /// and rolls the whole commit back.
    pub(super) async fn persist_batch<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot: Option<SerializedSnapshot>,
    ) -> Result<(), PersistenceError> {
        // A number that does not fit `bigint` or a revision 0 is refused before the transaction begins.
        for event in events {
            encode_bigint(event.sequence)?;
        }
        if let Some(snapshot) = &snapshot {
            encode_bigint(snapshot.last_sequence)?;
            encode_bigint(snapshot.revision)?;
            if snapshot.revision == 0 {
                return Err(PostgresRepositoryError::Unexpected("snapshot revision must be positive".into()).into());
            }
        }
        let mut tx = self.pool.begin().await.map_err(PostgresRepositoryError::from)?;
        for event in events {
            self.insert_event::<A>(&mut tx, event).await?;
        }
        if let Some(snapshot) = &snapshot {
            self.write_snapshot::<A>(&mut tx, snapshot).await?;
        }
        tx.commit().await.map_err(PostgresRepositoryError::from)?;
        Ok(())
    }

    async fn insert_event<A: Aggregate>(
        &self,
        connection: &mut PgConnection,
        event: &SerializedEvent,
    ) -> Result<(), PostgresRepositoryError> {
        let insert = sqlx::query(&self.sql.insert_event)
            .bind(A::TYPE)
            .bind(&event.aggregate_id)
            .bind(encode_bigint(event.sequence)?)
            .bind(&event.event_type)
            .bind(event.event_version)
            .bind(Uuid::from(event.command_id))
            .bind(Uuid::from(event.correlation_id))
            .bind(event.recorded_at)
            .bind(event.payload.as_str())
            .bind(event.metadata.as_str());
        // `ON CONFLICT DO NOTHING`: a taken sequence or command id inserts no row.
        write_one_row(connection, insert).await
    }

    /// Revision 1 inserts the aggregate's first snapshot; a later revision replaces the one before it.
    async fn write_snapshot<A: Aggregate>(
        &self,
        connection: &mut PgConnection,
        snapshot: &SerializedSnapshot,
    ) -> Result<(), PostgresRepositoryError> {
        let statement = if snapshot.revision == 1 {
            &self.sql.insert_snapshot
        } else {
            &self.sql.update_snapshot
        };
        let write = sqlx::query(statement)
            .bind(A::TYPE)
            .bind(&snapshot.aggregate_id)
            .bind(encode_bigint(snapshot.last_sequence)?)
            .bind(encode_bigint(snapshot.revision)?)
            .bind(snapshot.format.as_str())
            .bind(snapshot.payload.as_str());
        let write = if snapshot.revision == 1 {
            write
        } else {
            write.bind(encode_bigint(snapshot.revision - 1)?)
        };
        write_one_row(connection, write).await
    }
}

/// Runs `statement`, which writes one row unless a concurrent write got there first: no row is a conflict.
async fn write_one_row(
    connection: &mut PgConnection,
    statement: Query<'_, Postgres, PgArguments>,
) -> Result<(), PostgresRepositoryError> {
    match statement.execute(connection).await?.rows_affected() {
        1 => Ok(()),
        _ => Err(PostgresRepositoryError::Conflict),
    }
}
