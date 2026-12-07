//! The SQL texts of the event repository, built once for its tables.

/// The columns of an event row: the order in which `insert_event` binds them and [`EVENT_SELECTION`] selects them.
const EVENT_COLUMNS: &str = "aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, metadata";

/// [`EVENT_COLUMNS`] as the event queries select them: the JSON columns as their text, which the core decodes straight
/// into the typed event (`json` to `text` copies the stored text).
const EVENT_SELECTION: &str = "aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload::text AS payload, metadata::text AS metadata";

/// The columns of a snapshot row: the order in which the snapshot writes bind them and [`SNAPSHOT_SELECTION`] selects
/// them.
const SNAPSHOT_COLUMNS: &str = "aggregate_type, aggregate_id, last_sequence, revision, format, payload";

/// [`SNAPSHOT_COLUMNS`] as `select_snapshot` selects them: the state as its text.
const SNAPSHOT_SELECTION: &str = "aggregate_type, aggregate_id, last_sequence, revision, format, payload::text AS payload";

/// Every statement of the repository over its two tables, formatted when the repository is built and shared by its
/// clones. A text never changes afterwards, so SQLx prepares each one once per connection. The writes bind the JSON as
/// `text` and cast it, `$n::json`: PostgreSQL checks the text once and stores it as it is. A `serde_json::Value` would
/// be declared `jsonb` by SQLx, which PostgreSQL parses into `jsonb`, prints and checks again on the way into `json`.
#[derive(Debug)]
pub(crate) struct SqlTexts {
    pub(super) select_events: String,
    /// The watermark is a parameter, not a literal: one text for every watermark, so SQLx's per-connection statement
    /// cache prepares it once instead of once per new snapshot.
    pub(super) select_events_after: String,
    pub(super) sequence_of_command: String,
    pub(super) insert_event: String,
    pub(super) count_events: String,
    /// The events of one type above a position, at most $3 of them: the LIMIT stops the index scan, so a reader far
    /// behind is counted in bounded time.
    pub(super) count_after: String,
    /// sqlx has no xid8: the position travels as decimal text in both directions. The horizon
    /// `pg_snapshot_xmin(pg_current_snapshot())` belongs to this statement's snapshot: every transaction below it has
    /// finished, so the page has no holes, and the LIMIT keeps the planner on the feed index whatever it estimates for
    /// the range.
    pub(super) feed_page: String,
    /// The rest of the transaction a full page ended in; it finished before the page was read.
    pub(super) feed_tail: String,
    pub(super) head: String,
    pub(super) aggregate_ids_after: String,
    /// The first snapshot of an aggregate (revision 1); one already there for the same `last_sequence` leaves the
    /// statement without a row, which the write reads as a conflict.
    pub(super) insert_snapshot: String,
    /// A later snapshot over the one of the revision before it ($7); any other revision in the table leaves the
    /// statement without a row, a conflict. It binds $1 to $6 as `insert_snapshot` does.
    pub(super) update_snapshot: String,
    pub(super) select_snapshot: String,
}

impl SqlTexts {
    pub(super) fn new(events: &str, snapshots: &str) -> Self {
        Self {
            select_events: format!(
                "
SELECT {EVENT_SELECTION}
  FROM {events}
  WHERE aggregate_type = $1 AND aggregate_id = $2
  ORDER BY sequence"
            ),
            select_events_after: format!(
                "
SELECT {EVENT_SELECTION}
  FROM {events}
  WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence > $3
  ORDER BY sequence"
            ),
            sequence_of_command: format!(
                "
SELECT sequence
  FROM {events}
  WHERE aggregate_type = $1 AND aggregate_id = $2 AND command_id = $3"
            ),
            insert_event: format!(
                "
INSERT INTO {events} ({EVENT_COLUMNS})
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::json, $10::json) ON CONFLICT DO NOTHING"
            ),
            count_events: format!(
                "
SELECT count(*) AS events, count(DISTINCT aggregate_id) AS aggregates
  FROM {events}
  WHERE aggregate_type = $1"
            ),
            count_after: format!(
                "
SELECT count(*) AS events
  FROM (SELECT 1 FROM {events} WHERE aggregate_type = $1 AND tx > $2::text::xid8 LIMIT $3) AS capped"
            ),
            feed_page: format!(
                "
SELECT {EVENT_SELECTION}, tx::text AS position
  FROM {events}
  WHERE aggregate_type = $1 AND tx > $2::text::xid8 AND tx < pg_snapshot_xmin(pg_current_snapshot())
  ORDER BY tx, aggregate_id, sequence
  LIMIT $3"
            ),
            feed_tail: format!(
                "
SELECT {EVENT_SELECTION}, tx::text AS position
  FROM {events}
  WHERE aggregate_type = $1 AND tx = $2::text::xid8 AND (aggregate_id, sequence) > ($3, $4)
  ORDER BY aggregate_id, sequence"
            ),
            head: format!(
                "
SELECT tx::text AS position
  FROM {events}
  WHERE aggregate_type = $1
  ORDER BY tx DESC
  LIMIT 1"
            ),
            aggregate_ids_after: format!(
                "
SELECT DISTINCT aggregate_id
  FROM {events}
  WHERE aggregate_type = $1 AND aggregate_id > $2
  ORDER BY aggregate_id
  LIMIT $3"
            ),
            insert_snapshot: format!(
                "
INSERT INTO {snapshots} ({SNAPSHOT_COLUMNS})
VALUES ($1, $2, $3, $4, $5, $6::json) ON CONFLICT (aggregate_type, aggregate_id, last_sequence) DO NOTHING"
            ),
            update_snapshot: format!(
                "
UPDATE {snapshots}
  SET last_sequence = $3, revision = $4, format = $5, payload = $6::json
  WHERE aggregate_type = $1 AND aggregate_id = $2 AND revision = $7"
            ),
            select_snapshot: format!(
                "
SELECT {SNAPSHOT_SELECTION}
  FROM {snapshots}
  WHERE aggregate_type = $1 AND aggregate_id = $2"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every text in full, built over tables of other names than the defaults: a statement changed by accident fails
    /// here, and so does a table name spliced into the wrong text.
    #[test]
    fn every_text_is_pinned_over_the_tables_it_was_built_for() {
        let sql = SqlTexts::new("ledger_events", "ledger_snapshots");
        let event = "aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, metadata";
        let snapshot = "aggregate_type, aggregate_id, last_sequence, revision, format, payload";
        let selected_event = "aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload::text AS payload, metadata::text AS metadata";
        let selected_snapshot = "aggregate_type, aggregate_id, last_sequence, revision, format, payload::text AS payload";
        let pinned = [
            (
                "select_events",
                sql.select_events.as_str(),
                format!("\nSELECT {selected_event}\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND aggregate_id = $2\n  ORDER BY sequence"),
            ),
            (
                "select_events_after",
                sql.select_events_after.as_str(),
                format!(
                    "\nSELECT {selected_event}\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence > $3\n  ORDER BY sequence"
                ),
            ),
            (
                "sequence_of_command",
                sql.sequence_of_command.as_str(),
                "\nSELECT sequence\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND aggregate_id = $2 AND command_id = $3".to_owned(),
            ),
            (
                "insert_event",
                sql.insert_event.as_str(),
                format!(
                    "\nINSERT INTO ledger_events ({event})\nVALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::json, $10::json) ON CONFLICT DO NOTHING"
                ),
            ),
            (
                "feed_page",
                sql.feed_page.as_str(),
                format!(
                    "\nSELECT {selected_event}, tx::text AS position\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND tx > $2::text::xid8 AND tx < pg_snapshot_xmin(pg_current_snapshot())\n  ORDER BY tx, aggregate_id, sequence\n  LIMIT $3"
                ),
            ),
            (
                "feed_tail",
                sql.feed_tail.as_str(),
                format!(
                    "\nSELECT {selected_event}, tx::text AS position\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND tx = $2::text::xid8 AND (aggregate_id, sequence) > ($3, $4)\n  ORDER BY aggregate_id, sequence"
                ),
            ),
            (
                "head",
                sql.head.as_str(),
                "\nSELECT tx::text AS position\n  FROM ledger_events\n  WHERE aggregate_type = $1\n  ORDER BY tx DESC\n  LIMIT 1".to_owned(),
            ),
            (
                "aggregate_ids_after",
                sql.aggregate_ids_after.as_str(),
                "\nSELECT DISTINCT aggregate_id\n  FROM ledger_events\n  WHERE aggregate_type = $1 AND aggregate_id > $2\n  ORDER BY aggregate_id\n  LIMIT $3"
                    .to_owned(),
            ),
            (
                "insert_snapshot",
                sql.insert_snapshot.as_str(),
                format!(
                    "\nINSERT INTO ledger_snapshots ({snapshot})\nVALUES ($1, $2, $3, $4, $5, $6::json) ON CONFLICT (aggregate_type, aggregate_id, last_sequence) DO NOTHING"
                ),
            ),
            (
                "update_snapshot",
                sql.update_snapshot.as_str(),
                "\nUPDATE ledger_snapshots\n  SET last_sequence = $3, revision = $4, format = $5, payload = $6::json\n  WHERE aggregate_type = $1 AND aggregate_id = $2 AND revision = $7"
                    .to_owned(),
            ),
            (
                "select_snapshot",
                sql.select_snapshot.as_str(),
                format!("\nSELECT {selected_snapshot}\n  FROM ledger_snapshots\n  WHERE aggregate_type = $1 AND aggregate_id = $2"),
            ),
        ];
        for (name, built, expected) in pinned {
            assert_eq!(built, expected, "the text {name}");
        }
    }
}
