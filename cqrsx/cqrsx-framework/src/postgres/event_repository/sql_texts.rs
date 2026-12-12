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
    /// The stored formats of one aggregate type, one visit of the index `events_format_idx` per format. PostgreSQL has no
    /// distinct scan of an index: `DISTINCT` and `GROUP BY` read every entry of the type, so the recursion asks the index
    /// for the first format and then, from the one it holds, for the next above it. The parentheses of the first part keep
    /// its `LIMIT` on it and off the whole `UNION ALL`. The database orders the formats by the collation of its column;
    /// the repository sorts the answer by bytes.
    pub(super) stored_formats: String,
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
            stored_formats: format!(
                "
WITH RECURSIVE format AS (
    (SELECT event_type, event_version
       FROM {events}
      WHERE aggregate_type = $1
      ORDER BY event_type, event_version
      LIMIT 1)
    UNION ALL
    SELECT next.event_type, next.event_version
      FROM format
     CROSS JOIN LATERAL (
        SELECT e.event_type, e.event_version
          FROM {events} AS e
         WHERE e.aggregate_type = $1
           AND (e.event_type, e.event_version) > (format.event_type, format.event_version)
         ORDER BY e.event_type, e.event_version
         LIMIT 1
     ) AS next
)
SELECT event_type, event_version FROM format"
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
    use sqlx::Row;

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
                "stored_formats",
                sql.stored_formats.as_str(),
                "\nWITH RECURSIVE format AS (\n    (SELECT event_type, event_version\n       FROM ledger_events\n      WHERE aggregate_type = $1\n      ORDER BY event_type, event_version\n      LIMIT 1)\n    UNION ALL\n    SELECT next.event_type, next.event_version\n      FROM format\n     CROSS JOIN LATERAL (\n        SELECT e.event_type, e.event_version\n          FROM ledger_events AS e\n         WHERE e.aggregate_type = $1\n           AND (e.event_type, e.event_version) > (format.event_type, format.event_version)\n         ORDER BY e.event_type, e.event_version\n         LIMIT 1\n     ) AS next\n)\nSELECT event_type, event_version FROM format"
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

    /// A database of the canonical schema on a container, for the plans of the statements.
    async fn database() -> cqrsx_fixtures::postgres::Postgres {
        cqrsx_fixtures::postgres::Postgres::start(
            |options| sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options),
            &[crate::postgres::EVENT_STORE_SCHEMA],
        )
        .await
    }

    /// `rows` events of aggregate type `ledger` spread evenly over `formats` formats (`type0`.. at version 1), each of
    /// its own aggregate `{prefix}{n}`.
    async fn fill(pool: &sqlx::PgPool, prefix: &str, rows: i64, formats: i64) {
        sqlx::query(
            "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id,
                                 recorded_at, payload, metadata)
             SELECT 'ledger', $1 || n, 1, 'type' || (n % $3), 1, gen_random_uuid(), gen_random_uuid(), now(), '{}', '{}'
               FROM generate_series(1, $2::bigint) AS n",
        )
        .bind(prefix)
        .bind(rows)
        .bind(formats)
        .execute(pool)
        .await
        .unwrap();
    }

    /// The plan of `statement` as JSON, with the options of `EXPLAIN` given and `$1` bound to `ledger` unless the plan is
    /// the generic one.
    async fn plan(pool: &sqlx::PgPool, options: &str, statement: &str) -> serde_json::Value {
        let explain = format!("EXPLAIN ({options}) {statement}");
        if options.contains("GENERIC_PLAN") {
            // A generic plan is planned without the value of `$1`, which only the simple protocol allows in the text.
            let row = sqlx::raw_sql(&explain).fetch_one(pool).await.unwrap();
            return row.try_get::<serde_json::Value, _>(0).unwrap();
        }
        sqlx::query_scalar::<_, serde_json::Value>(&explain)
            .bind("ledger")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Fails unless `plan` reads the events by two visits of `index` and nothing else, a `LIMIT` over each: the first
    /// format, and the next one above the format held. No scan of the table, no bitmap, no sort.
    fn walks_the_index(plan: &serde_json::Value, index: &str, case: &str) {
        let text = plan.to_string();
        let (mut scans, mut limits) = (Vec::new(), 0);
        let mut nodes = vec![&plan[0]["Plan"]];
        while let Some(node) = nodes.pop() {
            match node["Node Type"].as_str().unwrap() {
                "Limit" => limits += 1,
                "Index Only Scan" | "Index Scan" => scans.push(node["Index Name"].as_str().unwrap()),
                other => assert!(
                    !other.contains("Scan") || other == "CTE Scan" || other == "WorkTable Scan",
                    "{case} has {other}: {text}"
                ),
            }
            nodes.extend(node["Plans"].as_array().into_iter().flatten());
        }
        assert_eq!(scans, [index; 2], "{case}: {text}");
        assert_eq!(limits, 2, "{case}: {text}");
        for node in ["Seq Scan", "Bitmap Heap Scan", "\"Sort\""] {
            assert!(!text.contains(node), "{case} has {node}: {text}");
        }
    }

    /// The statement walks the index of the formats and never the table or a sort, with the statistics of a table that was
    /// analysed, with none (a table that nothing has vacuumed) and in the generic plan of a prepared statement.
    #[tokio::test]
    async fn the_stored_formats_come_out_of_the_index_of_the_formats_whatever_the_statistics() {
        let database = database().await;
        let pool = &database.pool;
        let statement = SqlTexts::new("events", "snapshots").stored_formats;
        let walks_the_index = |plan: &serde_json::Value, case: &str| walks_the_index(plan, "events_format_idx", case);
        sqlx::raw_sql("ALTER TABLE events SET (autovacuum_enabled = false)")
            .execute(pool)
            .await
            .unwrap();
        fill(pool, "a", 5_000, 7).await;
        walks_the_index(&plan(pool, "FORMAT JSON", &statement).await, "no statistics");
        sqlx::raw_sql("ANALYZE events").execute(pool).await.unwrap();
        walks_the_index(&plan(pool, "FORMAT JSON", &statement).await, "analysed");
        walks_the_index(&plan(pool, "GENERIC_PLAN, FORMAT JSON", &statement).await, "generic plan");
        database.close().await;
    }

    /// What the probe of the schema accepts as the index of the formats is what the statement walks, and what it refuses
    /// the statement does not walk: an index under another name; an index of another collation than its column, over
    /// which the statement would sort the events of the type at every format; the index over a column declared with a
    /// collation of its own.
    #[tokio::test]
    async fn the_index_the_probe_accepts_is_the_index_the_statement_walks() {
        use crate::postgres::open::probe;
        let database = database().await;
        let pool = &database.pool;
        let statement = SqlTexts::new("events", "snapshots").stored_formats;
        let journal = [("events", "event_type, event_version")];
        fill(pool, "a", 5_000, 7).await;
        let cases = [
            (
                "DROP INDEX events_format_idx",
                "(aggregate_type, event_type, event_version)",
                true,
            ),
            (
                "DROP INDEX v",
                "(aggregate_type, event_type COLLATE \"C\", event_version)",
                false,
            ),
            (
                "DROP INDEX v",
                "(aggregate_type COLLATE \"C\", event_type, event_version)",
                false,
            ),
            (
                "DROP INDEX v; ALTER TABLE events ALTER COLUMN event_type TYPE text COLLATE \"C\"",
                "(aggregate_type, event_type, event_version)",
                true,
            ),
        ];
        for (before, definition, accepted) in cases {
            sqlx::raw_sql(&format!("{before}; CREATE INDEX v ON events {definition}; ANALYZE events"))
                .execute(pool)
                .await
                .unwrap();
            let plan = plan(pool, "FORMAT JSON", &statement).await;
            assert_eq!(probe(pool, &journal).await.is_ok(), accepted, "{definition}");
            if accepted {
                walks_the_index(&plan, "v", definition);
            } else {
                // Whatever it reads the events by, it has to sort them itself.
                let text = plan.to_string();
                assert!(text.contains("\"Sort\""), "{definition}: {text}");
            }
        }
        database.close().await;
    }

    /// The pages the statement touches follow the number of formats: seven formats cost the same over a thousand events and
    /// over a hundred thousand, give or take two pages a format.
    #[tokio::test]
    async fn the_cost_of_the_stored_formats_follows_the_formats_not_the_events() {
        let database = database().await;
        let pool = &database.pool;
        let statement = SqlTexts::new("events", "snapshots").stored_formats;
        let pages = async || {
            sqlx::raw_sql("VACUUM (ANALYZE) events").execute(pool).await.unwrap();
            let plan = plan(pool, "ANALYZE, BUFFERS, FORMAT JSON", &statement).await;
            let top = &plan[0]["Plan"];
            let blocks = |name: &str| top[name].as_i64().unwrap();
            blocks("Shared Hit Blocks") + blocks("Shared Read Blocks")
        };
        fill(pool, "small", 1_000, 7).await;
        let small = pages().await;
        fill(pool, "large", 99_000, 7).await;
        let large = pages().await;
        assert!(large < 100, "{large} pages over 100 000 events");
        assert!(
            (large - small).abs() <= 2 * 7,
            "{small} pages over 1 000 events, {large} over 100 000"
        );
        database.close().await;
    }
}
