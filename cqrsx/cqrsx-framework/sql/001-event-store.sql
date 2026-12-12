CREATE TABLE IF NOT EXISTS events
(
    aggregate_type text                         NOT NULL,
    aggregate_id   text                         NOT NULL,
    sequence       bigint CHECK (sequence >= 0) NOT NULL,
    event_type     text                         NOT NULL,
    event_version  integer CHECK (event_version > 0) NOT NULL,
    -- The command that committed the event and the first command of its chain (equal for a command that starts one).
    command_id     uuid                         NOT NULL,
    correlation_id uuid                         NOT NULL,
    -- When the event was written, by the clock of the node that committed it.
    recorded_at    timestamptz                  NOT NULL,
    payload        json                         NOT NULL,
    -- The application's metadata: an object of strings the framework does not read.
    metadata       json                         NOT NULL,
    tx             xid8                         NOT NULL DEFAULT pg_current_xact_id(),
    PRIMARY KEY (aggregate_type, aggregate_id, sequence)
);

-- The journal of one aggregate type in commit order: feed pages, the head and the keys page by page.
CREATE INDEX IF NOT EXISTS events_feed_idx ON events (aggregate_type, tx, aggregate_id, sequence);

-- One event of an aggregate per command: the journal's guarantee, and the lookup of a command's event.
CREATE UNIQUE INDEX IF NOT EXISTS events_command_idx ON events (aggregate_type, aggregate_id, command_id);

-- The stored formats of an aggregate type: every format once, whatever the number of its events.
CREATE INDEX IF NOT EXISTS events_format_idx ON events (aggregate_type, event_type, event_version);

CREATE TABLE IF NOT EXISTS snapshots
(
    aggregate_type   text                                 NOT NULL,
    aggregate_id     text                                 NOT NULL,
    last_sequence    bigint CHECK (last_sequence >= 0)    NOT NULL,
    revision         bigint CHECK (revision >= 0)         NOT NULL,
    format           text                                 NOT NULL,
    payload          json                                 NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, last_sequence)
);
