-- The table of the view `concert_halls`: one row per concert, the document in `payload`. The framework
-- creates no tables of views; apply this file after the schemas of `cqrsx-framework/sql`.
CREATE TABLE concert_halls (
    view_id       TEXT COLLATE "C" PRIMARY KEY,
    revision      BIGINT CHECK (revision >= 0),
    last_sequence BIGINT NOT NULL DEFAULT 0,
    payload       JSON NOT NULL
);
