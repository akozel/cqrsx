-- A clean database of the box office: the schemas of the library, which the Makefile copies to /schemas.
-- The example adds no table of its own: its views live in MongoDB.
\i /schemas/001-event-store.sql
\i /schemas/002-transactional-outbox.sql
