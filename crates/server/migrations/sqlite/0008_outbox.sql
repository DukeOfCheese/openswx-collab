-- scope: region
-- The outbox: what the server has to tell an extension, written in the transaction of the change
-- it is about and deleted once delivered. `org_id` has no foreign key: an `org_deleted` event
-- outlives its organisation. `source_id` is the directory event a row came from; a repeat of it
-- is ignored.
--
-- AUTOINCREMENT: the id of a deleted row is never given again, as an extension recognises a
-- repeated delivery by it.
--
-- Kept in step with ../postgres/0008_outbox.sql: the two differ only in the id column and in
-- COLLATE "C".
--
-- Never edit this file once released: add 0009_<what>.sql instead.

CREATE TABLE event_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at DOUBLE PRECISION NOT NULL,
    org_id VARCHAR(32),
    kind VARCHAR(32) NOT NULL,
    payload TEXT NOT NULL,
    source_id BIGINT UNIQUE
);

CREATE INDEX ix_event_outbox_kind_id ON event_outbox (kind, id);
