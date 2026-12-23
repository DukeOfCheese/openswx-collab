-- scope: region
-- How far this region has applied the directory's events: one row, which also names the region, so
-- that a node started against another region's database is refused.
--
-- Kept in step with ../sqlite/0010_directory_cursor.sql: the two differ only in COLLATE "C".
--
-- Never edit this file once released: add 0011_<what>.sql instead.

CREATE TABLE directory_cursor (
    region VARCHAR(32) COLLATE "C" NOT NULL PRIMARY KEY,
    last_id BIGINT NOT NULL
);
