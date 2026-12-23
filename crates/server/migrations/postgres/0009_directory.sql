-- scope: directory
-- The directory: what every region has to agree on when a server is split (accounts are in the
-- tables 0001 makes). Here are the regions, which organisation is in which region and who belongs
-- to it (`org_directory`, `account_orgs`), the regions that keep a copy of an account
-- (`account_regions`), what the regions have to be told (`directory_events`) and how far each has
-- read (`region_cursors`). One database is the directory and a region at once.
--
-- None of these has a foreign key to `users` or `orgs`: the other side may be in another database.
-- `org_directory.region` is NULL on a server with one database; `directory_events.region` is NULL
-- for an event every region gets. The `directory_events` row of `server_locks` is locked to insert
-- one event at a time, so that their ids are in commit order.
--
-- An identity column never gives an id again: the regions read past a cursor.
--
-- Kept in step with ../sqlite/0009_directory.sql: the two differ only in the id column and in
-- COLLATE "C".
--
-- Never edit this file once released: add 0010_<what>.sql instead.

CREATE TABLE regions (
    id VARCHAR(32) COLLATE "C" NOT NULL PRIMARY KEY,
    name VARCHAR(200) COLLATE "C" NOT NULL,
    api_base VARCHAR(2048) COLLATE "C" NOT NULL,
    accepting BOOLEAN NOT NULL
);

CREATE TABLE org_directory (
    org_id VARCHAR(32) COLLATE "C" NOT NULL PRIMARY KEY,
    region VARCHAR(32) COLLATE "C" NULL,
    name VARCHAR(200) COLLATE "C" NOT NULL,
    state VARCHAR(16) COLLATE "C" NOT NULL,
    created_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE account_orgs (
    user_id VARCHAR(32) COLLATE "C" NOT NULL,
    org_id VARCHAR(32) COLLATE "C" NOT NULL,
    role VARCHAR(16) COLLATE "C" NOT NULL,
    PRIMARY KEY (user_id, org_id)
);
CREATE INDEX ix_account_orgs_org_id ON account_orgs (org_id);

CREATE TABLE account_regions (
    user_id VARCHAR(32) COLLATE "C" NOT NULL,
    region VARCHAR(32) COLLATE "C" NOT NULL,
    PRIMARY KEY (user_id, region)
);

CREATE TABLE directory_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    region VARCHAR(32) COLLATE "C" NULL,
    kind VARCHAR(32) COLLATE "C" NOT NULL,
    payload TEXT COLLATE "C" NOT NULL,
    created_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE region_cursors (
    region VARCHAR(32) COLLATE "C" NOT NULL PRIMARY KEY,
    last_id BIGINT NOT NULL,
    moved_at DOUBLE PRECISION NOT NULL
);

INSERT INTO server_locks (name) VALUES ('directory_events');

-- The organisations there are already, and who belongs to them. (A deleted one is gone for
-- everyone; on an empty database, and in a directory of its own, there are none.)
INSERT INTO org_directory (org_id, region, name, state, created_at)
SELECT id, NULL, name, 'active', created_at FROM orgs WHERE deleted_at IS NULL;

INSERT INTO account_orgs (user_id, org_id, role)
SELECT m.user_id, m.org_id, m.role FROM org_members m
JOIN orgs o ON o.id = m.org_id WHERE o.deleted_at IS NULL;
