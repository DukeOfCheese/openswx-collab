-- scope: both
-- Background jobs of an extension (`job_leases`: which node runs a named job, fenced by epoch), the
-- scope each extension migration was written for (`extension_migrations.scope`), and the named
-- locks a transaction takes to serialise a decision across nodes (`server_locks`).
--
-- Kept in step with ../sqlite/0005_ext_scope_jobs.sql: the two differ only in COLLATE "C".
--
-- Never edit this file once released: add 0006_<what>.sql instead.

CREATE TABLE job_leases (
    name VARCHAR(64) COLLATE "C" NOT NULL PRIMARY KEY,
    node_id VARCHAR(64) COLLATE "C" NOT NULL,
    epoch BIGINT NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL
);

ALTER TABLE extension_migrations ADD COLUMN scope VARCHAR(16) COLLATE "C" NOT NULL DEFAULT 'both';

CREATE TABLE server_locks (
    name VARCHAR(32) COLLATE "C" NOT NULL PRIMARY KEY
);

INSERT INTO server_locks (name) VALUES ('seats');
