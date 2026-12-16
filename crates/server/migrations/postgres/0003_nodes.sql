-- The servers sharing this database: one row per node, kept by the node's heartbeat. A node is
-- live while its row is not `stopped` and was seen within `dead_after` seconds (its own setting,
-- stored so that the others can check it).
--
-- Kept in step with ../sqlite/0003_nodes.sql: the two differ only in COLLATE "C".
--
-- Never edit this file once released: add 0004_<what>.sql instead.

CREATE TABLE nodes (
    node_id VARCHAR(64) COLLATE "C" NOT NULL PRIMARY KEY,
    address VARCHAR(512) COLLATE "C" NOT NULL,
    state VARCHAR(16) COLLATE "C" NOT NULL,
    started_at DOUBLE PRECISION NOT NULL,
    seen_at DOUBLE PRECISION NOT NULL,
    dead_after DOUBLE PRECISION NOT NULL
);
