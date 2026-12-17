-- What the sign-in, OAuth-start and reset limits count, so that every node of a cluster counts the
-- same: `rate_counts` holds one counter per (limit kind, hashed key, time bucket); `users.failed_sign_ins`
-- counts an account's failed sign-ins from networks it has not used before; `sign_in_networks`
-- remembers the networks an account last signed in from.
--
-- `rate_counts.key` is the hex SHA-256 of the key text (never an address). It is VARCHAR(64), not
-- CHAR(64), and `failed_sign_ins` is BIGINT, not INTEGER: the types the other migrations use (the
-- schema test and sqlx know no others); a SHA-256 hex text is always 64 characters.
--
-- Kept in step with ../sqlite/0004_rate_limits.sql: the two differ only in COLLATE "C".
--
-- Never edit this file once released: add 0005_<what>.sql instead.

CREATE TABLE rate_counts (
    kind VARCHAR(8) COLLATE "C" NOT NULL,
    key VARCHAR(64) COLLATE "C" NOT NULL,
    bucket BIGINT NOT NULL,
    count BIGINT NOT NULL,
    PRIMARY KEY (kind, key, bucket)
);

ALTER TABLE users ADD COLUMN failed_sign_ins BIGINT NOT NULL DEFAULT 0;

CREATE TABLE sign_in_networks (
    user_id VARCHAR(32) COLLATE "C" NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    network VARCHAR(64) COLLATE "C" NOT NULL,
    last_success_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (user_id, network)
);
