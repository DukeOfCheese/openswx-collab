# Project 3b (limits): sign-in, OAuth-start and reset limits across the cluster Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave (and run the whole Global Constraints check on the merge) before the next wave starts.

**Goal:** The sign-in (L1, L2), reset (R1) and OAuth-start (O1) limits move from per-process memory into the
shared database, keyed first by account and second by source network, with new per-network limits (N1, N2),
a ceiling on consecutive failures per account (C1), known networks that keep the owner in, and a
cluster-wide spraying alarm; one server (SQLite) runs the same code.

**Architecture:** A new table `rate_counts` (10 buckets per window, keys hashed), `users.failed_sign_ins` and
`sign_in_networks` (migration `0004`). `crates/server/src/limits.rs` is the engine: one transaction per
request upserts every count, sums the windows and rolls back when any is over; a background task re-reads the
alarm every 5 s and sweeps every 60 s. `crates/server/src/client_addr.rs` (moved out of `routes/auth.rs`)
works out the client address, now also from a cluster peer that proves the secret. The routes in
`routes/auth.rs` and `routes/oauth.rs` keep only policy (which limits, known networks, what a success clears).

**Tech Stack:** Rust 2024, sqlx (SQLite and PostgreSQL), axum, sha2, subtle.

**Spec:** `docs/superpowers/specs/2026-12-15-several-machines-design.md`, D10 ("Sign-in, OAuth-start and reset
limits across the cluster"), the D10 lines of "Tests", "Review focus" 6, owner decisions 2, 4 and 5. The
forwarding half of 3b (D6) is the sibling plan `2026-12-16-several-machines-3b-forwarding.md`; this plan does
not depend on it and merges first (D6 uses this plan's `client_addr.rs`).

**Where:** openswx-collab, a worktree on a new branch `cluster/3b-limits` from `cluster/3a` (rebased onto
`main` once 3a has merged). Rebase on the latest `cluster/3a` before Wave 1: 3a's Task 5 revision changes
`heartbeat_node` in the same store files Task 2 edits. One PR.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 4 in particular: every new input (the two cluster headers) has a hostile
  test beside the friendly one. Rule 7: no email address, IP address or token in a log line, a `Debug`
  output or a stored key; `rate_counts.key` is the hex SHA-256 of the key text.
- **The numbers, in one place** (`crates/server/src/limits.rs`; the only place they are written; docs quote
  them). Owner decisions 4 and 5 (2026-12-16) approved the new ones.

  ```rust
  // kind, max per window, window seconds          key text (fields joined by "\n", then SHA-256 hex)
  pub const L1: Rule = Rule::new(LimitName::L1, "L1", 10, 600.0);    // email, client address
  pub const L2: Rule = Rule::new(LimitName::L2, "L2", 100, 3_600.0); // email
  pub const R1: Rule = Rule::new(LimitName::R1, "R1", 5, 3_600.0);   // email, client address; and email
  pub const O1: Rule = Rule::new(LimitName::O1, "O1", 600, 600.0);   // client address
  pub const N1: Rule = Rule::new(LimitName::N1, "N1", 100, 600.0);   // network
  pub const N1_UNDER_ALARM: i64 = 20;                                // N1's max while the alarm is on
  pub const N2: Rule = Rule::new(LimitName::N2, "N2", 20, 3_600.0);  // network
  pub const C1_MAX: i64 = 100;                       // users.failed_sign_ins, no window
  pub const ALARM_KIND: &str = "A";                  // key: SHA-256 of the node id
  pub const ALARM_WINDOW: f64 = 600.0;
  // the alarm's threshold is the setting OSWX_COLLAB_SIGN_IN_ALARM: default 300, allowed 1..=1_000_000,
  // written in config.rs (SIGN_IN_ALARM_DEFAULT, SIGN_IN_ALARM_RANGE) by Task 3, not here
  pub const ALARM_REREAD: Duration = Duration::from_secs(5);
  pub const BUCKETS: i64 = 10;                       // per window: bucket = floor(now / (window / 10))
  pub const SWEEP_EVERY: Duration = Duration::from_secs(60);
  pub const ROW_CAP: u64 = 1_000_000;                // rate_counts rows; over it: alarm on, new L1/L2/R1 keys not recorded
  pub const KNOWN_NETWORKS_MAX: i64 = 20;            // sign_in_networks per account, least recent goes
  pub const KNOWN_NETWORK_FOR: f64 = 90.0 * 86_400.0;
  // network: IPv4 /24, IPv6 /64 (client_addr::network_of)
  ```
- Bucket arithmetic (exact, `limits.rs`): `width = window / BUCKETS as f64`; `bucket(now, window) =
  floor(now / width)`; a check sums buckets `>= first_bucket(now, window) = floor((now - window) / width)`;
  `retry_after(oldest, now, window) = max(1, ceil((oldest + 1) as f64 * width + window - now))` whole
  seconds. All limit times are `AppState::clock` (as today); only node liveness uses the cluster clock.
- A check-and-count is **one transaction** (`store.begin()`): for each check in **ascending `(kind, key)`
  order** (no deadlock between two requests), upsert `count + 1` on the current bucket, then read the
  window's buckets; then the C1 increment on the `users` row, last; if any enforced check is over its max, or
  C1 is full, **roll back** (nothing recorded), else commit. Over means: the window's sum, this attempt
  included, `> max`.
- Refusals: a window limit answers 429 `too many attempts; try again in a few minutes` with `Retry-After:
  <n>` (the largest `retry_after` among the refusing limits); C1 answers 429 `too many failed sign-ins:
  reset your password, or sign in from a network you have used before` without `Retry-After`; when C1 and a
  window limit both refuse, C1's answer is given (waiting will not help). Reset requests over R1 or N2 still
  answer 202 and send nothing (as today).
- Metric names follow `metrics.rs` (every name starts `oswx_collab_`): gauge `oswx_collab_sign_in_alarm`,
  counter `oswx_collab_sign_in_failures_total`, counter `oswx_collab_rate_limited_total{limit="L1|L2|R1|O1|N1|N2|C1"}`.
  (The spec writes them without `collab_`; ruling: the module's prefix wins.)
- Migration `0004_rate_limits.sql` in `crates/server/migrations/{sqlite,postgres}/`, the two identical
  apart from `COLLATE "C"` on PostgreSQL text columns. `0001`-`0003` are not edited.
- Every task ends with `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings`,
  `cargo test --workspace -j 2` and `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python
  tools/test_postgres_rust.py`. `CHANGELOG.md`, `docs/self-hosting.md`, `docs/protocol.md`, `AGENTS.md` are
  changed only by Task 7.
- Commit messages: no Claude attribution of any kind. No push, PR or release in this plan.

## Rulings (decisions the spec leaves open)

1. **What a success clears.** L1 and L2: the key's rows are deleted (as today). N1 and the alarm count
   failures of *all* accounts, so a success does not clear them: N1's one count of this attempt is taken
   back (`count - 1` on the bucket it was added to, never below 0); the alarm counts only failures (added
   after the password check fails). C1: `failed_sign_ins = 0`.
2. **C1 is counted before the password check**, in the limit transaction: `UPDATE users SET
   failed_sign_ins = failed_sign_ins + 1 WHERE id = $1 AND failed_sign_ins < 100`; no row changed means
   full. So parallel attempts cannot pass 100. Only for an active account with a password, and only from an
   unknown network (a known network bypasses C1 and does not count in it).
3. **From a known network L2 is counted but not enforced** (and C1 is skipped); L1 and N1 are enforced.
4. **A completed reset** (link or `reset-password` command) deletes the L2 rows of the address, the L1 rows
   of (address, the client completing the reset) and sets C1 to 0. L1 rows of other clients cannot be found
   by their hash; they expire within 600 s (stricter than today's "every client", never looser).
5. **A database error in a limit check refuses the request** (the error's own 409/503/500), never skips the
   limit.
6. **Under the table cap**, a capped check (L1, L2, R1) whose key has no row in its window is neither
   recorded nor enforced; an existing key counts as usual.
7. **Sweeps are per kind** (`bucket < first_bucket(now, window) - 1`), which deletes no less than the spec's
   "longest window plus one bucket"; the sweep also deletes `sign_in_networks` older than 90 days.
8. **Known residual:** C1's message differs from L2's, and C1 outlasts L2's hour, so 100 wrong guesses tell
   an attacker the address has an account. The spec fixes the message; the cost is 100 attempts per address.

## Review Focus

1. **A flood of failed sign-ins on SQLite** (every attempt is a write transaction on the one writer) must not
   stall document changes. Test `a_sign_in_flood_does_not_stall_document_changes` (Task 5).
2. **An IPv6 attacker rotating addresses inside one /64**: one L1 key and one network, not 2^64. Test
   `addresses_in_one_ipv6_64_are_one_client` (Task 5).
3. **An erased account** leaves no network of its owner behind (`sign_in_networks` is personal data; erasure
   keeps the `users` row anonymised, so the cascade does not fire). Test `erasing_an_account_forgets_its_networks`
   (Task 2).
4. **The database failing during the limit check**: the sign-in is refused, no session made. Test
   `a_failing_limit_check_refuses_the_sign_in` (Task 5).
5. **A window boundary**: the wait the client is told is exact, and the attempt after it is let in. Test
   `retry_after_is_exact_and_the_wait_ends_when_it_says` (Task 5).

---

## Waves

| wave | tasks (parallel) | files |
|---|---|---|
| 1 | Task 1 client address | create `src/client_addr.rs`; modify `src/lib.rs`, `src/routes/auth.rs`, `src/routes/oauth.rs`, `tests/accounts.rs` |
| 1 | Task 2 store | create `migrations/{sqlite,postgres}/0004_rate_limits.sql`; modify `src/store/{mod.rs,sql.rs,shared.rs}`, `tests/common/mod.rs`, `tests/store.rs`, `tests/admin.rs`, `tests/postgres.rs`, `crates/serverd/tests/cli.rs` |
| 1 | Task 3 setting, errors, metrics | modify `src/config.rs`, `crates/serverd/src/lib.rs`, `src/error.rs`, `src/metrics.rs`, `tests/serving.rs` |
| 2 | Task 4 the engine | create `src/limits.rs`, `tests/limits.rs`; modify `src/lib.rs`, `src/state.rs`, `src/metrics.rs` (the gauge), `tests/common/mod.rs` |
| 3 | Task 5 sign-in and reset | modify `src/routes/auth.rs`, `src/admin.rs`; create `tests/sign_in_limits.rs` |
| 3 | Task 6 OAuth start | modify `src/routes/oauth.rs`, `tests/oauth.rs` |
| 4 | Task 7 docs and changelog | modify `CHANGELOG.md`, `docs/self-hosting.md`, `docs/protocol.md`, `AGENTS.md`, `crates/serverd/tests/cli.rs` |

(Paths under `src/`, `tests/`, `migrations/` are in `crates/server/`.)

---

### Wave 1 (parallel): Task 1, Task 2, Task 3

### Task 1: The client address, and the cluster's two headers

**Files:**
- Create: `crates/server/src/client_addr.rs` (moved from `routes/auth.rs`: `ClientAddr`, `client_ip` and its
  three unit tests, unchanged; new: the headers, `cluster_vouched`, `Vouched`, `network_of`)
- Modify: `crates/server/src/lib.rs` (`pub(crate) mod client_addr;`), `crates/server/src/routes/auth.rs`
  (remove the moved items, import them), `crates/server/src/routes/oauth.rs` (import path only)
- Test: unit tests in `client_addr.rs`; `crates/server/tests/accounts.rs`

**Interfaces:**
- Produces (`client_addr.rs`):
  - `pub const CLUSTER_HEADER: &str = "x-oswx-cluster";` `pub const CLIENT_ADDRESS_HEADER: &str = "x-oswx-client-address";`
  - `pub(crate) fn cluster_vouched(headers: &HeaderMap, secret: &str) -> bool`: false when `secret` is empty,
    when the header is missing, present more than once, or not visible ASCII; otherwise compares
    `Sha256(value)` with `Sha256(secret)` with `subtle::ConstantTimeEq` (no length or timing leak).
  - `pub(crate) struct ClientAddr(pub(crate) String)` (as today) whose extractor, when
    `cluster_vouched(headers, &settings.cluster_secret)` and `CLIENT_ADDRESS_HEADER` is exactly one value that
    parses as `IpAddr`, answers `counted_as(that)`; otherwise exactly today's `client_ip` path. A wrong secret
    is a client's own header: ignored.
  - `pub(crate) struct Vouched(pub(crate) bool)`: extractor (`FromRequestParts<AppState>`, infallible),
    `cluster_vouched` of the request (D6 uses it for "no second hop").
  - `pub(crate) fn network_of(address: &str) -> String`: `"203.0.113.0/24"` for an IPv4 address (and an IPv4
    written as IPv6), `"<v6 masked to /64>/64"` for IPv6, `""` for `""` or anything that does not parse.

- [ ] **Step 1: Failing tests.**
  - Unit `cluster_vouched_needs_the_exact_secret_once`: secret `"s".repeat(32)`: the right value → true;
    empty secret with header `""` → false; wrong value of the same length → false; the right value with a
    trailing space → false; two headers both right → false; value bytes `b"\xff"` → false; no header → false.
  - Unit `networks_are_24s_and_64s`: `"203.0.113.9"` → `"203.0.113.0/24"`; `"::ffff:10.0.0.5"` →
    `"10.0.0.0/24"`; `"2001:db8:1:2:3:4:5:6"` → `"2001:db8:1:2::/64"`; `"2001:db8:1:2::"` → same; `""` → `""`;
    `"junk"` → `""`; `"1.2.3.4/32"` → `""`.
  - `tests/accounts.rs` `a_cluster_peer_names_the_client_and_a_stranger_cannot` (`trusted_proxies` empty,
    `cluster_secret` = 32 characters, `node_address` `http://127.0.0.1:1`): 10 wrong sign-ins of one email,
    each with the right `x-oswx-cluster` and a different `x-oswx-client-address` (`198.51.100.1`..`.10`), then
    an 11th from `198.51.100.11` → all 401 (one L1 key each). The same with `x-oswx-cluster` wrong (31
    characters, then 33, then the right one plus `"x"`), and another email → the 11th is 429 (all counted as
    the peer, 127.0.0.1). Without any `x-oswx-cluster`, `x-oswx-client-address` alone → the 11th is 429.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 client_addr` and
  `cargo test -p oswx-server --test accounts -j 2 cluster_peer`. Expected: FAIL (no module).
- [ ] **Step 3: Implement** as in Interfaces; keep the three moved `client_ip` tests passing unchanged.
- [ ] **Step 4: Run** the tests of Step 2 and the whole check of Global Constraints. Expected: PASS.
- [ ] **Step 5: Commit** `limits: the client address in its own module; a cluster peer may name the client`.

### Task 2: The tables and the store methods

**Files:**
- Create: `crates/server/migrations/sqlite/0004_rate_limits.sql`, `crates/server/migrations/postgres/0004_rate_limits.sql`
- Modify: `crates/server/src/store/{mod.rs,sql.rs,shared.rs}`; `crates/server/tests/common/mod.rs`
  (`FlakyStore`/`FlakyTx` delegate every new method; knob `fail_rate_counts(bool)`: `Tx::add_rate_count`
  errors while set); schema-4 expectations in `crates/server/tests/{admin.rs,postgres.rs,store.rs}` and
  `crates/serverd/tests/cli.rs` (`"schema 4: up to date"`, `"schema none -> 4"`, the "newer binary" copies
  now add `0005_extra.sql`)
- Test: `crates/server/tests/store.rs`

**Interfaces:**
- Produces (schema, spec D10 "Storage", exact):
  `CREATE TABLE rate_counts (kind VARCHAR(8) NOT NULL, key CHAR(64) NOT NULL, bucket BIGINT NOT NULL, count
  BIGINT NOT NULL, PRIMARY KEY (kind, key, bucket))`; `ALTER TABLE users ADD COLUMN failed_sign_ins INTEGER
  NOT NULL DEFAULT 0`; `CREATE TABLE sign_in_networks (user_id VARCHAR(32) NOT NULL REFERENCES users (id) ON
  DELETE CASCADE, network VARCHAR(64) NOT NULL, last_success_at DOUBLE PRECISION NOT NULL, PRIMARY KEY
  (user_id, network))`. Header comment as in `0003_nodes.sql`.
- Produces (`Tx`, all on the transaction's connection):
  - `add_rate_count(&mut self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>` (insert 1, or
    `count + 1` on conflict; one statement both databases read alike).
  - `rate_buckets(&mut self, kind: &str, key: &str, from_bucket: i64) -> anyhow::Result<Vec<(i64, i64)>>`:
    `(bucket, count)` with `bucket >= from_bucket AND count > 0`, ascending.
  - `count_failed_sign_in(&mut self, user_id: &str, max: i64) -> anyhow::Result<bool>` (Ruling 2's UPDATE;
    true when a row changed).
  - `clear_failed_sign_ins(&mut self, user_id: &str) -> anyhow::Result<()>`.
  - `remember_sign_in_network(&mut self, user_id: &str, network: &str, now: f64, keep: i64, forget_before:
    f64) -> anyhow::Result<()>`: upsert `last_success_at = now`; delete the user's rows with `last_success_at
    < forget_before`; delete the user's rows not among the `keep` most recent (`ORDER BY last_success_at
    DESC, network`).
- Produces (`Store`, request pool):
  - `take_back_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>` (`count - 1`
    where `count > 0`).
  - `delete_rate_key(&self, kind: &str, key: &str) -> anyhow::Result<u64>`.
  - `add_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>` (the alarm's, outside
    any request transaction).
  - `rate_total(&self, kind: &str, from_bucket: i64) -> anyhow::Result<i64>` (sum over every key of the kind).
  - `sweep_rate_counts(&self, kind: &str, before_bucket: i64) -> anyhow::Result<u64>`.
  - `rate_count_rows(&self) -> anyhow::Result<u64>`.
  - `sign_in_network_known(&self, user_id: &str, network: &str, since: f64) -> anyhow::Result<bool>`.
  - `forget_sign_in_networks(&self, before: f64) -> anyhow::Result<u64>`.
  - `failed_sign_ins(&self, user_id: &str) -> anyhow::Result<i64>` (0 for no such user).
  - `erase_user` also deletes the user's `sign_in_networks` (`sql::DELETE_USER_SIGN_IN_NETWORKS` in its list).

- [ ] **Step 1: Failing tests** in `tests/store.rs` (run on PostgreSQL by the script):
  - `rate_counts_add_read_take_back_and_sweep`: `add_rate_count("L1", k, 16)` twice and `(…, 17)` once in
    one transaction, committed → `rate_buckets("L1", k, 16)` is `[(16, 2), (17, 1)]`, from 17 is `[(17, 1)]`;
    `take_back_rate_count("L1", k, 16)` three times → `[(17, 1)]` (16 stops at 0 and is not listed);
    `rate_total("L1", 0)` is 1; `add_rate_count("L1", k2, 17)` (the `Store` one) → `rate_total` 2 and
    `rate_count_rows()` 3 (`k`@16 with 0, `k`@17, `k2`@17); `sweep_rate_counts("L1", 17)` answers 1;
    `delete_rate_key("L1", k)` answers 1; `rate_total("N1", 0)` is 0. A rolled-back transaction leaves no row.
  - `failed_sign_ins_count_to_a_ceiling`: a user; `count_failed_sign_in(id, 3)` true three times, then
    false; `failed_sign_ins` is 3; `clear_failed_sign_ins` → 0; unknown user id → false.
  - `known_networks_are_kept_twenty_and_ninety_days`: 22 networks remembered at times 1..=22 with keep 20 →
    the two oldest are gone; `sign_in_network_known(id, "n22", 0.0)` true, `"n1"` false, `"n22"` since 23.0
    false; remembering `"n5"` at 100 with `forget_before` 50 deletes every other row older than 50;
    `forget_sign_in_networks(200.0)` deletes the rest.
  - `erasing_an_account_forgets_its_networks` (Review Focus 3): remember a network, erase the user the way
    `tests/store.rs` already erases one → `SELECT COUNT(*) FROM sign_in_networks` is 0.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test store -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement** the migrations, the `sql.rs` constants, both dialects in `shared.rs`, the
  `FlakyStore` delegation and knob, and move every schema expectation to 4.
- [ ] **Step 4: Run** `cargo test -p oswx-server -j 2`, `cargo test -p oswx-serverd -j 2` and the PostgreSQL
  script. Expected: PASS (including `the_two_migrations_declare_the_same_schema`).
- [ ] **Step 5: Commit** `store: rate counts, failed sign-ins and known networks (migration 0004)`.

### Task 3: The alarm setting, the 429 answers and the metrics

**Files:**
- Modify: `crates/server/src/config.rs`, `crates/serverd/src/lib.rs` (`--help`: one line for
  `OSWX_COLLAB_SIGN_IN_ALARM`; its test in `cli.rs` is added by Task 7), `crates/server/src/error.rs`,
  `crates/server/src/metrics.rs`
- Test: unit tests in `config.rs` and `error.rs`; `crates/server/tests/serving.rs`

**Interfaces:**
- Produces:
  - `Settings { pub sign_in_alarm: u64, .. }`, env `OSWX_COLLAB_SIGN_IN_ALARM`; in `config.rs` `pub const
    SIGN_IN_ALARM_DEFAULT: u64 = 300;` and `const SIGN_IN_ALARM_RANGE: RangeInclusive<u64> = 1..=1_000_000;`
    (a whole number in it, else a configuration error naming the variable); in `Debug`.
  - `ApiError::LimitedFor(u64)`: 429, kind `rate_limited`, detail `too many attempts; try again in a few
    minutes`, header `Retry-After: <n>`. `ApiError::TooManyFailedSignIns`: 429, kind `rate_limited`, detail
    `too many failed sign-ins: reset your password, or sign in from a network you have used before`, no
    `Retry-After`. `ApiError::RateLimited` stays (extensions may use it).
  - `metrics.rs`: `#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum LimitName { L1, L2, R1, O1, N1, N2,
    C1 }` with `pub fn as_str(self) -> &'static str` and `pub const LIMIT_NAMES: [LimitName; 7]` (in that
    order); `pub fn rate_limited(limit: LimitName)`; `pub fn sign_in_failed()`; `render` writes the two
    counters of Global Constraints (every label of `LIMIT_NAMES`, zeros included). The alarm gauge is per
    node, so Task 4 adds it to `render` from `state.limits` (a process-wide static would mix the nodes and
    the parallel tests of one test binary).

- [ ] **Step 1: Failing tests.**
  - `config.rs`: default 300; `"1"` and `"1000000"` accepted; `"0"`, `"1000001"`, `"-1"`, `"2.5"`, `"abc"`
    refused naming `OSWX_COLLAB_SIGN_IN_ALARM`.
  - `error.rs` `limited_answers_say_how_long_to_wait`: `ApiError::LimitedFor(620).into_response()` is 429
    with header `retry-after: 620` and body `{"detail": "too many attempts; try again in a few minutes"}`;
    `TooManyFailedSignIns` is 429, has no `retry-after`, and its body's detail is the C1 text.
  - `tests/serving.rs` `the_sign_in_metrics_are_listed`: with a metrics token, `/metrics` contains
    a line starting `oswx_collab_sign_in_failures_total `, and for each of
    `L1 L2 R1 O1 N1 N2 C1` a line starting `oswx_collab_rate_limited_total{limit="<it>"} `.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 config::`, `... error::` and
  `cargo test -p oswx-server --test serving -j 2 sign_in_metrics`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** Step 2's tests and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `limits: the alarm setting, 429 answers with Retry-After, and their metrics`.

---

### Wave 2: Task 4

### Task 4: The engine

**Files:**
- Create: `crates/server/src/limits.rs` (the constants block of Global Constraints and everything below),
  `crates/server/tests/limits.rs`
- Modify: `crates/server/src/lib.rs` (`pub mod limits;`), `crates/server/src/state.rs` (`AppState::limits`;
  `app()` calls `limits::start(&state)` beside `cluster::start_node`), `crates/server/src/metrics.rs`
  (`render` writes `oswx_collab_sign_in_alarm` from `state.limits.alarm_on()`), `crates/server/tests/common/mod.rs`
  (`restart` gives a fresh `Limits`; new `TestServer::second_node`)

**Interfaces:**
- Consumes: Task 2's store methods; Task 3's `Settings::sign_in_alarm`, `metrics::{LimitName,
  rate_limited, sign_in_failed}`.
- Produces (`limits.rs`):
  - `#[derive(Clone, Copy, Debug)] pub struct Rule { pub name: LimitName, pub kind: &'static str, pub max:
    i64, pub window: f64 }` with `pub const fn new(..)`; the constants of Global Constraints.
  - `pub fn key(parts: &[&str]) -> String` (hex SHA-256 of `parts.join("\n")`, 64 characters);
    `pub fn bucket(now: f64, window: f64) -> i64`; `pub fn first_bucket(now: f64, window: f64) -> i64`;
    `pub fn retry_after(oldest: i64, now: f64, window: f64) -> u64`.
  - `#[derive(Clone, Debug)] pub struct Check { pub rule: Rule, pub key: String, pub max: i64, pub enforce:
    bool, pub capped: bool }` with `Check::new(rule: Rule, key: String) -> Check` (`max = rule.max`, enforce,
    not capped) and builders `.max(i64)`, `.enforce(bool)`, `.capped(bool)`.
  - `#[derive(Clone, Debug, Default)] pub struct Counted(pub Vec<(&'static str, String, i64)>)` (kind, key,
    bucket of what was recorded).
  - `#[derive(Debug, PartialEq)] pub enum Verdict { Allowed, Limited { by: LimitName, retry_after: Option<u64> } }`.
  - `pub struct Limits` (`Debug` prints no key): `Limits::new(alarm_threshold: u64) -> Limits`;
    `pub fn alarm_on(&self) -> bool`; `pub fn capped(&self) -> bool`; `pub fn n1_max(&self) -> i64` (20 while
    the alarm is on, else 100); `pub fn set_row_cap(&self, cap: u64)` (tests; default `ROW_CAP`);
    - `pub async fn check(&self, store: &dyn Store, now: f64, checks: &[Check], c1_user: Option<&str>) ->
      anyhow::Result<(Verdict, Counted)>`: the transaction of Global Constraints; a `capped` check while
      `self.capped()` whose key has no bucket in its window is skipped (Ruling 6); on a refusal every
      refusing limit is counted once in `metrics::rate_limited` and the verdict is C1 when C1 refused, else
      the largest `retry_after`; `Counted` is empty unless `Allowed`.
    - `pub async fn take_back(&self, store: &dyn Store, counted: &Counted, kind: &str) -> anyhow::Result<()>`.
    - `pub async fn clear(&self, store: &dyn Store, kind: &str, key: &str) -> anyhow::Result<()>`.
    - `pub async fn count_failure(&self, store: &dyn Store, node_id: &str, now: f64) -> anyhow::Result<()>`:
      `add_rate_count(ALARM_KIND, key(&[node_id]), bucket(now, ALARM_WINDOW))` and `metrics::sign_in_failed()`.
    - `pub async fn refresh_alarm(&self, store: &dyn Store, now: f64) -> anyhow::Result<bool>`: on when
      `rate_total(ALARM_KIND, first_bucket(now, ALARM_WINDOW)) >= threshold` or capped; one `warn` line when
      it turns on (`"sign-in alarm on: <n> failed sign-ins in 10 minutes across the cluster; per-network limit
      now 20"`) and one when it turns off.
    - `pub async fn sweep(&self, store: &dyn Store, now: f64) -> anyhow::Result<()>`: per kind (`L1 L2 R1 O1
      N1 N2 A`) `sweep_rate_counts(kind, first_bucket(now, window) - 1)`; `forget_sign_in_networks(now -
      KNOWN_NETWORK_FOR)`; then `rate_count_rows()` over the cap sets `capped` (one `warn` when it begins),
      under it clears it.
  - `pub fn start(state: &AppState)`: at most once per `Limits` (a flag inside it), a task that runs
    `refresh_alarm` every `ALARM_REREAD` and `sweep` every `SWEEP_EVERY` with `state.clock.now()`, logs an
    error at warn and goes on, stops when `hub.is_closing()`.
  - `AppState { pub limits: Arc<Limits>, .. }`, built in `AppState::new` from `settings.sign_in_alarm`.
  - `tests/common/mod.rs`: `pub async fn second_node(&self, settings: impl FnOnce(&mut Settings)) ->
    TestServer`: the first's settings changed by `settings`, a second store opened on the **same database**
    (`open_store`), the same blobs, storage, directory, schema and `clock`; a fresh hub, sessions, purger,
    org queue, journal, `node_id`, `node_started` and `limits`; served on its own port. (PostgreSQL is what
    the spec's two-node tests need; on SQLite it opens a second pool on the same file and is used only by
    tests that say so.)

- [ ] **Step 1: Failing tests.**
  - Unit (`limits.rs`): `bucket_arithmetic`: `bucket(1000.0, 600.0)` 16, `first_bucket(1000.0, 600.0)` 6,
    `retry_after(16, 1000.0, 600.0)` 620, `retry_after(16, 1619.5, 600.0)` 1, `retry_after(16, 5000.0,
    600.0)` 1; `bucket(1000.0, 3600.0)` 2; `keys_are_hashes`: `key(&["ada@example.com", "203.0.113.9"])` is 64
    lowercase hex characters and contains neither part; `key(&["a", "b"]) == key(&["a", "b"])`,
    `!= key(&["b", "a"])`, `!= key(&["ab"])`.
  - `tests/limits.rs` (manual app clock at `T = 1000.0`, a `Rule` with max 3 window 600 named `L1`):
    - `a_check_counts_up_to_the_max_and_refuses_without_recording`: three `check`s `Allowed`; the fourth and
      fifth `Limited { by: L1, retry_after: Some(620) }`; `rate_buckets` sum stays 3; at `T + 620` allowed.
    - `a_refusal_rolls_back_every_count_of_the_request`: checks `[A max 5, B max 1]` twice → second refused
      and A's sum is 1, not 2.
    - `an_unenforced_check_counts_but_never_refuses` (`enforce(false)`, max 1: three allowed, sum 3).
    - `c1_refuses_at_its_ceiling_and_says_no_wait`: a user with `failed_sign_ins` set to 99 by SQL; `check(..,
      &[], Some(id))` allowed, then `Limited { by: C1, retry_after: None }`; with an L1 check also over,
      still C1.
    - `taking_back_and_clearing`: after two allowed checks, `take_back` of their `Counted` for the kind →
      sum 1; `clear` → no rows.
    - `two_nodes_at_once_admit_exactly_the_max` (spec Review focus 6; PostgreSQL only: `if
      !common::on_postgres() { return; }`): `second_node`; a key with max 10 and 9 recorded; 20 concurrent
      checks, 10 on each node's `limits` and `store` (`futures_util::future::join_all`) → exactly 1
      `Allowed`, the sum is 10.
    - `the_alarm_turns_on_at_the_threshold_and_off_below` (`Limits::new(5)`, `LogCapture`): 4
      `count_failure`s → `refresh_alarm` false, `n1_max()` 100; a fifth → true, `n1_max()` 20; at `T + 660`
      → false; the log has the on line once and the off line once; two nodes' failures sum (PostgreSQL:
      3 on each node → on). Through a server: `/metrics` says `oswx_collab_sign_in_alarm 0`, and `1` after its
      `state.limits` turned on.
    - `sweeping_forgets_old_buckets_and_caps_new_keys`: `set_row_cap(5)`; six capped checks with six keys →
      `sweep` → `capped()` and `refresh_alarm` true; a capped check with a seventh key → allowed and no row
      for it; a capped check with the first key → recorded; an uncapped (N1) check with a new key → recorded;
      at `T + 3_960` `sweep` → `rate_count_rows()` 0 and `capped()` false; the cap's warn line was logged
      once.
    - `second_node_shares_the_database` (PostgreSQL only): a user registered through the first is found by
      the second's store.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 limits::` and
  `cargo test -p oswx-server --test limits -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** Step 2's tests, the PostgreSQL script with `--test limits`, and the whole check.
  Expected: PASS (routes still use their in-memory limits; nothing else changes).
- [ ] **Step 5: Commit** `limits: counts in the database, the spraying alarm and the table cap`.

---

### Wave 3 (parallel): Task 5, Task 6

### Task 5: Sign-in and password reset through the cluster limits

**Files:**
- Modify: `crates/server/src/routes/auth.rs` (remove `Limits`, its `Extension` layer and the `RateLimit`
  constants; `login`, `request_reset`, `confirm_reset` as below; module doc), `crates/server/src/admin.rs`
  (`reset_password` clears C1 and L2)
- Create/Test: `crates/server/tests/sign_in_limits.rs`. `tests/accounts.rs` and `tests/email.rs` must pass
  **unchanged** (their limit tests are the floor).

**Interfaces:**
- Consumes: Task 1 (`ClientAddr`, `network_of`), Task 2 (`Tx::{clear_failed_sign_ins,
  remember_sign_in_network}`, `Store::sign_in_network_known`), Task 3 (`ApiError::{LimitedFor,
  TooManyFailedSignIns}`), Task 4 (`state.limits`, `Check`, `Verdict`, the rules).
- Produces (behaviour; private functions in `auth.rs`):
  - `login`: email = `clean_email` or `""`; `user = user_by_email` when not empty; `network =
    network_of(&ip)`; `known` = an active user and `sign_in_network_known(user, network, now -
    KNOWN_NETWORK_FOR)`; checks: `L1 key(email, ip)` capped; `L2 key(email)` capped, `enforce(!known)`, only
    when email is not empty; `N1 key(network)` `max(limits.n1_max())`; `c1_user` = the user when active, with a
    password, and `!known`. `Limited` → `LimitedFor(n)` or `TooManyFailedSignIns`. Wrong password →
    `count_failure(store, node_id, now)` then 401. Success → `clear` L1 and L2 keys, `take_back` N1, and in
    the session transaction `clear_failed_sign_ins` and `remember_sign_in_network(user, network, now, 20, now -
    KNOWN_NETWORK_FOR)`.
  - `request_reset`: checks `R1 key(email, ip)` capped, `R1 key(email)` capped, `N2 key(network)`; refused →
    202 and nothing sent (as today).
  - `confirm_reset` (Ruling 4): in its transaction `clear_failed_sign_ins`; in `commit_then`, only when
    `Committed::Yes`, `clear` L2 `key(email)` and L1 `key(email, ip of this request)`.
  - `admin::reset_password`: in its transaction `clear_failed_sign_ins`; after commit `delete_rate_key("L2",
    limits::key(&[email]))`.

- [ ] **Step 1: Failing tests** in `tests/sign_in_limits.rs`. Client addresses are named with
  `X-Forwarded-For` (the tests connect from 127.0.0.1, a trusted proxy by default) unless the test empties
  `trusted_proxies`. Helper `attempt(server, email, password, xff: Option<&str>) -> (StatusCode,
  Option<String> /* retry-after */, Value)`.
  - `one_email_from_200_addresses_in_20_networks_on_two_nodes_stops_at_100` (spec; PostgreSQL only):
    `second_node`; email `nobody@example.com` (no account: no C1); attempt `k` in `0..200` from
    `203.0.<k / 10>.<k % 10 + 1>` on node `k % 2` → exactly 100 × 401 then 100 × 429, every 429 with a
    `Retry-After`; on SQLite the same on one node (`one_email_from_200_addresses_stops_at_100`).
  - `many_emails_from_one_network_stop_at_n1_and_at_20_under_the_alarm`: 120 emails `u<k>@example.com`
    from `198.51.100.<k+1>` → 100 × 401, 20 × 429. Then a server with `sign_in_alarm = 50`: 50 failures from
    `192.0.<k / 10>.<k % 10 + 1>` for `k` in `0..50` (five networks, ten each), `state.limits.refresh_alarm(..)` → on; from
    `100.64.0.<k+1>`, 25 emails → 20 × 401 then 429; `/metrics` has `oswx_collab_sign_in_alarm 1` and
    `oswx_collab_rate_limited_total{limit="N1"} ` above 0.
  - `a_forged_forwarded_for_from_an_untrusted_peer_counts_as_the_peer` (`trusted_proxies` empty): 10
    attempts each with a different `X-Forwarded-For` → 401; the 11th (another one) → 429.
  - `a_forged_client_address_without_the_secret_counts_as_the_peer` (`trusted_proxies` empty; first with no
    secret, then with a secret and a wrong `x-oswx-cluster`): as above with `x-oswx-client-address`.
  - `the_owner_gets_in_from_a_known_network_while_an_attacker_holds_l2_and_c1` (spec): `ada@example.com`
    signs in from `192.0.2.10`. 100 wrong attempts from `203.0.<k/10>.<k%10+1>` → `failed_sign_ins` is 100;
    the right password from `198.51.100.7` → 429 C1 text, no `Retry-After`; from `192.0.2.11` (same /24) →
    200, and `failed_sign_ins` is 0.
  - `c1_at_100_refuses_an_unknown_network_until_a_reset` (spec; manual clock, mailer): fill C1 as above; at
    `+2 h` (L2 and N1 empty) the right password from `198.51.100.7` → 429 C1 text; a completed reset (link
    from the memory mailer) → from `198.51.100.7` 200; also through `admin::reset_password`.
  - `retry_after_is_exact_and_the_wait_ends_when_it_says` (Review Focus 5; manual clock at 1000.0): 10
    wrong attempts → the 11th is 429 with `Retry-After: 620`; at 1619.0, `Retry-After: 1`; at 1620.0, 401.
  - `a_refused_attempt_does_not_extend_the_wait`: as above, then 50 more refused attempts between 1000 and
    1600 → at 1620.0 still 401 (spec Review focus 6, second half).
  - `addresses_in_one_ipv6_64_are_one_client` (Review Focus 2): 10 attempts from `2001:db8:1:2::<k+1>` →
    401; the 11th from `2001:db8:1:2:ffff::1` → 429; from `2001:db8:1:3::1` → 401.
  - `a_failing_limit_check_refuses_the_sign_in` (Review Focus 4; `start_flaky`): `fail_rate_counts(true)` →
    the right password answers neither 200 nor 401 (an error status) and the account has no new session;
    `fail_rate_counts(false)` → 200.
  - `a_sign_in_flood_does_not_stall_document_changes` (Review Focus 1): a live client on a document; 300
    wrong sign-ins in parallel (distinct emails and networks, 30 at a time) while the client sends 20 changes
    one after another → each `change.accepted` within 2 s.
  - `reset_requests_stop_at_r1_and_n2` (`start_mailing`, open registration): 6 requests for one account
    from one address → 5 mails; 25 requests for 25 other registered accounts from 25 addresses of one /24 →
    20 mails; every answer 202.
  - `the_alarm_counts_only_failures`: 5 successful sign-ins → `rate_total("A", 0)` 0; 3 failures → 3.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test sign_in_limits -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces; rewrite the module doc's limits paragraph (it now points at
  `limits.rs` for the numbers).
- [ ] **Step 4: Run** `cargo test -p oswx-server --test sign_in_limits --test accounts --test email -j 2`,
  the PostgreSQL script with `--test sign_in_limits`, the convergence suites (`cargo test -p oswx-server
  --test convergence -j 2`) and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `limits: sign-in and reset limits across the cluster, known networks, C1`.

### Task 6: OAuth start and link through O1

**Files:**
- Modify: `crates/server/src/routes/oauth.rs` (remove `Limits`, its layer, `START_LIMIT`,
  `START_WINDOW_SECS` and `limited`; `start` and `link` check `O1 key(ip)` through `state.limits`;
  module doc's "Limits" names O1), `crates/server/tests/oauth.rs`
- Test: `crates/server/tests/oauth.rs`

**Interfaces:**
- Consumes: Task 4 (`state.limits.check`, `O1`, `key`), Task 3 (`LimitedFor`).
- Produces: `start` and `link` answer `ApiError::LimitedFor(n)` when O1 refuses.

- [ ] **Step 1: Failing tests** (`tests/oauth.rs`): `start_is_limited_per_client_and_exchange_is_not`
  stays as it is; new `o1_is_shared_by_two_nodes_and_says_how_long` (PostgreSQL only; `second_node` with
  the same providers): 300 starts on each node (one client address) → the 601st on either node is 429 with
  a `Retry-After`; `o1_ignores_a_forged_client_address`: `trusted_proxies` empty, 600 starts each with a
  different `x-oswx-client-address` and no secret → the 601st is 429.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test oauth -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the oauth tests, the PostgreSQL script with `--test oauth`, the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `limits: OAuth starts across the cluster`.

---

### Wave 4: Task 7

### Task 7: Docs and changelog

**Files:**
- Modify: `CHANGELOG.md`, `docs/self-hosting.md`, `docs/protocol.md`, `AGENTS.md`, `crates/serverd/tests/cli.rs`

- [ ] **Step 1:** `crates/serverd/tests/cli.rs`: add `"OSWX_COLLAB_SIGN_IN_ALARM"` to the help test's list;
  run `cargo test -p oswx-serverd --test cli -j 2`. Expected: PASS (Task 3 wrote the help line).
- [ ] **Step 2:** `docs/protocol.md`: the 429 row and the reset-confirm row (line 30) say what this plan
  does: the per-network limits, `Retry-After`, C1 and its message, known networks, what a completed reset
  lifts (Ruling 4). `docs/self-hosting.md`: `OSWX_COLLAB_SIGN_IN_ALARM` in the settings table; the "429"
  paragraph and "A password sign-in refused by the limit on the address" rewritten with every number of
  Global Constraints (and that the window limits are well under the ceiling of 100); `reset-password` now
  lifts L2 and C1 (the sentence at "does not lift the sign-in limits" goes); the three metrics; that
  `rate_counts` holds only hashes. `AGENTS.md`: layout gains `client_addr.rs` and `limits.rs` (the numbers
  live there); rule 7 notes the hashed keys. `CHANGELOG.md` `## Unreleased`: `### Added` (per-network
  limits, C1, known networks, the alarm and its setting, the metrics, `Retry-After`), `### Changed` (limits
  shared by every server through the database; migration `0004_rate_limits`; a completed reset lifts L1 only
  for the client completing it).
- [ ] **Step 3: Run** the whole check, including both protocol-doc tests. Expected: PASS.
- [ ] **Step 4: Commit** `docs: cluster-wide sign-in limits`.

---

## Before you finish (the whole branch)

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo test --workspace -j 2
C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python tools/test_postgres_rust.py
cargo test -p oswx-server --test convergence -j 2
```

All pass. The PR says the limits are shared through the database and need no forwarding.
