# Project 3a: nodes, live leases and the Bus seam Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every node knows which other nodes are alive; a node never takes a document a live node holds, gives
documents back when it is done with them, and fences itself when its heartbeat lapses; every effect another node
must see goes through one `Bus` path. Behaviour of a single server is unchanged.

**Architecture:** A `nodes` table with a 1 s heartbeat (`cluster.rs`, a task started by `app()`); `lease::acquire`
locks the lease row and refuses a live holder (`HeldElsewhere`); rooms release their lease when they finish; a
start guard refuses a second process on SQLite or without a cluster secret. `bus.rs` defines `Bus`, `BusMsg` and
`LocalBus`; `AppState::everywhere()` applies each cross-node effect locally (as today) and publishes it; a
listener applies other nodes' envelopes. Forwarding (3b) and `PgBus`/drain/crash tests (3c) are later plans.

**Tech Stack:** Rust 2024, tokio (broadcast channel), sqlx (SQLite and PostgreSQL), axum.

**Spec:** `docs/superpowers/specs/2026-12-15-several-machines-design.md` (D1-D5, D6's last paragraph for the
interim answer, "Review focus" 1-5, "Owner decisions" 3). D10 (cluster-wide sign-in limits) is 3b's, not this
plan's. Protocol contract: `docs/protocol.md`.

**Where:** openswx-collab, a worktree on a new branch `cluster/3a` from `origin/main` **after the server
follow-ups plan has merged** (its flake fixes keep this plan's long tests readable). One PR.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 9 is rewritten in Task 6 (a check replaces "do not").
- Migration `0003_nodes.sql` in `crates/server/migrations/sqlite/` and `.../postgres/`, identical apart from
  `COLLATE "C"` on the PostgreSQL text columns. `0001`, `0002` are not edited.
- Values (exact, `crates/server/src/cluster.rs`): `HEARTBEAT_EVERY = Duration::from_secs(1)`,
  `DEAD_AFTER: f64 = 5.0` (the default of the setting below), `SKEW_AND_BEAT: f64 = 2.0` (self-fence after
  `dead_after - SKEW_AND_BEAT`), `RELEASE_WAIT = Duration::from_secs(2)`,
  `FORGET_NODES_AFTER: f64 = 86_400.0`; node states `pub const LIVE: &str = "live"`, `DRAINING: &str =
  "draining"` (declared now, used in 3c), `STOPPED: &str = "stopped"`. `LocalBus` capacity **4,096**.
- Settings (exact): `OSWX_COLLAB_CLUSTER_SECRET` (default empty; when set 32..=256 characters; set with a SQLite
  database is an error), `OSWX_COLLAB_NODE_ADDRESS` (default empty; when set `http://` or `https://`, a host, an
  optional port, nothing after it, at most 512 characters; required when the secret is set),
  `OSWX_COLLAB_NODE_DEAD_AFTER` (seconds, default 5, 4 to 60 inclusive; every node of a cluster must use the same
  value: owner decision, spec D1). The secret is redacted in `Debug` and never logged. Each goes in `config.rs`, `crates/serverd` `--help` (the test holding the
  two together) and `docs/self-hosting.md`.
- Liveness and heartbeats use the **cluster clock** (`ClusterTiming::clock`, the system clock by default), never
  `AppState::clock`: tests move `AppState::clock` by days (sessions, invites), which must not fence the node.
- New `error` code `moved` with close 4410 on the WebSocket, and REST 503 with `crate::error::BUSY` (restore), for a
  document held by another live node (spec D6 interim). `docs/protocol.md` gains the code (the server's
  `protocol_doc` test requires it). No other protocol change; protocol stays 2.
- Every task ends with `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings`,
  `cargo test --workspace -j 2` and `python tools/test_postgres_rust.py`; Tasks 3 and 5 touch `room/`: also
  `cargo test -p oswx-server --test convergence -j 2`. `CHANGELOG.md` `## Unreleased` changes in the task that
  changes behaviour.
- Commit messages: no Claude attribution of any kind. No push, PR or release in this plan.

## Review Focus

1. **Two nodes opening a free document at once** end with one holder; the other is refused `HeldElsewhere`
   (the lease row is locked before its holder is read). Test `two_acquires_at_once_leave_one_holder` (Task 2).
2. **A database outage of more than `dead_after - 2` s (3 s by default)**: the node closes every room with 4410 before another node could take
   them, and serves new rooms once the database answers. Test `a_node_whose_heartbeats_fail_fences_and_recovers`
   (Task 5).
3. **An old room finishing after a newer room of the same document opened on the same node**: its release
   leaves the newer lease alone. Tests `releasing_an_older_epoch_changes_nothing` (Task 2) and
   `a_room_that_ends_after_its_successor_opened_keeps_the_successors_lease` (Task 3).
4. **A server restarted in the same process (tests' `restart`) or a crash-restart within seconds**: the stopped
   node's leases are taken at once; a crashed node's row delays a SQLite start by at most `DEAD_AFTER` + 1 s
   instead of refusing it. Tests in Tasks 4 and 5.
5. **A token hash on the Bus**: never printed by `Debug` (rule 7). Test `bus_messages_never_print_token_hashes`
   (Task 6).

---

### Task 1: The `nodes` table and its store methods

**Files:**
- Create: `crates/server/migrations/sqlite/0003_nodes.sql`, `crates/server/migrations/postgres/0003_nodes.sql`
- Modify: `crates/server/src/store/{mod.rs,sql.rs,shared.rs}` (trait methods, SQL, both dialects)
- Modify: `crates/server/tests/common/mod.rs` (`FlakyStore` delegates the new methods; a knob
  `fail_heartbeats(bool)` that makes `heartbeat_node` return an error)
- Modify (schema 3 expectations): `crates/server/tests/{store.rs,postgres.rs,admin.rs}`,
  `crates/serverd/tests/cli.rs` (`"schema 3: up to date"`, the `newer_migrator` copies now add `0004_extra.sql`)
- Test: `crates/server/tests/store.rs`

**Interfaces:**
- Produces (schema): `CREATE TABLE nodes (node_id VARCHAR(64) NOT NULL PRIMARY KEY, address VARCHAR(512) NOT
  NULL, state VARCHAR(16) NOT NULL, started_at DOUBLE PRECISION NOT NULL, seen_at DOUBLE PRECISION NOT NULL,
  dead_after DOUBLE PRECISION NOT NULL)` (the node's `OSWX_COLLAB_NODE_DEAD_AFTER`, so others can check it).
- Produces (store, `store/mod.rs`):
  - `#[derive(Debug, Clone, PartialEq, sqlx::FromRow)] pub struct NodeRow { pub node_id: String, pub address:
    String, pub state: String, pub started_at: f64, pub seen_at: f64, pub dead_after: f64 }`
  - `Store::register_node(&self, node: &NodeRow) -> anyhow::Result<()>`: insert, or on conflict of `node_id`
    overwrite every other column (`INSERT ... ON CONFLICT (node_id) DO UPDATE SET ...`, one statement both
    databases read alike).
  - `Store::heartbeat_node(&self, node_id: &str, now: f64, lapsed_before: f64) -> anyhow::Result<bool>`:
    `UPDATE nodes SET seen_at = $2 WHERE node_id = $1 AND state <> 'stopped' AND seen_at >= $3`; true when a
    row was updated. Runs on the journal's pool (the pool `begin_journal` uses), not the request pool.
  - `Store::set_node_state(&self, node_id: &str, state: &str) -> anyhow::Result<()>`.
  - `Store::live_nodes(&self, alive_since: f64) -> anyhow::Result<Vec<NodeRow>>`: rows with `state <>
    'stopped' AND seen_at >= $1`, by `node_id`.
  - `Store::forget_old_nodes(&self, before: f64) -> anyhow::Result<u64>`: deletes rows with `seen_at < $1`.
  - `Tx::node(&mut self, node_id: &str) -> anyhow::Result<Option<NodeRow>>`.

- [ ] **Step 1: Failing tests** in `tests/store.rs` (run on PostgreSQL too by the script):
  - `a_node_registers_beats_and_stops`: register `n1` (`live`, started 100, seen 100, dead_after 5.0; read back
    equal) → `live_nodes(95)` is
    `[n1]`; `heartbeat_node("n1", 102, 99)` is true and `seen_at` is 102; `heartbeat_node("n1", 110, 107)` is
    false (seen 102 < 107) and `seen_at` stays 102; registering `n1` again (seen 110) makes the next heartbeat
    work; `set_node_state("n1", "stopped")` → `live_nodes(0)` is empty and `heartbeat_node` is false.
  - `old_nodes_are_forgotten`: rows seen at 10 and 1000; `forget_old_nodes(500)` answers 1 and leaves the second.
  - `a_node_row_is_read_in_a_transaction`: `Tx::node` sees a row registered before `begin`, `None` for an
    unknown id.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test store -j 2 node`. Expected: FAIL (no table/methods).
- [ ] **Step 3: Implement** the migrations, `sql.rs` constants, the `shared.rs` implementations for both
  dialects, `FlakyStore` delegation and `fail_heartbeats`, and move every schema-version expectation to 3.
- [ ] **Step 4: Run** `cargo test -p oswx-server -j 2`, `cargo test -p oswx-serverd -j 2`,
  `python tools/test_postgres_rust.py`. Expected: PASS (including `the_two_migrations_declare_the_same_schema`).
- [ ] **Step 5:** `CHANGELOG.md` `### Changed`: "a third migration, `0003_nodes` (the servers sharing a
  database)". Commit: `store: a table of the server nodes`.

### Task 2: Leases refuse a live holder and can be released

**Files:**
- Modify: `crates/server/src/lease.rs`, `crates/server/src/store/{mod.rs,sql.rs,shared.rs}`,
  `crates/server/tests/common/mod.rs` (`FlakyStore`)
- Create/Test: `crates/server/tests/cluster.rs`

**Interfaces:**
- Consumes: Task 1's `NodeRow`, `Tx::node`.
- Produces:
  - `Tx::lock_room_lease_row(&mut self, document_id: &str) -> anyhow::Result<Option<RoomLease>>` (the whole row;
    `FOR UPDATE` on PostgreSQL, a dialect pair in `sql.rs` like `LOCK_ROOM_LEASE`).
  - `Store::release_room_lease(&self, document_id: &str, node_id: &str, epoch: i64) -> anyhow::Result<bool>`:
    `UPDATE room_leases SET node_id = '' WHERE document_id = $1 AND node_id = $2 AND epoch = $3`; true when a row
    changed. On the journal's pool.
  - In `lease.rs`: `#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)] #[error("the document is open on
    another server")] pub struct HeldElsewhere { pub node_id: String, pub address: String }`.
  - `lease::acquire(store: &dyn Store, doc: &str, node_id: &str, now: f64, dead_after: f64) ->
    anyhow::Result<u64>` (same signature; `ttl` renamed `dead_after`): after `lock_live_document`, it calls
    `lock_room_lease_row`; when the row's `node_id` is not empty, not `node_id`, and `Tx::node` of it is a row whose
    `state` is not `stopped` and whose `seen_at >= now - dead_after`, it rolls back and returns
    `Err(HeldElsewhere { node_id, address }.into())`; otherwise as today (take, or insert at epoch 1), writing
    `expires_at = now + dead_after`.
  - `lease::release(store: &dyn Store, doc: &str, node_id: &str, epoch: u64) -> anyhow::Result<bool>`.

- [ ] **Step 1: Failing tests** in the new `tests/cluster.rs` (a document made through `World`; leases and nodes
  written through `server.state.store`):
  - `a_live_holder_keeps_its_document`: register node `other` (live, seen now) and `acquire(store, doc, "other",
    now, 5.0)` → 1; then `acquire(store, doc, &server.state.node_id, now, 5.0)` is `Err` that downcasts to
    `HeldElsewhere { node_id: "other", address: <its address> }`, and the lease row still says `other`, epoch 1.
  - `a_dead_or_stopped_holder_gives_its_document_up`: as above with `other` seen at `now - 6.0` → acquire answers
    2 for this node; again with `other` `stopped` and seen now → the next epoch.
  - `a_holder_with_no_node_row_is_dead`: `acquire(.., "ghost", ..)` then this node's acquire succeeds.
  - `a_released_lease_is_free`: `other` live acquires (1), `release(store, doc, "other", 1)` is true, the row's
    `node_id` is `""`, and this node's acquire answers 2.
  - `releasing_an_older_epoch_changes_nothing` (Review Focus 3): this node acquires twice (1, 2);
    `release(store, doc, me, 1)` is false and the row is still `(me, 2)`; `release(.., "other", 2)` is false.
  - `two_acquires_at_once_leave_one_holder` (Review Focus 1; PostgreSQL only, `if !common::on_postgres() {
    return; }`): register nodes `a` and `b` live; run `acquire(.., "a", ..)` and `acquire(.., "b", ..)` with
    `tokio::join!` 50 times on 50 fresh documents → for each document exactly one `Ok` and one `HeldElsewhere`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test cluster -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement** the store methods (both dialects, `FlakyStore`) and the two `lease` functions.
  Update the module doc of `lease.rs` (refusing a live lease is no longer "project 3's").
- [ ] **Step 4: Run** `cargo test -p oswx-server --test cluster --test hardening --test deletion -j 2` and the
  PostgreSQL script for `--test cluster`. Expected: PASS (the existing `a_room_that_lost_its_lease...` test
  acquires as `another-node`, which has no node row: still taken).
- [ ] **Step 5:** Commit: `lease: refuse a document a live node holds; release a lease`.

### Task 3: Rooms release their lease; a document held elsewhere is answered `moved`

**Files:**
- Modify: `crates/server/src/hub.rs` (`OpenError::HeldElsewhere`, `load` passes the cluster clock's now and
  `DEAD_AFTER`), `crates/server/src/room/lifecycle.rs` (`finish`), `crates/server/src/ws.rs` (the refusal),
  `crates/server/src/routes/history.rs` (the `hub.open` match), `docs/protocol.md`, `CHANGELOG.md`
- Create: `crates/server/src/cluster.rs` with only `ClusterTiming` and the constants for now (Task 5 adds the
  rest); `AppState` gains `pub cluster_timing: ClusterTiming` (default) — Task 6 moves it into `Cluster`
- Test: `crates/server/tests/cluster.rs`

**Interfaces:**
- Consumes: Task 2's `lease::{acquire, release, HeldElsewhere}`.
- Produces:
  - `pub struct ClusterTiming { pub heartbeat_every: Duration, pub self_fence_after: f64, pub dead_after: f64,
    pub clock: Clock }`, `impl Default` with `heartbeat_every` 1 s, `dead_after` 5.0, `self_fence_after` 3.0 and
    `Clock::system()`; `ClusterTiming::for_dead_after(dead_after: f64) -> ClusterTiming` (the default with
    `dead_after` and `self_fence_after = dead_after - SKEW_AND_BEAT`; Task 4 builds it from the setting).
  - `OpenError::HeldElsewhere { node_id: String, address: String }` (`#[error("the document is open on another
    server")]`).
  - WebSocket: `error` `{code: "moved", message: "the document is open on another server; reconnect"}` and close
    4410. REST restore (`routes/history.rs`, the only REST route that opens a room): 503 with `crate::error::BUSY`.

- [ ] **Step 1: Failing tests** (`tests/cluster.rs`; `room_idle` set small through `TestServer::start_with`):
  - `a_document_held_by_a_live_node_is_answered_moved`: node `other` live (seen = system now) holds the lease;
    `Live::try_connect(.., Hello::client("ada-desktop"))` is `Err(refused)` whose code is `moved` and close 4410 (the `Refused` type of `tests/common/live.rs`); `POST /api/documents/{doc}/restore` with `{"seq": 0}` answers 503. Then
    `set_node_state("other", "stopped")` → connecting works and the room's epoch (`server.room_status(&doc)`) is
    the next one.
  - `an_idle_room_gives_its_lease_back`: connect, change once, close; wait until the room has unloaded (poll
    `server.state.hub.loaded(&doc)` for up to 10 s) → the lease row's `node_id` is `""` and its epoch unchanged.
  - `a_closed_server_gives_its_leases_back`: a document open, `server.restart()` → before any reconnect, the lease
    row's `node_id` is `""`.
  - `a_room_that_ends_after_its_successor_opened_keeps_the_successors_lease` (Review Focus 3): open a room
    (epoch e), make it lose its lease the way `a_room_that_lost_its_lease_stops_and_its_clients_reconnect` does
    (another acquire, then a change → 4410), reconnect (epoch e + 2 on this node) → the row stays `(me, e + 2)`
    after the old room has finished.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test cluster -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement.** In `hub::load`, call `acquire` with `state.cluster_timing.clock.now()` and
  `state.cluster_timing.dead_after`, and map a `HeldElsewhere` downcast to `OpenError::HeldElsewhere` (beside the
  `NoDocument` downcast); remove `LEASE_TTL`. In `Room::finish`, after the snapshot block and before the final
  `hub.forget`/`done`, `tokio::time::timeout(RELEASE_WAIT, lease::release(store, &doc, &node_id, epoch))`; a
  failure or timeout is logged at warn with the document id. In `ws.rs` answer the new variant with
  `send_refusal(&outbox, "moved", ..., close::MOVED)` and add the row to the handshake table in the module doc.
  In `routes/history.rs` map it to 503 `BUSY`.
- [ ] **Step 4:** `docs/protocol.md`: the handshake table gains `moved` / 4410 ("the document is open on another
  server: reconnect; the load balancer may send you elsewhere"), the 4410 row of "Close codes" gains "or is open on
  another server". `CHANGELOG.md` `### Changed`: rooms give their document back when they end; `moved`.
- [ ] **Step 5: Run** the task's tests, then everything in Global Constraints (both doc tests included).
  Expected: PASS.
- [ ] **Step 6:** Commit: `rooms give their lease back; a document held elsewhere is answered moved`.

### Task 4: Settings and the start guard

**Files:**
- Modify: `crates/server/src/config.rs` (`cluster_secret`, `node_address`, parsing, validation, `Debug`),
  `crates/serverd/src/lib.rs` (`--help`; the "listening" log line gains `node = <id>`),
  `crates/server/src/state.rs` (`from_settings_with` runs the guard), `crates/server/src/cluster.rs`,
  `docs/self-hosting.md`, `CHANGELOG.md`
- Test: `crates/server/src/config.rs` (unit tests beside the existing ones), `crates/server/tests/cluster.rs`,
  `crates/serverd/tests/cli.rs` (help lists both)

**Interfaces:**
- Consumes: Task 1's `Store::{live_nodes, register_node, forget_old_nodes}`, `ClusterTiming`.
- Produces:
  - `Settings { pub cluster_secret: String, pub node_address: String, pub node_dead_after: f64, .. }` (defaults
    empty, empty, 5.0). `AppState::new` sets its timing with `ClusterTiming::for_dead_after(settings.node_dead_after)`.
  - `#[derive(Debug, thiserror::Error)] #[error("{0}")] pub struct StartRefused(pub String)` in `cluster.rs`.
  - `pub async fn cluster::may_start(store: &dyn Store, settings: &Settings, node_id: &str, timing:
    &ClusterTiming) -> anyhow::Result<()>`:
    1. `forget_old_nodes(now - FORGET_NODES_AFTER)`;
    2. if `live_nodes(now - dead_after)` has a node other than `node_id` and (the database is SQLite or the secret
       is empty): re-check every `heartbeat_every` until `dead_after + 1.0` seconds have passed; if one is still
       alive, `Err(StartRefused(..))` with the exact text of spec D4 (the node id, its address, whole seconds
       since `seen_at`, and the SQLite or the secret ending); and, whatever the database, if a live node's
       `dead_after` differs from `timing.dead_after`, refuse at once with spec D4's mismatch text (no waiting:
       a live node with another value will not change it);
    3. `register_node(NodeRow { node_id, address: settings.node_address, state: LIVE, started_at: now,
       seen_at: now, dead_after: timing.dead_after })`;
    4. re-check once as in 2 without waiting (two processes starting together both refuse); on refusal set its own
       row `stopped` before returning the error.

- [ ] **Step 1: Failing tests.**
  - Config unit tests: secret of 31 characters refused naming `OSWX_COLLAB_CLUSTER_SECRET`; 32 accepted; a secret
    with a `sqlite://` database refused; secret set and no address refused naming `OSWX_COLLAB_NODE_ADDRESS`;
    addresses `http://10.0.0.5:8787` and `https://node-2.internal` accepted; `ftp://x`, `http://x/path`,
    `http://x?q`, 513 characters refused; `format!("{settings:?}")` does not contain the secret;
    `NODE_DEAD_AFTER` 4 and 60 accepted, 3.9, 61, `nan` and `abc` refused naming `OSWX_COLLAB_NODE_DEAD_AFTER`.
  - `tests/cluster.rs` (timing `heartbeat_every` 50 ms, `dead_after` 0.5):
    `a_second_server_on_the_same_sqlite_database_is_refused` (SQLite only): a node row `first` beating (a task
    calling `heartbeat_node` every 50 ms) → `may_start` fails with a message containing `first` and
    `a SQLite database takes one server`, and its own row is `stopped`.
    `a_crashed_servers_row_only_delays_a_start`: a row `crashed` seen now and never again → `may_start` succeeds
    after about `dead_after` (assert it took at least 0.4 s and at most 3 s).
    `several_servers_need_the_secret` (PostgreSQL only): `first` beating, secret empty → refused with the secret
    ending; with a 32-character secret and an address → succeeds and `live_nodes` has both (`first`'s row has
    `dead_after` 0.5, as the test's timing).
    `a_node_with_another_dead_after_is_refused` (PostgreSQL only): `first` beating with `dead_after` 7.0, secret
    and address set → refused at once (under 0.3 s) with a message containing `OSWX_COLLAB_NODE_DEAD_AFTER=7`.
  - `crates/serverd/tests/cli.rs`: `--help` lists the three variables.
- [ ] **Step 2: Run** the new tests. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces. `from_settings_with` calls `may_start` after the store opens, with
  the state's `node_id` (create the `AppState` first or pass the id in: keep `AppState::new` synchronous).
- [ ] **Step 4:** `docs/self-hosting.md`: the three settings in the settings table (for `NODE_DEAD_AFTER`: a client
  reconnects about this plus 2 s after a server dies; lower values close every document of a server on a database
  stall of `dead_after - 2` s); a short section "Several servers"
  saying: one server per SQLite database (a second is refused); several on PostgreSQL need the two settings and
  clocks within 1 s, and are **not ready yet** (forwarding between servers arrives in a later release; until then
  a client may be told to reconnect repeatedly). `CHANGELOG.md` `### Added`.
- [ ] **Step 5: Run** everything in Global Constraints. Expected: PASS.
- [ ] **Step 6:** Commit: `cluster: settings and a start guard against a second writer`.

### Task 5: The heartbeat, fencing and stopping

**Files:**
- Modify: `crates/server/src/cluster.rs` (the node task), `crates/server/src/hub.rs` (`Hub::fence`),
  `crates/server/src/state.rs` (`app()` starts the task; `shutdown_with` marks the node stopped after
  `hub.shutdown()`), `crates/server/tests/common/mod.rs` (`restart` keeps the timing, renews the node task)
- Test: `crates/server/tests/cluster.rs`, `crates/server/src/hub.rs` unit tests

**Interfaces:**
- Consumes: Task 1 (`heartbeat_node`, `register_node`, `set_node_state`), `ClusterTiming`, `FlakyStore::fail_heartbeats`.
- Produces:
  - `Hub::fence(&self, reason: &str) -> usize`: takes every room out of the hub and closes each with
    `close::MOVED` and `reason`, no snapshot, without waiting; answers how many; new rooms may open afterwards
    (unlike `shutdown`).
  - `pub fn cluster::start_node(state: &AppState)`: spawns, at most once per `AppState` (a flag held in the state;
    `restart` makes a fresh one), a task that registers the node (`LIVE`, address from settings) if `may_start`
    did not, then every `heartbeat_every` calls `heartbeat_node(node_id, now, now - self_fence_after)`:
    - `Ok(true)`: `last_ok = now`;
    - `Ok(false)`: fence at once (`hub.fence("this server lost its place; reconnect")`), then `register_node`
      again (`LIVE`, `started_at` kept, `seen_at = now`); on success `last_ok = now`;
    - `Err(_)`: if `now - last_ok >= self_fence_after` and not already fenced for this outage: fence once and log
      at warn once per outage; go on trying (a later success re-registers as in `Ok(false)` when the row lapsed);
    - stops when `hub.is_closing()`.
    `now` is `timing.clock.now()`.
  - `shutdown_with`: after `self.hub.shutdown()`, `set_node_state(node_id, STOPPED)` (an error is logged at warn).

- [ ] **Step 1: Failing tests** (`tests/cluster.rs`, timing with a manual cluster clock where stated and
  `heartbeat_every` 50 ms):
  - `a_node_beats_while_it_runs_and_stops_when_it_ends`: within 1 s of start `live_nodes` has this node; after
    `server.restart()` the old node id's row is `stopped`.
  - `a_node_whose_row_lapsed_fences_and_comes_back` (manual cluster clock): a client connected; advance the
    cluster clock by 4 s → within 2 s the client is closed 4410; reconnecting works (a new room, the next epoch);
    the node's row is `live` with the new `seen_at`.
  - `a_node_whose_heartbeats_fail_fences_and_recovers` (Review Focus 2; `FlakyStore`, manual cluster clock):
    `fail_heartbeats(true)`, advance 2 s → no close within 300 ms; advance 1.5 s more → closed 4410 within 2 s;
    `fail_heartbeats(false)` → a reconnect works and the row is `live`.
  - `moving_the_app_clock_does_not_fence` (system cluster clock, manual app clock): advance `state.clock` by
    30 days; the client stays connected for 2 s (no close).
  - Hub unit test `fencing_closes_every_room_and_lets_new_ones_open`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test cluster -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces; `app()` calls `cluster::start_node(&state)` beside
  `wake_purger()`; `TestServer::restart` keeps `cluster_timing` and gets a fresh start flag.
- [ ] **Step 4: Run** everything in Global Constraints, the convergence suites included. Expected: PASS (no
  existing test changes behaviour: the cluster clock is the system's unless a test sets it).
- [ ] **Step 5:** `CHANGELOG.md` `### Added`: servers keep a heartbeat; a server that loses it closes its
  documents with 4410. Commit: `cluster: a heartbeat; a server that loses its place fences itself`.

### Task 6: The Bus and `AppState::everywhere()`

**Files:**
- Create: `crates/server/src/bus.rs`
- Modify: `crates/server/src/cluster.rs` (`Cluster` holds the bus, the timing and the start flag; `ClusterTiming`
  moves from `AppState::cluster_timing` into it), `crates/server/src/state.rs` (`pub cluster: Cluster`;
  `everywhere()`), `crates/server/src/lib.rs` (`pub mod bus; pub mod cluster;`)
- Modify (call sites, every one): `routes/auth.rs` (399-400, 519-520, 687-688), `routes/lifecycle.rs` (185-186,
  396), `routes/orgs.rs` (317, 367), `routes/projects.rs` (196, 290, 332), `routes/documents.rs` (716),
  `routes/folders.rs` (440), `routes/history.rs` (391, 426)
- Modify: `crates/server/tests/common/mod.rs` (`restart` keeps the bus: `state.cluster = state.cluster.renewed()`),
  `AGENTS.md` (layout: `bus.rs`, `cluster.rs`; rule 9 rewritten), `CHANGELOG.md`
- Test: `crates/server/src/bus.rs` and `crates/server/src/cluster.rs` unit tests, `crates/server/tests/cluster.rs`

**Interfaces:**
- Consumes: Tasks 3-5.
- Produces (`bus.rs`):
  - `#[derive(Clone)] pub enum BusMsg { DropAccount { user: Id, code: u16, reason: String }, DropSession {
    token_hash: String, code: u16, reason: String }, DropUser { user: Id, org: Id }, CloseDocument { doc: Id,
    reason: String }, Notify { doc: Id, frame: bytes::Bytes }, ForgetToken { token_hash: String }, ForgetUser {
    user: Id } }` with a hand-written `Debug` that prints `token_hash` as `"<redacted>"` and `frame` as its length.
  - `#[derive(Clone, Debug)] pub struct Envelope { pub from: String, pub msg: BusMsg }`.
  - `#[async_trait] pub trait Bus: Send + Sync + 'static { async fn publish(&self, envelope: Envelope) ->
    anyhow::Result<()>; fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Envelope>; }`
  - `pub struct LocalBus` (`LocalBus::new() -> Arc<LocalBus>`, capacity 4,096; `publish` with no subscriber is
    `Ok`).
- Produces (`cluster.rs`, `state.rs`):
  - `pub struct Cluster` with `Cluster::new(bus: Arc<dyn Bus>, timing: ClusterTiming) -> Cluster`,
    `Cluster::renewed(&self) -> Cluster` (same bus and timing, not started), `Cluster::timing(&self) ->
    &ClusterTiming`, `Cluster::bus(&self) -> &Arc<dyn Bus>`. `AppState::new` uses `LocalBus::new()` and the
    default timing.
  - `impl AppState { pub fn everywhere(&self) -> Everywhere<'_> }` and on `Everywhere`:
    `async fn drop_account_with(&self, user: &Id, code: u16, reason: &str)`,
    `async fn drop_session_with(&self, token_hash: &str, code: u16, reason: &str)`,
    `async fn drop_user(&self, user: &Id, org: &Id)`, `async fn close_document(&self, doc: &Id, reason: &str)`,
    `async fn notify(&self, doc: &str, msg: oswx_core::wire::ServerMsg)`, `async fn forget_token(&self,
    token_hash: &str)`, `async fn forget_user(&self, user: &str)`. Each first does exactly what the call site does
    today on this node (`hub.*`, `sessions.*`), then publishes the matching `BusMsg` with `from = node_id`; a
    publish error is logged at warn and swallowed.
  - The node task of Task 5 also runs the listener: for each received envelope with `from != node_id`, apply the
    local effect (the same local code; `Notify` decodes nothing: it hands `frame` to the room through a new
    `Hub::notify_frame(&self, doc: &str, frame: Bytes)` that does what `notify` does with an encoded frame, or
    `notify` after `decode_server`, whichever the room supports without a second encode). A `Lagged` error is
    logged at warn and the loop goes on.

- [ ] **Step 1: Failing tests.**
  - `bus.rs`: `a_local_bus_delivers_to_every_subscriber`; `bus_messages_never_print_token_hashes` (Review Focus
    5): `format!("{:?}", BusMsg::DropSession { token_hash: "5ecre7".into(), .. })` and `ForgetToken` do not contain
    `5ecre7`.
  - `cluster.rs` unit test `no_route_reaches_the_hub_or_the_session_cache_directly`: reads every `.rs` file under
    `concat!(env!("CARGO_MANIFEST_DIR"), "/src")` except `hub.rs`, `sessions.rs`, `cluster.rs` and `room/` and
    asserts none contains `.hub.drop_`, `.hub.close_document(`, `.hub.notify(`, `.sessions.forget_`.
  - `tests/cluster.rs`, `effects_reach_the_other_node_over_the_bus`: two `TestServer`s (separate databases) given
    one `LocalBus` through `start_custom`'s state closure (`s.cluster = Cluster::new(bus.clone(),
    ClusterTiming::default())`). On server B, a client connected to a document of B's. On A, publish through
    `a.state.everywhere().drop_account_with(&b_user, 4401, "sign in again")` → B's client is closed 4401 within
    2 s; likewise `close_document` (4404), and `forget_user(&b_user)` makes B's session cache read the database again (B with a
    `FlakyStore`: `store_calls()` grows on B's next authenticated request after the message, and does not without
    it). A message A publishes is
    not applied twice on A (`a.state.hub.recorded()` lists it once).
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 bus::` , `cargo test -p oswx-server --lib -j 2 cluster::` and
  `cargo test -p oswx-server --test cluster -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement**, then replace every call site listed in Files with `state.everywhere().…` (or the
  `revoker`/`after` clone's), keeping each step's place and order in `commit_then`. Tasks 3-5's code and tests
  that read or set `state.cluster_timing` now go through `state.cluster.timing()` and `Cluster::new(LocalBus::new(),
  timing)`; Task 5's start flag lives in `Cluster`.
- [ ] **Step 4:** `AGENTS.md`: the layout list gains `bus.rs` (the `Bus` trait, `LocalBus`) and `cluster.rs`
  (nodes, heartbeat, fencing, `everywhere()`); rule 9 becomes: "**One node holds a document.** ... A node takes a
  lease only from a node that is not alive (`cluster.rs`: `DEAD_AFTER`) or that released it, and fences itself when
  its heartbeat lapses. Anything another node must act on goes through `AppState::everywhere()` (the Bus), never
  straight to the hub or the session cache. A second server on a SQLite database, or on PostgreSQL without
  `OSWX_COLLAB_CLUSTER_SECRET`, is refused at start." `CHANGELOG.md` `### Changed` (internal: one line).
- [ ] **Step 5: Run** everything in Global Constraints. Expected: PASS.
- [ ] **Step 6:** Commit: `cluster: the Bus, and every cross-node effect through it`.

---

## Before you finish (the whole branch)

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo test --workspace -j 2
python tools/test_postgres_rust.py
cargo test -p oswx-core --test convergence -j 2
cargo test -p oswx-server --test convergence -j 2
cargo test -p oswx-server --test performance -j 2 -- --ignored   # the heartbeat must not cost the rooms
```

All pass. The PR says 3a alone does not make several servers usable (3b forwards).
