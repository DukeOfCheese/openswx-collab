# Project 3c: several server machines, ready (PgBus, drain, crash takeover) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave (and run the whole Global Constraints check on the merge) before the next wave starts.

**Goal:** Several nodes on one PostgreSQL database behind one load balancer are ready for use: what one node
must tell the others travels over PostgreSQL (`PgBus`), a stopping node drains its documents to the others
without losing a change, a node that dies is replaced within `dead_after + 2` s, and the 3a and 3b leftovers
that a cross-machine bus makes dangerous are closed.

**Architecture:** `pgbus.rs` carries `Envelope`s as bounded JSON over `LISTEN`/`NOTIFY` on channel `oswx_bus`;
the bus splits traffic into a must-arrive class and a soft class (online lists), each with its own channel,
and reports gaps (a listener reconnect, a lag) so that the node recovers conservatively (sessions forgotten,
every connection's access checked again, online boards cleared). The effects code moves from `cluster.rs`
to `everywhere.rs`, so that the node task (`cluster.rs`: heartbeat, fence, supervision, the periodic access
recheck) and the bus listener can change in parallel. The hub learns to refuse opens while out of place or
draining, to back off a document whose journal answers `Unknown`, and to recheck access. Drain is a phase of
`serve`: ready 503, a grace, rooms closed 4410 with a final snapshot and a released lease, lists retracted,
the bus flushed, the row `stopped`.

**Tech Stack:** Rust 2024, tokio, axum, sqlx 0.9 (`PgListener`), tokio-tungstenite, rustls (ring),
rcgen and tokio-rustls (tests), Python 3 (deploy check, bench), Caddy 2 (cluster compose).

**Spec:** `docs/superpowers/specs/2026-12-15-several-machines-design.md`: D5 (`PgBus`), D7, D8, D9, "Plans"
(3c), "Tests", "Review focus", both "Owner decisions". Builds on the 3a plan
(`2026-12-15-several-machines-3a.md`) and both 3b plans (`2026-12-16-several-machines-3b-limits.md`,
`2026-12-16-several-machines-3b-forwarding.md`), all on branch `cluster/3c` at `cd912a2`.

**Where:** worktree `C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/3c`, branch
`cluster/3c`; wave worktrees branch from it (`cluster/3c-tN`) and merge back. One PR, after the 3b PRs.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 4: a `NOTIFY` payload is input from outside the process: decoded by
  `pgbus.rs` from known fields only, every field typed and bounded, the payload over `MAX_PAYLOAD` dropped
  before it is parsed; each with a hostile test. Rule 7: token hashes travel, never tokens; a payload is never
  logged (only its length and kind). Rule 2: publishing never fails or holds up the caller.
- Values (exact):
  - `bus.rs`: `MUST_CAPACITY: usize = 4_096`, `SOFT_CAPACITY: usize = 1_024` (`LocalBus` and `PgBus` alike).
    Soft class: `BusMsg::Online` only; every other variant is must-arrive.
  - `pgbus.rs`: `PG_CHANNEL: &str = "oswx_bus"`; `MAX_PAYLOAD: usize = 7_000` (bytes of the JSON text, both
    ways); `OUTGOING: usize = 4_096` (publishes queued for the sender connection); `LISTEN_WAIT =
    Duration::from_secs(10)` (start: the first `LISTEN` must succeed in it); `RECONNECT_PAUSE =
    Duration::from_secs(1)`. Field bounds on decode: `from` and every id 1 to 64 bytes; `reason` at most 123
    bytes; `token_hash` exactly 64 lowercase hex characters; `code` 1000 to 4999; `frame` base64 that decodes
    to 1 to `MAX_PAYLOAD` bytes; `people` at most `room::MAX_ONLINE` (8), each `name` at most
    `online::ONLINE_NAME_MAX` (64) characters, `colour` at most 64 bytes; `count` a `u32`; no string holds
    `'\0'`; `v` must be `1`. Unknown fields are dropped; an unknown `k` is ignored (logged at debug: a newer
    node in a rolling deploy).
  - `everywhere.rs`: `PUBLISH_WAIT = Duration::from_secs(2)`; `DROP_USER_AT_ONCE: usize = 8`.
  - `cluster.rs`: `FENCE_CHECK = Duration::from_millis(100)`; `RESTART_AFTER = Duration::from_secs(1)`.
  - `hub.rs`: `RECHECK_AT_ONCE: usize = 8`; `BACKOFF_FIRST = Duration::from_millis(100)`, `BACKOFF_MAX =
    Duration::from_secs(5)`, `BACKOFF_FORGET = Duration::from_secs(60)`, `BACKOFF_DOCS: usize = 10_000`.
  - Drain: `OSWX_COLLAB_DRAIN_GRACE` seconds, default `5`, allowed `0` to `300`; rooms closed
    `close::MOVED` with `"this server is stopping; reconnect"`; `RETRACT_WAIT = Duration::from_secs(2)`,
    `BUS_FLUSH_WAIT = Duration::from_secs(2)` (`state.rs`).
  - Recheck closes: session gone or expired or account inactive → `close::SIGN_IN` (4401) `"sign in
    again"`; role gone or different → `close::ACCESS_CHANGED` (4403) `"your access changed"`.
- The tests' PostgreSQL channel is `"oswx_bus_"` + the first 16 hex characters of the SHA-256 of the
  test schema's database URL (tests run side by side in one database; `NOTIFY` is per database).
- Tests that need two nodes or `PgBus` start with `if !common::on_postgres() { return; }` and are named in
  each task; SQLite runs every other test. Where behaviour without a cluster secret matters (one server: no
  drain, no `PgBus`, the SQLite start guard), a test runs on SQLite (and on PostgreSQL without a secret).
- Build environment for every implementer: `CARGO_TARGET_DIR=C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/several-machines-3a/target`,
  `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=line-tables-only`, `-j 2`; check `df -h /c` before a
  wave. Python: `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python` (`PY` below).
- Every task ends with `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings`,
  `cargo test --workspace -j 2` and `PY tools/test_postgres_rust.py` (call it "the whole check"). A task that
  touches `room/`, `journal.rs`, `hub.rs`'s open path or `ws.rs` also runs `cargo test -p oswx-server --test
  convergence -j 2` and `PY tools/test_postgres_rust.py --test convergence`.
- `CHANGELOG.md`, `docs/*.md` and `AGENTS.md` change only in Task 13; `deploy/` and
  `tools/check_deploy_rust.py` only in Task 11; `bench/results/` only in Task 12.
- Commit messages: no Claude attribution of any kind. No push, PR or release in this plan.

## Planner's calls (choices the spec leaves open)

1. **Two classes on the bus (planner's call).** Only `Online` is soft. Every other message, `Notify`
   included, is must-arrive. Each class has its own `broadcast` channel in the bus and its own loop in the
   listener, so a flood of soft traffic never pushes out a revocation. `DropUser` (which reads the
   database) runs beside the loop, at most `DROP_USER_AT_ONCE` at once, so the loop keeps reading.
2. **Recovery from a gap (planner's call).** A gap is a `Lagged` on the must channel or a bump of
   `Subscription::gaps` (the `PgBus` listener reconnected, so `NOTIFY`s may have been lost). The listener
   then forgets every cached session (`Sessions::forget_all`), checks every settled connection's access
   (`Hub::recheck_access`), and closes rooms of documents that are deleted. A soft-channel `Lagged` or a gap
   also clears the online board; the 30 s refresh refills it.
3. **One `PgBus` channel `oswx_bus` in production (planner's call)**, per the spec; one cluster per
   database (docs). Payloads are not signed: whoever can `NOTIFY` on the database can write to it anyway.
4. **`PgBus` publishes through one queue and one sender connection (planner's call)**: order from one node
   is kept, `publish` never waits on the database (a full queue is an error, logged by `Everywhere`), and
   a message over `MAX_PAYLOAD` is refused by `publish` (`Err`), never sent.
5. **The periodic access recheck fails open (planner's call).** A read that fails leaves the connection
   open this round (one warn per round); the targeted `drop_user` still fails closed. It runs in the node
   task every `access_recheck` seconds (30 by default), on every node, one server included.
6. **Back-off waits in `Hub::open` (planner's call)** rather than refusing: the waiting handshake (at most
   `BACKOFF_MAX` = 5 s, under `HELLO_TIMEOUT` = 15 s) holds the gate, so the clients that reconnect at once
   after a 4410 make one open, not a storm. The first durable change of a reopened room clears it.
7. **Drain only with a cluster secret (planner's call).** A server on its own stops as today (1001, no
   grace): a 4410 would send its clients back to the same stopping server, and the grace would eat into
   `docker stop`'s 10 s.
8. **A fenced node is "out of place" (planner's call)** until a heartbeat succeeds again: `Hub::open`
   answers `LostPlace` (4410 / 503 `busy`) and `/api/ready` answers 503. On a one-server database whose
   row lapsed while another live node registered, the node stays out of place (logged at error once) and
   tries the start guard again every beat; it never exits by itself.
9. **Supervision restarts, it does not fence (planner's call).** A node-task part that panics or ends is
   logged at error and restarted after `RESTART_AFTER`; the restarted heartbeat judges its row as at
   start (a lapsed row fences then). Fencing on every panic would turn one bug into a cluster-wide
   reconnect loop.
10. **A crash in one test process (planner's call)**: `TestServer::crash` stops the node's tasks and closes
    its database pools (nothing of it can write or release a lease again); clients and relays reach it
    through a `TcpCut`, cut at the same moment, so they see a reset and no close frame.
11. **TLS test hook (planner's call)**: `tls::trust_also(der)`, `#[doc(hidden)]`, read when the TLS settings
    are first built; the positive https test lives in its own test binary.
12. **Loadgen several nodes (planner's call)**: `--url` takes a comma-separated list; setup uses the first,
    connection *i* uses entry *i* mod *n*. The two-node run is on this Windows machine with the throwaway
    PostgreSQL that `bench/run_rust.py` already starts, against a one-node run of the same commit.
13. **Proxy of the cluster compose (planner's call)**: Caddy 2 with active health checks on `/api/ready`.

## Review Focus

1. **A `NOTIFY` over 7,000 bytes or malformed, from anyone with database access** (a forged `pg_notify` with
   a 7,001-byte payload, a `token_hash` of 63 characters, a `code` of 70000, a `name` with `'\0'`): dropped,
   the next good message still applied, nothing printed but the length and kind. Tests
   `a_payload_over_the_limit_is_dropped_and_the_bus_goes_on` and `a_forged_payload_is_dropped_field_by_field`
   (Task 2).
2. **The bus listener's PostgreSQL connection dies** (`pg_terminate_backend`, a failover): the bus
   reconnects, the node recovers as from a lag, and a session revoked meanwhile (directly in the database,
   no message) loses its connection. Test `a_lost_listener_connection_recovers_as_from_a_lag` (Task 7).
3. **A change in flight at the journal when the drain closes its room**: acknowledged before the close, or
   resent by the client to the next node and stored exactly once. Test
   `a_change_in_flight_at_the_drain_lands_once` (Task 9).
4. **A client sent back to the draining node by a load balancer that has not noticed yet**: for a document
   the draining node still holds it is served until the close; for one it does not hold it gets 4410 at
   once, and no lease is taken. Test `a_draining_node_opens_no_new_room` (Task 9).
5. **Skewed clocks at a crash** (the taking node 0.9 s ahead): the stalled holder has closed its rooms
   before the other node takes a lease. Test `the_fence_lands_before_another_node_may_take` (Task 6).

---

## Waves

| wave | task | files it owns | why independent |
|---|---|---|---|
| 1 | 1 Hub: access recheck, out of place, `LostPlace` 4410 | `src/hub.rs`, `src/ws.rs`; create `tests/access_recheck.rs` | the hub's own methods; nothing calls them until wave 2 |
| 1 | 2 Bus classes, `PgBus`, `everywhere.rs`, test nodes | `src/bus.rs`, `src/cluster.rs`, `src/state.rs`, `src/lib.rs`, `tests/common/mod.rs`, `tests/online_nodes.rs`; create `src/pgbus.rs`, `src/everywhere.rs`, `tests/pgbus.rs` | the bus and its wiring; touches no hub, room or online code |
| 1 | 3 Purger on two nodes | `src/purge.rs`; create `tests/purge_nodes.rs` | the purger alone, with 3b's `start_cluster` |
| 1 | 4 3b forwarding leftovers | `src/online.rs`, `src/tls.rs`, `src/forward.rs`, `src/relay.rs`, `src/room/mod.rs` (`Hooks`), `tests/relay.rs`; create `tests/relay_tls.rs` | online plan order and relay tests; no bus or hub change |
| 1 | 5 Loadgen on several nodes | `crates/loadgen/src/*`, `bench/run_rust.py` | another crate and a script |
| 2 | 6 Node task: supervised, on time, out of place, SQLite guard, periodic recheck | `src/cluster.rs`, `tests/cluster.rs`, `tests/access_recheck.rs` | uses Task 1's hub methods and Task 2's `everywhere::listener`; the listener's body is Task 7's |
| 2 | 7 Bus lag recovery, bounded publishing | `src/everywhere.rs`, `src/sessions.rs`, `src/online.rs` (board `clear`); create `tests/bus_lag.rs` | the listener and `Everywhere` only |
| 2 | 8 Journal back-off per document | `src/hub.rs`, `src/room/mod.rs`, `src/room/change.rs`, `src/room/lifecycle.rs`; create `tests/journal_backoff.rs` | the open path and the room's journal answers |
| 3 | 9 Drain | `src/config.rs`, `src/serve.rs`, `src/state.rs`, `src/hub.rs`, `src/cluster.rs`, `src/online.rs`, `src/ws.rs`, `src/routes/history.rs`, `src/routes/meta.rs`, `crates/serverd/src/lib.rs`; create `tests/drain.rs` | all of the stop path |
| 3 | 10 Crash takeover | create `tests/takeover.rs` | tests only (a fix it needs goes to the reviewer first) |
| 4 | 11 Cluster deployment | `deploy/docker-compose.rust-cluster.yml`, `deploy/Caddyfile.cluster` (new), `tools/check_deploy_rust.py` | deployment files only |
| 4 | 12 Two-node load run | `bench/results/rust-3c-postgres-1node/`, `bench/results/rust-3c-postgres-2nodes/` (new), `bench/results/README.md` | results only |
| 4 | 13 Docs | `docs/protocol.md`, `docs/self-hosting.md`, `CHANGELOG.md`, `AGENTS.md` | prose only |

(Paths under `src/` and `tests/` are in `crates/server/`. `Cargo.lock` and `crates/server/Cargo.toml` change,
if at all, only in Task 2.)

---

### Wave 1 (parallel): Tasks 1-5

### Task 1: Hub: access recheck, out of place, `LostPlace` answers 4410

**Files:**
- Modify: `crates/server/src/hub.rs`, `crates/server/src/ws.rs` (the `LostPlace` arm)
- Create/Test: `crates/server/tests/access_recheck.rs`; unit tests in `hub.rs`

**Interfaces:**
- Consumes: `access::role_in_project`, `Store::session_by_hash`, `Store::user_by_id`, `Store::project_by_id`,
  `room::close::{SIGN_IN, ACCESS_CHANGED, MOVED}`.
- Produces (`hub.rs`):
  - `pub async fn Hub::recheck_access(&self, store: &dyn Store, now: f64) -> usize`: for every settled
    connection (unsettled ones are skipped: their handshake reads afresh), reads its session (deduplicated by
    token hash) and its role (deduplicated by user and project), at most `RECHECK_AT_ONCE` reads at once and
    without holding the registry; closes as Global Constraints say (through the same revoke path as
    `drop_user`, the room told); a read that fails leaves the connection (Planner's call 5). Answers how many
    it closed. At most one runs at a time per hub (a second call while one runs answers 0 at once).
  - `pub fn Hub::set_out_of_place(&self, out: bool)`, `pub fn Hub::is_out_of_place(&self) -> bool`: while
    out of place, `open` of a document whose room is not loaded answers `Err(OpenError::LostPlace)` before
    any store call. Nothing in this task sets it (Task 6 does).
  - `ws.rs`: `OpenError::LostPlace` → `send_refusal(.., "moved", "this server lost its place; reconnect",
    close::MOVED)`; `Failed` keeps `server_error` 1011.

- [ ] **Step 1: Failing tests.**
  - Unit (`hub.rs`) `an_out_of_place_hub_opens_nothing`: `set_out_of_place(true)` → `open` answers
    `LostPlace` and the store saw no call (a `Store` stub that panics on use); `false` → it opens.
  - `tests/access_recheck.rs` (SQLite and PostgreSQL; `access_recheck` 3600 so only the test's call runs):
    - `a_session_ended_in_the_database_is_closed_by_a_recheck`: ada connected; `DELETE FROM sessions` for
      her token (SQL, no bus) → `hub.recheck_access(store, clock.now())` answers 1; ada closed 4401 `sign
      in again`.
    - `a_role_taken_or_changed_in_the_database_is_closed`: bob (editor) and cid (editor) connected; bob's
      `project_members` row deleted, cid's set to `viewer` (SQL) → both closed 4403 `your access changed`;
      ada (owner) stays connected.
    - `an_unchanged_connection_survives_rechecks`: three calls → 0 each, ada still edits.
    - `a_recheck_that_cannot_read_closes_nobody` (hostile: the database fails): `FlakyStore`
      `fail_project_reads(true)` → 0, ada stays; reads back → a deleted session is then closed.
    - `an_expired_session_is_closed`: `state.clock` moved past the session's `expires_at` → 4401.
    - `a_document_open_while_out_of_place_is_moved` (Global: `LostPlace` 4410): `set_out_of_place(true)` →
      a client gets `error` `moved` and close 4410; no `room_leases` row for the document.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test access_recheck -j 2` and `cargo test -p oswx-server
  --lib -j 2 hub::`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** Step 2, the whole check and the convergence pair. Expected: PASS.
- [ ] **Step 5: Commit** `hub: recheck access, refuse opens out of place, moved on a lost place`.

### Task 2: Two classes on the bus, `PgBus`, `everywhere.rs`, test nodes

**Files:**
- Create: `crates/server/src/pgbus.rs`, `crates/server/src/everywhere.rs`, `crates/server/tests/pgbus.rs`
- Modify: `crates/server/src/bus.rs`, `crates/server/src/cluster.rs` (`Everywhere`, `Listener`, `apply`,
  `listen` move out; `start_node` calls `everywhere::listener`; the source scan's exempt list gains
  `everywhere.rs`), `crates/server/src/state.rs` (`from_settings_with` picks the bus),
  `crates/server/src/lib.rs`, `crates/server/tests/common/mod.rs`, `crates/server/tests/online_nodes.rs`
  (`subscribe().soft`)

**Interfaces:**
- Produces (`bus.rs`):
  - `impl BusMsg { pub fn is_soft(&self) -> bool }` (`Online` only).
  - `pub struct Subscription { pub must: broadcast::Receiver<Envelope>, pub soft:
    broadcast::Receiver<Envelope>, pub gaps: tokio::sync::watch::Receiver<u64> }` (`gaps` counts the times
    the bus may have lost messages).
  - `trait Bus`: `async fn publish(&self, envelope: Envelope) -> anyhow::Result<()>`; `fn subscribe(&self)
    -> Subscription`; `async fn flush(&self, wait: Duration)` (default: returns at once).
  - `LocalBus::new() -> Arc<LocalBus>` (`MUST_CAPACITY`, `SOFT_CAPACITY`); `LocalBus::with_capacity(must:
    usize, soft: usize) -> Arc<LocalBus>`; `#[doc(hidden)] pub fn LocalBus::report_gap(&self)`.
- Produces (`pgbus.rs`):
  - `pub fn encode(envelope: &Envelope) -> anyhow::Result<String>` (`Err` over `MAX_PAYLOAD`), `pub fn
    decode(payload: &str) -> Result<Option<Envelope>, DecodeError>` (`Ok(None)`: an unknown kind). JSON:
    `{"v":1,"from":..,"k":"drop_account"|"drop_session"|"drop_user"|"close_document"|"notify"|"forget_token"|"forget_user"|"online", ..fields named as in BusMsg, frame base64 standard}`.
  - `pub struct PgBus`; `pub fn PgBus::start(database_url: &str, channel: &str) -> Arc<PgBus>` (spawns the
    listener task, `PgListener` with reconnects after `RECONNECT_PAUSE`, each reconnect bumping `gaps`, and
    the sender task: one connection, `SELECT pg_notify($1, $2)`); `pub async fn PgBus::listening(&self,
    wait: Duration) -> anyhow::Result<()>`; `impl Bus for PgBus` (`publish` encodes and `try_send`s on the
    `OUTGOING` queue; `flush` waits until the queue is empty or `wait`); `Drop` aborts both tasks. The
    channel name is quoted as an identifier.
- Produces (`everywhere.rs`): `Everywhere` and `AppState::everywhere()` as before (moved, unchanged);
  `pub(crate) fn listener(state: &AppState) -> impl Future<Output = ()> + Send + 'static` (subscribes at
  the call; this task keeps today's behaviour, reading both receivers in one `select!`).
- `state.rs`: `from_settings_with` sets `state.cluster = Cluster::new(PgBus::start(url, PG_CHANNEL),
  timing)` and awaits `listening(LISTEN_WAIT)` (failure: the start fails, saying the bus could not listen)
  when the database is PostgreSQL and `cluster_secret` is set; otherwise `LocalBus` as now.
- `tests/common/mod.rs`:
  - `pub fn test_channel(database_url: &str) -> String` (Global Constraints).
  - `start_cluster`: on PostgreSQL each node gets its own `PgBus` on `test_channel` (the second's injected
    before it serves, through a private `second_node_custom(settings, state)` that `second_node` also
    uses), and it returns once both buses listen and both rows are live; on SQLite one `LocalBus` as now.
  - `pub async fn TestServer::stop(mut self)`: the orderly stop a signal makes (today's private
    `shutdown`), awaited.
  - `pub async fn TestServer::crash(mut self)`: aborts its node task and its serve task, then closes its
    database (`TestDb::close`: the store's pools, the journal's included) without any orderly step; the
    value is then forgotten by `Drop` (no second close panics).

- [ ] **Step 1: Failing tests.**
  - Unit (`bus.rs`) `a_flood_of_soft_messages_does_not_push_out_a_must`: `with_capacity(4, 4)`; 100 `Online`
    then one `DropAccount` → `soft` lags, `must` receives the `DropAccount`.
  - Unit (`pgbus.rs`) `every_message_goes_both_ways`: each `BusMsg` variant → `decode(encode(..))` equals
    it (field by field); `a_message_over_the_limit_is_not_encoded`: a `Notify` with a 6,000-byte frame →
    `Err`; `a_forged_payload_is_dropped_field_by_field` (Review Focus 1): payloads with `v` 2, `from` of 65
    bytes, `token_hash` of 63 characters or upper-case hex, `code` 70000, `reason` of 124 bytes, a name of
    65 characters, 9 people, `"\u0000"` in a reason, `frame` not base64, `count` -1, `NaN` where a number
    goes → `Err`; an unknown `k` → `Ok(None)`; an unknown extra field → decoded without it.
  - `tests/pgbus.rs` (PostgreSQL only):
    - `two_buses_on_one_channel_deliver_to_each_other_and_to_themselves`: two `PgBus::start` on
      `test_channel` → a message from each reaches both subscribers, in the order sent (100 in a row).
    - `a_payload_over_the_limit_is_dropped_and_the_bus_goes_on` (Review Focus 1): `SELECT
      pg_notify(channel, <7,001 bytes>)` then a good message → only the good one is received; a
      `LogCapture` holds `7001` and not the payload.
    - `a_publish_over_the_limit_is_refused_and_the_local_effect_stands`: `everywhere().notify` with a frame
      over the limit → the local room's client receives it, the other node's does not, a warn line.
    - `a_node_does_not_apply_its_own_message_twice` (spec Review focus 4): a `Notify` published by `a`
      reaches `a`'s client exactly once over `PgBus`.
    - `a_revocation_on_one_node_closes_a_client_on_the_other_over_postgres`: `start_cluster` → bob signs out
      on `a` → bob's socket on `b` closed 4401 within 2 s.
    - `a_server_on_postgres_with_a_secret_starts_on_pgbus`: `AppState::from_settings` with a secret →
      `cluster.bus()` delivers through PostgreSQL (a raw `pg_notify` on `oswx_bus` from another connection,
      for a `forget_user`, is applied); without a secret it is a `LocalBus`.
  - `tests/two_nodes.rs`, `relay.rs`, `forwarding.rs`, `online_nodes.rs` pass unchanged on PostgreSQL (now
    over `PgBus`).
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 bus pgbus` and `PY tools/test_postgres_rust.py
  --test pgbus`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces (sqlx's `PgListener` comes with the `postgres` feature already
  enabled; `base64` is already a dependency).
- [ ] **Step 4: Run** Step 2, `PY tools/test_postgres_rust.py --test two_nodes --test relay --test forwarding
  --test online_nodes`, and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `bus: PgBus over LISTEN/NOTIFY, two classes of messages, effects in everywhere.rs`.

### Task 3: The purger on two nodes

**Files:**
- Modify: `crates/server/src/purge.rs` (only what the test finds)
- Create/Test: `crates/server/tests/purge_nodes.rs`

**Interfaces:**
- Consumes: `TestServer::start_cluster`, `TestServer::purged`, `LogCapture`, `Purger::new(chunk_rows,
  retry)`.
- Produces: nothing new for other tasks.

- [ ] **Step 1: Failing test** (PostgreSQL only) `two_purgers_on_one_deleted_organisation_both_finish_clean`:
  `start_cluster` with each node's purger at `chunk_rows` 2; an organisation with 3 projects × 5 documents
  × 10 changes each, snapshots in storage; delete the organisation on `a`, wake both purgers → both
  `purged()` within 60 s; no row of the organisation, its projects, documents, journal, snapshots,
  versions or folders is left; `stored_under("orgs/<org>/")` and every `docs/<doc>/` are empty; the
  `LogCapture` holds no warn or error line from `oswx_server::purge`. Run it 5 times in a loop in the test
  (fresh organisation each time) to meet the races.
- [ ] **Step 2: Run** `PY tools/test_postgres_rust.py --test purge_nodes`. Expected: FAIL if a step counts
  "already gone" as a failure; PASS otherwise (then keep the test and go to Step 5).
- [ ] **Step 3: Fix** `purge.rs` so that a step whose rows or blobs another purger removed counts as done (no
  warn, no back-off).
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test deletion -j 2`, the whole check. Expected:
  PASS.
- [ ] **Step 5: Commit** `purge: two purgers on one deletion both finish clean`.

### Task 4: 3b forwarding leftovers

**Files:**
- Modify: `crates/server/src/online.rs` (`plan`), `crates/server/src/tls.rs`, `crates/server/src/forward.rs`
  (`http_client` adds the extra roots), `crates/server/src/relay.rs` (the panic hook),
  `crates/server/src/room/mod.rs` (`Hooks::panic_in_relay`), `crates/server/tests/relay.rs`
- Create/Test: `crates/server/tests/relay_tls.rs`; unit tests in `online.rs`

**Interfaces:**
- Produces:
  - `plan` order: retractions first (sorted by id), then new or changed lists, then refreshes; at most
    `cap` in all; what is cut waits for the next tick.
  - `#[doc(hidden)] pub fn tls::trust_also(der: Vec<u8>)`: adds a root to the relay's and the forward's
    TLS settings; must be called before either is first built (a later call panics, saying so).
  - `Hooks { pub panic_in_relay: Arc<AtomicBool>, .. }`: the relay panics (once, the flag taken) at its
    next frame from the client.

- [ ] **Step 1: Failing tests.**
  - Unit (`online.rs`) `a_plan_sends_retractions_before_changes`: 300 documents published and no longer
    open, 300 new rooms, cap 256 → tick 1: 256 retractions and no put; tick 2: 44 retractions then 212 puts.
  - Unit `a_retraction_cut_by_the_cap_is_sent_next_tick`: 257 to retract, cap 256 → tick 1 sends 256, tick 2
    the last one (by id), and nothing on tick 3.
  - `tests/relay_tls.rs` (PostgreSQL only; its own binary): `rcgen` makes a CA and a certificate for
    `localhost` and `127.0.0.1`; `tls::trust_also(ca)` first; a `tokio-rustls` acceptor (ring provider)
    in the test terminates TLS and copies to `a`'s `base`; `a.set_node_address("https://localhost:<port>")`.
    - `a_relay_and_a_forward_over_https_reach_a_trusted_holder`: bob on `b` is relayed (welcome, 5 changes
      accepted and seen by ada on `a`); a restore on `b` → 200.
    - `a_holder_with_an_untrusted_certificate_closes_the_client_4410`: a second acceptor with a certificate
      from another CA → bob closed 4410 within `RELAY_CONNECT_WAIT` + 1 s; restore on `b` → 503 `busy`.
  - `tests/relay.rs` `a_relay_that_panics_closes_its_client_and_lets_go` (PostgreSQL only): bob relayed
    through `b`; `b.state.room_hooks.panic_in_relay` set; bob sends a presence frame → bob closed 1011 `try
    again`; within 2 s `b`'s `hub.gauges().connections` and `hub.sockets()` are back to 0; within 3 s
    `a`'s room no longer lists bob; bob connects again through `b` and is relayed.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 online::` and `PY tools/test_postgres_rust.py
  --test relay_tls --test relay`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `PY tools/test_postgres_rust.py --test online_nodes --test forwarding`, the
  whole check. Expected: PASS.
- [ ] **Step 5: Commit** `online, relay: retractions first; https and panic tests for the relay`.

### Task 5: Loadgen on several nodes

**Files:**
- Modify: `crates/loadgen/src/main.rs`, `crates/loadgen/src/dialect.rs`, `crates/loadgen/src/scenarios.rs`,
  `crates/loadgen/src/report.rs`, `crates/loadgen/src/v1.rs`, `crates/loadgen/src/v2.rs` (where they build
  a connection URL), `bench/run_rust.py`

**Interfaces:**
- Produces:
  - `--url a,b,..`: `pub fn parse_urls(raw: &str) -> anyhow::Result<Vec<String>>` (`main.rs`; each
    `http(s)://`, no trailing slash, at least one, no empty entry).
  - `Target { pub nodes: Vec<String>, .. }` (`base_url` stays the first); connection *i* of a run uses
    `nodes[i % nodes.len()]`; the report gains `"nodes": [..]`.
  - `bench/run_rust.py run --nodes N` (default 1; above 1 needs `--database postgres`): starts N servers on
    one database and one storage folder, ports `PORT + k`, with `OSWX_COLLAB_CLUSTER_SECRET` (32 random
    hex characters), `OSWX_COLLAB_NODE_ADDRESS=http://127.0.0.1:<port>`,
    `OSWX_COLLAB_TRUSTED_PROXIES=127.0.0.1/32`; passes the N URLs to loadgen; `runs.json` records each
    node's memory and CPU and their sum; every node's log is scanned for warnings. The binaries are looked
    for under `$CARGO_TARGET_DIR/release` when it is set (the shared target of Global Constraints), else
    `target/release`; `--only <scenario,..>` runs the named scenarios alone.

- [ ] **Step 1: Failing tests** (`main.rs`) `urls_are_split_and_checked`: `"http://a:1,http://b:2"` → two;
  `""`, `"http://a:1,"`, `"ftp://a"`, `"http://a:1/"` → `Err`. (`dialect.rs`) `connections_are_spread_over_the_nodes`:
  a stub dialect records the URLs `connect_all` used for 5 connections over 2 nodes → `[a, b, a, b, a]`.
- [ ] **Step 2: Run** `cargo test -p oswx-loadgen -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement**; `bench/run_rust.py --help` shows `--nodes`.
- [ ] **Step 4: Run** Step 2; a smoke run: `cargo build --release -j 2 -p oswx-loadgen -p oswx-serverd`,
  then `PY bench/run_rust.py run --database postgres --nodes 2 --runs 1 --only onedoc-10 --out <scratch>`
  → a report with two `nodes` and no failed run; the
  whole check. Expected: PASS.
- [ ] **Step 5: Commit** `loadgen: spread connections over several nodes; bench --nodes`.

---

### Wave 2 (parallel): Tasks 6-8

### Task 6: The node task: supervised, on time, out of place, SQLite guard, periodic recheck

**Files:**
- Modify: `crates/server/src/cluster.rs`, `crates/server/tests/cluster.rs`,
  `crates/server/tests/access_recheck.rs`

**Interfaces:**
- Consumes: Task 1's `Hub::recheck_access`, `Hub::set_out_of_place`; Task 2's `everywhere::listener`.
- Produces (`cluster.rs`):
  - `pub(crate) fn supervise<F, Fut>(name: &'static str, make: F) -> tokio::task::JoinHandle<()>` where `F:
    Fn() -> Fut + Send + 'static`, `Fut: Future<Output = ()> + Send + 'static`: runs `make()` in a task,
    and when it panics or ends logs at error (`the node's {name} task panicked|ended; it starts again`) and
    starts it again after `RESTART_AFTER`; aborting the handle aborts the child (held in an abort-on-drop
    guard). `start_node` supervises three parts: `"heartbeat"`, `"bus listener"` (a fresh
    `everywhere::listener(&state)` each time), `"access recheck"` (every `settings.access_recheck` seconds
    of real time, `hub.recheck_access(store, state.clock.now())`).
  - The fence lands on time: while a call runs and while the loop waits between beats, the deadline
    `last_ok + self_fence_after` (cluster clock) is checked every `FENCE_CHECK` (replacing the per-beat
    tick of `watched` and the plain `sleep` between beats).
  - Every fence (`fence_for_outage`, the lapsed-row path) calls `hub.set_out_of_place(true)`; a successful
    heartbeat or registration calls `set_out_of_place(false)`.
  - On a one-server database, the lapsed-row path runs `others(.., one_server_only = true)` before it
    registers again: `Busy(other)` → no registration, out of place, one error line naming the other node
    (`another server (node <id> at <address>) uses this database; this server serves nothing until it
    stops`), tried again every beat.
  - `#[doc(hidden)] pub fn Cluster::panic_next_beat(&self)`: the heartbeat part panics at its next beat.

- [ ] **Step 1: Failing tests.**
  - Unit (`cluster.rs`) `a_supervised_part_that_panics_or_ends_starts_again`: a closure that panics on its
    1st run, returns on its 2nd and loops on its 3rd → 3 runs within 2.5 s (paused time allowed); aborting
    the handle stops the 3rd.
  - `tests/cluster.rs`:
    - `a_heartbeat_that_panics_is_started_again` (SQLite): `panic_next_beat()` → within 3 s the row's
      `seen_at` moves again, rooms stay open, an error line names `heartbeat`.
    - `the_fence_lands_on_time` (PostgreSQL only; `heartbeat_every` 1 s, `dead_after` 5):
      `fail_heartbeats(true)` → ada's close 4410 comes between 3.0 and 3.3 s after the last successful
      beat's `seen_at` (cluster clock), not up to a beat later.
    - `the_fence_lands_before_another_node_may_take` (Review Focus 5; PostgreSQL only): node `b`'s cluster
      clock 0.9 s ahead of `a`'s; `a`'s heartbeats hang; a client loops connecting to `b` every 50 ms →
      the time `a` closed its room is before the time `b` acquired the lease (both on `a`'s clock).
    - `a_fenced_node_opens_nothing_until_it_beats_again` (PostgreSQL only): after the fence, a connection
      to `a` for another document gets 4410 `moved` and no lease row is written; `fail_heartbeats(false)`
      → within 2 s it opens.
    - `a_lapsed_sqlite_node_does_not_come_back_while_another_holds_the_database` (SQLite): `seen_at` of the
      node's row set 100 s back (SQL); a `FakeNode` registered live and beating → for 3 s the node's row
      is not refreshed and a connection gets 4410; the fake node stops and is marked `stopped` → within
      3 s the node registers again and a connection is welcomed.
  - `tests/access_recheck.rs` `access_is_rechecked_every_access_recheck_seconds` (SQLite and PostgreSQL;
    `access_recheck` 1): a session deleted in SQL → ada closed 4401 within 2.5 s, with no bus message
    and no call by the test.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 cluster::`, `cargo test -p oswx-server --test
  cluster --test access_recheck -j 2`, and the same two files on PostgreSQL. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2 and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `cluster: a supervised node task, fences on time, no rooms out of place, the
  periodic access recheck`.

### Task 7: Recovering from bus lag; bounded publishing

**Files:**
- Modify: `crates/server/src/everywhere.rs`, `crates/server/src/sessions.rs` (`forget_all`),
  `crates/server/src/online.rs` (`OnlineBoard::clear`)
- Create/Test: `crates/server/tests/bus_lag.rs`

**Interfaces:**
- Consumes: Task 2's `Subscription`, `LocalBus::with_capacity`, `LocalBus::report_gap`; Task 1's
  `Hub::recheck_access`.
- Produces:
  - `pub fn Sessions::forget_all(&self)`; `pub fn OnlineBoard::clear(&self)`.
  - `everywhere::listener`: two loops joined. The must loop applies in order; `DropUser` runs in a spawned
    task under a `Semaphore` of `DROP_USER_AT_ONCE` (the loop waits for a permit, not for the work). On
    `Lagged(n)` or a change of `gaps`: `recover(state)` (Planner's call 2), spawned, at most one running;
    warn once per recovery with `n`. The soft loop applies `Online`; on `Lagged` or a gap it clears the
    board.
  - `pub(crate) async fn recover(state: &AppState)`: `sessions.forget_all()`, `hub.recheck_access(store,
    clock.now())`, then each open room whose document reads as deleted gets `hub.close_document(doc,
    "the document was deleted")`.
  - `Everywhere::publish` awaits `bus.publish` at most `PUBLISH_WAIT`, then warns and goes on.

- [ ] **Step 1: Failing tests** (`tests/bus_lag.rs`; SQLite unless said; servers built with
  `start_custom` and a `LocalBus::with_capacity(4, 4)`):
  - `a_flood_of_online_lists_never_delays_a_revocation`: 10,000 `Online` from `"other"` then a
    `DropAccount` for ada → ada closed within 1 s.
  - `a_lagged_must_channel_rechecks_every_connection`: ada's session deleted in SQL; 100 must messages
    for other users published without yielding (the receiver lags) → ada closed 4401 within 2 s
    (`access_recheck` 3600).
  - `a_reported_gap_forgets_cached_sessions_and_clears_the_board`: a cached session (one REST call made)
    deleted in SQL; a board entry put; `report_gap()` → the next REST call with that token is 401; the
    board is empty.
  - `a_slow_drop_user_holds_up_nothing_behind_it`: `FlakyStore` project reads delayed 2 s; `DropUser` then
    `DropAccount` for bob → bob closed within 0.5 s.
  - `a_bus_that_hangs_does_not_hold_up_the_caller`: a test `Bus` whose `publish` never returns →
    `everywhere().drop_account_with(..)` returns within 2.5 s and ada (here) is closed.
  - `a_lost_listener_connection_recovers_as_from_a_lag` (Review Focus 2; PostgreSQL only): `start_cluster`;
    ada on `b`; her session deleted in SQL; `pg_terminate_backend` of `b`'s `LISTEN` connection (found in
    `pg_stat_activity` by `query LIKE 'LISTEN%'` and the test channel) → ada closed 4401 within 3 s; a
    `DropAccount` for bob published on `a` afterwards closes bob on `b` within 2 s.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test bus_lag -j 2` and on PostgreSQL. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `PY tools/test_postgres_rust.py --test online_nodes --test two_nodes --test
  pgbus`, the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `bus: must-arrive messages first, recovery from lag and gaps, bounded publishing`.

### Task 8: Journal back-off per document

**Files:**
- Modify: `crates/server/src/hub.rs` (the back-off table and its wait in `open`),
  `crates/server/src/room/mod.rs` (a `backoff_cleared: bool` on the room), `crates/server/src/room/change.rs`
  (`on_journal`, `made_durable`), `crates/server/src/room/lifecycle.rs` (if `lose` needs the cause)
- Create/Test: `crates/server/tests/journal_backoff.rs`; unit tests in `hub.rs`

**Interfaces:**
- Produces (`hub.rs`):
  - `pub fn Hub::note_unknown(&self, doc: &str)`: the document's delay becomes `BACKOFF_FIRST`, or twice
    the last, at most `BACKOFF_MAX`; it may open again `delay` after now. An entry not renewed for
    `BACKOFF_FORGET` is forgotten; past `BACKOFF_DOCS` entries the oldest goes.
  - `pub fn Hub::note_durable(&self, doc: &str)`: forgets the entry.
  - `pub fn Hub::backoff_of(&self, doc: &str) -> Option<Duration>` (the current delay; for tests).
  - `open` (under the document's gate, before `load_and_insert`) sleeps until the document may open.
- Room: `on_journal`'s `Unknown` arm calls `hub.note_unknown(doc)` before `lose`; the first `made_durable`
  of a room calls `hub.note_durable(doc)` once (the room's flag).

- [ ] **Step 1: Failing tests.**
  - Unit (`hub.rs`, paused time) `the_backoff_doubles_to_its_cap_and_is_forgotten`: 8 `note_unknown` →
    delays 100, 200, 400, 800, 1600, 3200, 5000, 5000 ms; `note_durable` → `None`; one `note_unknown` then
    61 s → `None`; `BACKOFF_DOCS + 1` documents → the first is gone.
  - `tests/journal_backoff.rs` (SQLite and PostgreSQL), with `FlakyStore::give_up_on_commits_after(100 ms)`
    and `hang_commit(true)` so every batch is `Unknown`:
    - `a_document_whose_journal_keeps_failing_reopens_ever_more_slowly`: ada sends a change, is closed 4410,
      reconnects at once, 5 times → the gaps between her close and the next welcome are at least 100, 200,
      400, 800, 1600 ms (−20 ms); no gap over 5.5 s.
    - `a_working_journal_clears_the_backoff`: after 3 losses, `hang_commit(false)` → the next change is
      accepted and `backoff_of(doc)` is `None`; the next reconnect waits nothing (< 100 ms).
    - `another_document_is_not_held_up`: while one document backs off, another opens at once.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 hub::` and `cargo test -p oswx-server --test
  journal_backoff -j 2`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test journal --test pipeline -j 2`, the whole check
  and the convergence pair. Expected: PASS.
- [ ] **Step 5: Commit** `hub: back off a document whose journal answers Unknown`.

---

### Wave 3 (parallel): Tasks 9-10

### Task 9: Drain (D7)

**Files:**
- Modify: `crates/server/src/config.rs` (`drain_grace`), `crates/server/src/serve.rs` (the drain phase),
  `crates/server/src/state.rs` (`begin_drain`; the stop order), `crates/server/src/hub.rs` (draining;
  shutdown's close code), `crates/server/src/cluster.rs` (draining flag and row state),
  `crates/server/src/online.rs` (the retraction signal), `crates/server/src/ws.rs` and
  `crates/server/src/routes/history.rs` (`OpenError::Draining`), `crates/server/src/routes/meta.rs`
  (ready), `crates/serverd/src/lib.rs` (`--help`)
- Create/Test: `crates/server/tests/drain.rs`; unit tests in `config.rs`

**Interfaces:**
- Consumes: Task 2's `Bus::flush`, `TestServer::stop`; Task 1's `Hub::is_out_of_place` (set by Task 6;
  ready reads it).
- Produces:
  - `Settings { pub drain_grace: f64, .. }` from `OSWX_COLLAB_DRAIN_GRACE` (Global Constraints), in
    `Debug` and `--help`.
  - `Cluster::is_draining(&self) -> bool`, `pub(crate) fn Cluster::set_draining(&self)`; the node's row is
    written `draining` from then on (heartbeat and re-registration alike).
  - `OpenError::Draining`: `Hub::begin_drain(&self)`, `Hub::is_draining(&self) -> bool`; while draining,
    `open` of a document whose room is not loaded answers `Draining` before any store call (a loaded room
    is still answered). `ws.rs`: `Draining` → `moved` 4410 `"this server is stopping; reconnect"`, never
    relayed; `history.rs`: 503 `busy`.
  - `Hub::shutdown` closes with `MOVED` and `"this server is stopping; reconnect"` (snapshot, lease
    released) when draining, with `GOING_AWAY` as now otherwise.
  - `pub async fn AppState::begin_drain(&self) -> bool`: with no cluster secret answers `false` and does
    nothing (Planner's call 7); otherwise sets the flags, writes the row `draining` (bounded 2 s, warn on
    failure) and answers `true`.
  - `serve`: the first stop → `begin_drain()`; when `true`, it keeps accepting for `drain_grace` seconds,
    then stops as now; `shutdown_timeout` counts from the end of the grace.
  - `AppState::shutdown_with` order: `hub.shutdown()` → `online_board.wait_retracted(RETRACT_WAIT)` →
    `cluster.bus().flush(BUS_FLUSH_WAIT)` → node task aborted → journal closed → row `stopped` (as now).
  - `online.rs`: `pub async fn OnlineBoard::wait_retracted(&self, wait: Duration) -> bool` (true at once
    when the publisher never ran); the publisher signals it after its last retraction.
  - `/api/ready`: 503 with `this server is stopping` when draining, `this server lost its place` when out
    of place; neither answer is cached.

- [ ] **Step 1: Failing tests.**
  - Unit (`config.rs`) `drain_grace_is_0_to_300_seconds`: default 5; `"0"`, `"300"` taken; `"301"`, `"-1"`,
    `"x"` refused naming `DRAIN_GRACE`. (`serverd`) `the_help_lists_every_setting_the_server_reads` passes
    with it.
  - `tests/drain.rs` (PostgreSQL only unless said; `start_cluster` with `drain_grace` 1 and `node_dead_after`
    5):
    - `a_draining_node_hands_its_documents_over`: ada on `a` with 10 acknowledged changes; `let stop =
      spawn(a.stop())` → within 0.5 s `a`'s `/api/ready` is 503 and its row `draining`; ada's next change is
      still accepted; ada is closed 4410 `this server is stopping; reconnect` between 1 and 3 s after the
      stop; she connects to `b` → welcomed within 1 s of her close at the last acknowledged seq with all 11
      changes (no wait for `dead_after`); `a`'s row is `stopped`; `b`'s board has no list from `a` within 1 s
      of `stop` ending; `stop` ends inside `drain_grace + shutdown_timeout`.
    - `a_draining_node_opens_no_new_room` (Review Focus 4): during the grace, a client of `a` for document
      E (held by nobody) gets 4410 `moved` at once, and E's lease row is absent or not `a`'s; the same client
      on `b` is welcomed by `b`'s own room; a client of `a` for D (held by `a`) is welcomed.
    - `a_document_still_held_by_a_draining_node_is_relayed_to_it`: during the grace, bob on `b` for D is
      relayed to `a` (welcome; a change accepted).
    - `a_change_in_flight_at_the_drain_lands_once` (Review Focus 3): `a` from `start_flaky` (clustered,
      `drain_grace` 0) with `commit_delay(500 ms)`, `b` its `second_node`; ada sends change X and at once
      `a.stop()` → ada either gets `accepted` for X before her close, or not; after reconnecting to `b`
      she resends X with its id → answered `accepted`; the document holds X exactly once and its seqs are
      contiguous.
    - `one_server_stops_as_before` (SQLite, and PostgreSQL without a secret; `drain_grace` 5): `stop()` →
      ada closed 1001 within 1 s, `stop` ends within 2 s, `/api/ready` never answered 503 for draining.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 config::`, `cargo test -p oswx-server --test
  drain -j 2` and on PostgreSQL. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test serving --test meta --test lifecycle_rooms
  -j 2`, `cargo test -p oswx-serverd -j 2`, the whole check and the convergence pair. Expected: PASS.
- [ ] **Step 5: Commit** `serve: drain a node on stop (ready 503, grace, rooms moved, lists retracted)`.

### Task 10: Crash takeover (D8)

**Files:**
- Create/Test: `crates/server/tests/takeover.rs`
- (A server change the tests show is needed is reported to the reviewer and made here only with their
  go, in the file that owns it.)

**Interfaces:**
- Consumes: Task 2's `start_cluster` over `PgBus`, `TestServer::crash`; 3b's `TcpCut`,
  `TestServer::set_node_address`; `Live`.

- [ ] **Step 1: Write the tests** (PostgreSQL only; `start_cluster` with `node_dead_after` 5, cluster
  `heartbeat_every` 1 s; ada reaches `a` through a `TcpCut` whose `base` is also `a`'s node address):
  - `a_crashed_holders_documents_are_taken_over_without_losing_an_acknowledged_change`: ada makes 20
    acknowledged changes on `a`, then sends 3 without awaiting their answers; at `t0` `cut()` and
    `a.crash()` together; ada's read errors (no close frame); she tries `b` every 250 ms → welcomed at `t1`
    with `t1 - t0 <= 7 s` (`dead_after + 2`); she resends the 3 with their original ids → each `accepted`
    once; the document holds all 23 changes, each once, seqs contiguous; the lease row is `b`'s with an
    epoch above `a`'s last.
  - `a_client_relayed_to_a_crashed_holder_moves_to_the_survivor`: bob on `b` relayed to `a` (through the
    cut) → after the crash bob is closed 4410 within 2 s; reconnecting to `b` he is welcomed within 7 s of
    the crash, with every change acknowledged to anyone.
  - `a_crashed_nodes_lists_and_connections_are_gone_from_the_survivor`: after the crash, `b`'s document
    list shows nobody online from `a` within `dead_after + 1` s; `b`'s `hub.gauges().connections` holds
    only its own clients.
- [ ] **Step 2: Run** `PY tools/test_postgres_rust.py --test takeover` five times. Expected: PASS every time
  (D8 is "nothing new"); a failure is a finding for the reviewer, with its log.
- [ ] **Step 3: Run** the whole check. Expected: PASS.
- [ ] **Step 4: Commit** `tests: a crashed node's documents are taken over without loss`.

---

### Wave 4 (parallel): Tasks 11-13

### Task 11: Cluster deployment

**Files:**
- Create: `deploy/docker-compose.rust-cluster.yml`, `deploy/Caddyfile.cluster`
- Modify: `tools/check_deploy_rust.py`

**Interfaces:**
- Produces:
  - Compose: `db` (PostgreSQL 16, as `docker-compose.rust-postgres.yml`), `garage` (as
    `docker-compose.s3.yml`), `node1` and `node2` (image from `Dockerfile.rust`, the same environment but
    `OSWX_COLLAB_NODE_ADDRESS=http://node<k>:8787`; `OSWX_COLLAB_CLUSTER_SECRET: ${OSWX_COLLAB_CLUSTER_SECRET:?}`;
    the same `OSWX_COLLAB_NODE_DEAD_AFTER`; `OSWX_COLLAB_TRUSTED_PROXIES=172.30.87.0/24`;
    `stop_grace_period: 20s`), `proxy` (`caddy:2-alpine`, port `${HOST_PORT:-8787}`); one network `cluster`,
    subnet `172.30.87.0/24`.
  - Caddyfile: `reverse_proxy node1:8787 node2:8787 { lb_policy round_robin; health_uri /api/ready;
    health_interval 1s; health_timeout 2s; fail_duration 10s }`.
  - `check_deploy_rust.py`: static checks of the cluster file (every `OSWX_COLLAB_*` it sets is a setting;
    both nodes alike but for `NODE_ADDRESS`; the secret required; `stop_grace_period` at least `DRAIN_GRACE
    + SHUTDOWN_TIMEOUT + 2` s; the proxy health-checks `/api/ready`); with `--docker`: up, healthy through
    the proxy, a document edited over a WebSocket through the proxy, `docker compose stop` of the node that
    holds it → the client closed 4410 and welcomed again through the proxy at the same seq; `docker compose
    kill` of the other → welcomed again within 15 s; `down -v`.

- [ ] **Step 1: Failing check**: `PY tools/check_deploy_rust.py` names the missing cluster file.
- [ ] **Step 2: Write** the files and the checks.
- [ ] **Step 3: Run** `PY tools/check_deploy_rust.py` (here) and, on the Docker host `duke@dukerpi` (Compose
  project `-p oswxcluster`, `HOST_PORT=18787`; port 8787 and the host's own services are left alone; remove
  containers, volumes and images afterwards), `python3 tools/check_deploy_rust.py --docker`. Expected: PASS
  both.
- [ ] **Step 4: Commit** `deploy: a two-node cluster behind Caddy, checked`.

### Task 12: Two-node load run, recorded

**Files:**
- Create: `bench/results/rust-3c-postgres-1node/`, `bench/results/rust-3c-postgres-2nodes/`
- Modify: `bench/results/README.md` (a new top-level section "Two nodes (3c)")

**Interfaces:**
- Consumes: Task 5's `--nodes` and `--url` list; the whole branch built in release.

- [ ] **Step 1: Build** `cargo build --release -j 2 -p oswx-loadgen -p oswx-serverd` (into the shared
  `CARGO_TARGET_DIR`, where `bench/run_rust.py` looks since Task 5).
- [ ] **Step 2: Run** on this Windows machine, the PostgreSQL the script starts (pixeltable-pgserver), the
  machine otherwise idle: `PY bench/run_rust.py run --database postgres --nodes 1 --out
  bench/results/rust-3c-postgres-1node` and the same with `--nodes 2 --out
  bench/results/rust-3c-postgres-2nodes` (the comparison scenarios, 3 runs each). Expected: no failed run;
  no error line in any node's log.
- [ ] **Step 3: Write** the README section: what was measured (date, machine, commit, settings, both nodes
  on one machine sharing its 8 cores and one PostgreSQL), the median-run tables of both folders side by
  side from `run_rust.py table`/`compare`, what the second node costs (half the connections relayed in
  `one-doc`, `many-docs` spread over two holders), and the caveats (one machine; no network between the
  nodes; not a measure of scaling out).
- [ ] **Step 4: Commit** `bench: one and two nodes on PostgreSQL, recorded`.

### Task 13: Docs

**Files:**
- Modify: `docs/protocol.md`, `docs/self-hosting.md`, `CHANGELOG.md`, `AGENTS.md`

- [ ] **Step 1: Write.**
  - `docs/protocol.md`: 4410 / `moved` rows: also "the server is stopping (drain)" and "the server lost its
    place" (`LostPlace` is no longer 1011); a client reconnects at once and resends what was not
    acknowledged, as for any 4410.
  - `docs/self-hosting.md` "Several servers": ready; `PgBus` (`LISTEN`/`NOTIFY` on `oswx_bus`; one cluster
    per database; a message over 7,000 bytes is not sent); `OSWX_COLLAB_DRAIN_GRACE` in the settings table
    and "Stopping" (the load balancer must health-check `/api/ready`; `stop_grace_period` at least grace +
    `shutdown_timeout` + 2 s; one server does not drain); crash takeover in `dead_after + 2` s; the access
    recheck every `OSWX_COLLAB_ACCESS_RECHECK` s on every server; per-node connection limits (D9); the
    cluster compose file and its proxy; the journal back-off; the SQLite out-of-place rule. "Limits to know
    about": several machines are no longer "a later version".
  - `CHANGELOG.md` `## Unreleased`: `### Added` PgBus, drain, `DRAIN_GRACE`, the cluster compose file, the
    access recheck (now real), the back-off; `### Changed` 4410 for a lost place (was 1011), several
    servers ready.
  - `AGENTS.md`: layout lines for `pgbus.rs` (the bus between machines), `everywhere.rs` (`Everywhere` and
    the bus listener; `cluster.rs` keeps nodes, heartbeat, fencing, supervision and the start guard);
    rule 9 rewritten: one node holds a document; several processes on one PostgreSQL database are
    supported with a cluster secret, never on SQLite; another process may not see or change a node's
    memory except through the bus (at most once, backstopped by the recheck) and the database; one hop.
    "Before you finish": two-node tests need `tools/test_postgres_rust.py`.
- [ ] **Step 2: Run** the whole check (both protocol-doc tests included). Expected: PASS.
- [ ] **Step 3: Commit** `docs: several machines are ready`.

---

## Before you finish (the whole branch)

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo test --workspace -j 2
PY tools/test_postgres_rust.py
cargo test -p oswx-core --test convergence -j 2
cargo test -p oswx-server --test convergence -j 2
PY tools/test_postgres_rust.py --test convergence
cargo test -p oswx-server --test performance -j 2 -- --ignored   # the listener and the recheck must not cost the rooms
PY tools/check_deploy_rust.py                                     # and --docker on the Pi (Task 11)
```

All pass. The PR says several machines are ready, links the bench section, and names the owner questions
below if still open.

## Owner questions (defaults used)

1. Should one server on its own also drain on stop (grace, then 4410)? Default: no (Planner's call 7).
2. Is a two-node run on one machine enough for `bench/results`, or should a second machine (the Pi) host one
   node? Default: one machine, its caveats written down (Task 12).
