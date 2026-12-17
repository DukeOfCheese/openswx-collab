# Project 3b (forwarding): relay to the holder, forwarded REST, online lists across nodes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave (and run the whole Global Constraints check on the merge) before the next wave starts.

**Goal:** A client may reach any node: a document WebSocket that lands on a node that does not hold the
document is relayed to the holder, the REST call that needs the room (restore) is forwarded to it, and the
document list shows who is online whichever node holds the room.

**Architecture:** `relay.rs` opens `ws(s)://<holder>/api/documents/<id>/ws` with the cluster headers, sends
the client's `hello` bytes as received and copies frames both ways (holder → client through the
connection's own `Outbox`, so its bounds and slow-reader rules apply; client → holder with back-pressure).
`forward.rs` sends one REST request to the holder and passes its answer back. A request that proves the
cluster secret is never forwarded again (one hop). `online.rs` publishes each open room's online list on the
Bus when it changes (at most once a second) and keeps the other nodes' lists for documents held elsewhere,
from live nodes only.

**Tech Stack:** Rust 2024, axum WebSockets, tokio-tungstenite (client side, now a normal dependency), reqwest,
tokio.

**Spec:** `docs/superpowers/specs/2026-12-15-several-machines-design.md`, D6 ("Forwarding to the holder"),
the D6 lines of "Tests". Builds on the 3a plan (`2026-12-15-several-machines-3a.md`), **Task 6 included**
(`bus.rs`, `Cluster`, `AppState::everywhere()`, `LocalBus`, `Hub::notify_frame`), and on the limits plan's
Task 1 (`client_addr.rs`: `CLUSTER_HEADER`, `CLIENT_ADDRESS_HEADER`, `cluster_vouched`, `Vouched`,
`ClientAddr`) and Task 4 (`TestServer::second_node`).

**Where:** openswx-collab, a worktree on a new branch `cluster/3b-forwarding` from `cluster/3a` once 3a's
Task 6 is committed, with the limits PR merged (or, if it has not merged yet, its branch merged in first).
One PR, after the limits PR.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 4: the cluster headers are client input on any request that does not prove
  the secret; every forwarding path has a hostile test. Rule 7: the hello (it holds the token) is relayed as
  bytes and never logged or decoded twice for logging; the secret is never logged; a forwarded request
  carries the client's `Authorization` and nothing else of its headers.
- Values (exact):
  - `relay.rs`: `RELAY_CONNECT_WAIT = Duration::from_secs(5)` (connect and upgrade to the holder);
    `RELAY_CLOSED_CHECK = Duration::from_secs(1)` (how often the relay looks whether the client's `Outbox`
    was closed by this node, e.g. a revoked session); the upstream socket's `max_write_buffer_size` is
    `2 * frame_limit(settings)`; its read limits are none (the holder is trusted; its welcome carries the
    whole document).
  - `forward.rs`: `FORWARD_BODY_MAX: usize = 1_048_576` (the holder's answer); the request's time limit is
    `settings.request_timeout`; no redirects followed, no proxy from the environment; request headers sent:
    `authorization` and `content-type` from the client, `x-oswx-cluster: <secret>`,
    `x-oswx-client-address: <ClientAddr>`; answer headers passed back: `content-type`, `retry-after`.
  - `online.rs`: `ONLINE_EVERY = Duration::from_secs(1)`; `ONLINE_NAME_MAX: usize = 64` (characters of a
    name on the Bus: 8 people stay well under 3c's 7,000-byte `NOTIFY`); `MAX_REMOTE_ONLINE: usize = 100_000`
    (documents kept from other nodes; past it new ones are ignored).
  - Close for a holder that cannot be reached or that drops without a close frame: 4410 (`close::MOVED`)
    with `"the document is open on another server; reconnect"`. A close frame from the holder is passed on
    with its code and reason unchanged; one from the client likewise to the holder.
  - URL to the holder: the node row's `address` with `http` → `ws`, `https` → `wss`, then
    `/api/documents/<id>/ws`, the id percent-encoded as a path segment; REST likewise with its own path.
- **One hop** (spec ruling): a request with `Vouched(true)` is never relayed or forwarded: WebSocket 4410
  `moved`, REST 503 `busy` (the 3a answers). A wrong secret is a client's own header: the request is relayed
  as any client's, and the address it names is not believed (limits plan Task 1).
- Publishing online lists only when `settings.cluster_secret` is set (one server publishes nothing).
- Every task ends with `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings`,
  `cargo test --workspace -j 2` and `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python
  tools/test_postgres_rust.py`; Task 3 (touches `ws.rs`'s join path) also `cargo test -p oswx-server --test
  convergence -j 2`. `CHANGELOG.md`, `docs/*.md`, `AGENTS.md` change only in Task 5.
- Commit messages: no Claude attribution of any kind. No push, PR or release in this plan.

## Rulings (decisions the spec leaves open)

1. **`GET /api/documents/{id}/content` is not forwarded.** The spec lists "the format-upgrade check
   (`routes/documents.rs`, `hub.loaded`)"; that call is `get_content` using an open room's durable head to
   skip a load. The journal writes `documents.head_seq` and the records in the transaction that makes a change
   durable, before the room's durable head moves, so a node without the room reads the same head from the
   store (`load_head_doc`) as it does today when no room is open. Task 2 pins that with a two-node test.
   (The format upgrade itself is a WebSocket change: relayed.)
2. **The relay node keeps its own registration** for the relayed connection: per-account connection limits,
   `server_full`, and the hub's drops (`everywhere()` reaches every node) close it there too. Access is
   checked on the relay node before relaying (a stranger never reaches the holder) and again by the holder.
3. **Holder → client frames: back-pressure, not a second set of bounds** (preflight F7, after spec D6 "the
   holder's slow-reader rules apply to the relay as to any client"). The welcome is `release`d; each later
   frame waits for `Outbox::room_for` (the client's queue under half its limits) and is then `push`ed. The
   relay stops reading the holder while the client is behind, so the holder's own rules (soft frames dropped,
   a close `TOO_SLOW` that passes through) apply, and the relay node never closes a client `TOO_SLOW` itself.
   A client that takes nothing at all is closed there by `write_timeout`, as a direct one is.
4. **Per-address connection limit on the holder:** relayed connections arrive from the relaying node's
   address. `docs/self-hosting.md` says to list the nodes' private network in `OSWX_COLLAB_TRUSTED_PROXIES`
   (its connections are then not limited per address; the relay sends no `X-Forwarded-For`). No code.
5. **Online lists from a node** are dropped as soon as that node is not alive (`live_nodes` read by the
   publisher task every `ONLINE_EVERY`), and when it publishes an empty list for a document (room closed).

## Review Focus

1. **A holder that dies mid-relay** (no close frame, the TCP connection reset): the client is closed 4410
   within 2 s and the relay node holds no task or registration for it. Test
   `a_relay_whose_holder_vanishes_closes_4410` (Task 3).
2. **A holder address that accepts and never answers** (a black hole): the client is closed 4410 within
   `RELAY_CONNECT_WAIT` + 1 s, not after `HELLO_TIMEOUT` or never. Test `a_silent_holder_is_given_up_on`
   (Task 3).
3. **A session revoked on another node while relayed**: closed on both nodes. Test
   `a_relayed_client_is_closed_when_its_session_ends` (Task 3).
4. **A holder's error answer to a forwarded restore** (409 `locked` with its conflicts, 422, 404): passed back
   unchanged, not turned into 500. Test `a_forwarded_restore_passes_the_holders_refusal_back` (Task 2).
5. **A node that died with documents open**: its online lists disappear from the other nodes' document lists
   within `dead_after` + 1 s. Test `online_lists_of_a_dead_node_disappear` (Task 4).

---

## Waves

| wave | tasks (parallel) | files |
|---|---|---|
| 1 | Task 1 scaffold and two-node test servers | create `src/{relay.rs,forward.rs,online.rs}` (module docs only), `tests/two_nodes.rs`; modify `src/lib.rs`, `crates/server/Cargo.toml`, `tests/common/mod.rs` |
| 2 | Task 2 forwarded REST | modify `src/forward.rs`, `src/routes/history.rs`; create `tests/forwarding.rs` |
| 2 | Task 3 WebSocket relay | modify `src/relay.rs`, `src/ws.rs`; create `tests/relay.rs` |
| 2 | Task 4 online lists across nodes | modify `src/online.rs`, `src/bus.rs`, `src/cluster.rs`, `src/hub.rs`, `src/state.rs`, `src/routes/documents.rs`; create `tests/online_nodes.rs` |
| 3 | Task 5 docs and changelog | modify `docs/protocol.md`, `docs/self-hosting.md`, `CHANGELOG.md`, `AGENTS.md` |

(Paths under `src/` and `tests/` are in `crates/server/`. `Cargo.lock` changes, if at all, only in Task 1.)

---

### Wave 1: Task 1

### Task 1: Scaffold, and two nodes in one test

**Files:**
- Create: `crates/server/src/relay.rs`, `crates/server/src/forward.rs`, `crates/server/src/online.rs` (each a
  module doc stating what Tasks 2-4 put there, and nothing else), `crates/server/tests/two_nodes.rs`
- Modify: `crates/server/src/lib.rs` (`pub mod forward; pub mod online; pub mod relay;`),
  `crates/server/Cargo.toml` (`tokio-tungstenite.workspace = true` under `[dependencies]`; it stays usable by
  the tests), `crates/server/tests/common/mod.rs`

**Interfaces:**
- Consumes: limits plan's `TestServer::second_node`; 3a Task 6's `Cluster::renewed`.
- Produces (`tests/common/mod.rs`):
  - `pub const TEST_CLUSTER_SECRET: &str = "0123456789abcdef0123456789abcdef";` (32 characters)
  - `pub const OWN_PORT: &str = "http://127.0.0.1:0";`: a `node_address` with this value is replaced, in
    `TestServer::serve` after the listener is bound and before the app starts, by the server's own `base`.
  - `pub fn clustered(s: &mut Settings)`: sets `cluster_secret = TEST_CLUSTER_SECRET` and `node_address =
    OWN_PORT`.
  - `pub async fn TestServer::start_cluster(settings: impl FnOnce(&mut Settings)) -> (TestServer,
    TestServer)`: the first with `clustered` then `settings`; the second by `second_node(clustered)`, its
    `state.cluster = first.state.cluster.renewed()` (one `LocalBus`, its own start flag); returns once both
    nodes' rows are live.
  - `second_node` keeps the first's `cluster.bus()` (via `renewed()`) in every case.
  - `pub struct TcpCut` (a crash between two nodes, for tests): `TcpCut::start(target_base: &str) ->
    TcpCut` listens on `127.0.0.1:0` and copies bytes both ways to `target_base`; `fn base(&self) -> String`
    (`http://127.0.0.1:<port>`); `fn cut(&self)` drops every connection it carries at once (no close frame;
    `SO_LINGER` 0 so the peer sees a reset) and refuses new ones. A test points the holder's node row at it
    (`UPDATE nodes SET address = ..`) to make the holder vanish for the relay alone.

- [ ] **Step 1: Failing test** `tests/two_nodes.rs` `two_nodes_share_a_database_and_a_bus` (PostgreSQL only:
  `if !common::on_postgres() { return; }`): `start_cluster(|_| {})` → `live_nodes` lists both node ids, each
  row's `address` equals that server's `base`; a user registered on the first signs in on the second; an
  `everywhere().drop_account_with(..)` published on the first closes a client of that user connected to the
  second within 2 s. `a_cut_ends_every_connection_it_carries` (SQLite too): a raw tungstenite client through
  a `TcpCut` to one server gets its welcome; after `cut()` its next read is an error (not a close frame)
  within 1 s, and a new connection through it is refused.
- [ ] **Step 2: Run** `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python
  tools/test_postgres_rust.py --test two_nodes`. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** Step 2 and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `tests: two clustered nodes in one test`.

---

### Wave 2 (parallel): Task 2, Task 3, Task 4

All tests of this wave run on PostgreSQL (`if !common::on_postgres() { return; }`) unless they say
otherwise; on SQLite they return at once. Two nodes: `let (a, b) = TestServer::start_cluster(|_| {}).await`;
a document of a `World` on `a`; a node holds it once a client connected through it.

### Task 2: Forwarded REST (restore)

**Files:**
- Modify: `crates/server/src/forward.rs`, `crates/server/src/routes/history.rs` (`restore`: the
  `HeldElsewhere` arm; `RestoreIn` derives `Serialize` too)
- Create/Test: `crates/server/tests/forwarding.rs`

**Interfaces:**
- Consumes: Task 1; limits plan's `ClientAddr`, `Vouched`, `CLUSTER_HEADER`, `CLIENT_ADDRESS_HEADER`.
- Produces (`forward.rs`):
  - `pub async fn forward_json(state: &AppState, address: &str, path: &str, headers: &HeaderMap, client:
    &str, body: &impl Serialize) -> Result<Response, ApiError>`: `POST <address><path>` with the headers of
    Global Constraints and the body as JSON, through one `reqwest::Client` kept in a `static OnceLock` (no
    redirects, `no_proxy()`); answers the holder's status, the two passed headers and the body (at most
    `FORWARD_BODY_MAX`; more is 503 `busy`, logged at warn). A connection error, a timeout or an address
    that is empty or not `http(s)://` is 503 `busy`.
  - `restore`: `Err(OpenError::HeldElsewhere { address, .. })` → if `Vouched(true)`, 503 `busy` (one hop);
    else `forward_json(&state, &address, &format!("/api/documents/{}/restore", doc.id), &headers, &ip,
    &body)`. The handler gains `Vouched`, `ClientAddr` and `HeaderMap` extractors. Failures are logged at warn with the holder's
    node id, never a header.

- [ ] **Step 1: Failing tests** (`tests/forwarding.rs`):
  - `a_restore_on_the_other_node_is_forwarded_to_the_holder`: a client on `a` makes two changes; `POST
    /api/documents/{doc}/restore {"seq": 1}` on `b` → 200 `{"seq": 3}`; the client on `a` receives the
    restore's change; `b.state.hub.loaded(&doc)` is `None` (b opened no room).
  - `a_forwarded_restore_passes_the_holders_refusal_back` (Review Focus 4): another user on `a` holds a lock
    on the part → restore on `b` is 409 with the same body as the same restore on `a`; `{"seq": 99}` → the
    holder's 404 body; no `seq` nor `version` → 422 from `b` itself.
  - `a_forwarded_request_is_not_forwarded_again` (spec hostile, no second hop): restore on `b` with headers
    `x-oswx-cluster: TEST_CLUSTER_SECRET` and the user's token → 503 `{"detail": "the server is busy; try
    again"}`; `a` saw no restore (the document's `head_seq` unchanged).
  - `a_wrong_secret_is_the_clients_own_header` (spec hostile): restore on `b` with `x-oswx-cluster` of 32
    wrong characters → forwarded as any client's: 200.
  - `a_stranger_gets_404_not_a_forward`: a user with no role in the project → `b` answers 404 itself.
  - `an_unreachable_holder_is_busy`: the lease row's holder is a live node row (registered by the test,
    heartbeat in a task) whose address is `http://127.0.0.1:1` → 503 `busy` within `request_timeout`.
  - `content_is_read_from_the_store_on_the_other_node` (Ruling 1): after each of 5 changes acknowledged on
    `a`, `GET /api/documents/{doc}/content` on `b` answers that change's seq and content.
- [ ] **Step 2: Run** the PostgreSQL script with `--test forwarding`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test history --test cluster -j 2`, and the whole
  check. Expected: PASS.
- [ ] **Step 5: Commit** `forward: a restore on another node is forwarded to the holder`.

### Task 3: The WebSocket relay

**Files:**
- Modify: `crates/server/src/relay.rs`, `crates/server/src/ws.rs` (`first_frame` also answers the frame's
  bytes; `document_ws` takes `Vouched` and `ClientAddr`; the `HeldElsewhere` arm; the module doc's handshake
  table row for `moved` now reads "a document held by another server that this server may not relay to (the
  request came from a server already)")
- Create/Test: `crates/server/tests/relay.rs`

**Interfaces:**
- Consumes: Task 1 (`TcpCut`, `start_cluster`); limits plan's `Vouched`, `ClientAddr`, the two header
  names; `room::conn::Outbox`, `ws::frame_limit`, `room::close::MOVED`.
- Produces (`relay.rs`):
  - `pub async fn relay(state: &AppState, address: &str, doc: &str, hello: Bytes, client: &str, outbox:
    Arc<Outbox>, stream: SplitStream<WebSocket>)`: connects (bounded by `RELAY_CONNECT_WAIT`) with
    `tokio_tungstenite::connect_async_with_config` and the two headers; sends `hello`; then until either side
    ends: a binary frame from the holder → `outbox.push(frame)` (a refused push ends the relay: the outbox has
    closed the client `TOO_SLOW`); a close from the holder → `outbox.close(code, reason)`; a frame from the
    client → `upstream.send(..).await`; a close from the client → the same close upstream; a ping/pong is
    answered by each socket layer, not copied; every `RELAY_CLOSED_CHECK`, `outbox.is_closed()` ends it with
    a close upstream. Connect failure, timeout or an upstream error without a close → `outbox.close(MOVED,
    "the document is open on another server; reconnect")`. Returns when both sides are done (the upstream
    closed or dropped, the client stream drained for at most 2 s as `ws.rs`'s `drain`).
  - `ws.rs`: on `HeldElsewhere { address, .. }` → `Vouched(true)`: today's refusal (`moved`, 4410);
    otherwise `relay(&state, &address, &document_id, hello_bytes, &client_addr, outbox, stream).await`, then
    `drop(registration)` (Ruling 2).

- [ ] **Step 1: Failing tests** (`tests/relay.rs`; clients are `Live` of `tests/common/live.rs`):
  - `a_client_on_the_other_node_edits_through_the_relay`: `ada` connected on `a`, `bob` on `b` (same
    document) → `bob`'s welcome has `a`'s head; each makes 10 changes; both converge to the same document and
    seq; `b.state.hub.loaded(&doc)` is `None`; `a`'s room lists both people.
  - `close_codes_pass_through_unchanged`: `a`'s room closes the document (`everywhere().close_document`) →
    `bob` (relayed) gets 4404 with `a`'s reason; `bob`'s own close 1000 reaches `a` (`a`'s room no longer
    lists bob within 2 s).
  - `a_relayed_client_is_closed_when_its_session_ends` (Review Focus 3): `bob` logs out through `a`'s REST →
    `bob`'s relayed socket is closed within 2 s, and both nodes' `hub.gauges().connections` drop by one.
  - `a_forwarded_socket_is_not_relayed_again` (spec hostile, no second hop): a raw tungstenite client to
    `b` with `x-oswx-cluster: TEST_CLUSTER_SECRET` and a valid hello → `error` `moved` and close 4410; `a`'s
    `hub.gauges().connections` never rises (sampled for 1 s).
  - `a_wrong_secret_is_relayed_as_a_client` (spec hostile): the same with 32 wrong characters → welcome.
  - `a_stranger_is_refused_before_any_relay`: a user with no role → `not_found` 4404 from `b`; `a` sees no
    connection.
  - `a_reader_that_stops_is_closed_and_the_relay_lets_go` (spec hostile, bounded buffers;
    `max_change_bytes` 64 KiB, `Hooks::slowest_reader` small as in `tests/hardening.rs`): a raw client on `b`
    that sends its hello and then never reads; `ada` on `a` sends 300 changes of 32 KiB → within 30 s the
    raw client's connection is gone on `b` (`hub.gauges().connections` back to its count before) and on
    `a` (`a`'s room no longer lists the raw client's user), and `ada` was never closed.
  - `a_relay_whose_holder_vanishes_closes_4410` (Review Focus 1): `a`'s node row points at a `TcpCut` to
    `a`; `bob` relayed through `b`; `cut()` → `bob` closed 4410 within 2 s; `b.state.hub.gauges().connections`
    is 0.
  - `a_silent_holder_is_given_up_on` (Review Focus 2): a `TcpListener` that accepts and never writes; a live
    node row at its address holds the lease (heartbeat task in the test) → `bob` on `b` closed 4410 within
    6 s.
  - `a_holder_without_an_address_is_answered_moved`: the holder's row has address `""` → 4410 at once.
- [ ] **Step 2: Run** the PostgreSQL script with `--test relay`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test cluster --test hardening --test live --test
  convergence -j 2`, the PostgreSQL script with `--test convergence`, and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `relay: a document socket on another node is relayed to the holder`.

### Task 4: Online lists across nodes

**Files:**
- Modify: `crates/server/src/online.rs`, `crates/server/src/bus.rs` (variant, `Debug` arm),
  `crates/server/src/cluster.rs` (the listener applies it), `crates/server/src/hub.rs` (`open_rooms`),
  `crates/server/src/state.rs` (`AppState::online_board`; `app()` starts the publisher),
  `crates/server/src/routes/documents.rs` (`list_documents` calls `online::online`)
- Create/Test: `crates/server/tests/online_nodes.rs`; unit tests in `online.rs` and `bus.rs`

**Interfaces:**
- Consumes: 3a Task 6's `Bus`, `Envelope`, the listener in `cluster.rs`; `hub::Online`; `room::MAX_ONLINE`.
- Produces:
  - `BusMsg::Online { doc: Id, people: Vec<Online>, count: u32 }` (`Debug` prints the doc and `count`, never a
    name).
  - `Hub::open_rooms(&self) -> Vec<(String, RoomHandle)>` (loaded and not unloading).
  - `online.rs`: `pub struct OnlineBoard` (`Default`) with `pub fn put(&self, from: &str, doc: &str,
    people: Vec<Online>, count: usize)` (an empty list removes the entry if `from` set it; past
    `MAX_REMOTE_ONLINE` entries a new document is ignored), `pub fn get(&self, doc: &str) -> Option<(Vec<Online>,
    usize)>` (only an entry whose node is live), `pub fn set_live(&self, nodes: HashSet<String>)` (drops the
    entries of nodes not in it);
    `pub async fn online(state: &AppState, doc: &Id) -> (Vec<Online>, usize)`: this node's room if loaded,
    else the board, else nobody;
    `pub fn start_publisher(state: &AppState)`: at most once per state, only with a cluster secret: every
    `ONLINE_EVERY` reads `live_nodes(cluster clock now - dead_after)` into `set_live`, then for each open room
    whose `(people, count)` differs from what it last published, publishes `Online` (names cut to
    `ONLINE_NAME_MAX` characters) through `state.cluster.bus()`, and publishes an empty list for each document
    it published before and no longer has open; stops when the hub closes.
  - `AppState { pub online_board: Arc<OnlineBoard>, .. }`.

- [ ] **Step 1: Failing tests.**
  - Unit (`online.rs`) `the_board_keeps_live_nodes_lists`: `put("n1", "d", [ada], 1)` → `get("d")` is `None`
    until `set_live({"n1"})`, then `Some(([ada], 1))`; `put("n2", "d", [], 0)` leaves n1's entry;
    `put("n1", "d", [], 0)` removes it; `set_live({})` drops every entry; with `MAX_REMOTE_ONLINE` entries a
    new document is ignored.
  - Unit (`bus.rs`) `online_messages_never_print_names`: `format!("{:?}", BusMsg::Online { people: [name
    "Ada Lovelace"], .. })` does not contain `Ada`.
  - `tests/online_nodes.rs`:
    - `the_document_list_shows_who_is_online_on_any_node`: `ada` and `bob` connected through `a` → within 3 s
      `GET /api/projects/{p}/documents` on `b` lists them (`online_count` 2, names as on `a`); both leave →
      within 3 s `b` lists nobody.
    - `online_lists_of_a_dead_node_disappear` (Review Focus 5): the test registers a node row `ghost` (live,
      a task beating every 200 ms) and publishes on the shared
      bus `Envelope { from: "ghost", msg: Online { doc, [ada], 1 } }` → `b` lists ada within 2 s; the test
      stops beating → within `dead_after + 1` s (6 s) `b` lists nobody.
    - `a_long_name_is_cut_on_the_bus`: a user named 200 × `"é"` → `b` lists 64 characters of it.
    - `one_server_publishes_nothing` (SQLite and PostgreSQL; no secret): a subscriber on the server's bus
      receives no `Online` within 3 s of a client connecting.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib -j 2 online::` and the PostgreSQL script with
  `--test online_nodes`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** Step 2, `cargo test -p oswx-server --test online --test documents --test cluster -j 2`,
  and the whole check. Expected: PASS.
- [ ] **Step 5: Commit** `online: who is online, whichever node holds the document`.

---

### Wave 3: Task 5

### Task 5: Docs and changelog

**Files:**
- Modify: `docs/protocol.md`, `docs/self-hosting.md`, `CHANGELOG.md`, `AGENTS.md`

- [ ] **Step 1:** `docs/protocol.md`: the `moved` / 4410 handshake row and the 4410 close-code row say a
  document held elsewhere is relayed, and `moved` now means "could not be relayed (the holder is unreachable
  or the request came from another server); reconnect". `docs/self-hosting.md` "Several servers": a client
  may reach any server; list the servers' private network in `OSWX_COLLAB_TRUSTED_PROXIES` (Ruling 4);
  `OSWX_COLLAB_NODE_ADDRESS` must be reachable from every other server; still marked not ready until 3c
  (`PgBus`: without it one server's revocations reach another only through the 30 s backstops).
  `AGENTS.md` layout: `relay.rs`, `forward.rs`, `online.rs`; rule 9 gains "a request that proves the cluster
  secret is never forwarded again". `CHANGELOG.md` `## Unreleased` `### Added`: relay, forwarded restore,
  online lists across servers.
- [ ] **Step 2: Run** the whole check, both protocol-doc tests included. Expected: PASS.
- [ ] **Step 3: Commit** `docs: forwarding between servers`.

---

## Before you finish (the whole branch)

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo test --workspace -j 2
C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python tools/test_postgres_rust.py
cargo test -p oswx-core --test convergence -j 2
cargo test -p oswx-server --test convergence -j 2
cargo test -p oswx-server --test performance -j 2 -- --ignored   # the publisher must not cost the rooms
```

All pass. The PR says several servers still need 3c (`PgBus`, drain, crash takeover) before they are ready.

## Follow-ups (as ruled)

- **F8 (3c):** the relay bounds every write to the holder by `write_timeout` and gives up on a holder that
  is silent after the welcome (pings every `RELAY_PING_EVERY`, 4410 after `RELAY_SILENT_AFTER` without a
  frame or pong, not while it waits for the client's queue) or never sends one (`RELAY_WELCOME_WAIT`). What
  remains for 3c's crash takeover is a holder that stays alive but stops serving one document.
- **F25 (3c):** a relayed connection never calls `Registration::joined`, so `taking_over` is never cleared
  on the relay node: a client that reconnects twice quickly at `max_connections_per_user` can get 4429
  there. Clearing it needs a `Registration::relayed()` in `hub.rs`.
