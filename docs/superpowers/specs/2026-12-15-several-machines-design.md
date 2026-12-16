# Project 3: several server machines (design)

Date: 2026-12-15. Status: proposed (planner's design; the owner's questions are at the end).
Builds on `2026-11-25-collab-rebuild-design.md` ("Multi-machine (project 3)", amendment 6 "Fencing") and the
code at 0.2.0. Plans: 3a (`plans/2026-12-15-several-machines-3a.md`), 3b and 3c (to be written from this spec).

## Goal

The same server binary runs as several processes ("nodes") on PostgreSQL and S3-compatible storage behind one
load balancer, with no difference a user can see: any node takes any connection; a document is held in memory by
exactly one node at a time; a deploy drains a node without losing a change; a node that dies is replaced within
seconds and no acknowledged change is lost.

## Non-goals

- Several nodes on SQLite (exactly one node, as now; a second process is refused at start).
- Moving rooms between live nodes to balance load; regions; nodes in different networks.
- Encrypting node-to-node traffic (the nodes are on a private network; see question 2).
- A shared sign-in rate limiter (per node in project 3; see question 3).
- Any protocol change for clients: 4410 (`moved / reconnect`) already exists and is what drain and takeover use.

## What exists at 0.2.0

- `room_leases(document_id, node_id, epoch, expires_at)`; `lease::acquire` always takes the lease (bumping the
  epoch); the journal checks each record's epoch against the locked lease row inside its transaction (the guard).
  `expires_at` is written but never read. Leases are never released. `node_id` is random per process.
- Process-local state that other nodes would need to act on: the hub's drops (`drop_account_with`,
  `drop_session_with`, `drop_user`), `close_document`, `notify` (version.created, reference.update to assemblies),
  `online` (document list), the session cache (`forget_token`, `forget_user`). Backstops already bound how stale
  another node can be: sessions are re-read after `TRUST_SECS` (30 s), each room rechecks access every
  `access_recheck` (30 s), a deleted document's records are refused by the journal (`NoDocument`).
- Process-local state that is acceptable per node: `org_queue` (the row lock keeps data right), sign-in limits,
  upload memory, metrics, exports, mail sends. The purger is per process; its steps are idempotent.
- REST that needs a document's room: restore (`routes/history.rs`, `hub.open`; revert is a WebSocket message), the
  format-upgrade check (`routes/documents.rs`, `hub.loaded`), `hub.notify` callers.
- Shutdown closes rooms with 1001 after a final snapshot.

## Design

### D1. Nodes and their heartbeat

New table (migration `0003_nodes.sql`, SQLite and PostgreSQL):

```
nodes (node_id VARCHAR(64) PRIMARY KEY, address VARCHAR(512) NOT NULL, state VARCHAR(16) NOT NULL,
       started_at DOUBLE PRECISION NOT NULL, seen_at DOUBLE PRECISION NOT NULL)
```

`state` is `live`, `draining` (3c) or `stopped`. A node registers its row when it starts (upsert), and every
**`HEARTBEAT_EVERY` = 1 s** runs `UPDATE nodes SET seen_at = now WHERE node_id = me AND state <> 'stopped' AND
seen_at >= now - SELF_FENCE_AFTER`. Times are the node's own clock (`AppState::clock`, epoch seconds), as every
other time column. Nodes' clocks must agree within **`MAX_SKEW` = 1 s** (NTP); `docs/self-hosting.md` says so.

Another node counts a node as **alive** when its row's `state` is not `stopped` and `seen_at >= now -
DEAD_AFTER`, **`DEAD_AFTER` = 5 s**.

### D2. A node fences itself before anyone may take its documents

A node keeps `last_ok`, the time of its last heartbeat that updated its row. When a heartbeat updates nothing (its
row says it lapsed, or is gone, or stopped by someone), or when **`SELF_FENCE_AFTER` = 3 s** have passed since
`last_ok` without a successful heartbeat (the database unreachable), the node **fences**: every open room closes at
once with 4410 `reconnect`, without a snapshot (`Hub::fence`). It then registers again (when the database
answers) and goes on; new rooms open as usual, each acquiring its lease anew.

Why this order is safe: others take a node's leases only after `DEAD_AFTER` = 5 s without a heartbeat on their
clocks; the node fences after 3 s on its own clock; with skew under 1 s and a heartbeat taking well under 1 s,
the old holder has closed its rooms before anyone else opens one. If it has not (a stalled process), the epoch
still guards every write: the stale room cannot commit, and its clients see only old data until its next write or
heartbeat closes it. Correctness never depends on clocks; only staleness of what a few clients see does.

Node rows not seen for a day are deleted by any node at start (`forget_old_nodes`).

### D3. Leases: refuse a live holder, take from a dead one, release when done

`lease::acquire` (one journal transaction, as now) locks the document row, then **locks the lease row** and reads
its holder:

- no row, or holder empty (released), or holder is this node, or holder not alive (D1): take it, epoch + 1, as now;
- holder alive and another node: refuse with `lease::HeldElsewhere { node_id, address }`, nothing written.

Locking the row before reading the holder makes two nodes opening a free document at once end with one holder:
the second sees the first as holder and is refused.

A room **releases** its lease when it finishes (unload, close, shutdown): `UPDATE room_leases SET node_id = ''
WHERE document_id = $1 AND node_id = me AND epoch = $2` (never another room's or node's lease), bounded by 2 s
and logged at warn on failure (a lease left with a live node only costs a forward to that node, which reopens
the room). `expires_at` stays written (`now + DEAD_AFTER`) as a hint for operators and is never the guard.

A stopping node (shutdown, drain) marks its row `stopped` after its rooms are closed, so others take its leases
at once.

### D4. Starting: one node on SQLite, several only with a cluster secret

Two settings (env, `--help`, `docs/self-hosting.md`):

- `OSWX_COLLAB_CLUSTER_SECRET` (default empty): 32 to 256 characters when set. Set on every node of a cluster;
  nodes use it to recognise each other's forwarded connections (3b). On SQLite, setting it is a configuration
  error. `Debug` of the settings redacts it; it is never logged.
- `OSWX_COLLAB_NODE_ADDRESS` (default empty): how other nodes reach this one, `http://host:port` or
  `https://host:port`, at most 512 characters, no path, query or fragment. Required when the secret is set.

At start, after the store opens and before the listener: if another node is alive (D1) and the database is SQLite
or the secret is empty, the server refuses to start: "another server (node `<id>` at `<address>`, seen `<n>` s
ago) is using this database; [a SQLite database takes one server | set OSWX_COLLAB_CLUSTER_SECRET and
OSWX_COLLAB_NODE_ADDRESS on every server to run several]". This replaces AGENTS.md rule 9's "do not" with a check.

### D5. The Bus: one path for effects other nodes must see

A trait in `crates/server/src/bus.rs`:

```rust
#[async_trait] pub trait Bus: Send + Sync + 'static {
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()>;
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Envelope>;
}
pub struct Envelope { pub from: String /* node id */, pub msg: BusMsg }
pub enum BusMsg {
    DropAccount { user: Id, code: u16, reason: String },
    DropSession { token_hash: String, code: u16, reason: String },
    DropUser { user: Id, org: Id },
    CloseDocument { doc: Id, reason: String },
    Notify { doc: Id, frame: bytes::Bytes /* oswx_core::wire::encode_server */ },
    ForgetToken { token_hash: String },
    ForgetUser { user: Id },
}
```

Two implementations: `LocalBus` (a `tokio::sync::broadcast` channel of 4,096; one process, and tests that put
several `AppState`s on one bus) in 3a, `PgBus` (PostgreSQL `LISTEN`/`NOTIFY` on channel `oswx_bus`, JSON payload,
at most 7,000 bytes; a larger message is not sent and logged at warn) in 3c. SQLite uses `LocalBus`.

`crates/server/src/cluster.rs` holds `Cluster`, which every route uses instead of the hub and the session cache
for these effects: each method **applies the effect on this node first** (exactly what the code does today, so
single-node behaviour and its tests are unchanged), then publishes it; a listener task applies every envelope
from another node to the local hub and cache. Publishing never fails the caller (rule 2: what follows a commit
must not fail): an error is logged at warn. Delivery is at most once; a lost message costs only latency, bounded
by the backstops (30 s session trust, 30 s access recheck, the journal's refusals). Token hashes travel, never
tokens (rule 7).

### D6. Forwarding to the holder (3b)

A document WebSocket arriving at a node whose `hub.open` gets `HeldElsewhere` is relayed to the holder: the node
opens `ws(s)://<address>/api/documents/<id>/ws` with headers `x-oswx-cluster: <secret>` and
`x-oswx-client-address: <the client's address as this node resolved it>`, sends the client's `hello` frame as
received, then copies frames both ways unchanged (close codes and reasons included) with bounded buffers (the
holder's slow-reader rules apply to the relay as to any client). The holder authenticates the hello itself.
Ruling: **one hop only**: a request carrying a valid `x-oswx-cluster` header is never forwarded again; if its
node does not hold the document and cannot take it, it closes 4410 and the client reconnects through the load
balancer. A header with a wrong secret is ignored (treated as a client's own header; the client address it names
is not trusted), compared in constant time.

REST that needs the room (restore, the format-upgrade check, and `notify` through the Bus) is forwarded
the same way as an HTTP request with the same two headers. Online lists: the holder publishes a room's online
list on the Bus at most once a second per document when it changes; every node keeps the latest per document from
live nodes and `hub.online` answers from it for documents held elsewhere.

Until 3b lands (that is, after 3a), `HeldElsewhere` closes the socket 4410 "the document is open on another
server; reconnect" and REST answers 503 `busy`; with the D4 guard this cannot happen unless a cluster secret is
set, which `docs/self-hosting.md` marks as not ready yet.

### D7. Drain (3c)

On the first stop signal a node: marks itself `draining` and makes `/api/ready` answer 503 (the load balancer
stops sending new connections); waits `OSWX_COLLAB_DRAIN_GRACE` (default 5 s, 0 to 300) for that to take effect;
then closes each room as shutdown does but with **4410** instead of 1001 (journal flushed, final snapshot, lease
released), so clients reconnect to another node at once; then stops as today and marks its row `stopped`. A
draining node opens no new room: a connection for a document it does not hold, forwarded or not, is closed 4410
and lands on another node; other nodes still forward to it a document whose lease it has not yet released.

### D8. Crash takeover (3c)

Nothing new beyond D1-D3: after `DEAD_AFTER` without a heartbeat, the next node a client reaches takes the lease,
loads the latest snapshot and the journal tail, and the clients resend unanswered changes with their original ids
(protocol 2 already answers stored resends with their seq). Target, checked by a test with two nodes on
PostgreSQL: no acknowledged change lost; a client reconnects within `DEAD_AFTER` + 2 s of the kill.

### D9. What else changes for several nodes (3c)

- **Journal back-off per document:** a document whose records come back `Unknown` reopens after 100 ms, doubling
  to at most 5 s while it keeps failing, instead of at once.
- **Purger:** runs on every node; two purgers working on one deleted organisation must both end with nothing left
  and no error logged more than once per hour (test with two nodes).
- **Deployment:** `deploy/docker-compose.rust-cluster.yml` with two nodes, PostgreSQL, Garage and a proxy;
  `tools/check_deploy_rust.py` checks it.
- **Per-node limits:** connection counts per account and sign-in limits are per node; documented.

## Plans

- **3a** (L): D1, D2, D3, D4, D5 with `LocalBus`; the room releases its lease; `HeldElsewhere` closes 4410 / 503.
- **3b** (L): D6 (WebSocket relay, REST forwarding, online lists across nodes).
- **3c** (L): `PgBus`, D7, D8, D9, the two-node crash and drain tests, a two-node loadgen run recorded in
  `bench/results/`.

## Tests (beyond each plan's unit and integration tests)

- Two nodes in one test process: two `AppState`s on one PostgreSQL schema (3b, 3c) or on separate SQLite files
  sharing one `LocalBus` (3a's Bus tests), each with its own manual clock where timing matters.
- Hostile: a forwarded request with a wrong secret; a forwarded request to a node that does not hold the document
  (no second hop); a Bus payload over the limit; a node row with a node id or address over its length.

## Review focus (risky inputs and conditions)

1. Two nodes opening a free document at the same moment: one holder, the other refused (D3 lock order).
2. A node whose database connection drops for 4 s and comes back: it has fenced (rooms closed 4410) before any
   other node could take its leases, and serves new rooms afterwards (D2).
3. A room that ends after a newer room of the same document opened on the same node: its release must not free
   the newer room's lease (release is conditional on epoch).
4. A message on the Bus from this node itself: not applied twice (the listener skips `from == me`).
5. A setting combination that would silently run two writers: SQLite with a second process, PostgreSQL without a
   secret: refused at start (D4).

## Questions for the owner

1. Is a private network with a shared secret enough between nodes, or must forwarded traffic use TLS (D6)?
2. Are per-node sign-in limits acceptable until project 4 (D9)?
3. `DEAD_AFTER` = 5 s trades takeover speed against false takeovers on a busy database; the design target was
   "clients reconnected within 5 s". Keep 5 s (reconnect within about 7 s), or lower it?
