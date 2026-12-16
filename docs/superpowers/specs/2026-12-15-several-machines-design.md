# Project 3: several server machines (design)

Date: 2026-12-15. Status: proposed; the owner's answers of 2026-12-15 and 2026-12-16 are folded in ("Owner
decisions" at the end).
Builds on `2026-11-25-collab-rebuild-design.md` ("Multi-machine (project 3)", amendment 6 "Fencing") and the
code at 0.2.0. Plans: 3a (`plans/2026-12-15-several-machines-3a.md`), 3b
(`plans/2026-12-16-several-machines-3b-limits.md`, `plans/2026-12-16-several-machines-3b-forwarding.md`) and 3c
(to be written from this spec).

## Goal

The same server binary runs as several processes ("nodes") on PostgreSQL and S3-compatible storage behind one
load balancer, with no difference a user can see: any node takes any connection; a document is held in memory by
exactly one node at a time; a deploy drains a node without losing a change; a node that dies is replaced within
seconds and no acknowledged change is lost.

## Non-goals

- Several nodes on SQLite (exactly one node, as now; a second process is refused at start).
- Moving rooms between live nodes to balance load; regions; nodes in different networks.
- Encrypting node-to-node traffic (the nodes are on a private network with a shared secret; accepted by the
  owner).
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
- Process-local state that is acceptable per node: `org_queue` (the row lock keeps data right), upload memory,
  metrics, exports, mail sends. Not acceptable: the sign-in, OAuth-start and password-reset limits
  (`routes/auth.rs` and `routes/oauth.rs` `Limits`, in-memory `security::RateLimit`), which N nodes would multiply
  by N; D10 makes them cluster-wide. The purger is per process; its steps are idempotent.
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
seen_at >= now - SELF_FENCE_AFTER`. Times are the system clock in epoch seconds (the "cluster clock", not
`AppState::clock`, which tests move by days). Nodes' clocks must agree within **`MAX_SKEW` = 1 s** (NTP);
`docs/self-hosting.md` says so.

Another node counts a node as **alive** when its row's `state` is not `stopped` and `seen_at >= now -
DEAD_AFTER`. **`DEAD_AFTER` is a setting**, `OSWX_COLLAB_NODE_DEAD_AFTER`, seconds, **default 5**, allowed **4 to
60**; `SELF_FENCE_AFTER = DEAD_AFTER - 2` (one second for skew, one for the heartbeat itself). Every node of a
cluster must use the same value: the `nodes` row carries it (column `dead_after DOUBLE PRECISION NOT NULL`) and a
node refuses to start when a live node has another value (D4).

Why not lower by default: a client reconnects about `DEAD_AFTER` + 2 s after a crash (7 s at 5). Reaching the
design's 5 s target would need `DEAD_AFTER` = 3, so fencing after 1 s: any database stall over a second (a
checkpoint, a failover, a slow disk) would close every room of the node and reconnect all its clients, which is
worse for users than two extra seconds after a rare crash. Within the allowed range an operator can trade the two
(4 gives about 6 s, and fencing after a 2 s stall).

### D2. A node fences itself before anyone may take its documents

A node keeps `last_ok`, the time of its last heartbeat that updated its row. When a heartbeat updates nothing (its
row says it lapsed, or is gone, or stopped by someone), or when **`SELF_FENCE_AFTER`** (3 s by default) has passed since
`last_ok` without a successful heartbeat (the database unreachable), the node **fences**: every open room closes at
once with 4410 `reconnect`, without a snapshot (`Hub::fence`). It then registers again (when the database
answers) and goes on; new rooms open as usual, each acquiring its lease anew.

Why this order is safe: others take a node's leases only after `DEAD_AFTER` without a heartbeat on their
clocks; the node fences after `DEAD_AFTER - 2` on its own clock; with skew under 1 s and a heartbeat taking well under 1 s,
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
OSWX_COLLAB_NODE_ADDRESS on every server to run several]". It also refuses when a live node's `dead_after` differs
from its own: "node `<id>` uses OSWX_COLLAB_NODE_DEAD_AFTER=`<n>`; every server of a cluster needs the same value".
This replaces AGENTS.md rule 9's "do not" with a check.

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
- **Per-node limits:** connection counts per account are per node; documented. (Sign-in limits are not: D10.)

### D10. Sign-in, OAuth-start and reset limits across the cluster (3b)

The owner's direction: limits designed with today's attacks in mind, not per node. Credential stuffing and
password spraying spread attempts over thousands of residential-proxy addresses, so limits per address alone fail,
and limits per node multiply by the number of nodes. So the limits move into the shared database, keyed **first by
account (email), second by source network**, with a cluster-wide spraying signal. The same code runs on SQLite (one
node), so a self-hosted server behaves like the Cloud.

**Terms.** *Client address*: as today (`routes/auth.rs` `client_ip`: the peer, or what a trusted proxy vouched for
in `X-Forwarded-For`; on a request forwarded between nodes, `x-oswx-client-address` only with a valid cluster
secret, D6), IPv6 cut to its /64 (`serve::counted_as`). *Network*: the client address cut to IPv4 /24 or IPv6
/64. *Attempt*: as today, a sign-in is counted before the password check and the count is cleared on success, so
what remains counted are failures.

**Limits.** The first four rows are today's keys and values: the floor, nothing gets looser.

| limit | key | counts | max per window |
|---|---|---|---|
| L1 | email + client address | sign-in attempts, cleared on success | 10 / 600 s (today) |
| L2 | email | sign-in attempts, cleared on success | 100 / 3,600 s (today); see "No lockout" |
| R1 | email + client address, and email alone | reset requests | 5 / 3,600 s each (today) |
| O1 | client address | OAuth `start` + `link` | 600 / 600 s (today) |
| N1 (new) | network | sign-in failures, all accounts | 100 / 600 s; **20 / 600 s while the alarm is on** |
| N2 (new) | network | reset requests, all addresses | 20 / 3,600 s |
| C1 (new) | account | consecutive failures, no window | 100; see below |
| A (new) | the cluster | sign-in failures, all accounts | the alarm, `OSWX_COLLAB_SIGN_IN_ALARM` per 600 s, default 300 |

**Consecutive failures.** Per the owner's brief (NIST SP 800-63B-4, 3.2.2), a verifier must limit consecutive
failed attempts on one account to at most 100. A window limit alone does not (100 an hour is 2,400 a day), so a
column `users.failed_sign_ins` counts failures since the last success or completed password reset. At **100**, a
password sign-in to that account is refused (429, "too many failed sign-ins: reset your password, or sign in from a
network you have used before") **except from a known network** (below). A successful sign-in or a completed reset
sets it to 0. The window limits are well under the ceiling; `docs/self-hosting.md` says so. (The section number is
the owner's brief; this design did not re-read the standard.)

**No lockout.** Nothing disables an account, and every refusal says how long to wait (`Retry-After`, whole
seconds until the oldest counted attempt leaves its window; none for C1, which a reset clears). An attacker can
still fill L2 and C1 for a victim's address, so each account keeps the **networks it signed in from
successfully** (table `sign_in_networks`, at most **20** per account, the least recent goes; entries older than
**90 days** are ignored and deleted). From a known network, L2 and C1 do not block (L1 and N1 still do): the owner
at home or at the office gets in while an attacker elsewhere waits.

**Spraying alarm.** The cluster-wide count of sign-in failures in the last 600 s (one row per node, summed, so no
hot row) at or over the threshold turns the alarm on: N1 tightens to 20; one warn log line when it turns on and one
when it turns off; `/metrics` gains the gauge `oswx_collab_sign_in_alarm` (0 or 1), the counter
`oswx_collab_sign_in_failures_total` and `oswx_collab_rate_limited_total{limit="L1|L2|R1|O1|N1|N2|C1"}`. It turns off when the
count is under the threshold. Each node re-reads the count at most every 5 s.

**Storage.** Migration `0004_rate_limits.sql` (SQLite and PostgreSQL; `0003` is D1's):

- `rate_counts (kind VARCHAR(8) NOT NULL, key CHAR(64) NOT NULL, bucket BIGINT NOT NULL, count BIGINT NOT NULL,
  PRIMARY KEY (kind, key, bucket))`. `key` is the hex SHA-256 of the limit's key text: no email address or IP
  address is stored in clear, and the fixed width bounds the row. The alarm's rows have kind `A` and the hash of
  the node id as key.
- `users.failed_sign_ins INTEGER NOT NULL DEFAULT 0`.
- `sign_in_networks (user_id VARCHAR(32) NOT NULL REFERENCES users (id) ON DELETE CASCADE, network VARCHAR(64) NOT
  NULL, last_success_at DOUBLE PRECISION NOT NULL, PRIMARY KEY (user_id, network))`.

A window is counted in **10 buckets** (`bucket = floor(now / (window / 10))`); a check sums the buckets from
`floor((now - window) / (window / 10))` on. That counts up to one bucket of older attempts, so it is never looser
than today's sliding window. A check-and-count is one transaction: upsert `count + 1` on the current bucket (the
row lock serialises concurrent attempts on one key, on any node), sum, and **roll back** when over the limit (as
today, an attempt refused by the limit is not recorded, so it does not extend the wait). Clearing on success
deletes the key's rows. Windows use `AppState::clock`, as today.

**Bounds.** Every 60 s each node deletes buckets older than the longest window plus one bucket (idempotent on
several nodes). When that sweep finds `rate_counts` over **1,000,000** rows, the alarm is forced on and **new**
L1, L2 and R1 keys are not recorded until a sweep finds it under the cap (logged at warn once): existing keys, N1,
N2, A and C1 still count, so an attacker who fills the table loses only the per-email limits for addresses never
seen before, while the per-network limits are at their tightest. `sign_in_networks` is bounded per account.

## Plans

- **3a** (L): D1, D2, D3, D4, D5 with `LocalBus`; the room releases its lease; `HeldElsewhere` closes 4410 / 503.
- **3b** (L): D6 (WebSocket relay, REST forwarding, online lists across nodes) and D10 (cluster-wide sign-in
  limits). D10 does not depend on D6 and may be its own PR first.
- **3c** (L): `PgBus`, D7, D8, D9, the two-node crash and drain tests, a two-node loadgen run recorded in
  `bench/results/`.

## Tests (beyond each plan's unit and integration tests)

- Two nodes in one test process: two `AppState`s on one PostgreSQL schema (3b, 3c) or on separate SQLite files
  sharing one `LocalBus` (3a's Bus tests), each with its own manual clock where timing matters.
- Hostile: a forwarded request with a wrong secret; a forwarded request to a node that does not hold the document
  (no second hop); a Bus payload over the limit; a node row with a node id or address over its length.
- D10, hostile: one email from 200 addresses in 20 networks, spread over two nodes, stops at L2 (100 attempts in
  all, not 200); many emails from one /24 stop at N1 (and at 20 once the alarm is on); counters expire and the
  table stops growing at the cap; a forged `X-Forwarded-For` from an untrusted peer, and a forged
  `x-oswx-client-address` without the secret, both count in the peer's bucket; the owner signs in from a known
  network while an attacker holds L2 and C1 full; C1 at 100 refuses an unknown network until a reset.

## Review focus (risky inputs and conditions)

1. Two nodes opening a free document at the same moment: one holder, the other refused (D3 lock order).
2. A node whose database connection drops for 4 s and comes back: it has fenced (rooms closed 4410) before any
   other node could take its leases, and serves new rooms afterwards (D2).
3. A room that ends after a newer room of the same document opened on the same node: its release must not free
   the newer room's lease (release is conditional on epoch).
4. A message on the Bus from this node itself: not applied twice (the listener skips `from == me`).
5. A setting combination that would silently run two writers: SQLite with a second process, PostgreSQL without a
   secret, or two nodes with different `NODE_DEAD_AFTER`: refused at start (D4).
6. Two nodes counting one email's attempts at the same moment: neither lets the 101st in (D10's row lock), and a
   refused attempt does not extend the wait.

## Owner decisions (2026-12-15)

1. Clocks within 1 s and a private network with a shared secret between nodes (no TLS): accepted.
2. Per-node sign-in limits: not accepted. D10 (cluster-wide; per account first, per network second; a spraying
   alarm; no lockout) is the design, in 3b.
3. Takeover time: 5 s kept as the default and made a setting (D1), with the cost of going lower stated there.

## Owner decisions (2026-12-16)

4. D10's new values are approved as proposed: N1 100 and, under the alarm, 20 failures per 10 min per network;
   N2 20 resets per hour per network; the alarm at 300 failures per 10 min; 20 known networks per account, kept
   90 days.
5. A known network bypasses L2 and C1 for its account, so the owner is never locked out; an attacker on the
   victim's own network (a shared office or campus /24) then gets L1 only (10 per 10 min per address).
   Accepted.

