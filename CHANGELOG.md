# Changelog

User-visible changes, newest first. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/) (before 1.0, a minor version may change the
protocol or the database; the change is listed here).

## Unreleased

### Added: a split server

- One **directory** database for accounts and sessions, and one database per **region** for organisations and
  documents, all PostgreSQL. One server needs none of it. See "A split server" in `docs/self-hosting.md`;
  turning an existing one-database server into a split one is not supported yet.
  - Settings `OSWX_COLLAB_DIRECTORY_DATABASE_URL`, `OSWX_COLLAB_REGION`, `OSWX_COLLAB_DIRECTORY_SECRET` and
    `OSWX_COLLAB_DIRECTORY_GRACE`; commands `region add` and `region list`, and `migrate --scope`.
  - Protocol: `regions` (with `accepting`) in `GET /api/server`; `region` and `api_base` on organisations; `region` when
    creating one; 421 `wrong_region`; `"joined": false` from registering with an invite;
    `GET /api/me/export/region`; `directory` in `GET /api/ready`.
  - While the directory cannot be reached, open documents go on and recently confirmed sessions work for the
    grace (5 minutes by default); the rest is 503 `busy` (WebSocket 4408), never a sign-out, usually within 10 s.
  - Metrics `oswx_collab_directory_index_oldest_seconds` and `oswx_collab_directory_tail_oldest_seconds`.
  - Events `owner_promoted` and `org_ownerless`, for an organisation whose last owner's account was deleted
    all the same.
  - On a split server an account's own events reach the extension after the region's events of the same
    request.
  - The server and its commands refuse split settings pointed at a database that belongs to a server with one
    database (a region's with accounts of its own, a directory with organisations of its own), before anything
    is written.
  - A directory that went back (restored from a backup, or a replica that lagged) is noticed: a server whose
    region has read past it does not start, and a running one stops applying the directory's events. See
    "Restoring" in the guide.
  - A request that waits too long to tell the other regions of a change is answered 503 `busy`.
  - While the directory cannot be reached, the log does not repeat it with every job, and never holds what
    the database said of the connection.
- Two migrations, `0009_directory` and `0010_directory_cursor`, which one database gets too.

### Changed: with one database

- `GET /api/me` has `orgs`; organisations in it and in `GET /api/orgs` have `region` and `api_base` (`null`);
  `GET /api/server` has `regions: []`.
- `GET /api/me/export` has `regions: []`, and there is `GET /api/me/export/region`.
- A server with one PostgreSQL database refuses to start on, migrate or run account commands against a
  database that is half of a split server.
- The database driver's warning about unknown URL parameters is replaced by one that names only the parameter.
- The access recheck of open documents now forgets a session it finds gone, expired or disabled (refused at
  once, not within 30 s), and renews one it confirms.

### Changed: for extensions

- **Breaking.** Accounts, sessions and sign-in moved from `Store` and `Tx` to the new `AccountStore` and
  `AccountTx`, reached through `AppState::accounts` (in a command, `CommandEnv::open_accounts`).
  `erase_user` became `empty_account` and `remove_memberships`.
- **Breaking.** `access::require_org` takes the `AppState` (it may ask the directory: do not call it inside a
  transaction), and what worked on accounts through a `Store` or `Tx` (`Sessions::get`, `Limits`,
  `accounts::set_disabled`) takes an `AccountStore` or `AccountTx`.
- An extension that changes organisations or memberships through `Tx` itself now records it with
  `directory::index::index` in the same transaction; without it, on a split server, the lists, the 421 answer
  and the only-owner check go wrong.
- `admin::Db::accounts()` returns a `Result`, and fails on a region's half of a split server.
- On a split server `AppState::ext_db(Scope::Directory)` is the directory's database.
- An extension that changes accounts through `AccountTx` itself tells no other region: write the
  `DirectoryEvent` with `directory::events::push_event`, as the last write before the commit.

### Changed

- **Breaking for extensions.** Events are written to the database in the same transaction as the change they
  are about (an outbox), and delivered afterwards by one server of the cluster at a time. A change that is made
  has its event, even if the server stops before delivering it. A migration, `0008_outbox`, adds the table.
  - `Extensions::on_event` now takes a `Delivery` (`id`, `created_at`, `source_id`, `ctx`, `event`) and returns
    a `Result`. Delivery is at least once: an error, a panic, a timeout or a crash repeats the event, later
    events wait, and `Delivery.id` tells a repeat.
  - New: `Extensions::wants_events`, `true` by default. When `false`, no event is written or delivered.
  - The `role` and `kind` fields of `Event` are `Cow<'static, str>` (they were `&'static str`), and `Event` and
    `Context` now implement `Deserialize`.
  - `ext::emit` is gone, and `AppState::after_commit` too.
  - `member_added` and `member_removed` are still called after the commit, and are not ordered against events.
  - The commands (`create-admin`, `disable-account` and the others) only record their events; a running server
    delivers them.
  - An export's event is written before the download begins, and the export is refused if it cannot be.

### Added

- The metric `oswx_collab_outbox_oldest_seconds`: the age of the oldest event waiting for the extension.

## 0.3.0 - 2026-12-21

Several servers on one database, sign-in limits shared between them, libraries and copying a project.
Protocol 2 gains routes, fields and a wider meaning of close 4410; nothing a 0.2 client relies on is
removed. Five migrations (`0003` to `0007`) upgrade a 0.2 database when the server starts (unless
`OSWX_COLLAB_AUTO_MIGRATE` is `false`; then run `openswx-collab-server migrate`). Editions built against
0.2 must be updated (see Changed).

### Added
- Libraries: a project is a plain project or a library (`kind`), and a library is visible to the whole
  organisation (`org_visible`, true by default; no route changes it). A member of the organisation with no
  role row in a visible library opens it as a viewer, at no seat and no quota, over REST and the WebSocket;
  a role row wins; a plain project is not affected. See "Libraries" in `docs/protocol.md`.
  - `POST /api/orgs/{id}/projects` takes `kind` (`project` or `library`; anything else is 422), and
    `PATCH /api/projects/{id}` takes `kind` as well as `name` (owners; with neither, 422 `nothing to
    change`). Every answer showing a project now carries `kind` and `org_visible`, and `PATCH` answers the
    project as it now is, with the caller's `role`.
  - `GET /api/orgs/{id}/libraries`: the libraries the caller can open.
  - A library counts as a project against `Quota::Projects`; changing a kind checks no quota.
  - A library that becomes a project closes the connections of members who had it only through the
    organisation (4403, on every node); members with a role row stay. This is done in the background,
    for the members with no row who are below admin, so a large organisation does not hold up the answer.
    A library whose parts assemblies in other projects use cannot become a project: 409, with
    `copy_instead: true` in `detail` (copy it instead).
  - A sixth migration, `0006_libraries`: `projects.kind` (default `project`) and `projects.org_visible`
    (default true), so every existing project stays a plain, visible project.
  - A seventh, `0007_project_kind_check`: `projects.kind` may only be `project` or `library` (a CHECK on
    PostgreSQL; two triggers on SQLite, which cannot add a CHECK to an existing column). PostgreSQL checks the
    rows that exist, so an upgrade fails if a hand-written project has another kind (set it to `project`
    first); the SQLite triggers guard only later writes and leave such a row as it is.
  - For editions: the new event `Event::ProjectKindChanged { org, project, kind, by }` (`project_kind_changed`),
    announced after `ProjectRenamed` when a request does both.
- The organisation and account exports list each project's `kind` and `org_visible`.
- Copying a project: `POST /api/projects/{id}/copy` `{name, kind?}` makes a new project in the same
  organisation, owned by the caller, from the source's folders and live documents (current content only; no
  history, versions or members). Assembly pins to a copied document at the copied seq follow it to the
  copy; others are kept, except pins into a project the caller cannot open, which are dropped (below).
  Blobs are shared by hash. At most 1000 documents, 1000 folders and 512 MiB (422), 2 copies at once per
  server and 1 per organisation (429), 409 when the project changed or a document went during the copy.
  See "Copying a project" in `docs/protocol.md`.
  - A pin in a copied assembly whose part is a document of a project the caller cannot open (and not of the
    source) is dropped: the component stays, without its `ref` (openswx shows it as "Not available"), and
    the copy holds no reference into that project, so its owner can still delete it. The answer's new
    `pins_dropped` counts them; the answer and every error say nothing else about that project. A component
    with no pin can be moved, renamed, removed, written with the whole list and restored by an undo; giving
    it a `ref` is checked like any other pin, and a new component still needs one.
  - `pins_to_source` now also counts pins into the source's deleted documents, as the source's deletion does.
  - The caps are checked on two counts (a new `Store::project_sizes`) before the rows are listed, and before
    `Quota::MoreDocuments(n)` is asked, so `n` is at most 1000 and a project far over the caps is refused
    without reading it (422 now comes before 402 for a project both over the caps and over a quota).
  - For editions: `Quota::MoreDocuments(n)` is new, and a paid edition's `quota` must judge it (a copy asks
    it after `Quota::Projects`); `Event::ProjectCopied { org, project, from, documents, by }` follows
    `ProjectCreated`.
- Seams for editions with extensions (an extension is a separate program that calls `oswx_serverd::run`;
  the open server is unchanged without one):
  - The refusing and notifying hooks of `Extensions` (`may_add_member`, `member_added`, `member_removed`,
    `before_org_delete`, `quota`, `on_event`) take a `Context` (account, session hash, address, `User-Agent`,
    `x-oswx-client`, request id; `cli` for a command line action). Every answer but a panic's 500 carries `x-request-id`
    (32 lower-case hex characters, made per request; the request's own is ignored). A client may send
    `x-oswx-client` (`openswx/0.9`).
  - A refusal can answer its own status (400 to 499) with `detail` `{code, message, url?}` instead of 402 and
    a string (`Refusal`); the object may gain keys later. `GET /api/me` and `GET /api/server` may carry keys
    an extension adds (the server's own keys win in `/api/me`; the extension's win in `/api/server`).
  - Routes in groups with their own body limit (up to 64 MiB) and time limit (1 to 600 s); `ext_db`, SQL
    access to an extension's own tables (its own transactions and reads); migrations with a scope
    (`Migration { id, scope, sql }`); `Everywhere::ext` and `on_bus` / `on_bus_gap` for messages between
    nodes (at most once, 64 handled at once per node, payloads not authenticated: a nudge, never proof);
    `AppState::jobs().run_once`, named jobs that run on one node of a cluster at a time (only writes made
    through `JobLease::fence` are exclusive; other work is at least once; take-over needs clocks within the
    cluster's skew allowance); `Extensions::start`; `oswx_serverd::run_with` to add commands; the `testing`
    feature of `oswx-server` (a real server per test).
  - An extension route that must look like a 404 needs a fallback of its own: the server's 405 for a wrong
    method is outside an extension's layers.
- For an edition's own sign-in (the operator console): `routes::auth::check_password` (the checks and limits of
  `POST /api/auth/login`, without starting a session), `sessions::issue` (starts a session with a label and a
  lifetime) and `sessions::end` (ends one on every node, closing its documents 4401), and `ApiForm`, a
  form-encoded request body read with the same bounds as `ApiJson` (415 for another content type, 422
  `the form could not be read` when it does not parse or is not UTF-8, 422 for the zero character).
- `GET /api/admin/users?email=` and `PUT /api/admin/users/{user_id}/disabled` (server admins): find an
  account, disable or enable it. A disabled account cannot sign in, its sessions end and its open documents
  close 4401. The commands `openswx-collab-server disable-account <email>` and `enable-account <email>` do
  the same from the command line. New events: `AccountDisabled`, `AccountEnabled`, `ServerAdminGranted`,
  `PasswordSetByOperator`.
- A fifth migration, `0005_ext_scope_jobs`: `job_leases` (which node runs a named job, fenced by epoch),
  `server_locks` (named locks that serialise a decision across nodes) and `extension_migrations.scope`.
  Every migration from `0005` states its scope on its first line (`-- scope: both`, `directory` or `region`),
  the same in both dialects.
- Several servers on one PostgreSQL database are ready: `PgBus` carries what a server tells the others
  (close connections, forget sessions, tell a room's clients, who is online) over `LISTEN`/`NOTIFY` on the
  channel `oswx_bus`, so a revocation reaches every server at once instead of after its 30 s backstop. One
  cluster per database. It is at most once: a message over 7,000 bytes is not sent, one that is lost (a
  connection that dropped, a listener that fell behind) is made good by every server checking its sessions
  and roles again, and a server whose listener lost its connection does that as soon as it is back.
  The one message that can be long, `reference.update` for an assembly with many components pinned to the
  part, is sent as several messages (each lists some of the components; together they list all).
- `deploy/docker-compose.rust-cluster.yml` and `deploy/Caddyfile.cluster`: two servers, PostgreSQL, Garage
  and Caddy, which health-checks `/api/ready` and so stops sending clients to a server that is stopping;
  `stop_grace_period` 20 s, the port is `HOST_PORT` (8787). `tools/check_deploy_rust.py` checks it.
- A server that dies without a stop is taken over: its documents are free to the next server a client
  reaches within `OSWX_COLLAB_NODE_DEAD_AFTER` + 2 s (7 s by default), a client relayed through another
  server is closed 4410 as soon as the holder is no longer alive, and nothing acknowledged is lost.
- A document whose journal could not say whether a change was stored opens again after 100 ms, then 200
  ms and so on up to 5 s while it keeps failing, instead of at once (forgotten after 60 s).
- `OSWX_COLLAB_ACCESS_RECHECK` (default 30 s) now does what it says: every server reads again the session
  and role of every open document connection and closes the ones whose access ended (it was documented
  but not run).
- A server of a cluster that is told to stop drains first: for `OSWX_COLLAB_DRAIN_GRACE` seconds (0 to 300,
  default 5) it goes on serving, its row says `draining` (the others still count it alive and relay to it),
  `/api/ready` answers 503 `this server is stopping` and it opens no room it does not hold (a client for
  another document is closed 4410 `this server is stopping; reconnect`). Then it hands its documents
  over: each room settles the changes in flight, writes its snapshot and releases its lease, and only then
  closes its clients 4410 with the same reason, so they find the document free on the next server at
  once; what the node told of who is online is taken back before it ends. `OSWX_COLLAB_SHUTDOWN_TIMEOUT`
  counts from the end of the grace; Docker's `stop_grace_period` must cover both (see "Stopping" in
  `docs/self-hosting.md`). A server with no cluster secret does not drain and stops as before (1001).
- Several servers relay a client to the server that holds its document: a client may connect to any
  server, which carries the WebSocket to the holder (the `hello` as it came, closes with their code and
  reason, back-pressure from a slow client to the holder). A holder that cannot be reached or goes quiet
  closes the client 4410 (`the document is open on another server; reconnect`); `moved` / 4410 now means
  the document could not be relayed. Needs the cluster secret; list the servers' private network in
  `OSWX_COLLAB_TRUSTED_PROXIES`.
- `POST /api/documents/{id}/restore` on a server that does not hold the document is forwarded to the one
  that does (its answer, refusals included, comes back unchanged; 503 `busy` when it cannot be reached;
  504 `outcome_unknown` when it timed out or failed after the request was sent: the restore may have been
  done, so reload the document).
- Who is online in a document is shown whichever server holds it: servers publish their rooms' lists to the
  others (with a cluster secret only), refreshed every 30 s and dropped for a server that is not alive.
- Limits on sign-in, password reset and OAuth start that every server of a cluster counts alike: per network
  (an IPv4 /24 or IPv6 /64: 100 failed sign-ins in 10 minutes, 20 while the alarm is on; 20 reset requests
  an hour), per client address for OAuth start and link (600 in 10 minutes), and per account 100 failed
  sign-ins from networks it has not signed in from (C1: 429 `too many failed sign-ins: reset your password,
  or sign in from a network you have used before`, no `Retry-After`; a sign-in from a network used in the last
  90 days, up to 20 remembered, bypasses it; L2 is counted there but not enforced, and L1 and N1 still apply).
- 429 answers from the sign-in, reset and OAuth limits carry `Retry-After` (the wait in seconds; exact except at a bucket boundary or across clock skew), except C1.
- `OSWX_COLLAB_SIGN_IN_ALARM` (1 to 1000000, default 300): failed sign-ins in ten minutes over all accounts
  at which the per-network limit tightens; metrics `oswx_collab_sign_in_alarm`,
  `oswx_collab_sign_in_failures_total` and `oswx_collab_rate_limited_total{limit}`.
- A node of a cluster may name the client it forwards for (`x-oswx-client-address`), believed only with the
  cluster's secret (`x-oswx-cluster`); anyone else's copy of either header is ignored.
- `OSWX_COLLAB_CLUSTER_SECRET`, `OSWX_COLLAB_NODE_ADDRESS` and `OSWX_COLLAB_NODE_DEAD_AFTER` (4 to 60 s,
  default 5), and a start guard: a server refuses to start while another is alive on its database, unless
  the database is PostgreSQL and the cluster secret and address are set, and refuses a server with another
  `OSWX_COLLAB_NODE_DEAD_AFTER`. The "listening" log line names the node.
- Servers keep a heartbeat in the database. A server that loses it (its row lapsed, or, with a cluster
  secret, the database did not answer for `OSWX_COLLAB_NODE_DEAD_AFTER` minus 2 s) closes its documents with
  4410 and takes new ones once it is back; a server that stops marks itself stopped. On PostgreSQL the
  heartbeat has a connection of its own (one more per server). On a database that takes one server (SQLite,
  or PostgreSQL without a cluster secret) a slow write or a database stall shorter than
  `OSWX_COLLAB_NODE_DEAD_AFTER` never closes documents (only a heartbeat found lapsed does).

### Fixed
- A relay to a node at an `https://` address no longer panics (and leaves its socket open): its TLS settings
  name the `ring` provider and trust Mozilla's roots and the machine's, and a forwarded restore trusts the
  same roots. Every exit of a document connection (a panic included) now closes it.
- A conflict-index snapshot with an empty, over-long, `$list` or `~`-prefixed path segment is refused at load
  instead of being accepted.
- A relayed connection clears its take-over at the connection limit once the holder has welcomed it, and the
  relay pings a holder only when it has sent nothing for 2 s.
- With a cluster secret the start-up check of open files counts the second socket of each relayed client.
- A server forgets that another server left the cluster after a minute (it kept the last 1,024 for ever), and
  a relay to a holder that has come back is no longer closed 4410 because the holder was still marked as
  gone for up to a second.
- A server that registers again as it starts to drain no longer leaves its row saying `live`: the drain's
  write of `draining` waits for a registration that is writing the row, and none writes `live` after it.
- `docs/protocol.md` says that the pieces of a long `reference.update` stand alone (the bus is at most once:
  a lost piece is made good by the client's periodic `GET .../references`), and the test that the pieces
  fit the bus now uses the longest ids it takes, as wide as they are in its JSON text.

### Changed
- **For extension authors (breaking):** the refusing and notifying hooks (`may_add_member`, `member_added`, `member_removed`,
  `before_org_delete`, `quota`, `on_event`) take a `&Context` first; refusals are `Refusal`
  (made from a string it is the old 402); `routes` returns `Vec<ExtRoutes>`; `migrations` returns
  `Vec<Migration>`, not `(id, sql)` pairs, and both dialects must list the same ids and scopes
  (`check_migrations`). A hook that times out or panics before a change is still 409.
- A server that lost its place in the cluster (its heartbeat failed) now closes its clients and refuses new
  documents with 4410 `this server lost its place; reconnect` instead of 1011 `server_error`: reconnect at
  once, as for any 4410. `/api/ready` answers 503 `this server lost its place` meanwhile.
- `moved` / close 4410 now also means a document open on another server could not be relayed (it is no longer sent just because another server holds it).
- Sign-in, reset and OAuth-start limits are kept in the database, not in memory, so every server shares them
  (a restart no longer forgets them); the old in-memory OAuth limiter is gone. A limit can let one attempt
  more than its maximum through per bucket boundary, or within the clock skew between servers. A database
  error while counting refuses the request. Over the table's row cap, new L1, L2 and R1 keys are neither
  recorded nor enforced.
- A refused sign-in costs the same time for any address, with or without an account.
- A fourth migration, `0004_rate_limits`: `rate_counts` (keys are HMAC-SHA256 hashes; `key` is `VARCHAR(64)`,
  not `CHAR(64)`), `users.failed_sign_ins` (`BIGINT`, not `INTEGER`) and `sign_in_networks`.
  `sign_in_networks` is personal data, kept 90 days and erased with the account.
- The limits' hashes (address, client, network, node id) are keyed with HMAC-SHA256, with a key that is never
  stored in the database: derived from `OSWX_COLLAB_CLUSTER_SECRET` when it is set (every node agrees), else 32
  random bytes kept in memory, so that a copy of the database cannot be used to recover addresses or networks
  by guessing. Without a secret, counts and known networks start afresh when the server restarts; changing the
  secret does the same. Without a secret `reset-password` can no longer lift the running server's L2 count
  (it expires within the hour). New dependency: `hmac` (already in the lock file through sqlx).
- A sign-in with Google or GitHub that ends in a session counts as a successful sign-in for the limits: it
  clears the account's failed sign-ins (C1) and the email's L2 count and the L1 count of that email with the exchanging client's address, and makes the client's
  network known to the account (a refused or failed callback clears nothing).
- A completed password reset (link or `reset-password`) lifts the hourly sign-in limit (L2) on the address and the
  account's C1 count, and the ten-minute limit only for the client completing it; other clients' counts expire
  within ten minutes.
- Internal: closing connections, forgetting cached sessions and telling a room's clients now go through
  `AppState::everywhere()` and a `Bus` (in one process, `LocalBus`), so that another server can be told too.
- A room gives its document back (its lease) when it ends, so that another server can open it at once. A
  document held by another live server is answered `moved` (close 4410) on the WebSocket and 503 on a REST
  restore.
- A third migration, `0003_nodes` (the servers sharing a database).
- Dependencies: tokio-tungstenite 0.30, rustls 0.23.48 and seven patch releases.
- sqlx 0.9 (SQLite 3.54 bundled; fixes RUSTSEC-2026-0459). Building the server needs Rust 1.94 or later, and so does building
  `openswx-collab-core` from its sdist (`oswx-core` and `oswx-core-py` share the workspace's rust-version).


## 0.2.0 - 2026-12-13

The Rust server and protocol version 2.

The server is rewritten in Rust (`crates/`): one program, `openswx-collab-server`, on SQLite and files in a
folder for a self-hosted install, or on PostgreSQL and an S3-compatible bucket. A change now costs work in
proportion to the change, not to the document, and the server keeps up where the Python server fell
behind. **Protocol version 2 is a clean break**: version 1 clients (openswx 0.5 and earlier) are refused with
close code 4426 and keep using the Python server (0.1.x, still in this repository); openswx 0.6 speaks
version 2. A Python server's database is not opened by the Rust server, and there is no import.
`docs/protocol.md` is rewritten as the contract; `docs/self-hosting.md` describes the new settings.

### Protocol 2
- WebSocket frames are binary MessagePack maps with a `t` field. REST stays JSON. Wire test vectors are
  in `crates/core/vectors/`.
- Documents are edited at any depth: a **keyed list** (any list of maps with distinct ids: `features`,
  `components`, `mates` and lists inside parameters alike) travels as `{"$list": [[pos, item], ...]}` and
  is addressed by id. Five operations, `set`, `unset`, `insert`, `remove` and `move`, with positions
  instead of whole-list reordering. Two edits conflict only when one writes what the other wrote, above or
  under it, or removes what the other `reads`; edits to different parameters of one feature both go in.
- Ids are made by the client, `<user id>.<client id>.<counter>`, so features can be created offline;
  `ids.reserve` is gone. Feature names are checked at the end of a change (`name_taken`).
- `change` carries `reads` and `depends`. Rejection codes: `stale`, `locked`, `dependency`, `name_taken`,
  `id_taken`, `invalid`, `missing_blob`, `read_only`, `too_old`, `server_error` (not stored: send it
  again). A resend of a stored change id is answered with its seq, however old; an `accepted` for a change
  already settled is a no-op and never moves the client's seq backwards. A client receives its own change
  as an event in a catch-up, or when it became durable before it was resent after a reconnect or takeover.
- Undo is an ordinary change with `undo_of`, judged with the inverse the server stored; revert of anyone's
  change from history is `change.revert`.
- Locks on any path (`lock.acquire`, `lock.result`, `lock.release`, `lock.changed`), with quotas and a
  rate per connection; a lock on a list and locks on its items do not exclude each other. Lock frames may
  name peers a client fell behind on.
- Presence and drafts are relayed at most every 50 ms per document, each peer's latest, several at once
  in `presence.batch`. For a client that does not read fast enough, peer, presence and draft frames are
  dropped instead of closing it, and it is then sent `peer.list` (every peer as now, the recipient
  included, no drafts, presence up to 1 MiB; the rest follows). A reader that stops reading altogether is
  closed (4408): at most 30 s + 4 MiB / 16 KiB/s (under 5 minutes) after it stopped taking frames, plus
  the time of anything it was handed since. A draft may arrive up to a tick after the change that ends it.
- New close codes: 4410 (the document was reloaded or moved, or its room stopped unexpectedly: reconnect
  and resend) and 4429 (too many document connections for the account, or `server_full` for the
  server). A connection may have at most
  2,000 unanswered changes (4408).
  A client frame may hold at most 1,000,000 values; only a `change` may be longer than 512 KiB. Messages
  waiting behind one of the connection's own that the server is still working on: at most 1,024, or
  4 × `max_change_bytes` (4408).
- Clarified in `docs/protocol.md`: `client_id` is one per installation, kept across runs (8 to 64 of
  `[A-Za-z0-9_-]`), never on two running connections of one document; an `accepted` at or below the
  applied seq changes nothing in the document, but takes a still pending change out of the queue; undoing
  or reverting a change older than the kept history is `invalid`, not `too_old`; an undo of a change the
  history still holds, sent with a `base_seq` older than that history, is `too_old` (it was `invalid`).
- A connection whose change the journal refused as a duplicate (a race; its seq is then looked up) hears
  every seq in order meanwhile: changes made durable while it waits for that answer reach it behind the
  answers to the changes it sent after the duplicate, not ahead of them.
- Assemblies: `GET .../references` reports the versions at a pinned seq (`pinned.versions`, to be
  preferred over a component's own `ref.version` label).
- Moving a document to a newer format: `welcome` carries the document's `format_version` and, for an
  editor whose `hello.format_version` is newer (and at most 2^31 - 1), `upgradable: true`. Such a client
  sends an upgrade, a `change` carrying `format_version` (1 to 2^31 - 1, its own) whose result has that
  top-level `version`, made on the current head (`stale` otherwise). Once durable, the document's
  `format_version` is the new one (written in the same transaction as the journal row) and every other
  connection is closed with 4403; clients at the old format then rejoin read-only, and a change of theirs
  decided after the upgrade is refused `read_only`. Any other change, revert or restore that writes
  `version` is `invalid` (a restore to a state from before the upgrade says it is in an older file
  format). A resend of a stored upgrade, or of a stored change from a client now read-only, is answered
  with its seq whatever the new `welcome` allows, also when the room has to look the id up in the journal.

### Added
- Subassemblies: a component may point at another assembly of the same organisation, pinned to a state of
  it as to a part's. Choosing an assembly state is refused when its tree holds a state of the assembly
  itself (`that assembly uses this one`; an older state of it may be inside another assembly), would nest
  more than 16 levels (`that assembly is nested too deeply to use here`), or holds more than 4,096
  distinct assembly states (`that assembly is too large to check`); the access failures all say `there is
  no part or assembly you can use at that state`. The trees are read from `assembly_ref_history`, one
  level at a time: at most 32 statements a level (128 states each) and 15 levels, so up to 480. `GET
  .../references` gives each document the caller can open its `kind` (`part` or `assembly`); `GET
  .../used-in`, `reference.update` and the 409 on deleting what assemblies use (now "part or
  subassembly") work for subassemblies as for parts. Direct components only.
- Component and mate names are unique within their list, as feature names are: two components (or two
  mates) with one name are refused `name_taken`, while a component, a mate and a feature may share one.
  Duplicates a document already holds are left alone. `change.rejected` carries `list` (`features`,
  `components` or `mates`) with `name_taken`.
  The engine's `NameTaken` event and the wheel's `name_taken` event carry that `list` too: the list the
  clash was found in, or the frame's when the engine cannot find it.
- A component's `ref` is one value for conflicts: two concurrent re-pins of one component conflict (the
  second is `stale`) whichever of `document`, `seq` and `version` each writes, so they can no longer mix
  into a pin neither chose. `Rules` gains `atomic` paths (`Rules::openswx()` declares `components/*/ref`)
  and `Rules::conflict_writes`; `decide` checks and records a write under an atomic path as a write of it.
  The client engine never shows a pending re-pin's fields merged over someone else's re-pin of the same
  component: when another client's change writes at, under or above an atomic path that a pending change
  writes in, that change (certain to be refused `stale`) is rolled back at once with what depends on it,
  with a `Refused` event (`stale`, the conflict on the atomic path) after the `Remote` one; if it went
  out, the server's later `stale` is taken quietly. A welcome carrying the whole document does the same
  for a pending change writing in an atomic path whose value there is neither the confirmed one nor one
  the client's own pending changes gave it, rolling back what depends on it too (a dependant taken
  meanwhile, its answer lost with the connection, is then reported refused though the document shows it).
  A pending change writing a field of a `ref` depends on an earlier pending change writing another field
  of the same `ref`, so refusing the first (`invalid`, say) rolls back the second too. Locks follow the
  same atomic paths: a lock at or under a component's `ref` excludes another client's lock at or under it
  and stops their writes anywhere in it (a lock on `ref/seq` now stops a `set` of `ref/document`).
- An assembly's per-user keys are protected like a part's: `large_assembly_mode`, `mate_counter` and
  `active_alternate_position` join `rollback`, `active_config`, `display_state`, `journal` and `name`, and
  so does the nested `explode.active` (`PROTECTED_PATHS`; `is_protected(path)`). They are stripped when a
  document is created, cannot be locked, and any operation that writes one, including a `set` above
  `explode.active` whose value holds it, is refused (`error` `bad_message`, `explode.active cannot be
  changed`). `diff` and the engine's `local_change` leave them alone at any depth, and the wheel exports
  `PROTECTED` (the paths a client never writes: each key as a one-segment path, then
  `("explode", "active")`; the per-user ones are kept locally, `next_id` and `counters` by the server).
  Stored changes are read back with the same rule, so a journal row accepted before this change that
  writes `mate_counter`, `large_assembly_mode`, `active_alternate_position` or an `explode` holding
  `active` now fails replay as damaged. Only unreleased (0.2.0 development) test deployments can hold
  such a row: start them on a fresh database.
- The client engine, `oswx_core::client::Engine` in `oswx-core` (`crates/core/src/client/`): the sync rules
  of protocol 2 for a client, with its offline queue, resends, undo and revert, and restart from saved
  state. The wheel `openswx-collab-core` (`crates/core-py`, Python 3.11 and later, module
  `openswx_collab_core`) gives it to Python, so openswx does not reimplement the rules; wheels for Linux
  (x86_64 and aarch64), Windows (x64) and macOS (arm64 and x86_64) and an sdist are built in CI and, with
  `PYPI_PUBLISH` set, published to PyPI on a release tag. A server frame the engine cannot follow (operations
  that do not apply, a seq that skips one) gives a `desync` event instead of stopping it: it keeps its
  pending changes and asks for the whole document at the next `hello`. A local change, undo or redo whose
  `change` frame would be over 8 MiB or hold more than 1,000,000 values is refused (`ValueError`) and
  recorded nowhere. A read-only welcome holds the pending changes (nothing is sent; the `welcome` event
  carries `read_only` and `pending`), and `discard_pending()` gives them all up at once. `disconnected()`
  makes changes made offline wait for the next welcome. In Python, `EngineStopped` and
  `StateVersionError` (both `RuntimeError`) tell an engine stopped by an internal error and saved state
  from a newer version apart; the package README states the app's side of the contract.
  `Engine.can_undo` and `Engine.can_redo` say whether an undo or redo would make a change now, and the
  module function `diff(old, new)` returns the operations taking one document to another, in the form
  `receive` returns them (for re-applying a refused edit).
  `Engine::upgrade` (`Engine.upgrade` in Python) makes and sends an upgrade while the welcome offers one
  and nothing is pending; its acceptance ends read-only, and it clears the undo history. The `welcome`
  event carries `upgradable`; `can_upgrade` and `read_only` say what the engine may do now. In Python a
  `format_version` that is a `bool`, not an `int`, or outside 1 to 2^31 - 1 is a `ValueError`.
- Folders in projects (`/api/projects/{id}/folders`, `/api/folders/{id}`; documents get `folder_id`).
  `DELETE /api/folders/{id}?contents=delete` (project owners, as for a single document) deletes the
  folder, the folders inside it and every document in any of them, for everyone in the project, in one
  transaction (409 as for a single document if assemblies elsewhere still use a part in it); open
  connections close 4404 and a `document_deleted` event is emitted per document. Without the parameter (or
  with `contents=move`) the contents move to the parent as before; any other value is 400.
- `GET /api/ready` (database, storage and journal), `GET /metrics` (Prometheus, behind
  `OSWX_COLLAB_METRICS_TOKEN`), JSON logs (`OSWX_COLLAB_LOG=json`), `OSWX_COLLAB_LOG_LEVEL`.
- `GET /api/me/providers`, `POST /api/me/providers/{name}/unlink`, `POST /api/auth/oauth/link/finish`.
- Settings (all `OSWX_COLLAB_*`; `--help` lists every setting with its default): `DATABASE_POOL`,
  `DATABASE_JOURNAL_POOL`, `DATABASE_LOCK_TIMEOUT`, `DATABASE_JOURNAL_LOCK_TIMEOUT`, `S3_PATH_STYLE`,
  `BLOB_IDLE_TIMEOUT`, `UPLOAD_MEMORY`, `MAX_BLOB_UPLOADS_PER_ORG`, `MAX_BLOB_UPLOADS_PER_USER`,
  `MIN_UPLOAD_RATE`, `UPLOAD_RATE_GRACE`, `UPLOAD_TIME_LIMIT`, `UPLOAD_TIME_RATE`, `TRUSTED_PROXIES`,
  `REQUEST_TIMEOUT`, `WRITE_TIMEOUT`, `SHUTDOWN_TIMEOUT`, `MAX_CONNECTIONS` (at most 65,536),
  `MAX_CONNECTIONS_PER_ADDRESS`, `MAX_LARGE_BODIES`, `MAX_MAIL_SENDS`, `MAX_EXPORTS`, `METRICS_TOKEN`,
  `LOG`, `LOG_LEVEL`, `PASSWORD`.
- `deploy/Dockerfile.rust` and `deploy/docker-compose.rust.yml` (SQLite), with
  `docker-compose.rust-postgres.yml` (PostgreSQL) and the existing `docker-compose.s3.yml` (Garage) on top;
  `tools/check_deploy_rust.py` checks them, and with `--docker` builds and runs each. The image's base
  images are pinned by digest. Building needs Rust 1.89 or later (`rust-version`).
- Releases of the Rust server: binaries for Linux x86_64 and aarch64 (static, musl), Windows x86_64 and
  macOS arm64 and x86_64, each with a `.sha256`, and the image `ghcr.io/dukeofcheese/openswx-collab-server`
  (amd64 and arm64) tagged `<version>` and `<major>.<minor>`. The image's `latest` stays on the Python
  server 0.1.x until openswx's client speaks protocol 2. The release build uses thin LTO and is stripped.
  The dependencies are checked by cargo-deny (`deny.toml`: advisories, licences, sources) on every pull request.
- Extensions (`crates/server/src/ext.rs`) replace `hooks.py`: a paid edition is a crate that depends on the
  server library and calls `oswx_serverd::run`; its migrations are `(id, sql)` pairs for each database. An
  extension's refusal answers 402; one that does not answer within 5 s, 409.
- The load generator (`crates/loadgen`) speaks both protocols; results in `bench/results/README.md`.

### Changed
- Every change is written by one journal writer, in batches, before it is acknowledged; a document judges
  its next change while the previous one is being written. A document is held by one node under a lease
  fenced by epoch, ready for several machines later. If the outcome of a write is unknown, the document
  reloads and its clients reconnect (4410) and resend; nothing acknowledged is lost.
- Snapshots are written in the background, from durable versions only; loading a document reads one
  snapshot and the journal after it.
- Blobs are hashed and stored as their raw bytes (zstd-compressed in storage), streamed both ways.
- Requests that change an organisation's data run one at a time per organisation, queued in the server
  (at most 64 waiting, 10 s each; then 503 "the server is busy; try again"). On PostgreSQL a request that
  loses to another, or waits 5 s for its lock, answers 409 "try again"; one that finds no connection, 503.
- Deleting a project or an organisation is two steps: it is gone for everyone at once, and its rows and
  files are removed in the background, a chunk at a time, resuming after a restart; what cannot be
  removed yet, or listed, is tried again later, waiting twice as long after each failure.
- Email is sent after the commit; `emailed: false` in an invite's answer may also mean "still on its way",
  or that the organisation (50 an hour) or the account (200 a day) has had as many invites emailed as it
  may. An organisation has at most 1,000 open invites (409 beyond).
- Exports: organisation exports and account exports have a pool of places each (`MAX_EXPORTS` of each,
  default 2), and a client that reads an export more slowly than `MIN_UPLOAD_RATE` on average (after
  `UPLOAD_RATE_GRACE`) loses it, as one that stops reading does.
- An extension's quota hook is asked for `Members` (with the seat hook) and for `BlobBytes` before a blob
  that is not stored yet is uploaded (its declared size, or `MAX_BLOB_BYTES` without one).
- `GET /api/ready` gives its answer again for a second and checks once at a time; it logs why the server
  is not ready when that starts, then at most once a minute.
- Sessions and roles are dropped on the event that ends them (sign-out, password change, role change,
  deletion) as well as by a 30 s check; a session that expires while connected closes and releases its
  locks at once.
- Settings are checked at start: a value that cannot be read stops the program with a message that names
  the variable; booleans must be one of the known spellings. `db-status` exits 1 on a missing SQLite file
  (it creates none), a database written by a newer version or one it cannot reach; an empty database
  exits 0 with "database at none". `serve` migrates before it listens. SIGHUP stops
  the server like SIGTERM.
- Two uploads of one blob at once both succeed on stores (Garage) that answer the later completion with
  `NoSuchUpload`: the blob's key names its content, so the one already stored is kept.
- A second migration, `0002_assembly_ref_history`: the history of every assembly's component references
  (which document and state each component pointed at, for which states of the assembly), written with
  the references themselves; references already there start at the assembly's state 0.

### Removed
- `OSWX_COLLAB_MAX_BLOB_UPLOADS`: replaced by `UPLOAD_MEMORY`; the server refuses to start while it is set.
- `ids.reserve` and server-issued feature ids and names; `next_id` and `counters` are no longer
  server-owned.

### Security
- lettre 0.11.26 and serde_json 1.0.157, for the advisories published since: SMTP command and header
  injection in the emails the server sends (RUSTSEC-2026-0665 to -0669) and stack overflow or unchecked
  JSON from untrusted input (RUSTSEC-2026-0649, -0650, -0659).
- A `$blob` reference in a change that is not a SHA-256 is refused `missing_blob` before any storage
  lookup, and the document's room does not remember it.
- Every REST body and WebSocket field has a type and a size limit; requests have time limits from head to
  answer, bodies a minimum rate, uploads a memory budget and a duration limit; connections are limited in
  all and per address (a full server replaces idle and never-finished connections, and keeps a reserve
  for `/api/health`).
- `X-Forwarded-For` is believed only from `OSWX_COLLAB_TRUSTED_PROXIES` and is read from the right; the
  Rust Compose file trusts its own fixed subnet, so a TLS proxy on the host gives each client its own
  sign-in limits.
- Sign-in attempts are counted before the password is checked, so parallel requests cannot get past the
  limit (10 in 10 minutes per email address and client); one email address also has 100 attempts an hour
  from anywhere. A completed password reset lifts both limits on the address, from every client, so
  that nobody can keep an owner who reads their mail from signing in; a reset whose commit failed with an
  unknown outcome leaves them as they were. Sign-in, reset and OAuth limits count an IPv6 client by
  its /64.
- Document connections may take at most `MAX_CONNECTIONS` less an eighth (and less at least 256), so that
  they cannot leave REST without connections; one more is closed 4429 with the `error` code
  `server_full`. A document whose room stops unexpectedly gives back the places of all its connections,
  those of clients leaving at that moment included.
- The Rust Compose file raises the container's limit on open files to 65,536 (Docker's soft default has
  been 1,024 since version 25); the server raises its soft limit to the hard limit at start and warns
  when that is below what `MAX_CONNECTIONS` needs, and when out of descriptors closes an idle connection
  for each one it cannot accept (logged at most once a minute).
- Invites are limited as a mail relay: 50 emailed an hour per organisation, 200 a day per account.
- The cost of stored password hashes is bounded and hashing runs off the server's main threads; logs never
  hold a token, password, invite, login code or document content, and a panic is logged without its
  message.

### Performance
Measured with `loadgen` on one laptop (Windows 11, i7-11800H), with the scenarios of the Python baseline
(`bench/results/README.md`; service time p50 / p99 in ms, median runs):

| Scenario | Python 0.1.2 (SQLite) | Rust, first runs (SQLite · PostgreSQL) | Rust after the follow-up (SQLite · PostgreSQL) |
|---|---|---|---|
| 10 editors in one document | 5.1 / 9.7 | 18.6 / 21.6 · 17.2 / 18.8 | 1.7 / 3.4 · 1.8 / 3.4 |
| 100 editors in one document | 532 / 590 | 19.2 / 34.6 · 17.7 / 20.0 | 2.3 / 9.7 · 2.2 / 4.6 |
| 200 editors in one document | 1,851 / 3,152 (104 of 400 edits/s) | 16.7 / 39.6 · 15.7 / 23.2 | 3.7 / 18.0 · 4.2 / 10.5 (all 400/s) |
| 200 documents x 3 editors | 1,637 / 4,497 (337 of 600 edits/s) | 19.1 / 48.8 · 18.7 / 21.9 | 3.1 / 23.8 · 2.8 / 7.1 (all 600/s) |
| 2,000 idle peers in one document | failed (all dropped) | 1 of 3 runs dropped peers; about 690 CPU-s, 700 MB | none dropped; 12 to 15 CPU-s, about 390 MB |
| 10,000 connections on 2,000 documents | not run | p99 1,165 · 186; about 1.8 GB | p99 66 · 105; about 520 MB |

The follow-up removed a timer wait from the journal writer (about 15 ms on Windows), relays presence once
per tick with soft frames for slow readers, cut a connection's memory from about 170 KB to about 21 KB
(an 8 KiB WebSocket read buffer), and opens the PostgreSQL pools' first connections at start (the first
open of a document on PostgreSQL takes 16 to 64 ms instead of 52 to 109). The proposed 20 ms p99 at 10,000
connections is still missed on this machine, and Linux was not measured.

## 0.1.2 - 2026-11-24

A faster server: each message is encoded once for everyone, big documents no longer hold up the others, and a
client is no longer dropped after receiving one very large message. The protocol is unchanged (version 1).

### Changed
- The server does less work per message: a change, cursor or preview is encoded once for everyone in the
  document instead of once per person.
- Large documents no longer hold up everyone else in them: saving a snapshot, loading one, and downloading a
  document's current content happen off the server's main loop, and the current content is no longer copied
  first.
- Reconnecting reads only what it needs from the history, a change that uses several imported bodies checks
  them all at once, and the list of organisations counts members in one query however many there are.

### Fixed
- A client that had just received one very large message (a welcome with a big document) could be dropped
  as "too slow" by the next small message. Only what waits behind a message counts now.

## 0.1.1 - 2026-11-24

The document list says who is in each document right now, for openswx's Home page, and the password-reset page
is fixed. The protocol is unchanged (version 1); openswx 0.3 and 0.4 work with this server.

### Added
- `GET /api/projects/{id}/documents` says who is in each document right now: `online` (name and
  colour, one entry per person, at most 8) and `online_count`.

### Security
- The password-reset page no longer writes the token from its address into the page (a crafted link
  could run script there). The page reads the token itself, and is never cached.

## 0.1.0 - 2026-11-23

The first release: the server and the protocol. The openswx side (the in-app toggle, sync and live
cursors) is not released yet; it is being built on openswx's `dev/openswx-collab` branch.

### Added
- The wire protocol (`openswx-collab-protocol`): id-keyed operations on features, components and mates,
  `diff` / `apply`, and the WebSocket messages. Protocol version 1.
- Accounts: email and password, sign-in with Google or GitHub for desktop apps, sessions, invites.
  The first account on a server is its admin; everyone else joins by invite unless registration is opened.
- Organisations with owner / admin / member roles, projects with owner / editor / viewer roles.
- Cloud documents: turn a part or an assembly into a shared document; large imported bodies travel as
  content-addressed blobs.
- Live editing: the server orders changes, refuses conflicting ones and says who got there first; feature
  locks with a grace period across short disconnects; server-issued feature ids and names; catch-up after a
  reconnect; cursors, selections, active tools and in-progress previews relayed to everyone in the file.
- History: every change with its author; per-user undo and revert of any change; rebuild failures pinned on
  the change that caused them; named versions; restore to any point.
- Assemblies: components use parts by reference, pinned to a point of the part's history; where-used;
  a notice when a part gets a newer named version.
- Storage on SQLite or PostgreSQL, with files in a folder or an S3-compatible bucket; Dockerfile and
  Compose files.
- Extension hooks (`hooks.py`) for what a hosted service adds on top, such as seat limits.
- Database migrations (Alembic): the server upgrades its database on start; `openswx-collab-server migrate`
  and `db-status` for operators who turn that off.
- Deleting your account (your work stays with the organisation) and exporting your data; deleting an
  organisation with everything in it, and exporting it as a zip.
- Optional email over SMTP: invites made for an address are emailed, and people can reset a forgotten
  password themselves.
