# Notes for coding agents

Read [CONTRIBUTING.md](CONTRIBUTING.md) first; its rules apply to you as to anyone. This file is what you
need to know to change this repository without breaking it.

## What this is

The collaboration server and wire protocol for [openswx](https://github.com/DukeOfCheese/openswx). The
openswx client lives in the openswx repository, not here. The server is a Cargo workspace (Rust, edition
2024); the Python server (`protocol/`, `server/`, `tests/`) is the released 0.1.x line, kept for openswx 0.4,
which speaks only protocol 1, and is changed only for fixes to that line.

- `crates/core/` (`oswx-core`): the document model and the client engine. No async, no I/O.
  - `client/`: `Engine`, a client's side of protocol 2 (offline queue, resends, undo, revert, restart
    from saved state), driven by frames in and out; the reference for what a client must do.
  - `value.rs` (documents: maps, plain lists, keyed lists; persistent, so a copy is O(1)), `path.rs`,
    `pos.rs` (positions in keyed lists), `limits.rs`.
  - `op.rs` (the five operations, `writes`, `removed`), `apply.rs` (apply with its inverse and the rules),
    `diff.rs`, `index.rs` (who last wrote what: the conflict index), `log.rs` (`decide`: judges a change).
  - `wire.rs`: protocol v2 messages (MessagePack), every field typed and bounded. `vectors/`: wire test
    vectors. `client/` (the client engine: the reference client behaviour), `tests/convergence.rs`
    and `tests/common/sim.rs` (the simulated clients and app around it).
- `crates/core-py/` (`oswx-core-py`): the engine for Python (PyO3, abi3, Python 3.11+), built by maturin as
  the wheel `openswx-collab-core` (module `openswx_collab_core`, Python part in `python/`). Its tests are
  Python (`tests/`, pytest); cargo does not run them. CI (`wheels` in rust.yml) and the release
  (`core-wheels`, `pypi-core`) build it.
- `crates/server/` (`oswx-server`): the server as a library.
  - `state.rs`: `AppState`, `app`, and `commit_then` (a commit and what follows it, in a detached task);
    `use_directory` makes a split server's state (and wires the sessions' grace).
  - `directory/`: a split server's accounts apart from its regions. `mod.rs` (the jobs, the checks of the
    two databases, the list of regions, the lock order), `events.rs` (`directory_events`, `push_event`),
    `index.rs` (which organisation is where, written through the outbox), `projection.rs` (a region's copies
    of accounts), `reconcile.rs` (organisations half made), `tail.rs` (a region applying what happened to
    accounts).
  - `room/`: one task per open document. **Every change to a document goes through `room/change.rs`**
    (judge, write to the journal, then broadcast). `conn.rs` (a connection's queue and writer; soft
    frames), `locks.rs`, `presence.rs`, `history.rs` (undo, revert), `rebuild.rs`, `people.rs`,
    `welcome.rs`, `lifecycle.rs` (unload, snapshots).
  - `client_addr.rs` (who the client is: the peer, `X-Forwarded-For` from trusted proxies, or the node
    forwarding for it; `network_of`), `limits.rs` (the sign-in, reset and OAuth-start limits, counted in
    `rate_counts` so every node counts alike; **the numbers live there**, docs quote them).
  - `relay.rs` (a client's WebSocket carried to the node that holds the document), `forward.rs` (a REST
    call forwarded to the holder: restore; `holder_url`), `online.rs` (who is online in documents held by
    other nodes, published on the bus).
  - `bus.rs` (the `Bus` trait and `LocalBus`: how a node tells the others what to do), `pgbus.rs`
    (`PgBus`, the bus between machines: `LISTEN`/`NOTIFY`, at most once, at most 7,000 bytes),
    `everywhere.rs` (`Everywhere` and the bus listener, `recover` after a gap), `cluster.rs` (nodes,
    heartbeat, fencing, supervision of the node's parts, the start guard).
  - `journal.rs` (the one writer that makes changes durable, in batches), `lease.rs` (who holds a
    document, fenced by epoch), `hub.rs` (open rooms; drops connections whose access ended), `ws.rs` (the
    WebSocket handshake), `snapshot.rs`, `record.rs` (what a journal record holds; a restore's event
    travels with it as `record::Extra::Outbox`).
  - `routes/`: REST (accounts, organisations, projects, folders, documents, blobs, history, assemblies,
    leaving, and `project_copy.rs`, the route of `POST /api/projects/{id}/copy`).
  - Next to it in `src/` (not in `routes/`): `access.rs` (roles; `org_view` is the library rule: a member of
    the organisation views a visible library as viewer with no row, applied in `role_in_project`,
    `recheck_project` (an inline copy, keep both), `visible_projects` and `assemblies::Access::of`),
    `security.rs`, `sessions.rs` (the session cache; on a split server, its grace while the directory does
    not answer), `oauth.rs`, `mail.rs`: accounts and roles.
    `org_queue.rs` (writes one at a time per organisation), `purge.rs` (deletion's second step),
    `export.rs`, `uploads.rs`, `assemblies.rs`, `content.rs`, `project_copy.rs` (the copy's pure parts and
    reading phase: durable heads, pins rewritten (and those into projects the caller cannot open dropped),
    blobs shared).
  - `store/` (the `Store` trait, and `AccountStore` for accounts, sessions and the directory; `sqlite.rs`,
    `postgres.rs`, shared SQL in `sql.rs`), `blobs.rs` and
    `blobs/s3.rs` (files), `migrations/{sqlite,postgres}/` (the schema, embedded in the binary).
  - `serve.rs` (the serving loop: time limits, connection limits, stopping), `config.rs` (settings),
    `metrics.rs`, `admin.rs` (`migrate`, `db-status`, `region`, `create-admin`, `disable-account`,
    `enable-account`),
    `ext.rs` (`Extensions`: what a paid edition plugs in; the refusing and notifying hooks take a
    `Context`, and a refusing hook refuses with `Refusal`), `error.rs` (`ApiError`), `clock.rs`.
  - `outbox.rs` (events for the extension: written in the transaction of their change, then delivered in id
    order, at least once, by the job `outbox.events`).
  - `ext_db.rs` (an extension's SQL access to its own tables, on both databases), `jobs.rs` (named jobs
    that run once per cluster under a lease fenced by epoch; only `JobLease::fence` writes are exclusive),
    `accounts.rs` (disabling and enabling an account, shared by the route and the commands),
    `routes/admin_users.rs` (`/api/admin/users`).
  - `tests/`: integration tests, each with a real server (`tests/common/mod.rs`: `TestServer`, `World`,
    `Live`, a v2 client; with the `testing` feature it is also the crate's `oswx_server::testing`, for an
    extension's own tests). `hardening.rs` has the hostile-input pattern.
- `crates/serverd/` (`oswx-serverd`): the program `openswx-collab-server` (command line, logging, signals,
  exit codes). `run(ext)` is the whole program, for an edition's own `main`.
- `crates/loadgen/`: the load generator. Results: `bench/results/README.md`.
- `deploy/`: `Dockerfile.rust` and `docker-compose.rust*.yml` (the Rust server); `Dockerfile` and
  `docker-compose.yml` (the Python server); `docker-compose.s3.yml` (Garage, for either).
- `tools/`: `test_postgres_rust.py` (the server's suite on a throwaway PostgreSQL), `check_deploy_rust.py`
  (the Rust deployment files; `--docker` builds and runs them), and the Python line's tools.
- `docs/protocol.md` is the contract with the client. Keep it true: `crates/core/tests/protocol_doc.rs`
  fails when a message, field, structure, operation or code of `oswx_core` is missing from its tables, and
  `crates/server/src/protocol_doc.rs` when a close code or `error` code the server sends is; neither
  notices a row for something the code no longer has.

## Rules that are easy to break

1. **The server has no geometry kernel and does not depend on openswx.** It treats documents as data and
   never interprets a feature's type or parameters.
2. **A change is all or nothing.** In the room, a change is judged against the tentative head and handed
   to the journal; only when the journal reports it durable does the durable head move, then the change is
   broadcast and its sender told `change.accepted`. Nothing that can fail runs after that report. In REST,
   everything that can fail happens before the commit, and that includes the events: write them in the
   change's transaction with `outbox::record` (`outbox::record_all` for several, `outbox::record_account` for
   an account's), never in `commit_then`.
   What follows the commit (revoking connections, notices to open rooms, mail, the member hooks) goes in
   `commit_then` and must not be able to undo or fail the request; a request with nothing to follow commits
   with `AppState::commit`. `access::require_org` may ask the directory, so never call it inside a
   transaction; over the two databases, nobody who holds a lock in a region waits for one in the directory
   (but for registering and browser sign-in; the whole order: `directory/mod.rs`).
3. **State is shared between versions.** Documents, the conflict index and the room's heads are
   persistent values: a change makes a new version that shares what it did not touch. Never mutate one in
   place. If you add or change an operation, `writes()`, `removed()` and `apply()` must agree about
   everything it touches, or conflicts go undetected.
4. **Never trust a field a client sent.** Messages are rebuilt from known fields by `wire.rs`, operations
   by `op.rs`, REST bodies through `ApiJson`/`ApiPath`/`ApiQuery`/`ApiForm`; every field has a type and a size limit,
   and NaN, infinity, binary data and the zero character are refused. A new field needs both, and a hostile
   test beside the friendly one.
5. **Ids are bound to the user.** The server knows a connection as `<user id>.<client id>`, and new ids
   must start with it. Key per-client state on the connection's key, never on what `hello` carried.
6. **A project you cannot open does not exist for you**: answer 404, not 403, and never put its name in a
   message that other people receive.
7. **Tokens are stored hashed** (SHA-256). Never log a token, a password, an invite, a login code or
   document content; a panic is logged with its location only. `Debug` of anything holding a secret
   redacts it. An outbox row holds the client's address and user agent until it is delivered: log its id and
   kind only. The same for email and IP addresses: `rate_counts.key` and `sign_in_networks` hold
   HMAC-SHA256 hashes, keyed from the directory secret on a split server, else from the cluster secret (or a
   random key kept in memory), never stored in the database. They keep the text out of tables and logs but
   are **not anonymous** (whoever has the key can
   recover a /24 or an address by guessing), so `sign_in_networks` is personal data: kept 90 days
   (`limits::KNOWN_NETWORK_FOR`) and erased with the account (`ON DELETE CASCADE`). Do not describe them as
   anonymous.
8. **Every table change comes with a migration**, written for SQLite and for PostgreSQL in
   `crates/server/migrations/`, in SQL both read alike (`$n` placeholders, no dialect functions) unless the
   two files must differ. The tests compare the two schemas' columns, indexes and foreign keys; a CHECK or a trigger is not
   seen by that comparison and has a test of its own (`schema_0007`). Never edit a migration that has been
   released; add a new one. Every public migration from `0005` starts with the line `-- scope: both`,
   `-- scope: directory` or `-- scope: region`, the same in both dialects (a test fails otherwise). An
   extension's migrations are `Migration { id, scope, sql }`, the same ids and scopes for both databases.
9. **One node holds a document, and one cluster holds a region.** An open document, its locks, presence
   and recent change ids live in the memory of the node that holds its lease (`room_leases`, checked by epoch
   in every journal write). Several processes on one PostgreSQL database form a cluster (a cluster secret;
   never on SQLite). Another process sees or changes a node's memory only through the bus (at most once; the
   access recheck is the backstop) and the database. Anything another node must act on goes through
   `AppState::everywhere()`, never straight to the hub or the session cache. A node takes a lease only from a
   node that is not alive or that released it, and fences itself when its heartbeat lapses. A request that
   proves the cluster secret is never relayed or forwarded again. **A region is one cluster on its own
   database. Accounts, sessions and sign-in live in the directory, reached only through `AccountStore`. In a
   single-database server the directory is the same database. A node never reads another region's database,
   and nothing is relayed between regions. What another region must act on goes through `directory_events`.**
   Do not add anything that assumes another process can see or change that memory.

## Before you finish

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo clippy -p oswx-server --features testing --all-targets -j 2 -- -D warnings   # the `testing` harness
cargo test --workspace -j 2                     # SQLite; files in a folder and in an in-process S3
python tools/test_postgres_rust.py              # the server's suite on PostgreSQL
python tools/test_postgres_rust.py --split      # the same, every test server split (directory and region)
# the wheel's tests, after a change to crates/core-py or to the engine (a venv with pytest and msgpack):
maturin develop -m crates/core-py/Cargo.toml && python -m pytest crates/core-py/tests
```

(`-j 2` on a machine with 16 GB: a full parallel test build can run the compiler out of memory.) A change
to the sync core (`crates/core`, `room/`, `journal.rs`) also needs `crates/core/tests/convergence.rs` and
`crates/server/tests/convergence.rs` to pass, and `crates/server/tests/performance.rs` (ignored by default)
or a loadgen run when it could change speed. A change to `deploy/` needs `python tools/check_deploy_rust.py`
(and `--docker` where Docker is available).

The tests of two nodes (`two_nodes`, `takeover`, `pgbus` and the like) need PostgreSQL (they
return early on SQLite): `tools/test_postgres_rust.py` runs them.

For everything a client can send, write the hostile test as well as the friendly one. Update
`docs/protocol.md` and `CHANGELOG.md` with the change; `docs/self-hosting.md` with a setting.
