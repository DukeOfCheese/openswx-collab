# Project 4c, part 2: The directory split Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave and run the whole check on the merge before the next wave starts.

**Goal:** Accounts, sessions and sign-in can live in one database (the directory) while each region keeps its
organisations and documents in its own; a server with one database behaves exactly as today.

**Architecture:** The store's account methods move to `AccountStore`. With one database it is the same store;
split, it holds the directory's pool. What a region changes about membership goes to the directory through the
outbox. What the directory changes about accounts goes to every region through `directory_events`, applied by
a job in each region behind a cursor. No node reads another region's database.

**Tech Stack:** Rust 2024 (1.94), tokio, axum 0.8, sqlx 0.9; PostgreSQL when split, SQLite or PostgreSQL when not.

**Spec:** `docs/superpowers/specs/2026-12-18-enterprise-design.md`: "Constraints" (rule 9's new text), "Design"
§3, §6 ("Events that start in the directory"), "Public changes" gaps 8 and 18, "Security" (Regions),
"Migrations", "Sub-projects" 4c (its *Verify* list).

**Needs:** `2026-12-23-enterprise-4c1-outbox.md` merged. **Where:** worktree `.claude/worktrees/4c2`, branch
`p4/4c2` from `origin/main`; wave worktrees `p4/4c2-tN`. One PR.

## Global Constraints

- AGENTS.md rules 1-8 hold, and rule 9 in the spec's new wording. Rule 6 here: only a member is told that an
  organisation is in another region.
- **With `OSWX_COLLAB_DIRECTORY_DATABASE_URL` empty nothing changes:** `region` and `api_base` are `null`,
  `regions` is `[]`, no `directory_events` row is written, and every existing test passes with no change to
  what it asserts.
- Settings (exact):
  - `OSWX_COLLAB_DIRECTORY_DATABASE_URL`: empty, or a PostgreSQL URL. Then the region's database must be
    PostgreSQL too, and must be a different database or schema.
  - `OSWX_COLLAB_REGION`: `^[a-z][a-z0-9-]{0,31}$`. Required when split, refused when not.
  - `OSWX_COLLAB_DIRECTORY_SECRET`: 32 to 256 characters. Required when split, refused when not. It replaces
    the cluster secret as the key of `rate_counts` and `sign_in_networks`.
  - `OSWX_COLLAB_DIRECTORY_GRACE`: seconds, 0 to 3600, default 300.
- Values (exact): jobs `outbox.index` and `directory.tail` every 1 s, `directory.reconcile` every 60 s,
  `directory.prune` every 3600 s; `TAIL_BATCH = 500`; `CREATING_MAX_AGE = 600 s`; `PRUNE_AFTER = 7 days`;
  `SESSIONS_PER_EVENT = 100`. Outbox kinds `member`, `org`, `account_region`. Directory event kinds
  `sessions_ended`, `user_changed`, `user_deleted`, `audit` (`recheck_org` comes with 4d). Organisation
  states `creating`, `active`, `ownerless`.
- Migrations: `0009_directory` (`-- scope: directory`) and `0010_directory_cursor` (`-- scope: region`), both
  dialects. 0001 to 0004 count as `both` and are not edited.
- Directory events carry ids and token hashes, never names, addresses or tokens; `audit` rows hold a 4c1
  payload (whose `Context` has the client's address).
- Build environment and "the whole check" as in 4c1, plus, from Task 4 on, `PY tools/test_postgres_rust.py
  --split` with the tests the task names; from Task 9 on, with all of them.
- `docs/`, `CHANGELOG.md`, `AGENTS.md` and `.github/` change only in Task 9. Commit messages carry no Claude
  attribution. No push, PR or release inside a task.

## Planner's calls (choices the spec leaves open, or where it needs a correction)

1. **Directory events are inserted one transaction at a time.** The regions read past a cursor, and PostgreSQL
   gives ids at insert, not at commit: a transaction that commits late would leave a row behind the cursor that
   no region ever reads (a session that never ends). `push_event` therefore locks the `directory_events` row
   of `server_locks`, and is the last write before the commit. The outbox needs no such lock: it has no cursor.
2. **A replayed event names the sessions that ended, not the account.** Replaying "end every session of this
   account" a second late would also close a session started in between. This folds the spec's `user_disabled`
   into `sessions_ended` and `user_changed`.
3. **The tail publishes to its cluster before it commits its cursor.** A crash in between repeats the close,
   which is harmless; the other order could lose it.
4. **`user_changed` names the account and the tail reads the current row,** so late or repeated events end in
   the same state.
5. **The projection is written only where an account gains something in a region** (create, accept, register or
   first browser sign-in with an invite). An account with no membership there has no rows that need it.
6. **Applying `account_region` closes the deletion race.** Under a lock on the account it writes, for that
   region, `user_deleted` if the account is gone, else `user_changed`. So a region that copied the account just
   before it was deleted still empties its copy.
7. **With one database the index is written in the same transaction,** so `org_directory` and `account_orgs`
   are always true there, and `GET /api/orgs` still reads the membership itself.
8. **Account events with no organisation go to the region that handled the request,** so they are delivered
   exactly once. 4e may move them to the directory's own chain.
9. **`/api/ready` stays 200 when only the directory is down,** with `"directory": false`. A 503 would make the
   proxy drop every node and close the open rooms the grace period exists to protect.
10. **Registering with an invite, when split, is two commits:** the account first, then the membership. If the
    second fails the answer is still 201, with `"joined": false`, and the invite can still be accepted.
11. **A browser sign-in whose invite belongs to another region** signs in and leaves the invite unused; the app
    accepts it afterwards at the invite's own address (4c3).
12. **`directory_cursor` also names its region,** so a node started against another region's database refuses.

## Review Focus

1. Someone deletes their account and registers again with the same address, before a region has emptied the old
   copy: joining there works (the projection's address is unique). (Task 5)
2. Two sign-outs commit in the opposite order to their ids: both reach every region. (Task 6)
3. Someone signs in again a moment after signing out elsewhere: the new session is not closed. (Task 6)
4. The directory's address is mistyped as the region's own database: the server refuses to start. (Task 4)
5. The directory is down when someone opens a document they have open elsewhere: a session seen within the
   grace period works; an unknown one gets 503 `busy`, never "sign in again". (Task 8)

## Waves

| Wave | Task | Files owned | Why independent |
|---|---|---|---|
| 1 | 1 `AccountStore` | `store/`, `state.rs`, `sessions.rs`, `hub.rs`, `ws.rs`, `limits.rs`, `accounts.rs`, `admin.rs`, `outbox.rs`, `routes/`, `tests/common/` | touches every account call |
| 2 | 2 Migration scopes and the tables | `migrations/`, `store/`, `tests/{store,postgres,schema_*}.rs` | store only |
| 2 | 3 Settings | `config.rs`, `limits.rs` | settings only |
| 3 | 4 Opening a split server | `state.rs`, `admin.rs`, `directory/mod.rs`, `serverd`, `routes/meta.rs`, `tests/common/`, `tools/` | needs 2 and 3 |
| 4 | 5 The index, creating and joining | `directory/{events,index,projection,reconcile}.rs`, `store/`, `routes/{orgs,auth,oauth,meta}.rs` | needs 4 |
| 5 | 6 The tail and deletion | `directory/tail.rs`, `store/`, `outbox.rs`, `sessions.rs`, `accounts.rs`, `routes/{auth,admin_users,oauth,lifecycle}.rs` | needs 5 |
| 6 | 7 `wrong_region`, links, export | `access.rs`, `error.rs`, `routes/{orgs,projects,project_copy,lifecycle}.rs` | disjoint from 8 |
| 6 | 8 When the directory is down | `sessions.rs`, `hub.rs`, `ws.rs` | disjoint from 7 |
| 7 | 9 Whole suite split, CI, documents | tests, `rust.yml`, docs | needs all |

---

### Task 1: `AccountStore`

No behaviour changes. The proof is the existing suite.

**Files:**
- Modify: `store/{mod,shared,sqlite,postgres}.rs`, `state.rs`, `sessions.rs`, `hub.rs`, `ws.rs`, `limits.rs`,
  `accounts.rs`, `admin.rs`, `outbox.rs`, `room/rebuild.rs`,
  `routes/{auth,oauth,orgs,lifecycle,admin_users,history,meta}.rs`, `tests/common/mod.rs` (`FlakyStore`)

**Interfaces, produced:**

```rust
/// Accounts, sessions, codes, resets and sign-in limits: everything that lives in the directory.
#[async_trait] pub trait AccountStore: Send + Sync {
    async fn begin_accounts(&self) -> Result<Box<dyn AccountTx>>;
    fn ext_db(&self) -> ExtDb;
    // moved from Store, unchanged: user_count, user_by_id, user_by_email, session_by_hash,
    // password_reset_by_hash, oauth_identity, user_identities, user_sessions, and every rate-count,
    // sign-in-network and failed-sign-in method
}
#[async_trait] pub trait AccountTx: Send {
    async fn commit(self: Box<Self>) -> Result<()>;
    fn ext(&mut self) -> &mut dyn ExtConn;
    // moved from Tx: the methods over the same tables, lock_accounts, lock_user, active_admin_count,
    // other_active_user_count, and the account half of erase_user (`empty_account`)
    // changed: these answer the hashes they deleted
    async fn delete_user_sessions(&mut self, user: &str) -> Result<Vec<String>>;
    async fn delete_other_user_sessions(&mut self, user: &str, keep: &str) -> Result<Vec<String>>;
}
/// A transaction that is both, on one database.
pub trait WholeTx: Tx + AccountTx {}

// Store and Tx keep what a region needs of `users`:
async fn person_by_id(&self, id: &str) -> Result<Option<User>>;     // Store and Tx
async fn lock_person(&mut self, id: &str) -> Result<bool>;          // Tx
async fn remove_memberships(&mut self, user: &str) -> Result<Vec<Id>>; // Tx: the org half of erase_user

// state.rs
pub accounts: Arc<dyn AccountStore>,  // beside `store`
pub enum PairTx { One(Box<dyn WholeTx>), Two { accounts: Box<dyn AccountTx>, region: Box<dyn Tx> } }
pub enum PairCommitted { Both, AccountsOnly(anyhow::Error) }
impl PairTx {
    pub fn accounts(&mut self) -> &mut dyn AccountTx;
    pub fn region(&mut self) -> &mut dyn Tx;
    pub async fn commit(self) -> anyhow::Result<PairCommitted>;  // accounts first
}
impl AppState { pub async fn begin_pair(&self) -> anyhow::Result<PairTx>; }
// Commit (commit_then) is also made from Box<dyn AccountTx> and PairTx
// outbox.rs: records an account's event (here: in event_outbox)
pub async fn record_account(state: &AppState, tx: &mut dyn AccountTx, ctx: &Context, event: &Event) -> anyhow::Result<()>;
```

- [ ] **Step 1: Write the guard test** in `tests/store.rs`: `the_region_store_names_no_account_table` reads
  `store/mod.rs` and asserts that between `pub trait Store` and its end, and `pub trait Tx` and its end, no
  method name contains `session`, `login_code`, `password_reset`, `oauth`, `rate_`, `sign_in`.
- [ ] **Step 2: Run it.** `cargo test -p oswx-server --test store -j 2`. Expected: FAIL, naming
  `session_by_hash`.
- [ ] **Step 3: Split the traits.** `SqliteStore` and `PgStore` implement both, `SqliteTx` and `PgTx` all
  three. Only registration, browser sign-in and account deletion use `begin_pair`; a request that touches one
  side opens one transaction (two at once on SQLite would wait for each other).
- [ ] **Step 4: Run the whole check.** Expected: all pass; the only test changes are in `common/mod.rs` and in
  calls made through a renamed trait.
- [ ] **Step 5: Commit** `store: account methods move to AccountStore`

---

### Task 2: Migration scopes and the directory's tables

**Files:**
- Create: `migrations/{sqlite,postgres}/0009_directory.sql`, `.../0010_directory_cursor.sql`,
  `tests/schema_directory.rs`
- Modify: `store/{mod,sql,shared,sqlite,postgres}.rs`, `tests/{store,postgres,schema_0005}.rs`

**Interfaces, produced:**

```rust
pub enum Holds { All, Directory, Region }                  // what a database is for
pub fn scope_of(sql: &str, version: i64) -> anyhow::Result<Scope>; // 1..=4 are Both; no line is an error
impl PgConfig { pub holds: Holds }                          // default All
// SchemaStatus and ExtensionSchema count only what `holds` includes; a migration this binary knows but
// the database does not need is neither pending nor unknown. An extension's migration keeps the place it
// has in the full list, whatever the database holds.
```

Tables (directory): `regions(id VARCHAR(32) PK, name VARCHAR(200), api_base VARCHAR(2048), accepting BOOLEAN)`;
`org_directory(org_id VARCHAR(32) PK, region VARCHAR(32) NULL, name VARCHAR(200), state VARCHAR(16),
created_at)`; `account_orgs(user_id, org_id, role VARCHAR(16), PK (user_id, org_id))` with an index on `org_id`;
`account_regions(user_id, region, PK (user_id, region))`; `directory_events(id, region VARCHAR(32) NULL,
kind VARCHAR(32), payload TEXT, created_at)` with the outbox's id column; `region_cursors(region PK, last_id
BIGINT, moved_at)`; the row `directory_events` in `server_locks`. No foreign keys between these and `users` or
`orgs`: they may be in different databases. Region: `directory_cursor(region VARCHAR(32) PK, last_id BIGINT)`.
The data step of 0009 fills `org_directory` (region null, `active`) and `account_orgs` from `orgs` that are not
deleted and `org_members`.

- [ ] **Step 1: Write the failing tests** in `tests/schema_directory.rs`

```rust
#[test] fn every_migration_from_0005_declares_the_same_scope_in_both_dialects() { /* walks both folders */ }
#[tokio::test] async fn one_database_is_the_union_of_a_directory_and_a_region() {
    // for each dialect
    assert_eq!(schema(All), union(schema(Directory), schema(Region)));
    assert!(!tables(Directory).contains("event_outbox"));
    assert!(!tables(Region).contains("directory_events"));
}
#[tokio::test] async fn existing_organisations_are_indexed() {
    // a database at 0008 with two orgs (one deleted) and three members, then migrate
    assert_eq!(org_directory_rows, 1);
    assert_eq!(account_orgs_rows, members_of_the_live_org);
}
#[tokio::test] async fn a_whole_database_opens_as_either_half() { /* no Newer, no Outdated */ }
#[tokio::test] async fn an_extension_migration_keeps_its_place_when_split() {
    // [a: Directory, b: Region, c: Directory]: the directory records places 1 and 3, the region 2
}
```

- [ ] **Step 2: Run them.** `cargo test -p oswx-server --test schema_directory -j 2`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.** Build the filtered migrator with `Migrator::with_migrations` and
  `set_ignore_missing(true)`; the check for a newer schema is ours (`SchemaStatus`), not sqlx's. Update
  `schema_0005.rs`, which counts `server_locks`' rows.
- [ ] **Step 4: Run the whole check, then commit** `store: migration scopes; the directory's tables`

---

### Task 3: Settings

**Files:** Modify `config.rs`, `limits.rs` (tests inside both).

**Interfaces, produced:** `Settings { directory_database_url: String, directory_secret: String,
directory_grace: f64, region: String }`, `Settings::is_split(&self) -> bool`,
`Settings::limits_secret(&self) -> &str` (the directory's when split, else the cluster's). `Debug` redacts the
URL's password and the secret.

- [ ] **Step 1: Write the failing tests:** one accepted split configuration; and one refusal each, naming the
  variable at fault, for: a directory URL with a SQLite region; a SQLite directory URL; a missing region, a
  missing secret; a secret of 31 characters; a region `US-1`, `1us`, or 33 characters long; a region or a
  secret with no directory URL; a grace of `-1`, `3601`, `nan`. And `the_debug_of_settings_hides_the_directory`.
- [ ] **Step 2: Run them.** `cargo test -p oswx-server --lib config -j 2`. Expected: FAIL to compile.
- [ ] **Step 3: Implement. Step 4: Run the whole check** (it includes serverd's test that the help lists every
  setting). **Step 5: Commit** `config: the directory's settings`

---

### Task 4: Opening a split server

**Files:**
- Create: `crates/server/src/directory/mod.rs`, `crates/server/tests/split.rs`
- Modify: `state.rs`, `admin.rs`, `routes/meta.rs`, `crates/serverd/src/lib.rs`, `tests/common/mod.rs`,
  `tools/test_postgres_rust.py` (`--split` sets `OSWX_TEST_SPLIT=1`)

**Interfaces, produced:**

```rust
// directory/mod.rs
pub struct RegionRow { pub id: String, pub name: String, pub api_base: String, pub accepting: bool }
pub struct Directory { /* this region's id, the regions as last read (60 s) */ }
impl AppState {
    pub directory: Option<Arc<Directory>>;                    // None with one database
    pub async fn regions(&self) -> anyhow::Result<Vec<RegionRow>>;
    pub fn ext_db(&self, scope: Scope) -> ExtDb;              // Directory: the directory's pool; else the region's
}
// tests/common: OSWX_TEST_SPLIT=1 gives each TestServer two schemas and the region `us-1`
impl TestServer { pub async fn account_sql(&self, s: &str); pub async fn account_scalar<T>(&self, q: &str) -> T; }
pub async fn two_regions() -> (TestServer, TestServer);       // us-1, eu-1: one directory, two clusters
```

Commands: `migrate [--scope directory|region|all]` (default: `all` with one database, `region` when split;
`all` when split does both); `region add <id> --api-base <url> [--name <text>] [--accepting true|false]` (adds
or changes; also inserts `region_cursors(id, 0)`); `region list`. `create-admin`, `reset-password`,
`disable-account` and `enable-account` work on the directory. `api_base` is `https://` (or `http://` on a
loopback host), without path, query or user, at most 2,048 bytes.

- [ ] **Step 1: Write the failing tests** in `tests/split.rs` (they return early when `on_postgres()` is false)

```rust
#[tokio::test] async fn a_split_server_keeps_accounts_out_of_its_region() {
    // register without an invite, sign in
    assert_eq!(server.account_scalar::<i64>("SELECT COUNT(*) FROM sessions").await, 2);
    assert_eq!(server.scalar::<i64>("SELECT COUNT(*) FROM sessions").await, 0);
}
#[tokio::test] async fn the_directory_cannot_be_the_regions_own_database() { /* start refused; the message has no URL */ }
#[tokio::test] async fn a_region_that_was_not_added_does_not_start() { /* the message gives the `region add` command */ }
#[tokio::test] async fn a_regions_database_belongs_to_one_region() { /* start as us-1, then as eu-1: refused */ }
#[tokio::test] async fn ready_without_the_directory_is_ready() { /* 200, {"directory": false} */ }
```

  In `tests/admin.rs`: each `--scope` on each layout, `region add` twice changes the row, and the bad
  `api_base` values (`ftp://x`, `https://u:p@x`, `https://x/path`, `http://example.com`, 2,049 bytes) are
  refused.

- [ ] **Step 2: Run them.** `PY tools/test_postgres_rust.py --test split`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.** They are the same database if an advisory lock with a random key, held on one connection, is
  refused on the other; then their `current_schema()` must differ. In the harness, when a split server's schemas are dropped, first fail the test (unless it already
  panics) if any account table of the region, or `orgs`, `org_members`, `projects`, `documents`, `changes` of
  the directory, holds a row.
- [ ] **Step 4: Move the tests' raw SQL on account tables** (`access_recheck`, `accounts`, `accounts_admin`,
  `bus_lag`, `email`, `lifecycle`, `limits`, `meta`, `oauth`, `project`, `sign_in_limits`, `sign_in_seams`) to
  `account_sql` and `account_scalar`.
- [ ] **Step 5: Run the whole check,** and split: `--split --test split --test accounts --test limits --test
  sign_in_limits`. Expected: all pass.
- [ ] **Step 6: Commit** `directory: open a region and its directory; region add; migrate --scope`

---

### Task 5: The index, creating and joining

**Files:**
- Create: `crates/server/src/directory/{events,index,projection,reconcile}.rs`
- Modify: `store/`, `routes/{orgs,auth,oauth,meta}.rs`, `tests/{split,orgs}.rs`, `tests/common/mod.rs`
  (`drained` also waits for the index)

**Interfaces, produced:**

```rust
// directory/events.rs
#[derive(Serialize, Deserialize)] #[serde(tag = "kind", rename_all = "snake_case")]
pub enum DirectoryEvent {
    SessionsEnded { tokens: Vec<String>, code: u16, reason: String },  // hashes, at most SESSIONS_PER_EVENT
    UserChanged { user: Id }, UserDeleted { user: Id },
    Audit { ctx: Context, event: Event },
}
/// Nothing with one database. Otherwise takes the lock and inserts: the last write before the commit.
pub async fn push_event(state: &AppState, tx: &mut dyn AccountTx, region: Option<&str>, events: &[DirectoryEvent]) -> anyhow::Result<()>;
// directory/index.rs
pub enum IndexChange { Member { org: Id, user: Id, role: Option<OrgRole> },      // None: removed
                       Org { org: Id, name: Option<String>, state: Option<OrgState> }, // no name, no state: deleted
                       AccountRegion { user: Id } }
/// One database: applied here. Split: an outbox row, applied to the directory by the job.
pub async fn index(state: &AppState, tx: &mut dyn Tx, change: &IndexChange) -> anyhow::Result<()>;
pub async fn drain_index(state: &AppState, lease: &JobLease) -> anyhow::Result<u64>;
// directory/projection.rs
/// Copies the account into the region and records `AccountRegion`; nothing with one database.
pub async fn project(state: &AppState, tx: &mut dyn Tx, account: &User) -> anyhow::Result<()>;
// directory/reconcile.rs
pub async fn reconcile(state: &AppState, lease: &JobLease) -> anyhow::Result<u64>;
```

Answers: `GET /api/server` gains `regions: [{id, name, api_base}]`; `GET /api/orgs` and the new `orgs` of
`GET /api/me` give `region` and `api_base`; `POST /api/orgs` takes `region` (optional, at most 32 characters):
unknown 422, not accepting 409, another region's 421 `wrong_region` (the code Task 7 adds to every route; the
`ApiError::WrongRegion` variant is made here).

- [ ] **Step 1: Write the failing tests**

```rust
// tests/split.rs
#[tokio::test] async fn a_half_created_organisation_is_removed() {
    // the directory commit succeeds, the region's fails; clock + 601 s; reconcile
    assert_eq!(org_directory_rows, 0); assert_eq!(account_orgs_rows, 0);
    // one at 599 s, and one whose organisation exists, stay (the latter becomes active)
}
#[tokio::test] async fn a_new_organisation_is_listed_at_once() { /* POST, then GET /api/orgs, no wait */ }
#[tokio::test] async fn the_index_survives_a_crash_and_a_repeat() {
    // role change; crash before the drain; drain twice
    assert_eq!(role_in_account_orgs, "admin");
}
#[tokio::test] async fn a_freed_address_can_join_before_the_old_copy_is_emptied() {
    // ada joins; the directory row is emptied by SQL; a new account registers with that address and joins
    assert_eq!(status, StatusCode::OK);
}
#[tokio::test] async fn registering_with_an_invite_survives_a_lost_second_commit() {
    // 201, "joined": false; accepting the invite then works
}
#[tokio::test] async fn a_deleted_account_cannot_be_made_owner() {
    // still an admin in the region's copy; PATCH their role to owner
    assert_eq!(status, StatusCode::CONFLICT); assert_eq!(role_after, "admin");
}
// tests/orgs.rs, one database
#[tokio::test] async fn one_database_has_no_regions() { /* regions [], region and api_base null, no directory_events */ }
```

- [ ] **Step 2: Run them.** `PY tools/test_postgres_rust.py --split --test split`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.** Creating, when split: the directory gets `org_directory(creating)` and the
  creator's `account_orgs` row in one transaction; the region gets the organisation; `creating` then becomes
  `active` (as it does when the job applies the organisation's own row). Lists show only organisations that are
  not `creating`. After the first step only the job writes the index, in id order: membership changes hold the
  organisation's lock, so their ids are in commit order. `project`: if another account's copy holds the
  address, that copy's becomes `stale-<id>@deleted.invalid` first. Applying `AccountRegion` is call 6. Making
  someone an owner reads the account from the directory in the request, and refuses if it is deleted.
- [ ] **Step 4: Run the whole check and the split tests so far, then commit** `directory: the index, creating
  and joining`

---

### Task 6: Each region's tail, and deletion

**Files:**
- Create: `crates/server/src/directory/tail.rs`, `crates/server/tests/regions.rs`
- Modify: `store/` (the cursor methods), `outbox.rs`, `sessions.rs`, `accounts.rs`, `admin.rs`,
  `routes/{auth,admin_users,oauth,lifecycle}.rs`, `ext.rs` (two events)

**Interfaces, produced:**

```rust
// directory/tail.rs
pub async fn tail(state: &AppState, lease: &JobLease) -> anyhow::Result<u64>;
pub async fn prune(state: &AppState, lease: &JobLease) -> anyhow::Result<u64>;
// ext.rs, new events: OwnerPromoted { org, user }, OrgOwnerless { org }
```

`record_account` now writes `Audit` for this node's region when split.

- [ ] **Step 1: Write the failing tests** in `tests/regions.rs`, on `two_regions()`; `(a, b)` are us-1 and eu-1

```rust
#[tokio::test] async fn a_session_ended_in_one_region_closes_its_connection_in_the_other() {
    // a document open on b; sign out on a
    assert_eq!(closed_within(Duration::from_secs(2)).await, 4401);
}
#[tokio::test] async fn a_new_session_survives_the_replay_of_the_old_ones_end() {
    // tail of b held; password changed on a (other sessions end); sign in on b, open a document; release
    assert!(live.still_open().await);
}
#[tokio::test] async fn events_committed_out_of_order_are_both_applied() {
    // tx1 pushes and waits; tx2's push does not finish until tx1 commits; run the tail throughout
    assert_eq!(applied, 2);
}
#[tokio::test] async fn an_audit_event_arrives_once_across_a_killed_tail() {
    // kill the tail before its commit, then after it
    assert_eq!(b_or_a_outbox_rows_with_that_source, 1);
    assert_eq!(recorder.ids_of("signed_in").len(), 1);
}
#[tokio::test] async fn deleting_an_account_empties_it_in_every_region() {
    // a member in both, with changes and a version in each
    assert_eq!(person_in(&a), ("Deleted user", freed_address, no_memberships));
    assert_eq!(person_in(&b), ("Deleted user", freed_address, no_memberships));
    assert_eq!(author_in_history(&b), "Deleted user");
}
#[tokio::test] async fn an_organisation_left_without_an_owner_gets_its_oldest_admin() {
    // the only owner's deletion arrives after b made them owner: `owner_promoted`; with no admin,
    // `org_ownerless` and the state `ownerless`
}
#[tokio::test] async fn an_account_deleted_while_it_joins_is_emptied_here_too() {
    // delete between the read of the account and the region's commit
    assert_eq!(person_name_after_tail, "Deleted user"); assert_eq!(memberships, 0);
}
#[tokio::test] async fn pruning_waits_for_the_slowest_region() { /* 8 days old: kept until both cursors pass */ }
#[tokio::test] async fn a_disabled_account_is_signed_out_everywhere() {
    // disabled on a, by the route and by the command; connections on a and b
    assert_eq!(closed_within(Duration::from_secs(2)).await, 4401); assert_eq!(sign_in_on_b, 401);
}
```

- [ ] **Step 2: Run them.** `PY tools/test_postgres_rust.py --split --test regions`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.** For each batch, in order: apply it to the caches and connections through
  `everywhere()`; then in one region transaction, fenced by the lease, apply the rows and move
  `directory_cursor`; then set `region_cursors`. `UserDeleted` empties the projection, calls
  `remove_memberships`, promotes the longest-standing admin where the last owner went (else sets the state
  `ownerless`), and records `member_removed`, `owner_promoted`, `org_ownerless`. An event of an unknown kind
  (a newer node's) stops the tail with an error in the log: skipping it could keep a session alive.
  `DELETE /api/me` when split: the only-owner check reads `account_orgs` (409, the same body), then the account
  is emptied and `UserDeleted` and `SessionsEnded` are pushed, all in the directory. With one database it is
  unchanged. The last-admin check stays in both.
- [ ] **Step 4: Run the whole check and the split tests so far, then commit** `directory: the tail; deletion in every region`

---

### Task 7: `wrong_region`, links and export

**Files:** Modify `access.rs`, `error.rs`, `routes/{orgs,projects,project_copy,lifecycle}.rs`, `export.rs`;
test `tests/{regions,errors,lifecycle}.rs`

**Interfaces, produced:** `require_org(state: &AppState, user, org, need)` (was `&dyn Store`); 421 with
`detail {"code": "wrong_region", "message": "this organisation is in another region", "api_base": "…"}`;
`GET /api/me/export/region`.

- [ ] **Step 1: Write the failing tests** in `tests/regions.rs`

```rust
#[tokio::test] async fn only_a_member_is_told_the_region() {
    // every /api/orgs/{id} route on a, for an organisation of b
    assert_eq!(member.status, 421); assert_eq!(member.body["detail"]["api_base"], b.api_base());
    assert_eq!(stranger, not_there);  // status and body equal to those of an id that never existed
    assert_eq!(server_admin_who_is_no_member, not_there);
}
#[tokio::test] async fn a_project_document_or_invite_of_another_region_is_404() {
    // even for a member of its organisation
    assert_eq!(answer, answer_for_an_id_that_never_existed);
}
#[tokio::test] async fn an_invite_link_opens_in_its_region() { assert!(link.starts_with(&b.api_base())); }
#[tokio::test] async fn an_export_is_gathered_from_both_regions() {
    // /api/me/export on a: account, identities, sessions, organisations of both, regions [a, b], no projects
    // /api/me/export/region on each: that region's projects, versions you named, changes you made only
}
#[tokio::test] async fn one_database_exports_everything_in_one() { /* as today, "regions": [] */ }
```

- [ ] **Step 2: Run them.** Expected: FAIL, 404 where 421 is expected.
- [ ] **Step 3: Implement.** The directory is asked only after the region has no membership row, so the usual
  request costs nothing more. If it cannot be asked: 503 `busy`. `/export/region` shares the exports' limits
  and events; with one database it answers that part too.
- [ ] **Step 4: Run the whole check and the split tests so far, then commit** `regions: wrong_region, links,
  export by region`

---

### Task 8: When the directory is down

**Files:** Modify `sessions.rs`, `hub.rs`, `ws.rs`; test `tests/split.rs`, `tests/access_recheck.rs`

**Interfaces, produced:** `Sessions::session` answers `Err(DirectoryDown)` (mapped to 503 `busy`) only when the
directory did not answer and the session was not confirmed within `directory_grace`. With one database the
grace is 0 and errors are as today.

- [ ] **Step 1: Write the failing tests.** The directory is cut with the harness's `TcpCut`.

```rust
#[tokio::test] async fn open_documents_outlive_the_directory() {
    // cut; an edit is accepted; clock + 299 s: the same session makes a request and joins a document (200)
    // clock + 301 s: a request answers 503 busy, never 401; the open document still accepts edits
}
#[tokio::test] async fn an_unknown_session_waits_rather_than_signs_out() { /* 503 busy; WebSocket closes with a code the client retries */ }
#[tokio::test] async fn signing_in_without_the_directory_is_busy() { /* 503 within the database's own time limit */ }
#[tokio::test] async fn a_revoked_session_does_not_come_back_with_the_grace() { /* sign out, then cut: refused */ }
```

- [ ] **Step 2: Run them.** Expected: FAIL, 500 where 200 or 503 is expected.
- [ ] **Step 3: Implement.** Entries are kept for the longer of `TRUST_SECS` and the grace; the cache's bound
  still holds. The hub's recheck already keeps a connection it could not check; that stays so.
- [ ] **Step 4: Run the whole check and the split tests so far, then commit** `sessions: a grace period without
  the directory`

---

### Task 9: The whole suite, split; CI and documents

**Files:** Modify the tests that fail split, `.github/workflows/rust.yml` (job `postgres-split`),
`tools/check_deploy_rust.py` (known settings), `docs/{protocol,self-hosting}.md`, `AGENTS.md`, `CHANGELOG.md`

- [ ] **Step 1: Run** `PY tools/test_postgres_rust.py --split`. A failure is either a test that reads the wrong
  database or an index a test expected at once (`server.drained()` also drains the index), or a bug. List each
  in the report with which it was. A test may be skipped when split only if it is about one database by nature,
  with that reason beside it.
- [ ] **Step 2: Check the *Verify* list of 4c in the spec,** one line each, naming the test that proves it.
- [ ] **Step 3: Add the CI job:** as `postgres`, with `OSWX_TEST_SPLIT: "1"` and `--test-threads=3`.
- [ ] **Step 4: Documents.** AGENTS.md: rule 9 replaced by the spec's text, the map (`directory/`,
  `AccountStore`), `--split` in "Before you finish". `docs/protocol.md`: the new fields, `wrong_region`,
  `/api/me/export/region`, `region` on creating. `docs/self-hosting.md`: the settings, one line saying one
  server needs none of them. CHANGELOG: the changes, and what breaks for extensions (`AppState::accounts`,
  moved store methods).
- [ ] **Step 5: Run the whole check, on SQLite, PostgreSQL and split.** Expected: all pass.
- [ ] **Step 6: Commit** `split: the whole suite; CI; documents`

## After the waves

Whole-branch review by the most capable model, with Review Focus and calls 1, 3 and 6 named as the places a
mistake would hurt most. One PR; after it merges, the required checks of `main` should gain `postgres-split`
(the owner's change to the ruleset). Then 4c3.
