# Project 4c, part 1: The event outbox Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave and run the whole check on the merge before the next wave starts.

**Goal:** An event reaches the extension at least once, even if the server is killed right after the change it
records: it is written in the transaction of that change and delivered afterwards by a job.

**Architecture:** A new table, `event_outbox`, takes one row per event in the change's own transaction. A job
that runs on one node of the cluster (`jobs.rs`, epoch-fenced) reads the rows in id order, calls
`Extensions::on_event` and deletes what was taken. `ext::emit`, which told the extension after the commit and
lost the event in a crash, is removed. The open-source server has no extension to tell and writes no rows.

**Tech Stack:** Rust 2024 (1.94), tokio, axum 0.8, sqlx 0.9, serde_json; SQLite and PostgreSQL.

**Spec:** `docs/superpowers/specs/2026-12-18-enterprise-design.md`: "Constraints" (rule 2), "Design" §6
(Capture), "Public changes" gap 8, "Migrations", "Sub-projects" 4c.

**4c is three plans, each its own PR:** this one; `2026-12-23-enterprise-4c2-directory.md` (needs this one
merged); `2026-12-23-enterprise-4c3-cloud.md` (the client and the Cloud files; needs 4c2 merged).

**Where:** worktree `.claude/worktrees/4c1`, branch `p4/4c1` from `origin/main`; wave worktrees `p4/4c1-tN`.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 2: nothing that can fail runs after the commit. Rule 7: a payload is never
  logged; a log line about a row names its id and kind only.
- Values (exact): `OUTBOX_PAYLOAD_MAX = 16_384` bytes of JSON text; `OUTBOX_BATCH = 200` rows; the job is
  `outbox.events`, every `Duration::from_secs(1)`; row kind `event`.
- Migration `0008_outbox`, first line `-- scope: region`, for both dialects. (The spec calls it 0007; 4b's
  follow-up took that number.) The files differ only in the id column (SQLite `INTEGER PRIMARY KEY`, PostgreSQL
  `BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY`) and `COLLATE "C"`. No released migration is edited.
- Events carry ids, never names, addresses, tokens or content, as today. The `Context` beside them holds the
  client address and user agent; the row is deleted once delivered.
- Build environment: `CARGO_TARGET_DIR=<worktree 4c1>/target`, `CARGO_INCREMENTAL=0`,
  `CARGO_PROFILE_DEV_DEBUG=line-tables-only`, `-j 2`; check `df -h /c` before a wave.
- "The whole check": `cargo fmt --check`; `cargo clippy --workspace --all-targets -j 2 -- -D warnings`;
  `cargo clippy -p oswx-server --features testing --all-targets -j 2 -- -D warnings`;
  `cargo test --workspace -j 2`; `PY tools/test_postgres_rust.py`, with `PY` the main checkout's
  `.venv/Scripts/python`. Every task ends with it.
- `docs/`, `CHANGELOG.md` and `AGENTS.md` change only in Task 4.
- Commit messages carry no Claude attribution of any kind. No push, PR or release inside a task.

## Planner's calls (choices the spec leaves open)

1. **`on_event` changes shape.** It takes a `Delivery` (with the row's id, so a repeat can be recognised) and
   answers a `Result`, so a failure is tried again. This breaks the ee repository's one test implementation,
   which is fixed when ee moves its pin (4c3).
2. **A failing extension stops at the row it failed on** and tries again a second later, so order holds. Rows
   pile up meanwhile; `oswx_outbox_oldest_seconds` shows it.
3. **A row this version cannot read** (written by a newer node during a rolling upgrade) is logged by id,
   passed over and kept. It does not hold up the rows after it.
4. **`Extensions::wants_events()`** is `true` by default and `false` for `NoExtensions`, so self-hosting costs
   no extra write.
5. **The other hooks stay as they are.** `member_added` and `member_removed` are still called after the commit.

## Review Focus

1. The server is killed between the commit and the delivery: the event arrives after the restart. (Task 1)
2. The server is killed between the delivery and the delete: the event arrives again with the same id. (Task 1)
3. A request that is refused, or rolls back, after its event was written: no event arrives. (Task 2)
4. An extension that panics, hangs or errs on one event: it is tried again and later ones wait. (Task 1)
5. Two nodes, one paused past its lease while delivering: it deletes nothing afterwards. (Task 1)

## Waves

| Wave | Task | Files owned | Why independent |
|---|---|---|---|
| 1 | 1 Outbox, drainer, new `on_event` | `ext.rs`, `outbox.rs`, `store/`, `migrations/`, `state.rs`, `metrics.rs`, `tests/common/`, `tests/outbox.rs`, schema tests | everything else uses it |
| 2 | 2 Accounts and organisations | `admin.rs`, `routes/{auth,oauth,orgs,lifecycle,admin_users}.rs` and their tests | disjoint files |
| 2 | 3 Projects, folders, documents, versions, restore | `routes/{projects,project_copy,folders,documents,history}.rs`, `room/`, `journal.rs`, `record.rs` and their tests | disjoint files |
| 3 | 4 Remove `emit`, docs | `ext.rs`, docs, `CHANGELOG.md`, `AGENTS.md` | needs 2 and 3 |

---

### Task 1: The outbox, its drainer and the new `on_event`

**Files:**
- Create: `crates/server/migrations/{sqlite,postgres}/0008_outbox.sql`, `crates/server/src/outbox.rs`,
  `crates/server/tests/outbox.rs`
- Modify: `crates/server/src/{ext,state,metrics,lib}.rs`, `crates/server/src/store/{mod,sql,shared}.rs`,
  `crates/server/tests/common/mod.rs`, the expected schema in `crates/server/tests/store.rs`, and every
  `impl Extensions` in the tests that overrides `on_event` (signature only)

**Interfaces:**
- Consumes: `Jobs::run_once`, `JobLease::fence(&mut dyn Tx)`.
- Produces:

```rust
// ext.rs. Every `&'static str` field of `Event` becomes `Cow<'static, str>`;
// `Event` and `Context` also derive `Deserialize`.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub id: i64,
    pub created_at: f64,
    /// The directory event it came from (4c2); `None` when it was written here.
    pub source_id: Option<i64>,
    pub ctx: Context,
    pub event: Event,
}
// in trait Extensions
fn wants_events(&self) -> bool { true }
async fn on_event(&self, delivery: &Delivery) -> anyhow::Result<()> { Ok(()) }
impl Event { pub fn org(&self) -> Option<&str>; }

// store/mod.rs
pub struct OutboxRow { pub id: i64, pub created_at: f64, pub org_id: Option<Id>, pub kind: String,
                       pub payload: String, pub source_id: Option<i64> }
pub struct NewOutboxRow { pub created_at: f64, pub org_id: Option<Id>, pub kind: &'static str,
                          pub payload: String, pub source_id: Option<i64> }
// Store
async fn outbox_after(&self, kinds: &[&str], after: i64, limit: i64) -> Result<Vec<OutboxRow>>;
// Tx: a repeated `source_id` is ignored and answers `false`
async fn insert_outbox(&mut self, row: &NewOutboxRow) -> Result<bool>;
async fn delete_outbox(&mut self, ids: &[i64]) -> Result<u64>;

// outbox.rs
pub async fn record(tx: &mut dyn Tx, ext: &dyn Extensions, now: f64, ctx: &Context, event: &Event) -> anyhow::Result<()>;
/// A transaction of its own, for an event with no change behind it. Call before answering.
pub async fn record_alone(state: &AppState, ctx: &Context, event: &Event) -> anyhow::Result<()>;
/// Delivers what is waiting, once. What the job runs, and the tests.
pub async fn drain(state: &AppState, lease: &JobLease) -> anyhow::Result<u64>;

// tests/common/mod.rs
impl TestServer { pub async fn drained(&self); }  // waits (10 s at most) until every readable `event` row is delivered
```

Until Task 4, `ext::emit` stays and calls `on_event` with `Delivery { id: 0, .. }`, so unconverted routes work.

- [ ] **Step 1: Write the failing store and schema tests**

In `tests/outbox.rs`, on whichever database the suite uses. `row(kind, source)` builds a `NewOutboxRow` with
the payload `{}`.

```rust
#[tokio::test] async fn rows_come_back_in_id_order_by_kind() {
    // insert event, other, event
    let got = store.outbox_after(&["event"], 0, 10).await.unwrap();
    assert_eq!(got.len(), 2);
    assert!(got[0].id < got[1].id);
    assert_eq!(store.outbox_after(&["event"], got[0].id, 10).await.unwrap().len(), 1);
}
#[tokio::test] async fn a_repeated_source_is_ignored() {
    assert!(tx.insert_outbox(&row("event", Some(7))).await.unwrap());
    assert!(!tx.insert_outbox(&row("event", Some(7))).await.unwrap());
    assert!(tx.insert_outbox(&row("event", None)).await.unwrap());
    assert!(tx.insert_outbox(&row("event", None)).await.unwrap());
}
#[test] fn the_migration_declares_its_scope() { /* as schema_0007.rs, 0008_outbox.sql, "-- scope: region" */ }
```

- [ ] **Step 2: Run them**

Run: `cargo test -p oswx-server --test outbox -j 2`
Expected: FAIL to compile, `outbox_after` not found.

- [ ] **Step 3: Write the migration and the store methods**

`event_outbox(id, created_at DOUBLE PRECISION NOT NULL, org_id VARCHAR(32) NULL, kind VARCHAR(32) NOT NULL,
payload TEXT NOT NULL, source_id BIGINT NULL UNIQUE)`. `org_id` has no foreign key: an `org_deleted` event
outlives its organisation. On PostgreSQL an ignored repeat uses `ON CONFLICT (source_id) DO NOTHING`, which
SQLite reads too. Add the table to the expected schema in `tests/store.rs`.

- [ ] **Step 4: Run them**

Run: `cargo test -p oswx-server --test outbox --test store -j 2`
Expected: PASS.

- [ ] **Step 5: Write the failing delivery tests**

`Recorder` is an extension in `tests/outbox.rs` that keeps `(id, event)` and can be told to fail, panic or hang.

```rust
#[tokio::test] async fn an_event_survives_a_crash_before_delivery() {
    // record one event with the job stopped; server.crash(); start again on the same database
    server.drained().await;
    assert_eq!(recorder.seen().len(), 1);
}
#[tokio::test] async fn a_crash_after_delivery_repeats_the_same_id() {
    // the `outbox_before_delete` room hook ends the first run after on_event returned
    server.drained().await;
    let seen = recorder.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].0, seen[1].0);
}
#[tokio::test] async fn a_failing_extension_is_tried_again_in_order() {
    // for each of: Err, panic, longer than hook_timeout. Three events, the first refused once.
    assert_eq!(recorder.ids(), vec![a, a, b, c]);
}
#[tokio::test] async fn a_holder_that_lost_its_lease_deletes_nothing() {
    // node A pauses in on_event past dead_after, node B takes the job, A resumes
    assert_eq!(rows_left_after_a_resumed, rows_left_before_a_resumed);
}
#[tokio::test] async fn an_unreadable_row_is_kept_and_passed_over() {
    server.sql("INSERT INTO event_outbox (created_at, kind, payload) VALUES (1.0, 'event', '{\"event\":{\"type\":\"from_the_future\"}}')").await;
    // then record one good event
    assert_eq!(recorder.seen().len(), 1);
    assert_eq!(server.scalar::<i64>("SELECT COUNT(*) FROM event_outbox").await, 1);
}
#[tokio::test] async fn without_an_extension_nothing_is_written() {
    // TestServer::start(); record(..)
    assert_eq!(server.scalar::<i64>("SELECT COUNT(*) FROM event_outbox").await, 0);
}
#[test] fn every_event_survives_the_round_trip() {
    // one value of each variant, built by a match with no wildcard arm so a new one cannot be forgotten
    assert_eq!(serde_json::from_str::<Event>(&serde_json::to_string(&e).unwrap()).unwrap(), e);
}
```

- [ ] **Step 6: Run them**

Run: `cargo test -p oswx-server --test outbox -j 2`
Expected: FAIL to compile, `outbox::record` not found.

- [ ] **Step 7: Implement `outbox.rs` and the `ext.rs` changes**

The payload is `{"ctx": <Context>, "event": <Event>}`; longer than `OUTBOX_PAYLOAD_MAX` is an error. `drain`
reads batches of `OUTBOX_BATCH`, delivers each row through `ext::run` (which bounds and catches it), then
deletes the delivered ids in one transaction fenced by the lease. It stops at the first failure, after
deleting what was delivered before it. `state.rs` registers the job at start when `wants_events()`.
`metrics.rs` gains the gauge `oswx_outbox_oldest_seconds`, set by `drain` (0 when nothing waits), so
`/metrics` still reads no database.

- [ ] **Step 8: Run the whole check, then commit**

Expected: all pass, on SQLite and PostgreSQL.

```bash
git add -A && git commit -m "outbox: events in the change's transaction, delivered by a job"
```

---

### Task 2: Accounts and organisations write to the outbox

**Files:**
- Modify: `crates/server/src/admin.rs`, `crates/server/src/routes/{auth,oauth,orgs,lifecycle,admin_users}.rs`
- Test: `tests/{accounts_admin,admin,ext_seams,lifecycle,oauth,orgs}.rs`

**Interfaces:**
- Consumes: `outbox::{record, record_alone}`, `TestServer::drained`.
- Produces: `Accepted::record(&self, tx: &mut dyn Tx, ext: &dyn Extensions, now: f64, ctx: &Context) ->
  anyhow::Result<()>` (the events) and `Accepted::notify(self, ext, ctx)` (the `member_added` hook, after the
  commit), in place of `Accepted::announce`.

- [ ] **Step 1: Write the failing test**

In `tests/orgs.rs` and `tests/lifecycle.rs`:

```rust
#[tokio::test] async fn a_request_that_rolls_back_leaves_no_event() {
    // FlakyStore refuses the commit of a rename
    assert_eq!(server.scalar::<i64>("SELECT COUNT(*) FROM event_outbox").await, 0);
}
#[tokio::test] async fn deleting_an_account_records_every_departure_first() {
    // a member of two organisations deletes their account; job stopped
    assert_eq!(kinds(&rows), ["member_removed", "member_removed", "account_deleted"]);
}
```

- [ ] **Step 2: Run it**

Run: `cargo test -p oswx-server --test orgs --test lifecycle -j 2`
Expected: FAIL, no rows (events are still told by `emit`).

- [ ] **Step 3: Convert every `emit` in these files**

Each becomes `record` as the last write before the commit, in the order the calls had. The two exports in
`lifecycle.rs` become `record_alone` before the answer begins; if it fails, the request answers 500 and
nothing is downloaded. `admin.rs` commands record in their transaction; a running server delivers later. The
hooks `notify_member_added` and `notify_member_removed` stay in the announcing steps.

- [ ] **Step 4: Add `server.drained().await`** before each assertion on recorded events in the listed tests.
  The expected events and their order do not change; a test that needs a different order has found a bug.

- [ ] **Step 5: Run the whole check, then commit**

```bash
git add -A && git commit -m "accounts and organisations: events in their transactions"
```

---

### Task 3: Projects, folders, documents, versions and restore

**Files:**
- Modify: `crates/server/src/routes/{projects,project_copy,folders,documents,history}.rs`,
  `crates/server/src/{record,journal}.rs`, `crates/server/src/room/{mod,change}.rs`
- Test: `tests/{documents,folders,history,libraries,project_copy,lifecycle_rooms}.rs`

**Interfaces:**
- Consumes: `outbox::{record, NewOutboxRow}`, `TestServer::drained`.
- Produces: `record::Extra::Outbox { row: NewOutboxRow }`, inserted in the record's own transaction;
  `ServerChangeOptions` gains `event: Option<ServerChangeEvent>`, where
  `pub type ServerChangeEvent = Arc<dyn Fn(Seq) -> anyhow::Result<NewOutboxRow> + Send + Sync>`.

A restore is written by the journal, not by the request, so its event has to travel with the journal record.
The room calls the function once the change has its seq.

- [ ] **Step 1: Write the failing tests** in `tests/history.rs`

```rust
#[tokio::test] async fn a_restore_and_its_event_are_one_write() {
    // job stopped; restore to seq 1; server.crash() as soon as the restore answers; start again
    server.drained().await;
    assert_eq!(recorder.restored(), vec![new_seq]);
}
#[tokio::test] async fn a_restore_the_journal_refuses_leaves_no_event() {
    // flaky.refuse_server_change_once()
    assert_eq!(restored_rows_for_the_refused_seq, 0);
}
#[tokio::test] async fn a_restore_that_changes_nothing_leaves_no_event() { assert_eq!(rows, 0); }
```

- [ ] **Step 2: Run them**

Run: `cargo test -p oswx-server --test history -j 2`
Expected: FAIL, the event is missing after the crash.

- [ ] **Step 3: Implement `Extra::Outbox` and convert `restore`**, then convert every other `emit` in these
  files as in Task 2 (the document creation records in the transaction that inserts the document).

- [ ] **Step 4: Add `server.drained().await`** before each assertion on recorded events in the listed tests.

- [ ] **Step 5: Run the whole check**, and `cargo test -p oswx-server --release --test performance -j 2 --
  --ignored` before and after. Expected: all pass; journal times within the run-to-run spread, since ordinary
  changes carry no `Extra::Outbox`.

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "projects and documents: events in their transactions, restore's in the journal's"
```

---

### Task 4: Remove `emit`; documents

**Files:**
- Modify: `crates/server/src/ext.rs` (remove `emit` and its test), `AGENTS.md`, `CHANGELOG.md`,
  `docs/self-hosting.md` (the metric)

- [ ] **Step 1: Remove `ext::emit`.** Run: `grep -rn "emit(" crates/server/src`. Expected: no call left.
- [ ] **Step 2: Update the documents.** AGENTS.md: `outbox.rs` in the map; rule 2 now says events are written in
  the change's transaction with `outbox::record`, not in `commit_then`; rule 7 says an outbox row holds the
  client's address until it is delivered. CHANGELOG, under Unreleased, marked breaking for extensions: the new
  `on_event`, `Delivery`, `wants_events`, `Cow` fields, and `emit` gone.
- [ ] **Step 3: Run the whole check, then commit**

```bash
git add -A && git commit -m "ext: remove emit; docs for the outbox"
```

## After the waves

Whole-branch review by the most capable model, then one PR to openswx-collab `main` (the owner's standing
permission covers merging it once every check passes). No release: 4c2 follows.
