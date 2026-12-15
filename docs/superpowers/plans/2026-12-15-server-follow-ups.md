# Server follow-ups after 0.2.0 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Clear the small, still-valid server items left after 0.2.0: the red Dependabot bumps, sqlx 0.9 (and with
it the last cargo-deny ignore), two test gaps, two core tidy items, and the four CI flakes seen since 0.2.0.

**Architecture:** No behaviour change for clients and no protocol change. Dependency upgrades keep every public
signature; tests that depended on wall-clock bounds are made to prove their property by counting or by a wider
backstop; one flake is investigated to its root cause and fixed where the cause is.

**Tech Stack:** Rust 2024 (workspace as is), sqlx 0.8 -> 0.9.1, rustls 0.23.48, tokio-tungstenite 0.30.

**Spec:** none (no design needed). The items and the evidence that each still applies are in
`docs/superpowers/queue.md` ("Server follow-ups"). Rulings below are this plan's.

**Where:** openswx-collab, a worktree on a new branch `server/follow-ups` from `origin/main`. One PR. Tasks are
independent apart from Task 2 following Task 1 (both touch `Cargo.lock`); do them in order.

## Global Constraints

- AGENTS.md rules 1-9 hold; no table changes, so no migration. Released migrations (`0001_init.sql`,
  `0002_assembly_ref_history.sql`) are never edited, and their **recorded checksums must not change** (Task 2).
- Protocol stays 2; `docs/protocol.md` does not change. `CHANGELOG.md`: entries go under `## Unreleased`, in a
  `### Changed` (dependencies) or `### Fixed` (tests are not listed) subsection.
- `rust-version` in the workspace `Cargo.toml` becomes **1.94** (sqlx 0.9.1's MSRV), and its comment says so.
- sqlx features (exact): `["runtime-tokio", "tls-rustls", "sqlite-bundled", "postgres", "migrate", "macros",
  "derive"]`. Not `sqlite` (in 0.9 it also enables `load-extension`, `deserialize` and `unlock-notify`, which the
  server does not use).
- Dynamic SQL is wrapped in `sqlx::AssertSqlSafe(...)` only where the text is built from constants and
  placeholders, never from a value a client sent (every existing dynamic statement already is: keep it so).
- Every task ends with `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings` and the
  task's tests; Tasks 2, 6 and 7 also with `python tools/test_postgres_rust.py` (the touched test files at least).
  Task 4 touches `crates/core`: run `cargo test -p oswx-core -j 2` and both convergence suites
  (`cargo test -p oswx-core --test convergence -j 2`, `cargo test -p oswx-server --test convergence -j 2`).
- Commit messages: a short summary line, blank line, what and why. No Claude attribution of any kind.
- No push, PR or release in this plan.

## Review Focus

1. **A database made by 0.2.0 opened by the upgraded server**: sqlx 0.9 must find the same migration checksums,
   or every existing install refuses to start. Pinned by `the_embedded_migrations_keep_their_released_checksums`
   (Task 2).
2. **PostgreSQL startup options after 0.9's automatic escaping**: the hand-escaped `read\ committed` would
   become a literal backslash and the connection would fail or run at another isolation level. Pinned by
   `every_connection_runs_at_read_committed` (Task 2, PostgreSQL suite).
3. **A reset that committed but reported an error**: the password is set, the link is used up, and the
   sign-in counts still stand until a later reset commits; no 200 for the used-up link. Pinned by Task 3.
4. **A snapshot's conflict index with a hostile or corrupted segment** (`""`, 201 characters, `$list`, `~x`):
   refused at load instead of building an index no path can address. Pinned by Task 4.
5. **A slow CI runner**: the S3 hold test must not report "blocked" because the uploader was starved, nor pass
   when the upload kept taking bytes. Pinned by the byte thresholds in Task 5.

---

### Task 1: Take Dependabot PR 35's bumps and build with rustls 0.23.48

**Files:**
- Modify: `Cargo.toml` (`tokio-tungstenite = { version = "0.30", ... }`), `Cargo.lock`
- Modify: `crates/server/tests/email.rs:781` (`tls_mail_server`)
- Modify: any file the 0.30 bump breaks (expected: none or a few in `crates/server/tests/common/live.rs`,
  `crates/loadgen/src/`)
- Modify: `CHANGELOG.md`

**Interfaces:**
- Consumes: nothing.
- Produces: a `Cargo.lock` with hyper 1.13.1, hyper-util 0.1.22, serde 1.0.230, tokio-tungstenite 0.30.0,
  rand 0.10.5, rcgen 0.14.12, rustls 0.23.48, sha2 0.11.3, zip 9.9.0 (Task 2 builds on it).

- [ ] **Step 1: Reproduce the failure.** In `Cargo.toml` set `tokio-tungstenite = { version = "0.30", features =
  ["rustls-tls-webpki-roots"] }`, then `cargo update -p hyper -p hyper-util -p serde -p tokio-tungstenite -p rand
  -p rcgen -p rustls -p sha2 -p zip`.
- [ ] **Step 2: Run** `cargo clippy --workspace --all-targets -j 2 -- -D warnings`.
  Expected: FAIL with ``use of deprecated function `tokio_rustls::rustls::crypto::ring::default_provider` ``
  at `crates/server/tests/email.rs:781` (and possibly tokio-tungstenite 0.30 API errors).
- [ ] **Step 3: Fix.** In `tls_mail_server`, keep the ring provider and put on that `let` statement:
  `#[allow(deprecated)] // rustls 0.23.48 deprecates ring's provider for lacking post-quantum key exchange; a test mail server on 127.0.0.1 does not need it.`
  (Ruling: do not switch the workspace to aws-lc-rs in this plan; that is a dependency decision of its own.)
  Fix any tokio-tungstenite 0.30 compile errors by following its changelog, changing only call sites.
- [ ] **Step 4: Run** clippy as above, then `cargo test --workspace -j 2`. Expected: PASS.
- [ ] **Step 5:** `CHANGELOG.md` `## Unreleased` / `### Changed`: "Dependencies: tokio-tungstenite 0.30, rustls
  0.23.48 and seven patch releases." Commit: `deps: take the December bumps (tokio-tungstenite 0.30, rustls 0.23.48)`.

### Task 2: sqlx 0.9.1, and the SQLite advisory ignore goes

**Files:**
- Modify: `Cargo.toml` (sqlx line, `rust-version` and its comment), `Cargo.lock`, `deny.toml` (remove the
  RUSTSEC-2026-0459 entry and its comment; leave `ignore = []`)
- Modify: `crates/server/src/store/postgres.rs:243-244` (the isolation option), `crates/server/src/store/shared.rs`,
  `crates/server/src/store/postgres.rs` (dynamic `query*()` calls), and the tests with dynamic SQL:
  `crates/server/tests/{oauth.rs,store.rs,common/mod.rs}`
- Modify: wherever the `Migrate`/`Migrator` API changed (`crates/server/src/store/{sqlite.rs,postgres.rs,shared.rs}`,
  `crates/server/tests/{store.rs,postgres.rs}` `newer_migrator` and the edited-migration tests)
- Test: `crates/server/tests/store.rs`, `crates/server/tests/postgres.rs`
- Modify: `CHANGELOG.md`

**Interfaces:**
- Consumes: Task 1's `Cargo.lock`.
- Produces: no new API. `Cargo.lock` has `libsqlite3-sys` >= 0.39 (0.40.0 at the time of writing).

- [ ] **Step 1: Record the released checksums, before any change.** On the unchanged tree, print
  `hex::encode(&*m.checksum)` for every `m` in `oswx_server::store::sqlite::MIGRATOR.iter()` and
  `oswx_server::store::postgres::MIGRATOR.iter()` (a throwaway `#[test]` with `println!`, run with
  `--nocapture`, then deleted). These four strings are the constants of Step 2.
- [ ] **Step 2: Failing tests.**
  - In `tests/store.rs`:
    ```rust
    /// sqlx records a migration's checksum in `_sqlx_migrations`; a database made by 0.2.0 opens only if the
    /// embedded migrations still hash to what it recorded.
    #[test]
    fn the_embedded_migrations_keep_their_released_checksums() {
        const SQLITE: [(i64, &str); 2] = [(1, "<0001 sqlite from Step 1>"), (2, "<0002 sqlite>")];
        const POSTGRES: [(i64, &str); 2] = [(1, "<0001 postgres>"), (2, "<0002 postgres>")];
        let got = |m: &sqlx::migrate::Migrator| -> Vec<(i64, String)> {
            m.iter().map(|m| (m.version, hex::encode(&*m.checksum))).collect()
        };
        assert_eq!(got(&oswx_server::store::sqlite::MIGRATOR), SQLITE.map(|(v, c)| (v, c.to_owned())));
        assert_eq!(got(&oswx_server::store::postgres::MIGRATOR), POSTGRES.map(|(v, c)| (v, c.to_owned())));
    }
    ```
    (It passes on sqlx 0.8: it is the guard for the upgrade, run before and after.)
  - In `tests/postgres.rs` (skipped on SQLite like its neighbours):
    `every_connection_runs_at_read_committed`: open a `PgStore` on the test schema; on a connection from each of
    its three pools (transactions, reads, journal: through the existing test accessors, or `begin()`,
    a read, and `begin_journal()`), `SHOW default_transaction_isolation` returns exactly `"read committed"`.
- [ ] **Step 3: Run** `cargo test -p oswx-server --test store -j 2 the_embedded` (PASS on 0.8) and
  `python tools/test_postgres_rust.py --test postgres -- read_committed` (PASS on 0.8).
- [ ] **Step 4: Upgrade.** sqlx line exactly as in Global Constraints with `version = "0.9"`; `cargo update -p
  sqlx`; `rust-version = "1.94"` with the comment "(sqlx 0.9 needs 1.94)". Then make it build:
  - every `query`, `query_as`, `query_scalar` given a `String`/`&String`/`format!` gets
    `sqlx::AssertSqlSafe(...)`; `&'static str` constants (`sql::*`) stay as they are;
  - `.options([("default_transaction_isolation", "read committed")])` (no backslash) and delete the comment about
    writing a space as `\ `; leave the other `.options` calls as they are (numbers need no escaping);
  - adapt `Migrator`/`Migrate` uses to 0.9's API without changing what they do (embedded `migrate!`, the
    test-built migrators from a directory, the edited-migration refusals).
- [ ] **Step 5:** Remove the RUSTSEC-2026-0459 entry from `deny.toml`. Run `cargo deny check advisories`
  if cargo-deny is installed (`cargo install --locked cargo-deny` otherwise, or rely on CI's `deny` job).
  Expected: no error for RUSTSEC-2026-0459; `cargo tree -i libsqlite3-sys` shows 0.39 or later.
- [ ] **Step 6: Run** `cargo clippy --workspace --all-targets -j 2 -- -D warnings`, `cargo test --workspace -j 2`,
  `python tools/test_postgres_rust.py`. Expected: PASS, including Step 2's two tests unchanged.
- [ ] **Step 7:** `CHANGELOG.md` `### Changed`: "sqlx 0.9 (SQLite 3.5x bundled; fixes RUSTSEC-2026-0459). Building
  the server needs Rust 1.94 or later." Commit: `deps: sqlx 0.9; drop the last cargo-deny ignore`.

### Task 3: A reset that commits but reports an error

**Files:**
- Modify/Test: `crates/server/tests/email.rs`

**Interfaces:**
- Consumes: `TestServer::start_flaky_full`, `FlakyStore::{fail_commit, commit_then_fail}`, the file's `reset`,
  `confirm`, `link_in` helpers (all exist).
- Produces: nothing.

- [ ] **Step 1: Tests.**
  - In `an_uncertain_reset_keeps_the_sign_in_counts`, move `flaky.fail_commit(false);` to the line right after
    the failing `confirm` (before the `login` that expects 429). Its assertions stay.
  - New `a_reset_that_commits_but_reports_an_error_keeps_the_counts_until_a_later_reset`, same setup (mailer,
    `ada@example.com` registered, reset requested, 10 wrong logins, the 11th 429), then:
    ```rust
    flaky.commit_then_fail(true);
    assert_eq!(confirm(&server, &token, "a brand new one").await.0, StatusCode::INTERNAL_SERVER_ERROR);
    flaky.commit_then_fail(false);
    // The password was set, but the request could not know it: the counts stand.
    assert_eq!(login("a brand new one").await, StatusCode::TOO_MANY_REQUESTS);
    // The link was used up by the commit that took effect.
    assert_eq!(confirm(&server, &token, "another one").await.0, StatusCode::BAD_REQUEST);
    // A later reset that commits lifts the counts.
    assert_eq!(reset(&server, "ada@example.com").await.0, StatusCode::ACCEPTED);
    let (_, token2) = link_in(&mailer.sent().last().unwrap().text);
    assert_eq!(confirm(&server, &token2, "the newest one").await.0, StatusCode::OK);
    assert_eq!(login("the newest one").await, StatusCode::OK);
    ```
- [ ] **Step 2: Run** `cargo test -p oswx-server --test email -j 2 reset`. Expected: PASS (this pins current
  behaviour; if it fails, the failure is a real bug: stop and report it with the failing assertion).
- [ ] **Step 3:** Commit: `tests: a reset that commits but reports an error keeps the sign-in counts`.

### Task 4: Core tidy: `KeyedList::updated` keeps its key; the conflict index refuses bad segments

**Files:**
- Modify: `crates/core/src/value.rs` (`KeyedList::{inserted, removed, updated}`)
- Modify: `crates/core/src/index.rs` (`node_from_wire`)
- Test: `crates/core/tests/value.rs`, `crates/core/tests/index.rs`

**Interfaces:**
- Consumes: `crate::path::check_name(s: &str, what: &str) -> Result<(), OpError>` (exists, `pub(crate)`).
- Produces: no signature changes.

- [ ] **Step 1: Failing tests.**
  - `crates/core/tests/value.rs`, `updating_an_item_keeps_its_id_shared`: build a keyed list with item `"a"`
    (via `Value::from_plain` of `[{"id": "a", "x": 1}]`), take `let before = list.iter().next().unwrap().0.clone()`,
    then `let after_list = list.updated("a", Value::Int(2)).unwrap()` and
    `assert!(Arc::ptr_eq(&before, after_list.iter().next().unwrap().0))`; also `after_list.get("a") ==
    Some(&Value::Int(2))` and `after_list.len() == 1`. 
  - `crates/core/tests/index.rs`, `wire_segments_follow_the_path_rules`: starting from `sample_index().to_wire()`'s
    shape, a root whose `c` map has one child under each of these keys is refused (`Index::from_wire(..).is_none()`):
    `""`, `"x".repeat(201)`, `"$list"`, `"~solver"`; a child under `"x".repeat(200)` and under `"a~b"` is accepted.
- [ ] **Step 2: Run** `cargo test -p oswx-core --test value --test index -j 2`. Expected: FAIL (`ptr_eq` false;
  the bad segments accepted).
- [ ] **Step 3: Implement.**
  - `updated`: take the stored key with `out.items.get_key_value(id)` (or the imbl equivalent) and use that `Arc`
    for the `order` key instead of `Arc::from(id)`.
  - In `inserted`, `removed` and `updated`, before returning: `debug_assert_eq!(out.items.len(), out.order.len());`.
  - `node_from_wire`: a segment is refused (`return None`) unless `crate::path::check_name(seg, "a path
    segment").is_ok()` and it does not start with `'~'` (derived paths are never recorded: `index.rs` `derived`).
- [ ] **Step 4: Run** `cargo test -p oswx-core -j 2`, both convergence suites (Global Constraints). Expected: PASS.
- [ ] **Step 5:** Commit: `core: keyed-list updates keep their key; index snapshots refuse bad segments`.

### Task 5: The S3 held-up-upload test counts bytes, not time

**Files:**
- Modify/Test: `crates/server/tests/storage_s3.rs` (`an_upload_whose_parts_are_held_up_holds_no_more_than_it_is_charged`)

**Interfaces:**
- Consumes: the file's `bucket_with`, `small_parts`, `PART`, `noise`, `Fault::Hold`, `Seen::is_part`.
- Produces: nothing.

Ruling: with `parts_at_once = 2`, two parts held at the store plus the part being filled and the compressor's
buffer are what the upload may take, about 3 x `PART` of raw (incompressible) bytes. So:
`const BLOCKED_AFTER: usize = 4 * PART;` and `const NEVER_PAST: usize = 4 * PART + 1024 * 1024;`.

- [ ] **Step 1: Rewrite the feeding loop.** Keep a running `fed: usize` (bytes handed to `feed`). For each chunk:
  wait for `feed.reserve()` with a 500 ms timeout.
  - On room: send, `fed += chunk.len()`, then `assert!(fed <= NEVER_PAST, "the upload took {fed} bytes with
    parts held ({} at the store)", b.fake.count(Seen::is_part))`.
  - On timeout with `fed < BLOCKED_AFTER`: not evidence (the uploader may be starved); wait up to `WAIT` (20 s)
    on `reserve()` and continue; if `WAIT` passes with `fed < BLOCKED_AFTER`, fail:
    `"the upload stopped taking the body after only {fed} bytes"`.
  - On timeout with `fed >= BLOCKED_AFTER`: wait (up to `WAIT`) for `b.fake.count(Seen::is_part) >= 2`, then ask
    `reserve()` once more with a 500 ms timeout; timed out = `blocked = true`, break; room = send and go on (the
    `NEVER_PAST` assertion bounds this).
  Everything after the loop (`parts == 2`, the charge equalities, release, the final checks) stays as it is.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test storage_s3 -j 2 held_up` ten times in a row
  (a shell loop). Expected: PASS every time.
- [ ] **Step 3:** Commit: `tests: the held-up S3 upload counts bytes before it calls the upload blocked`.

### Task 6: Two Windows timing flakes

**Files:**
- Modify/Test: `crates/server/tests/deletion.rs` (`a_big_deletion_delays_nobody_elses_journal`, line ~217),
  `crates/server/tests/hardening.rs` (`a_batch_that_times_out_tells_nobody_and_the_resend_is_written`)

**Interfaces:**
- Consumes: nothing new.
- Produces: nothing.

Rulings: in the deletion test the proof that appends land between chunks is `between.len() >= 5`; the wall-clock
bound is only a backstop against one append waiting for the whole deletion, so it becomes **5 s** with a comment
saying so. In the hardening test the 300 ms batch timeout applies to every batch after the hang too (the resend,
the next change), which a slow runner exceeds; it becomes **2 s** (the hung commit never returns, so the test
only waits 1.7 s longer).

- [ ] **Step 1:** `deletion.rs`: `slowest < Duration::from_secs(5)`, comment "(A backstop: `between` above is the
  proof. One second flaked on Windows runners.)". `hardening.rs`: `Duration::from_secs(2)` in `short`, comment
  "(Every batch after the hang runs under this timeout too: long enough for a slow runner's normal batch.)".
- [ ] **Step 2: Run** `cargo test -p oswx-server --test deletion --test hardening -j 2` and
  `python tools/test_postgres_rust.py --test deletion --test hardening`. Expected: PASS.
- [ ] **Step 3:** Commit: `tests: widen two timing bounds that flaked on Windows runners`.

### Task 7: The assembly convergence flake (seed 2, a re-pin refused `invalid` with no cause)

**Files:**
- Investigate: `crates/server/tests/convergence.rs` (`an_assembly_over_sockets_converges`),
  `crates/core/tests/common/sim.rs` (the checker around line 700, `explained`), `crates/core/src/client/`,
  `crates/server/src/room/change.rs`, `crates/server/src/assemblies.rs`
- Modify: whichever holds the cause; Test: a named regression test beside it

**Interfaces:**
- Consumes: nothing new.
- Produces: depends on the cause; no public signature change is expected.

The failure (CI run 49045016028, macOS): `seed 2: <user>.sim-client-1#22 was refused Invalid (nothing at
["components", "k1", "ref", "version"]) with no cause in the log`, base 48, command `repin`, ops `unset
components/k1/ref/version`, then `set .../ref/document`, `set .../ref/seq` for k1 and three other components (one
of them with no `unset version`). So the client built an `unset` of a `version` that, on the server's head, was
not there, and the checker found no accepted change after base 48 that removed it.

- [ ] **Step 1: Reproduce.** Run the test with seed 2 forced (the test's seed list or an env var if it has one)
  16 at a time, in a loop, first as is, then with the recipe from the flaky-tests notes: a temporary random sleep
  of 0-150 ms in the journal write (`journal.rs` before the commit), the duplicate lookup and the welcome build.
  Keep the printed frame history of a failing run.
- [ ] **Step 2: Decide where the cause is**, from the frame history, and write it in the commit message:
  - **the sim's checker** (`explained` misses a legitimate cause, e.g. `ref` is judged as one atomic path, so a
    re-pin of the same component by the same client earlier in its queue, or the server's own re-pin, removed
    `version`): extend `explained`, with a unit test in `crates/core/tests/` named for the case;
  - **the engine** (it rebased or rebuilt a queued re-pin against a document where `version` had gone and kept
    the stale `unset`): fix in `crates/core/src/client/`, with a test in `client/tests.rs`
    named `a_queued_repin_rebuilt_after_<cause>_does_not_unset_a_missing_version` (adjust to the cause);
  - **the server** (the head the change was applied to is not the head the index judged, or an `unset` of a
    missing key under an atomic path should be `stale`): fix in `room/change.rs` or `assemblies.rs`, with a test
    in `crates/server/tests/subassemblies.rs` or `hardening.rs`, and `docs/protocol.md`/`CHANGELOG.md` if a
    client-visible answer changes.
- [ ] **Step 3: Run** the reproduction loop of Step 1 (with the sleeps) for at least 200 runs. Expected: no
  failure. Remove the sleeps. Then both convergence suites and `cargo test --workspace -j 2`. Expected: PASS.
- [ ] **Step 4:** Commit: `<area>: <the cause, in a few words>` (e.g. `sim: a re-pin's own earlier re-pin explains
  a missing version`).

---

## Before you finish (the whole branch)

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -j 2 -- -D warnings
cargo test --workspace -j 2
python tools/test_postgres_rust.py
# Task 4 touched crates/core and the engine: the wheel
maturin develop -m crates/core-py/Cargo.toml && python -m pytest crates/core-py/tests
```

All pass. The PR description lists the four flakes and what each turned out to be.
