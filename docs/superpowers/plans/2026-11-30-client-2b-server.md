# Client 2b, plan A: the server and engine side of the synced drive

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give openswx 2b (plan B) what it needs from openswx-collab: deleting a cloud folder with its
contents, moving a cloud document to a newer part format, a diff and undo state in the Python package,
and the two server fixes carried from 2a.

**Architecture:** All server changes go through the existing paths: REST deletes through `org_queue` and
`commit_then`, and the format upgrade through `room/change.rs` and the journal like every change. The
engine stays sans-I/O. `crates/core-py` exposes the new engine calls and a `diff` function.

**Tech Stack:** Rust 2024 (workspace as is), PyO3 abi3-py311, maturin, pytest; SQLite and PostgreSQL.

**Spec:** `docs/superpowers/specs/2026-11-30-client-2b-design.md` ("Moving between roots" › deleting a
cloud folder, "Sync issues", "Moving a cloud document to a newer part format", "Carried from 2a").
Protocol contract: `docs/protocol.md`.

**Where:** openswx-collab, a worktree on a new branch `client-2b/server` from `origin/main`.

## Global Constraints

- AGENTS.md rules 1–9 hold. The server reads only the document's top-level integer `version`
  (`content::format_version`), as it already does; it interprets nothing else in content.
- Every field a client sends has a type and a size limit; every new message or field gets a hostile test
  beside the friendly one (`crates/server/tests/hardening.rs` pattern).
- `docs/protocol.md` and `CHANGELOG.md` are updated in the task that changes behaviour; both doc tests
  (`crates/core/tests/protocol_doc.rs`, `crates/server/src/protocol_doc.rs`) pass.
- These are additions to protocol 2 (unreleased): `protocol` stays 2; no compatibility with unreleased
  builds is kept.
- A project you cannot open answers 404, never 403, and its names never reach other people.
- AGENTS.md "Before you finish" passes after every task (`cargo fmt --check`, clippy with `-D warnings`,
  `cargo test --workspace -j 2`, `python tools/test_postgres_rust.py`); the wheel's pytest after any task
  touching `crates/core-py` or the engine; both convergence suites after any task touching `crates/core`,
  `room/` or `journal.rs`.
- Commit messages carry no Claude attribution (owner's global rule). Push and PR only with the owner's
  go-ahead.

**Plan rulings (against the spec):**
- The spec says the engine gains an accessor for the confirmed state as an issue's base. It is not needed:
  `Engine.live()` read right after the refusal is the document with exactly the rolled-back changes taken
  out, and `before` (already in the event) is the user's version, so `diff(live_after, before)` is exactly
  the user's refused edit. Plan B saves those two. What the core does need is a `diff` exported to Python
  (Task 1).
- After an upgrade, every other connection to the document is closed with 4403 ("your access changed"),
  so each rejoins and gets a welcome with the new format: an existing code, no new message.

## Review Focus

1. **Two upgrades race** (two new clients open an old document at once): exactly one is accepted; the other
   is refused `stale`, and after reconnecting its client is not read-only and does not upgrade again.
   Test in Task 4.
2. **An upgrade while an old client has pending changes in flight**: those changes are either judged before
   the upgrade (and the upgrade, based earlier, is `stale`) or arrive after it and are refused
   `read_only`; none is applied on top of the new format. Test in Task 4.
3. **A folder deleted while someone has one of its documents open**: their connection closes 4404, the
   document is purged like a single deleted document, and a later `GET` of any of them is 404. Test in
   Task 3.
4. **The server restarts right after an accepted upgrade**: the room loads with the new format version
   (the column and the journal agree). Test in Task 4.
5. **`diff` from Python on documents with keyed lists and positions**: the ops it returns, applied with the
   engine's own rules to the first document, give the second. Test in Task 1.

---

### Task 1: `diff`, `can_undo` and `can_redo` for Python

**Files:**
- Modify: `crates/core/src/client/mod.rs` (accessors), `crates/core/src/client/tests.rs`
- Modify: `crates/core-py/src/lib.rs`, `crates/core-py/src/convert.rs` if needed,
  `crates/core-py/python/openswx_collab_core/__init__.pyi`, `crates/core-py/README.md` ("Contract for the
  app"), `crates/core-py/tests/test_engine.py`

**Interfaces:**
- Produces (Rust): `Engine::can_undo(&self) -> bool`, `Engine::can_redo(&self) -> bool`: true when `undo()`
  / `redo()` would produce a change now (an entry exists whose inverse still applies to `live`, not passing
  over entries waiting for an answer).
- Produces (Python): `Engine.can_undo` and `Engine.can_redo` (read-only properties);
  module function `diff(old, new) -> list[dict]`, the operations taking `old` to `new` in the same plain
  form `Engine.receive` returns for remote operations (so openswx's `patch.apply_ops` takes them as is).

- [ ] **Step 1:** Engine unit tests: `can_undo` false on a new engine; true after `edit`; false after undoing
  the only change and `can_redo` true; `can_undo` false when the only entry's inverse no longer applies
  (another client removed what it touched).
- [ ] **Step 2:** Implement the accessors; run `cargo test -p oswx-core -j 2`. Expected: PASS.
- [ ] **Step 3:** Python tests: `diff` of two documents with a keyed list (insert, move, remove by id) and a
  nested map, applied through a second engine's `local_change`/`receive` path or the core's apply, equals
  the second document; `diff(a, a) == []`; `diff` with NaN or bytes raises `ValueError` naming the problem
  (as `local_change` does); `can_undo`/`can_redo` follow `local_change`, `undo`, `redo`.
- [ ] **Step 4:** Implement the bindings (reuse `convert.rs` both ways and the core's `diff`, positions
  included) and the `.pyi` and README entries.
- [ ] **Step 5:** `maturin develop -m crates/core-py/Cargo.toml && python -m pytest crates/core-py/tests`.
  Expected: PASS.
- [ ] **Step 6:** Commit: `core-py: diff, can_undo and can_redo`.

### Task 2: The two server fixes carried from 2a

**Files:**
- Modify: `crates/server/src/room/change.rs`, `crates/server/src/room/history.rs` (undo judging), tests in
  `crates/server/tests/` (the live-protocol test file that covers undo, and the one covering duplicate
  change ids), `docs/protocol.md` ("Undo and revert"), `CHANGELOG.md`

**Interfaces:** none new.

- [ ] **Step 1:** Failing test, in order: a client sends change A (a duplicate change id the journal refuses,
  the race described in `change.rs`'s module doc) followed by B and C on the same connection; the answers
  reach the client in the order sent (A's answer before B's and C's). Use the existing test hooks for the
  journal duplicate path.
- [ ] **Step 2:** Failing test, undo too old: an undo whose `base_seq` is older than the history the server
  keeps for judging, of a change that is itself still inside that history, is refused `too_old` (not
  `invalid`); an undo of a change outside that history stays `invalid` ("that change is too old to take
  back").
- [ ] **Step 3:** Fix both: the duplicate-refusal answer waits behind the connection's earlier messages
  like any other (`change.rs` "later messages wait behind it in order"); the undo judgement distinguishes
  an old base from an old target.
- [ ] **Step 4:** Update `docs/protocol.md` "Undo and revert" (the `too_old` case) and `CHANGELOG.md`.
- [ ] **Step 5:** Run the server suite and both convergence suites. Expected: PASS.
- [ ] **Step 6:** Commit: `server: duplicate refusals answer in order; an undo with an old base is too_old`.

### Task 3: Delete a cloud folder with its contents

**Files:**
- Modify: `crates/server/src/routes/folders.rs`, `crates/server/src/store/{mod.rs,sql.rs,shared.rs}` as
  needed, `crates/server/src/purge.rs` (if documents of a folder need a batch entry point),
  `crates/server/src/hub.rs` (closing rooms of deleted documents, as the document delete does)
- Test: `crates/server/tests/` (the folders test file), `crates/server/tests/hardening.rs`
- Modify: `docs/protocol.md` (REST table, folders row), `CHANGELOG.md`

**Interfaces:**
- Produces: `DELETE /api/folders/{id}?contents=delete` (editors): 204; deletes the folder, every folder
  inside it and every document in any of them, in one transaction; each document then goes through the
  same second step as `DELETE /api/documents/{id}` (purge), and its open connections close 4404. Without
  the parameter the behaviour is as today (contents move to the parent). *(Plan ruling: a parameter rather than a changed default, so a caller that
  relies on today's safe behaviour keeps it.)*

- [ ] **Step 1:** Failing tests: a folder with a subfolder and three documents (one open by another user's
  live connection) is deleted with `contents=delete`; afterwards every document and both folders answer
  404, the live connection was closed 4404, and the project's document list no longer shows them; a
  `FolderDeleted` event and a `DocumentDeleted` event per document are emitted after the commit (check
  against how `delete_document` emits).
- [ ] **Step 2:** Hostile tests: a viewer gets 403 for a project they can see (as today's folder delete);
  a folder in a project the caller cannot open gets 404; `contents=` with any other value is 400; a folder
  id of another project's folder through a path the caller can see is 404; a 33-deep tree deletes whole.
- [ ] **Step 3:** Implement: gather the subtree with the existing `Tree` walker (bounded, cycle-safe),
  delete documents first-step style and folders in the same transaction, then in `commit_then` close rooms
  and start purges exactly as the single delete does. Nothing that can fail runs after the commit.
- [ ] **Step 4:** Update the protocol doc row and the module doc of `folders.rs`; `CHANGELOG.md`.
- [ ] **Step 5:** Run the server suite on SQLite and `python tools/test_postgres_rust.py`. Expected: PASS.
- [ ] **Step 6:** Commit: `server: delete a folder with what is in it`.

### Task 4: Moving a cloud document to a newer part format

**Files:**
- Modify: `crates/core/src/wire.rs` (fields), `crates/core/vectors/` (vectors for the new fields),
  `crates/core/src/client/{mod.rs,receive.rs,state.rs}` (the engine's upgrade call), `crates/core/src/client/tests.rs`
- Modify: `crates/server/src/room/{change.rs,people.rs,mod.rs}`, `crates/server/src/journal.rs`,
  `crates/server/src/store/{mod.rs,shared.rs}` (the column update in the journal's batch),
  `crates/server/src/content.rs` (if a helper is needed)
- Modify: `crates/core-py/src/lib.rs`, `.pyi`, README, `tests/test_engine.py`
- Test: `crates/server/tests/` (a new `format_upgrade.rs`), `crates/server/tests/hardening.rs`,
  `crates/core/tests/convergence.rs`, `crates/server/tests/convergence.rs`
- Modify: `docs/protocol.md` ("Joining", the message tables, "Making a change"), `CHANGELOG.md`

**Interfaces:**
- Produces (wire): `welcome` gains `format_version`? (the document's, when it has one) and
  `upgradable`? (true only when the client's `hello.format_version` is greater than the document's and the
  role is editor or owner). `change` (client → server) gains `format_version`? (integer, 1 to 2^31−1).
- Produces (server): a change carrying `format_version` is an **upgrade**. It is accepted only when: the
  connection's welcome said `upgradable`; `format_version` equals the connection's `hello.format_version`
  and is greater than the document's; the document that results from its ops has top-level `version`
  equal to it; it is judged like any change against its `base_seq` (`stale` when anything changed since).
  Otherwise it is refused `invalid` (or `read_only` for a viewer). Any change without `format_version`
  whose ops write `/version` (or replace the root) is refused `invalid`. On durability the journal record
  carries the new version and the store sets the document's `format_version` column in the same batch
  transaction (epoch-checked like every journal write); the room's `format_version` moves; every other
  connection of the document is closed 4403.
- Produces (engine): `Engine::upgrade(&mut self, doc: Value, format_version: i64, change_id: &str,
  command: &str) -> Result<LocalChange, …>`, allowed only while read-only by a welcome that said
  `upgradable` and with no pending changes; returns the change (a whole-document diff, as `local_change`)
  carrying `format_version`. Its acceptance clears read-only. `Event::Welcome` gains `upgradable: bool`.
- Produces (Python): `Engine.upgrade(doc, format_version, change_id, command)` mirroring `local_change`'s
  return; the welcome event dict gains `upgradable`.

- [ ] **Step 1:** Wire: fields with bounds in `wire.rs`, vectors (friendly and out-of-range), round-trip
  tests; `protocol_doc.rs` passes once the doc rows exist.
- [ ] **Step 2:** Server failing tests (`format_upgrade.rs`): a document created at version 2; a client with
  `hello.format_version = 3` gets `read_only: true, upgradable: true`; it sends an upgrade setting
  `/version` to 3; the answer is accepted, the document's REST `format_version` is 3, a connected version-2
  client was closed 4403 and on rejoining gets `read_only: true, upgradable` absent; the version-3 client
  rejoining gets `read_only: false`. A server restart after the upgrade keeps version 3 (Review Focus 4).
- [ ] **Step 3:** Hostile tests: a viewer's upgrade (`read_only`); `format_version` lower, equal, or not
  equal to its `hello`; a result whose `/version` differs; an ordinary change writing `/version`; an
  upgrade from a client whose welcome did not say `upgradable`; two upgrades racing (one `stale`, Review
  Focus 1); an old client's change in flight across the upgrade (Review Focus 2).
- [ ] **Step 4:** Implement the server side in `room/change.rs` (judging), `people.rs` (`upgradable` in the
  welcome), the journal record and the store's column update in the same transaction, and the 4403 closes
  after durability (nothing that can fail runs after the report).
- [ ] **Step 5:** Engine: unit tests (`upgrade` refused when not upgradable or with pending changes;
  accepted clears read-only; refused `stale` leaves it read-only and upgradable for a retry after the next
  welcome), then implement; Python binding and tests.
- [ ] **Step 6:** Convergence: in both suites, one simulated client starts at a newer format and upgrades
  mid-run; afterwards old-format clients make no accepted change, every client's document converges, and
  restarts from saved state replay correctly.
- [ ] **Step 7:** `docs/protocol.md` (welcome and change rows, "Joining" for `upgradable`, a short
  "Upgrading a document's format" subsection) and `CHANGELOG.md`.
- [ ] **Step 8:** Full "Before you finish" list. Expected: PASS.
- [ ] **Step 9:** Commit: `protocol: move a document to a newer format version`.
