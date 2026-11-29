# Client 2a, plan A: the sync engine and the Python package

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the test reference client into `oswx_core::client::Engine` and ship it to Python as the
wheel `openswx-collab-core`, so openswx (plan B) runs the same sync rules the convergence tests check.

**Architecture:** The engine is sans-I/O: callers hand it the document after a command and frames from the
server; it returns operations to apply, frames to send and events. It lives in `crates/core` (no async, no
I/O, as today). `crates/core-py` wraps it with PyO3 and is built by maturin as an abi3 wheel.

**Tech Stack:** Rust 2024 (workspace as is), PyO3 (abi3-py311), maturin, `rmpv` (already used by `wire.rs`),
pytest for the bindings, GitHub Actions (`PyO3/maturin-action`).

**Spec:** `docs/superpowers/specs/2026-11-29-client-2a-design.md` ("Packages", "The engine", "Ids",
"Protocol changes", "Tests"). Protocol contract: `docs/protocol.md`.

## Global Constraints

- `crates/core` stays pure: no async, no I/O, no clock, no randomness. Change ids and timestamps are passed in.
- New item ids are made by the app (plan B, Task 2), not the engine: the spec's "the id counter's reserved
  block" lives in openswx's installation id, shared by all of its documents *(plan ruling: one counter per
  client id, whichever document uses it)*.
- Every rule in `docs/protocol.md` "Making a change", "Changes from others", "Undo and revert",
  "Reconnecting" holds; answers are idempotent; seq never moves backwards.
- Wheel: name `openswx-collab-core`, module `openswx_collab_core`, abi3 for CPython 3.11+; targets Windows
  x86_64, macOS arm64 and x86_64, Linux x86_64 and aarch64 (manylinux); version = the server's version.
- The Python line (`protocol/`, `server/`, root `tests/`) is not touched.
- AGENTS.md "Before you finish" commands pass after every task; `crates/core/tests/convergence.rs` and
  `crates/server/tests/convergence.rs` pass after every task that touches the engine.
- Never log or `Debug`-print a token (the `hello` already redacts it; keep it so in the bindings).
- Commit messages carry no Claude attribution (owner's global rule).

## Review Focus

1. **A crash between a local change and its frame going out**: the saved state, loaded again, resends the
   change with its original `change_id`, `base_seq` and `depends`, and an `accepted` for it is settled
   once. Test in Task 4.
2. **An event of the client's own change in a reconnect catch-up**, followed by the `accepted` for its
   resend: applied once, `pending` empty, seq unchanged by the late `accepted`. Test in Task 3.
3. **`server_error` while later changes depend on it**: the dependents come back `dependency` and are
   rolled back; the `server_error` change is resent with the same id, not rolled back. Test in Task 3.
4. **Undo of a change that is still pending** (offline), then that change refused on reconnect: the undo
   is rolled back with it (it depends on it) and `live` equals `confirmed`. Test in Task 2.
5. **A Python caller passing values the engine refuses** (NaN, bytes, a list with duplicate ids, a 65-deep
   map): a Python exception naming the problem, never a panic across the boundary. Test in Task 6.

---

### Task 1: Promote the reference client to `oswx_core::client`

**Files:**
- Create: `crates/core/src/client/mod.rs` (the engine), `crates/core/src/client/tests.rs` (unit tests)
- Modify: `crates/core/src/lib.rs` (add `pub mod client;` and re-export `Engine`, `Outcome`, `Event`)
- Modify: `crates/core/tests/convergence.rs`, `crates/server/tests/convergence.rs` (use `oswx_core::client::Engine`)
- Delete: `crates/core/tests/common/client.rs` (and its `mod` line)

**Interfaces:**
- Produces:
  - `pub struct Engine` with `pub fn new(client_id: &str, doc: Value, seq: Seq) -> Engine` (`client_id` is
    `<user id>.<client id>`, as `welcome.you.client_id`).
  - `pub fn confirmed(&self) -> &Value`, `pub fn live(&self) -> &Value`, `pub fn seq(&self) -> Seq`,
    `pub fn has_pending(&self) -> bool`, `pub fn pending_count(&self) -> usize`.
  - `pub fn edit(&mut self, ops: Vec<Op>, reads: BTreeSet<Path>, change_id: &str, command: &str) -> Change`
    (the reference client's `edit`, with the id and label passed in).
  - `pub fn expected_live(&self) -> Value` (test aid, `#[doc(hidden)]`).

- [ ] **Step 1:** Move the reference client into `client/mod.rs` unchanged in behaviour, rename `Client` →
  `Engine`, take `change_id` and `command` as parameters, drop `new_item_id`, `accepted` and `refusals`
  from the struct (the convergence tests keep their own counts from what the engine returns in Task 3; until
  then keep `ToClient` as a `#[doc(hidden)]` test entry point `receive_simple(ToClient)`).
- [ ] **Step 2:** Point both convergence tests at `oswx_core::client::Engine` (they make ids and change ids
  themselves, as the old `new_item_id` did: `"{client}.{n}"` and `"{client}#{n}"`).
- [ ] **Step 3:** Run `cargo test -p oswx-core -j 2` and `cargo test -p oswx-server --test convergence -j 2`.
  Expected: PASS, the same number of convergence cases as before.
- [ ] **Step 4:** Commit: `core: the reference client becomes oswx_core::client::Engine`.

### Task 2: Local changes by diff, and undo/redo

**Files:**
- Modify: `crates/core/src/client/mod.rs`; Test: `crates/core/src/client/tests.rs`

**Interfaces:**
- Consumes: `diff(&Value, &Plain) -> Result<Vec<Op>, ValueError>` (`crates/core/src/diff.rs`), `apply`.
- Produces:
  - `pub fn local_change(&mut self, after: &Plain, reads: BTreeSet<Path>, change_id: &str, command: &str, offline: bool, at_ms: i64) -> Result<Option<LocalChange>, ValueError>`:
    diffs `after` against `live`; `None` when nothing changed; otherwise records the pending change (with
    its inverse, `depends`, `offline`, `at_ms`) and returns it.
  - `pub struct LocalChange { pub change: Change, pub frame: ClientMsg }` (`frame` = `ClientMsg::Change`).
  - `pub fn undo(&mut self, change_id: &str, offline: bool, at_ms: i64) -> Option<(Vec<Op>, LocalChange)>`
    and `pub fn redo(...)` with the same shape: the ops to apply to the open document, and the change
    (`undo_of` set to the undone change's id; ops = its kept inverse). `None` when there is nothing to
    undo/redo.
  - Undo history: the client's own changes (accepted or pending) in order, newest last; each can be undone
    once; redo = undo of the newest undo; a new non-undo change clears the redo side. Cap 100 entries.

- [ ] **Step 1: Write the failing tests** in `client/tests.rs`:
  - `local_change_diffs_against_live_and_queues`: engine on `{"features": []}`; `after` adds a feature
    `{"id": "u.c.1", "name": "Sketch1"}`; result `Some`, one `Insert` op, `pending_count() == 1`,
    `live().to_plain() == after`.
  - `an_unchanged_document_makes_no_change`: `local_change(live.to_plain())` → `Ok(None)`.
  - `a_second_change_depends_on_the_first_it_overlaps`: edit `features/u.c.1/params/x`, then the same key →
    second change's `depends == [first id]`; editing another feature → `depends` empty.
  - `undo_sends_the_kept_inverse_with_undo_of`: after a change, `undo` returns ops that make `live` equal
    the state before, and a change with `undo_of == Some(first id)`; a second `undo` with no other change
    returns `None` for that change (each change undone once) and undoes the next older one if any.
  - `redo_is_an_undo_of_the_undo`: `redo` after `undo` restores the edit; its `undo_of` is the undo's id.
  - `undoing_a_pending_change_then_its_refusal_rolls_back_both` (Review Focus 4): change A pending, undo of
    A pending (depends on A), `Rejected{A, stale}` → both gone, `live == confirmed`.
- [ ] **Step 2:** Run `cargo test -p oswx-core client::` → FAIL (functions missing).
- [ ] **Step 3:** Implement. `depends` as in the reference client (overlap of writes/removals/reads with
  pending writes/removals). The undo of a change depends on that change while it is pending.
- [ ] **Step 4:** Run `cargo test -p oswx-core client::` → PASS.
- [ ] **Step 5:** Commit: `core: the engine makes changes by diff, and undoes and redoes them`.

### Task 3: Server frames in, outcomes out

**Files:**
- Modify: `crates/core/src/client/mod.rs`; Test: `crates/core/src/client/tests.rs`
- Modify: `crates/core/tests/convergence.rs`, `crates/server/tests/convergence.rs` (drive `receive` with real `ServerMsg`s; delete `ToClient`/`receive_simple`)

**Interfaces:**
- Consumes: `ServerMsg`, `ClientMsg`, `ChangeEvent`, `RejectCode` (`crates/core/src/wire.rs`).
- Produces:
  - `pub fn receive(&mut self, msg: ServerMsg) -> Outcome`.
  - `pub fn hello_last_seq(&self) -> Option<Seq>` (None before any welcome).
  - `pub fn resends(&self) -> Vec<ClientMsg>`: every pending change, original fields, oldest first, at
    most 1,000.
  - `pub struct Outcome { pub apply: Vec<Op>, pub send: Vec<ClientMsg>, pub events: Vec<Event>, pub other: Option<ServerMsg> }`
    — `apply`: ops that turn what the open document showed before into the new `live` (in order); `other`:
    any frame the engine does not own (presence, drafts, peers, locks, rebuild reports, errors, lock
    results), handed back unchanged.
  - `pub enum Event { Welcome { replaced: bool, read_only: bool }, Accepted { change_id, seq }, Refused { change_id, code: RejectCode, message: String, conflicts: Vec<Conflict>, rolled_back: Vec<RolledBack>, before: Value }, NameTaken { name: Arc<str>, rolled_back: Vec<RolledBack>, before: Value }, TooOld { rolled_back: Vec<RolledBack>, before: Value }, Remote { seq, author_name: String, command: Arc<str> }, Reverted { request_id: String, ok: bool, code: Option<String>, message: Option<String> } }`
    — `before` is `live` just before the rollback (what openswx keeps as a copy or renames from).
  - `pub struct RolledBack { pub change_id: Arc<str>, pub command: Arc<str>, pub offline: bool, pub at_ms: i64 }`.
- Rules (from `docs/protocol.md`):
  - `Welcome` with `content`: `confirmed = content`, seq = welcome seq, rebuild `live` from pending; with
    `changes`: apply each event; an event carrying this engine's `client_id` and a pending `change_id` marks
    that change answered (confirmed advances, the change leaves `pending`). After a welcome, `send` holds
    `resends()`.
  - `Accepted` for a settled id, or with seq ≤ current: no-op.
  - `Rejected` `server_error`: resend the same change (in `send`), nothing rolled back.
  - `Rejected` `dependency` for a change already dropped with its dependency: no-op.
  - `Rejected` `name_taken`: roll back as for any refusal, emit `NameTaken` (not `Refused`).
  - `Rejected` `too_old`: roll back that change and every later pending change, emit `TooOld`.
  - Other codes: roll back with dependents, emit `Refused`.
  - `RevertResult` ok: apply its `ops` to `confirmed` at its seq, rebuild `live`.

- [ ] **Step 1: Write the failing tests:**
  - `welcome_with_content_replaces_and_resends_pending`.
  - `own_change_in_catch_up_is_settled_once` (Review Focus 2): pending A; welcome with `changes` holding
    A's event at seq 5; then `Accepted{A, 5}` → `pending_count()==0`, `seq()==5`, `apply` of the second
    outcome empty.
  - `server_error_resends_and_dependents_are_rolled_back` (Review Focus 3): pending A, B (B depends on A);
    `Rejected{A, server_error}` → `send` holds A unchanged; `Rejected{B, dependency}` → B rolled back,
    A still pending.
  - `name_taken_reports_the_name_and_the_document_before`.
  - `too_old_rolls_back_everything_from_that_change`.
  - `remote_change_rebases_pending_and_returns_ops_to_apply`: applying `outcome.apply` to the plain form
    of the old `live` gives the new `live` (check with `apply` on the old live `Value`).
  - `a_frame_the_engine_does_not_own_comes_back_in_other` (a `Presence`).
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement. `apply` is computed as `diff(old_live, &new_live.to_plain())` when anything
  but a clean append happened (rollback, rebase); for a remote change with nothing pending it is the
  event's ops.
- [ ] **Step 4:** Move both convergence tests onto `receive(ServerMsg)` (build `ServerMsg::Accepted`,
  `Rejected`, `Change(ChangeEvent)` from what their simulated server decides). Run
  `cargo test -p oswx-core` and `cargo test -p oswx-server --test convergence` → PASS.
- [ ] **Step 5:** Commit: `core: the engine takes server frames and says what to apply, send and show`.

### Task 4: Save and load the engine's state

**Files:**
- Create: `crates/core/src/client/state.rs`; Test: `crates/core/src/client/tests.rs`

**Interfaces:**
- Produces: `pub fn save(&self) -> Vec<u8>` and `pub fn load(bytes: &[u8]) -> Result<Engine, StateError>`
  (MessagePack via `rmpv`: a map with `v: 1`, `client_id`, `seq`, `confirmed` (wire form), `pending`
  (each change in its wire form plus `offline`, `at_ms`, and whether it is dropped), the undo history).
  `live` is rebuilt on load, not stored. `pub enum StateError` (`thiserror`): `Version(u64)`, `Malformed(String)`.
  Also `pub fn save_change(change: &PendingRecord) -> Vec<u8>` and `pub fn load_with_tail(snapshot: &[u8], tail: &[&[u8]]) -> Result<Engine, StateError>`
  so the app can append one record per local change (fsync) and rewrite the snapshot rarely; each tail record
  is a pending change made after the snapshot (applied in order; a record already in the snapshot is skipped by `change_id`).
- `pub struct PendingRecord` is what `local_change`/`undo`/`redo` return alongside the frame
  (add `pub record: Vec<u8>` to `LocalChange`).

- [ ] **Step 1: Write the failing tests:** `save_then_load_gives_the_same_engine` (confirmed, seq, pending,
  undo history; `live` equal); `a_crash_after_a_change_resends_it_with_its_original_fields` (Review Focus
  1: snapshot, one tail record, load, `resends()` holds the change with the same `change_id`, `base`,
  `depends`; then `Accepted` settles it once); `a_newer_state_version_is_refused` (`v: 2` → `Version(2)`);
  `a_truncated_record_is_malformed_not_a_panic`.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit: `core: the engine's state saves and loads, with a tail of changes`.

### Task 5: Convergence with offline stretches, restarts, renames and undo

**Files:**
- Modify: `crates/core/tests/convergence.rs`, `crates/server/tests/convergence.rs`

- [ ] **Step 1:** Extend the random scenarios: a client may go offline for a stretch (keeps editing, frames
  held), may be restarted from `save()` plus its tail records, may undo/redo; when an edit would repeat a
  feature name, the test client handles `NameTaken` by renaming in `before` (`<name>-<n>`), diffing against
  the rolled-back `live` with `local_change`. Invariants as today plus: after everyone is online and quiet,
  every engine's `live` equals the server's document, and no accepted change is lost.
- [ ] **Step 2:** Run `cargo test -p oswx-core --test convergence` and
  `cargo test -p oswx-server --test convergence` → PASS (run the server one 5 times; it must not flake).
- [ ] **Step 3:** Commit: `convergence: offline stretches, restarts from saved state, renames and undo`.

### Task 6: `crates/core-py`, the bindings

**Files:**
- Create: `crates/core-py/Cargo.toml` (`[lib] name = "openswx_collab_core"`, `crate-type = ["cdylib"]`;
  `pyo3` at its current release on crates.io, features `["abi3-py311", "extension-module"]`), `crates/core-py/pyproject.toml`
  (maturin build backend, `name = "openswx-collab-core"`, `requires-python = ">=3.11"`, dynamic version from
  Cargo), `crates/core-py/src/lib.rs`, `crates/core-py/python/openswx_collab_core/__init__.pyi` (type stubs),
  `crates/core-py/tests/test_engine.py`, `crates/core-py/README.md`
- Modify: root `Cargo.toml` (`members` gains `crates/core-py`; `pyo3` in `[workspace.dependencies]`)

**Interfaces (Python, what plan B uses):**
- `openswx_collab_core.PROTOCOL_VERSION: int` (2).
- `class Engine`:
  - `Engine(client_id: str, doc: dict, seq: int)`; `Engine.load(snapshot: bytes, tail: list[bytes]) -> Engine`.
  - `seq: int`, `pending_count: int`, `live() -> dict`, `confirmed() -> dict` (plain form: keyed lists as
    plain lists of dicts in order).
  - `local_change(after: dict, reads: list[list[str]], change_id: str, command: str, offline: bool, at_ms: int) -> tuple[bytes, bytes] | None`
    → `(frame, record)`.
  - `undo(change_id: str, offline: bool, at_ms: int) -> tuple[list[dict], bytes, bytes] | None` →
    `(ops, frame, record)`; `redo(...)` the same.
  - `receive(frame: bytes) -> dict` → `{"apply": [op, ...], "send": [bytes, ...], "events": [event, ...], "other": dict | None}`;
    ops and events as plain dicts (`{"op": "set", "path": [...], "value": ...}`; events with `"kind"` =
    `welcome|accepted|refused|name_taken|too_old|remote|reverted` and the fields of `Event`, `before` as a
    plain dict); `other` is the decoded server message as a dict with its `t`.
  - `hello(token: str, format_version: int | None, app: str) -> bytes` (uses `hello_last_seq`);
    `resends() -> list[bytes]`; `save() -> bytes`.
- Module functions: `encode_client(msg: dict) -> bytes` (for presence, drafts, locks, revert, rebuild
  report, ping), `decode_server(frame: bytes) -> dict`.
- Errors: `ValueError` with the core's message for refused values; `RuntimeError` for a state that cannot
  load; no Rust panic reaches Python (`catch_unwind` at every entry, reported as `RuntimeError`).

- [ ] **Step 1: Write the failing tests** in `tests/test_engine.py` (run with `maturin develop` then
  `pytest`): a local change round trip (frame decodes as a `change` with the diffed ops); an accepted answer
  settles it; a refusal returns `kind == "refused"` with `before` and `rolled_back`; `save`/`load` keeps the
  pending change; `hello` never contains the token in `repr` of anything returned; Review Focus 5:
  `local_change({"x": float("nan")}, ...)`, `{"x": b"\x00"}`, a list of two dicts with the same `id`, and a
  65-deep dict each raise `ValueError` (and the engine is still usable after).
- [ ] **Step 2:** Run `cd crates/core-py && python -m venv .venv && .venv/Scripts/pip install maturin pytest && .venv/Scripts/maturin develop && .venv/Scripts/pytest` → FAIL.
- [ ] **Step 3:** Implement the bindings: one `#[pyclass] Engine` wrapping `oswx_core::client::Engine`;
  Python ↔ `Plain` conversion in one module (`src/convert.rs`), refusing NaN/inf, bytes, `\0` in strings,
  non-string keys, ints beyond i64, depth over 64 (the core's limits).
- [ ] **Step 4:** Run the tests → PASS. Run `cargo clippy --workspace --all-targets -j 2 -- -D warnings`
  (core-py builds as a normal crate in the workspace; `cargo test` skips it if PyO3 cannot link — add
  `[lib] test = false` and keep its tests in pytest).
- [ ] **Step 5:** Commit: `core-py: the engine for Python, as the wheel openswx-collab-core`.

### Task 7: Wheels in CI and on release; protocol and changelog

**Files:**
- Modify: `.github/workflows/rust.yml` (new job `wheels`: `PyO3/maturin-action` builds the wheel on
  ubuntu (x86_64 and aarch64 manylinux), windows-latest, macos-latest (arm64) and macos-15-intel (x86_64, as openswx's `build.yml` uses); each
  installs it into a fresh Python 3.11 and 3.13 and runs `crates/core-py/tests`)
- Modify: `.github/workflows/release.yml` (job `pypi-core`: on tags `v0.2.*` and later (not `v0.1.*`),
  build the same five wheels plus an sdist and publish to PyPI with trusted publishing, guarded by
  `vars.PYPI_PUBLISH == 'true'` like `pypi-protocol`)
- Modify: `docs/protocol.md` "Joining" (`client_id` is one per installation: keep it across runs; never two
  running connections of one document with one id; still 8 to 64 of `[A-Za-z0-9_-]`)
- Modify: `CHANGELOG.md` (Unreleased, 0.2.0: "Added: the wheel `openswx-collab-core` …"), `AGENTS.md`
  ("What this is": `crates/core-py`; "Before you finish": the pytest line for core-py)

- [ ] **Step 1:** Add the jobs; push the branch and check the `wheels` job passes on all five targets.
- [ ] **Step 2:** Update the docs. Run `cargo test -p oswx-core --test protocol_doc` → PASS.
- [ ] **Step 3:** Run every command in AGENTS.md "Before you finish" → PASS.
- [ ] **Step 4:** Commit: `wheels: build openswx-collab-core in CI and publish it with the server`.
