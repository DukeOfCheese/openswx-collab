# Client rework 2a: protocol 2 in openswx, with offline editing

Date: 2026-11-29. Status: draft for the owner's approval.

Builds on `2026-11-25-collab-rebuild-design.md` (the rebuild design: "Client (openswx repository, project
2)" and "Amendments after review") and `docs/protocol.md` (the contract). Where this document and those
differ, this one is newer.

## Intent

Project 2 makes openswx's collaboration client match the new server. It ships in three releases, decided
with the owner on 2026-11-29:

- **2a (this document):** openswx speaks protocol 2, never waits on the server, and edits cloud parts
  offline. The first protocol 2 release of openswx and of the server ship together.
- **2b:** the synced drive. Cloud as a location in the file browser with folders, moving local parts and
  folders in and out, autosave, sync status per file, a "sync issues" list, viewer mode.
- **2c:** cloud assemblies.

Why: collaboration should feel like part of openswx, not an add-on. Today every command waits up to 15 s
for the server while holding the app's lock, each remote change reloads the whole part, cloud parts do
not open offline, and new features need a connection. 2a removes all four, and puts real users on the Rust
server sooner than one big release would.

## Goals

1. A command on a cloud part takes as long as on a local part, plus a diff. It never waits for the server.
2. Other people's changes patch the open part and rebuild from the first feature they touch.
3. Any cloud part opened before opens and can be edited offline, including after the app restarts. The
   changes go up on reconnect.
4. No work is lost. A change the server refuses is undone in the cloud part, and when it was made offline
   (or long enough ago that the user has moved on) the user's version is kept as a local part file.
5. Undo and redo work in cloud parts, offline too.
6. The client's sync rules exist once, in Rust, and are the code the convergence tests check.
7. Everything a 0.1.x collaboration user can do today still works: sign-in, organisations, projects,
   members, invites, sharing a part, opening it, locks, presence and drafts, history, named versions,
   restore, rebuild reports.

## Non-goals (for 2a)

- Folders in the file browser, moving files in and out, autosave, per-file sync status, the sync-issues
  list, viewer mode (2b).
- Cloud assemblies (2c). Assemblies stay refused for the Cloud as today.
- Creating a new cloud part while offline. It needs a connection (REST creates the document).
- Talking to the 0.1.x Python server. openswx 2a speaks protocol 2 only; an old server is reported as too
  old.
- Per-feature dirty tracking. Added only if measurement shows the diff matters (rebuild design).

## Anti-goals

- A command that blocks on the network, or holds the app's lock while anything waits for the server.
- Lost work: an edit that disappears without a copy the user can open.
- Two implementations of the sync rules (one in Rust for the tests, one in Python for the app).
- Agents (MCP) or users having to deal with long ids. They keep names and short labels.
- A local part behaving differently from before for someone who never uses the Cloud (beyond the new id
  form, which they do not see).

## Constraints

- openswx: Python 3.11+, one process; the engine (commands, documents) is guarded by one `APP.lock`; the
  UI is a local web page (FastAPI, SSE) in a pywebview window; agents use the same commands through MCP.
  Ships on Windows, macOS (arm64 and x86_64) and Linux, through PyPI and PyInstaller bundles.
- Server: the Rust server and `docs/protocol.md` as merged (protocol 2). Rules 1 to 9 of `AGENTS.md` hold.
  Protocol changes this design needs are listed under "Protocol changes"; each updates `docs/protocol.md`
  and the server's tests with it.
- openswx changes go on a branch from openswx's current main (the old `dev/openswx-collab` is stale: all
  of it is on main). Work in a separate worktree; the owner's main openswx checkout has unrelated work in
  progress.

## Approaches considered

Where the client's sync rules live (pending changes, `depends`, rollback of a refused change with
everything that depends on it, renaming on `name_taken`, rebasing pending changes on other people's):

| | How | Trade-off |
|---|---|---|
| **Rust engine** (chosen by the owner) | The reference client in `crates/core/tests/common/client.rs` becomes a real engine in `oswx-core`, with no network or disk of its own. Python hands it server frames and the document after each command; it hands back frames to send and operations to apply. Python keeps the WebSocket, threads and files. | The app runs the code the convergence tests check; diffs of large parts run in Rust. A wider Rust–Python boundary to design; a bug can sit on either side. |
| Python engine | The wheel provides codec, diff, apply and positions; the engine is Python, like today's `client.py`. | Easier to change and debug, but every rule is written twice and can drift; the convergence tests stop testing what users run. |
| Pure Python, no Rust | Port the codec and operations to Python. | Dropped: against the rebuild design, and a Python diff of a large part is one of the costs being removed. |

When the server refuses an offline edit, 2a keeps the user's version as a local part file (the owner's
choice) rather than building the sync-issues list now (2b).

## Design

### Packages

- **`oswx-core` gains `client`** (`crates/core/src/client/`): the engine. It is promoted from the test
  reference client and grows what the app needs (below). The convergence tests (`crates/core/tests/
  convergence.rs`, `crates/server/tests/convergence.rs`) drive the engine itself, not a copy.
- **`crates/core-py`** (new): PyO3 bindings, built with maturin as the wheel `openswx-collab-core`
  (module `openswx_collab_core`), abi3 for CPython 3.11+. Built in CI for Windows x86_64, macOS arm64 and
  x86_64, Linux x86_64 and aarch64 (manylinux), published to PyPI with the server's releases (same
  version). It replaces `openswx-collab-protocol` in openswx's `collab` extra.
- The 0.1.x Python packages (`protocol/`, `server/`) are untouched.

### The engine (Rust, no I/O)

One `Engine` per open cloud document. It holds:

- `confirmed` (the document as the server has it, as a `Value` with positions) and its seq;
- `pending`: the client's own changes not answered yet, in order, each with its ops, inverse, `reads`,
  `depends`, base seq, `change_id`, command label, `undo_of`, and when and whether it was made offline;
- `live`: confirmed with pending applied, as a `Value`;
- the client's undo history (its accepted and pending changes that can be undone, and their inverses);
- the id counter's reserved block (see "Ids").

Calls (names are the builder's; the behaviour is fixed):

- **Local change:** given the document's plain form after a command (and the command label and `reads`),
  diff against `live`, record the change with its inverse and `depends`, return the frame to send (or
  nothing if the diff is empty). One call per command.
- **Server frame in:** decode and handle `welcome`, `change`, `change.accepted`, `change.rejected`,
  `change.revert.result`, and the frames the engine does not own (presence, drafts, peers, locks, rebuild
  reports, errors), which it passes back decoded for Python to route. Returns what happened: operations
  to apply to the open document (in order, against what the document showed before), the frames to send
  (resends), and events for the UI (accepted, refused with code, conflicts and the rolled-back changes,
  renamed, too old, read-only).
- **Undo / redo:** produce the change for undoing the newest undoable change of this client (`undo_of`
  and the kept inverse) or redoing (an undo of the undo), as a local change: operations to apply to the
  open document and the frame to send.
- **Reconnect:** the hello fields (`last_seq`) and, after the welcome, the resends (original
  `change_id`, `base_seq` and `depends`, at most about 1,000 in flight).
- **Save / load:** serialise the engine's state for the local store, and load it back.

Rules it applies, as in `docs/protocol.md` ("Making a change", "Changes from others", "Undo and revert",
"Reconnecting") and the reference client: `depends` on overlapping pending changes; a refusal rolls back
the change and everything depending on it, newest first, with the kept inverses; a pending change that no
longer applies stays queued without effect; answers are idempotent; a change of its own that arrives as an
event in a catch-up is marked answered; `server_error` is resent with the same `change_id`; seq never
moves backwards.

Two cases need the app, and the engine reports them instead of acting alone:

- **`name_taken`:** the server does not rename, and features refer to each other by name (`D1@Sketch1`),
  which the engine cannot see. The engine rolls back as for any refusal and reports the name and the
  rolled-back changes, with the document as it was before the rollback. openswx takes that document,
  renames its feature to the next free name with its own rename (which rewrites references), and makes a
  new local change of it against the rolled-back `live`. The user sees the new name and no error.
- **`too_old`** (a base older than the server judges): treated like a refusal of the whole queue from that
  change on, with a kept copy. Rebasing silently would skip the conflict check. (Builder's call to revisit
  if it shows up in practice; the server keeps 500 changes for judging.)

### Ids

- The **installation id**: one random id per installation and server, kept in `~/.openswx/collab/`. It is
  the protocol's `client_id`. Its counter is kept beside it and never goes backwards: the app reserves
  blocks (say 1,000) by writing the high-water mark before using any id of the block, so a crash skips ids
  but never repeats one.
- Two openswx processes on one machine at once: the first holds the installation id (a lock file); a
  second makes and uses a fresh id of its own for that run, and keeps it if it queues offline changes
  (below).
- **Every new id in every part** is `<user id>.<client id>.<counter>`: features, sketch points, entities
  and dimensions, and any keyed item openswx creates. In a local part with no signed-in user, the user id
  is `local` (it becomes legacy content when the part moves to the Cloud, which the server allows as
  initial content). Existing ids (`f3`, `Line3`, `D2`) stay valid in old and new parts.
- `next_id` and the sketch `counter` stop being used for ids, and `counters` stops being synced (rebuild
  design, amendment 5): feature names still count up locally from the names present.
- **Short labels:** each sketch point, entity and dimension gets a stored `label` (`P4`, `Line3`, `D2`),
  made from its type and the next free number in that sketch. The UI and agents use labels; commands and
  MCP tools accept a label or an id. Existing items keep their id as their label.
- **A dimension's label is its name in expressions** (`D2@Sketch1`, as a dimension id is today): the
  evaluator resolves `<label>@<feature>`, and `_keep_solved`'s published values are keyed the same way.
  Points' and entities' labels are only for showing and addressing; nothing refers to them.
- **Duplicate labels** (two clients offline both make `Line5` or `D5`): the client that sees a duplicate
  after an accepted change, and owns the item whose id sorts later, relabels it to the next free number
  with an ordinary change. For a dimension it uses openswx's rename, which rewrites the expressions in the
  document that name it, as `name_taken` does for features. *(Author's call, from the builder check: the
  server knows nothing of labels, and a clash needs two offline creators in one sketch.)*
- The MCP instructions that describe sketch ids are updated to say labels.

### Derived data

Today `_keep_solved` writes the solver's output back over the user's input: it replaces
`params.sketch.points` wholesale with solved coordinates, and an entity's `r` is both the radius drawn and
the radius solved. So every dimension edit rewrites every point, and two edits to one sketch always
conflict. 2a splits the sketch into input and output *(author's call, from the builder check)*:

- **Input, synced and conflict-checked:** each point as placed or dragged by the user, an entity's
  geometry as drawn (its `r`), dimensions with their values, relations. Points change from bare `[x, y]`
  to maps (`{"xy": [x, y], "label": "P4"}`), which also gives them room for a label.
- **Output, under `~` (synced last-writer-wins, never a conflict):** solved coordinates, solved radii,
  driven dimension values, the sketch status. The solver is seeded from the input, never from `~`, so
  every client solves from the same start; `~` is what a client shows before its own solve finishes.
- A dimension edit therefore writes one dimension; dragging a point writes that point. Two people editing
  different dimensions or points of one sketch both go in.
- Old documents are migrated on load (`exchange/migrate.py`): solved points become the input points.

Whether to stop syncing `~` data entirely, if the solve is deterministic across platforms, stays open
(rebuild design).

### Format version

The server takes a document's format version from its content when it is created and never changes it;
a client whose `format_version` differs is read-only in that document. 2a bumps openswx's part format to 2
(labels, the sketch split, the new point form). Protocol 2 has no released server and no client yet, so no
protocol 2 cloud document exists at version 1, and 2a needs no upgrade path *(author's call)*. A document
made by an early 2a build during development is read-only to later ones; recreate it. **Follow-up for
2b:** a way to move a cloud document to a newer format (the first client of the new version migrates it in
one change, the server moves the room's format version), needed before openswx's format next changes.

### The client in openswx (Python)

Replaces `openswx/collab/client.py` and the command hook. `auth.py`, `backup.py` (until 2b) and the REST
side of `commands_collab.py` stay, moved to protocol 2's REST.

- **Network:** one background thread runs an asyncio loop with the `websockets` client for every open
  cloud document (binary MessagePack frames, through the engine), with reconnect and back-off as today.
  REST stays on `httpx`.
- **Local edits:** the command hook stops diffing before and after. After an outermost mutating command
  on a cloud part, still under `APP.lock`, it hands `doc.to_dict()` to the engine, appends the result to
  the local store and queues the frame for the network thread. It never waits. A command no longer fails
  because of the server.
- **Remote edits:** the network thread feeds frames to the engine and puts the operations it returns on a
  queue, then wakes an applier (no 0.5 s polling). The applier takes `APP.lock`, applies the operations to
  the open document in place (top-level keys, features by id, keys inside a feature's params), and rebuilds
  from the first feature they touch. Operations that only touch keys no feature depends on (properties,
  appearance, named views, `~` data) rebuild nothing. `load_dict` is used only to open a document.
- **Rebuild reports** are sent as today after a rebuild.
- **Presence and drafts** go from the web page to the network thread without the command lock, as today,
  encoded by the engine; the page gets collab status as changes to its state rather than refetching it.
- **Locks, history, named versions, restore** move to protocol 2 messages and REST with the same UI.
- **Undo / redo** on a cloud part go to the engine (`undo_of`); openswx's whole-document undo stays off for
  cloud parts. They work offline.

### Local store and offline

- Per cloud part: `~/.openswx/collab/docs/<server host>/<document id>/`, holding the engine's saved state
  (confirmed snapshot, seq, pending queue, undo history, client id it was made with) and the document's
  name, project and role.
- The pending queue is appended and flushed (`fsync`) after every local change, before the command
  returns; the snapshot is rewritten in the background now and then (when the queue grows, on close, on
  accept). A crash loses no command that returned.
- A document whose stored queue was made with another client id (an earlier run's fresh id, see "Ids")
  connects with that id until the queue is empty.
- The Cloud tab's listings (organisations, projects, documents) are saved to disk as they load and shown
  from disk when offline, marked as such. Every part opened before can be opened from there offline.
- Offline is the normal state when there is no connection: the part edits as usual and the status says how
  many changes wait. On reconnect the engine resends the queue.
- Disk use: no limit in 2a (parts are small); the store of a document deleted on the server, or that the
  user lost access to, is removed when the server says so.

### Refused changes and kept copies

- Online, a refusal arrives a moment after the command: the change and what depends on it are undone in
  the part and a toast says what clashed and who ("Ada changed Fillet1 first; your change was undone").
- When any rolled-back change was made offline, or is older than 30 seconds (builder may tune), openswx
  first saves the part as it was before the rollback as a local file in a "Sync copies" folder in
  openswx's documents folder, named `<part name> (your edits, <date time>).oswprt`, and the toast names
  the file with a button to open it.
- `name_taken` is handled without the user (see "The engine").

### Protocol changes

- `client_id` becomes one per installation (see "Ids") instead of one per run; the server's behaviour does
  not change (two connections with one id still replace each other). `docs/protocol.md` "Joining" is
  updated.
- Nothing else is expected. A gap found while building is added to `docs/protocol.md` and the server in
  the same change, with its hostile test.

### Tests

- Rust: the engine's unit tests; the convergence tests drive the engine (random concurrent edits, offline
  stretches with restarts from the saved state, refusals with dependents, `name_taken`, undo); the
  bindings' tests through Python (`pytest` in `crates/core-py`).
- openswx: the engine-level client tests with a fake socket speaking protocol 2 (replacing
  `test_collab_client.py`); the live tests (`test_collab_live.py`, `test_collab_cloud_home.py`,
  `tests/ui/test_ui_collab.py`) start the Rust server binary (`openswx-collab-server`, found through an
  environment variable or a built `target/` in a sibling checkout) instead of the Python server.
- End to end: two openswx processes against the Rust server, including an offline edit, a restart while
  offline, reconnect, a refused change with its kept copy, a `name_taken` rename, and undo across a
  reconnect.
- Packaging: the wheel installs and imports on every platform in CI; the PyInstaller bundles include it and
  open a cloud part (`build.yml` checks).
- Speed: a command on a 5 MB part (the measured large case) is timed before and after; the diff is the
  only added cost and is reported.

## Left to the builder

Names of calls, types and files; the binding's shape (one object per document or functions); how the
local store lays out its files; the block size for ids; the exact `~` key layout; the copy-after interval;
test layout; the order of work inside 2a.
