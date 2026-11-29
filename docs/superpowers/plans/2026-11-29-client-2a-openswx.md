# Client 2a, plan B: openswx on protocol 2, with offline editing

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** openswx edits cloud parts without ever waiting on the server, offline included, through the
engine from plan A, with everything 0.1.x collaboration did still working.

**Architecture:** One background thread runs asyncio + `websockets` for every open cloud part and feeds
frames to each part's `openswx_collab_core.Engine`. The command hook hands the document to the engine after
each command (no waiting); an applier patches the open part in place with the operations the engine
returns and rebuilds from the first feature they touch. A per-part store on disk (snapshot plus an
appended queue) makes offline open and edit work across restarts.

**Tech Stack:** Python 3.11+, `openswx-collab-core` (plan A), `websockets` (asyncio client), `httpx`,
pytest, Playwright (UI tests), PyInstaller.

**Spec:** `docs/superpowers/specs/2026-11-29-client-2a-design.md` (in openswx-collab). Protocol:
`docs/protocol.md` (openswx-collab). Depends on plan A (`2026-11-29-client-2a-engine.md`) being merged.

**Where:** the openswx repository. Make a worktree from `origin/main` on a new branch
`collab/protocol-2` (the old `dev/openswx-collab` is stale: all of it is on main). Do not touch the
owner's main openswx checkout, which has unrelated work in progress. Until the wheel is on PyPI, install it
from the openswx-collab checkout: `pip install maturin && maturin develop -m ../openswx-collab/crates/core-py/Cargo.toml`.

## Global Constraints

- A command never waits for the network and never holds `APP.lock` while anything waits for the server.
- No lost work: a pending change is on disk (`fsync`) before the command that made it returns.
- Every new id in every part is `<user id>.<client id>.<counter>`; with no signed-in user the user id is
  `local`. Existing ids (`f3`, `Line3`, `D2`) stay valid.
- Labels: `P<n>`, `<Type><n>` (`Line3`, `Circle5`), `D<n>`; a dimension's label is its name in expressions
  (`D2@Sketch1`).
- Kept copies: folder "Sync copies" in openswx's documents folder; name
  `<part name> (your edits, <YYYY-MM-DD HH-MM>).oswprt`; made when any rolled-back change was made offline or
  is older than 30 s.
- Toast for a refusal: "<who> changed <what> first; your change was undone".
- Part format version 2 (`migrate.CURRENT["openswx-part"] = 2`); assemblies stay refused for the Cloud.
- Local store: `~/.openswx/collab/docs/<server host>/<document id>/`; installation id and its counter in
  `~/.openswx/collab/` (id blocks of 1,000, high-water mark written before use).
- Creating a new cloud part needs a connection.
- Python 3.11+; Windows, macOS, Linux. Commit messages carry no Claude attribution.

## Review Focus

1. **The app is killed right after a command returns, offline**: on restart the part opens from the store
   with that change and it goes up on reconnect, once. Test in Task 4.
2. **A remote change arrives while a preview has swapped a clone into `APP.documents`** (or `unlocked()`
   is in effect mid-command): the applier waits and applies to the real document after, never to the
   clone. Test in Task 6.
3. **A second openswx process on the same machine** opens the same cloud part: it uses a fresh client id,
   neither closes the other with 4409 in a loop. Test in Task 2.
4. **The connection flaps** (drops and returns repeatedly while edits continue): no change applied twice,
   no change lost, the pending count returns to 0. Test in Task 9.
5. **A 5 MB part**: a command's added cost (to_dict + diff + store append) is measured and reported; a
   remote change touching one feature rebuilds from that feature only. Test in Task 9.

---

### Task 1: Worktree, dependency and packaging switch

**Files:**
- Modify: `pyproject.toml` (`collab` extra: `openswx-collab-core>=0.2,<0.3`, `websockets>=13`, `httpx>=0.27`;
  drop `openswx-collab-protocol`), `openswx/collab/__init__.py` (`available()` checks `openswx_collab_core`
  and `websockets`; the install hint names the new package), `packaging/openswx.spec` (`collect_all` for
  `openswx_collab_core` instead of `openswx_collab_protocol`), `.github/workflows/build.yml` (the bundle
  check names `openswx_collab_core`), `.github/workflows/test.yml` (CI installs the wheel: from PyPI once
  published; until then build it with `maturin` from a checkout of openswx-collab at a pinned commit)

- [ ] **Step 1:** Make the worktree and branch (see "Where"). Make the changes.
- [ ] **Step 2:** Run `python -c "import openswx.collab as c; print(c.available())"` → `True`.
- [ ] **Step 3:** Commit: `collab: depend on openswx-collab-core (protocol 2)`. (The old client still
  imports `openswx_collab_protocol`; its tests are expected to fail until Task 6 replaces it. Mark
  `tests/test_collab_client.py` and the live tests `skip` with reason "replaced in Task 6/8".)

### Task 2: Ids and the installation id

**Files:**
- Create: `openswx/collab/ids.py`; Test: `tests/test_collab_ids.py`
- Modify: `openswx/core/document.py` (`_new_id` uses the id source), `openswx/core/sketch.py` (`_id`,
  `_next_dim_id` and the dimension id at line ~771 use the id source and set a `label`)

**Interfaces:**
- Produces:
  - `ids.installation(server_host: str) -> Installation` — `Installation.client_id: str` (16 random
    `[A-Za-z0-9]`), held with a lock file `~/.openswx/collab/<host>.lock`; when the lock is taken by
    another running process, a fresh id for this run (kept in `<host>.<id>.json` if it queues changes).
  - `Installation.next(user_id: str) -> str` → `"<user_id>.<client_id>.<n>"`; counter in
    `~/.openswx/collab/<host>.<client_id>.counter`, reserved 1,000 at a time.
  - `ids.source() -> Callable[[], str]` — what `PartDocument` and `Sketch` call for a new id: the signed-in
    installation for the active server, or `local.<installation id>.<n>` (a local installation, host
    `local`) when none.
  - `ids.set_user(user_id: str | None, host: str | None)` (called on sign-in/out).

- [ ] **Step 1: Write the failing tests:** `ids_have_the_protocol_form` (`re.fullmatch(r"u1\.[A-Za-z0-9]{16}\.\d+", ...)`);
  `the_counter_never_goes_back_across_restarts_or_crashes` (take 3, simulate a crash by dropping the
  object without saving, reload: next > all taken); `a_second_process_gets_a_fresh_id` (Review Focus 3:
  hold the lock from a subprocess; `installation()` in this process returns a different id);
  `a_new_feature_and_sketch_entity_get_new_ids_with_labels` (`add_feature` id has three dots-separated
  parts; `Sketch.add_line` returns an id of the new form and the entity has `label == "Line1"`; a second
  line `Line2`; a dimension `label == "D1"`).
- [ ] **Step 2:** Run `pytest tests/test_collab_ids.py -v` → FAIL.
- [ ] **Step 3:** Implement. Labels: next free number per prefix in that sketch, from existing labels (an
  item without a label uses its id as its label). `Sketch.counter` stops being used for ids (kept in old
  files, ignored).
- [ ] **Step 4:** Run the new tests and `pytest tests/test_sketch.py tests/test_documents.py` → PASS
  (fix tests that assert old ids like `Line1` to assert labels instead).
- [ ] **Step 5:** Commit: `ids: protocol-form ids for new features and sketch items, with short labels`.

### Task 3: Labels everywhere, the sketch split, format 2

**Files:**
- Modify: `openswx/core/sketch.py` (points become `{"xy": [x, y], "label": "P4"}`; `coords()` and every reader
  of points), `openswx/core/document.py` (`_keep_solved` writes solver output under `params.sketch["~solved"]`
  = `{"points": {...}, "r": {eid: r}, "values": {dim id: value}, "status": {...}}` and never over input;
  the solver is seeded from input points; evaluator values keyed `<label>@<feature>`), `openswx/exchange/migrate.py`
  (`CURRENT["openswx-part"] = 2`; step 1→2: bare points → maps with `label = id`, entities/dimensions get
  `label = id`, solved points become input), `openswx/commands/sketch.py` and `openswx/server/mcp_server.py`
  (commands and MCP tools accept a label or an id for sketch items; MCP instructions at the sketch-id
  passage say labels), `openswx/web/js/sketcher.js` and `openswx/web/js/mixins/sketch-pm.js` (read
  `~solved` for display, show labels)
- Test: `tests/test_sketch.py`, `tests/test_migrate.py`, `tests/test_documents.py`, `tests/test_mcp_bridge.py`

- [ ] **Step 1: Write the failing tests:** `a_dimension_edit_writes_only_that_dimension` (to_dict before and
  after `set dimension D1 = 20` differ only under that dimension and under `~solved`);
  `dragging_a_point_writes_that_point`; `expressions_name_dimensions_by_label` (`D1@Sketch1` resolves for a
  new-form id); `a_version_1_part_migrates_and_rebuilds_the_same` (open a stored v1 fixture from
  `tests/data`, compare volume and face count before/after migration); `mcp_sketch_tools_accept_labels`.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `pytest -x -q` (the whole suite; it is the guard on the solver change) → PASS.
- [ ] **Step 5:** Commit: `sketch: input and solved output apart, labels, part format 2`.

### Task 4: The local store

**Files:**
- Create: `openswx/collab/store.py`; Test: `tests/test_collab_store.py`

**Interfaces:**
- Consumes: `Engine.save()`, `Engine.load(snapshot, tail)`, the `record` bytes from `local_change`/`undo`/`redo`.
- Produces:
  - `class DocStore(host: str, doc_id: str)`: `append(record: bytes) -> None` (append length-prefixed record
    to `queue.bin`, `flush` + `os.fsync`); `snapshot(engine_state: bytes) -> None` (write `snapshot.bin.tmp`,
    fsync, rename over `snapshot.bin`, then truncate `queue.bin`); `load() -> tuple[bytes, list[bytes]] | None`
    (a torn last record is dropped); `meta` read/write (`meta.json`: name, project id, project name, role,
    client id, format version); `remove()`.
  - `cached_listing(host) / save_listing(host, kind, key, data)` for the Cloud tab's organisations, projects
    and documents (`listings.json`).
- [ ] **Step 1: Write the failing tests:** append-then-load round trip; a torn last record (write half of
  one) loads the earlier ones; snapshot truncates the queue; Review Focus 1 (with a real engine: a local
  change appended, process "killed" (objects dropped), reload → engine has the change pending and
  `resends()` holds it).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit: `collab: a store on disk for each cloud part`.

### Task 5: Patching an open part in place

**Files:**
- Create: `openswx/collab/patch.py`; Test: `tests/test_collab_patch.py`
- Modify: `openswx/core/document.py` (`rebuild(from_index: int | None = None)` if the hash-chain cache does not
  already give this; `apply_plain(d: dict)`-free path: no new public API beyond `rebuild`)

**Interfaces:**
- Produces: `patch.apply_ops(doc: PartDocument, ops: list[dict]) -> int | None` — applies plain ops
  (`set`/`unset`/`insert`/`remove`/`move`, paths through keyed lists by id, plain lists by index-free
  replacement) to the document's attributes (`features` list by id, top-level keys as attributes, `_extra`
  for unknown keys) and returns the index of the first feature touched, or `None` when only keys no feature
  depends on changed (`properties`, `appearance`, `named_views`, `render`, `pmi`, anything under a `~` key).
  The caller rebuilds from that index.
- [ ] **Step 1: Write the failing tests:** applying a diff's ops (made by an `Engine` from two `to_dict()`s)
  to the first document gives the second (`to_dict()` equal) for: a new feature, a moved feature, a renamed
  feature, a dimension edit, a sketch entity added, a property change; `a_property_change_rebuilds_nothing`
  (returns `None`); `an_edit_to_the_third_feature_rebuilds_from_it` (returns 2).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit: `collab: patch an open part with operations, rebuild from the first touched feature`.

### Task 6: The document client, hook and applier

**Files:**
- Create: `openswx/collab/doc.py` (replaces the document half of `client.py`), `openswx/collab/copies.py`;
  Test: `tests/test_collab_doc.py` (with a fake network that hands frames to and from the engine)
- Modify: `openswx/collab/commands_collab.py` (open/enable/new_part use `doc.py`), `openswx/commands/document.py`
  (`undo`/`redo` redirect stays; `save_part` on a cloud part unchanged)
- Delete: `openswx/collab/client.py`, `tests/test_collab_client.py`

**Interfaces:**
- Consumes: `Engine` (plan A), `DocStore` (Task 4), `patch.apply_ops` (Task 5), `ids` (Task 2), a
  `Network` with `send(doc_id, frame: bytes)` and `online(doc_id) -> bool` (Task 7).
- Produces:
  - `class DocClient`: `open(host, doc_id, meta) -> PartDocument` (from the store when there is one, else
    after the welcome; when the store holds pending changes made with another client id, the engine loaded
    from it keeps that id, and the connection uses it until the queue is empty); `on_frame(frame: bytes)` (network thread: `engine.receive` under the client's own
    mutex, queue the outcome, wake the applier); `status() -> dict` (`online`, `pending`, `read_only`,
    peers, locks, conflicts) for `/api/collab`.
  - `class Hook` (registered with `session.add_command_hook`): `after(token, ok)` → for each open cloud
    part changed by the command, `engine.local_change(doc.to_dict(), reads, uuid4().hex, command_name,
    offline, now_ms)`; `store.append(record)`; `network.send(frame)`; nothing waits. `redirect("undo"|"redo", doc)`
    → `engine.undo/redo`, apply the ops with `patch.apply_ops`, append, send.
  - Applier: one thread; on wake, take `APP.lock` (skip while `session.preview` has swapped a clone in or
    while a hooked command is running: retry when it ends), `patch.apply_ops` the queued `apply` ops,
    rebuild from the returned index, `APP.bump("collab_sync")`, send a rebuild report if the server asked.
  - Events: `refused` → toast text (Global Constraints) and, when a rolled-back change has `offline` or
    `now - at_ms > 30_000`, `copies.keep(before, part_name) -> Path` first (load `before` into a throwaway
    `PartDocument`, `save`), toast names the file with an Open button; `name_taken` → load `before`
    into a throwaway document, `rename(name, next free)`, `engine.local_change(throwaway.to_dict(), ...)`,
    apply the resulting ops to the open part, append, send (no toast); `too_old` → as `refused` with a copy
    always; duplicate labels after an `accepted`/`remote` (scan the touched sketches) → relabel own
    later item (dimensions through openswx's dimension rename) as an ordinary local change.
  - `reads` for a change: for each feature written, the features it consumes (`consumed_sketches`) and its
    name references (sketch, path, plane, reference, axis…: the keys `PartDocument.rename` rewrites).
- [ ] **Step 1: Write the failing tests:** a command returns before any answer and the frame is sent;
  an accepted answer clears pending; a remote change patches the part (no `load_dict` call: patch it to
  raise) and rebuilds from the right index; a refusal undoes the change with the toast text; an offline
  refusal keeps a copy at the expected path and name; `name_taken` renames to the next free name silently
  and resends; undo offline goes to the engine and is queued; Review Focus 2 (a preview swapped in when a
  remote frame arrives: the clone is untouched, the real document gets the change after the preview ends).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run `pytest tests/test_collab_doc.py tests/test_collab_patch.py -v` → PASS.
- [ ] **Step 5:** Commit: `collab: the protocol 2 document client; commands never wait`.

### Task 7: The network thread

**Files:**
- Create: `openswx/collab/net.py`; Test: `tests/test_collab_net.py` (a local `websockets` server in the test
  that speaks frames through `openswx_collab_core.encode/decode` helpers)

**Interfaces:**
- Produces: `class Network` (one per app): `start()`, `stop()`, `attach(doc_id, url, token_fn, engine, on_frame, on_state)`,
  `detach(doc_id)`, `send(doc_id, frame)`, `online(doc_id) -> bool`. One asyncio loop in a daemon thread;
  per document a task that connects (`hello` from `engine.hello(...)`), sends `engine.resends()` after the
  welcome (they come back in the welcome's outcome `send`; send those), forwards frames, and reconnects with
  back-off 0.5 s doubling to 30 s, with jitter. Close codes: 4401 → signed out (stop, tell the UI); 4404 →
  removed (stop, `DocStore.remove()`); 4426 → "server too old for this openswx" (stop); 4409 → replaced by
  another connection of this id (stop: Review Focus 3 means it should not happen); others → reconnect.
- [ ] **Step 1: Write the failing tests:** connect + welcome + resend; reconnect after the server drops the
  socket; back-off grows; 4426 stops with the too-old state; frames sent while offline go out after the
  welcome, in order.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit: `collab: one network thread for every cloud part, with reconnect`.

### Task 8: Commands, REST and the page on protocol 2

**Files:**
- Modify: `openswx/collab/commands_collab.py` (REST paths and bodies per `docs/protocol.md` "REST"; locks,
  history, versions, restore, presence and drafts through `encode_client`; offline open from the store;
  the Cloud listings saved with `save_listing` and served from `cached_listing` offline),
  `openswx/server/web_server.py` (`/api/collab` serves `DocClient.status()`; SSE sends collab status as
  changed fields only), `openswx/web/js/collab.js` (pending count, "Offline: N changes waiting", the copy
  toast with Open, offline Cloud tab from the cached listings, too-old server message), `openswx/collab/auth.py`
  (sign-in sets `ids.set_user`)
- Modify: `tests/test_collab_live.py`, `tests/test_collab_cloud_home.py`, `tests/collab_peer.py`,
  `tests/ui/test_ui_collab.py` (start the Rust server: `OPENSWX_COLLAB_SERVER_BIN`, else
  `../openswx-collab/target/{release,debug}/openswx-collab-server(.exe)`; skip with that reason when absent;
  remove the Python-server startup)
- [ ] **Step 1:** Port the live tests first (they fail: the client half is new), then make them pass.
- [ ] **Step 2:** Run `pytest tests/test_collab_live.py tests/test_collab_cloud_home.py -v` with the server
  built (`cargo build -p oswx-serverd` in openswx-collab) → PASS. Run `pytest tests/ui/test_ui_collab.py` → PASS.
- [ ] **Step 3:** Commit: `collab: sign-in, sharing, locks, history and the Cloud tab on protocol 2`.

### Task 9: End to end, flapping, speed

**Files:**
- Create: `tests/test_collab_e2e.py` (two openswx processes through `tests/collab_peer.py` against the Rust
  server), `tests/test_collab_speed.py` (marked `slow`)
- [ ] **Step 1:** Write the scenarios: offline edit then reconnect; restart while offline (kill the peer
  process, start it again, it opens from the store and syncs); a refused offline change leaves a copy with
  the expected name; a `name_taken` clash renames silently; undo across a reconnect; Review Focus 4 (drop
  and restore the connection 20 times while both peers edit; both end equal to the server's document,
  pending 0, every edit present once).
- [ ] **Step 2:** Review Focus 5: build a 5 MB part (the repository's large-part fixture or a generated
  one), time 50 commands with and without collab and print the added cost; a remote one-feature change
  rebuilds only from that feature (count rebuilt features).
- [ ] **Step 3:** Run the suite, the e2e tests and `pytest -m slow tests/test_collab_speed.py` → PASS;
  record the speed numbers in the PR description.
- [ ] **Step 4:** Update `CHANGELOG.md` (openswx: collaboration speaks protocol 2; offline editing; needs
  openswx-collab server 0.2) and `docs/` pages on collaboration. Commit:
  `collab: end-to-end, flapping and speed tests; changelog`.
