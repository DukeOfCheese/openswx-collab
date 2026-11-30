# Client 2b, plan B: the synced drive in openswx

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Home becomes one file browser with Local and Cloud side by side: folders, moving files in and
out, a sync state on every file, one Sync issues list with Apply again, a view-only mode, optional autosave
for local parts, and cloud parts moved to a newer part format without asking.

**Architecture:** A new `openswx/files/` package has one interface for a tree of entries, with a `Local`
provider (filesystem) and a `Cloud` provider (REST plus the saved listing). Every operation is an openswx
command, so the page and MCP agents share it. One page component draws every root. Cross-root moves,
sync state and Sync issues live in `openswx/files/` and `openswx/collab/`, keyed by document id.

**Tech Stack:** Python 3.11+, `openswx-collab-core` (with plan A's additions), `httpx`, `send2trash`,
pytest, Playwright (UI tests).

**Spec:** `docs/superpowers/specs/2026-11-30-client-2b-design.md` (in openswx-collab). Protocol:
`docs/protocol.md` (openswx-collab). Depends on plan A (`2026-11-30-client-2b-server.md`) being merged in
openswx-collab: the collab-core CI action's pinned commit moves to plan A's merge commit.

**Where:** the openswx repository. Make a worktree from `origin/main` on a new branch
`collab/synced-drive`. Do not touch the owner's main openswx checkout (other work is in progress there).
Install the wheel from the openswx-collab checkout: `maturin develop -m
../openswx-collab/crates/core-py/Cargo.toml`.

## Global Constraints

- Owner's decisions (spec table): Local → Cloud is a **move** (upload; the local file goes to the system
  trash only after the server acknowledged the document); Cloud → Local is a **copy**; deleting a cloud
  folder deletes its contents for everyone (`DELETE /api/folders/{id}?contents=delete`), editors only,
  after a confirmation naming the folder and how many parts it removes; local autosave is a preference,
  **off by default**; a part used by a local assembly gets **"Copy to Cloud instead" / "Move anyway"**.
- No network call under `APP.lock`; a command takes the lock only for the parts that touch open documents.
- Never delete a local file outright from the browser: always the system trash.
- Cloud state is keyed by document id everywhere (status, Recent, issues); never by name.
- One Cloud root: the server the user is signed in to (`collab/auth.py`), or a sign-in prompt.
- Local roots: the documents folder (`copies.documents_folder()`: `OPENSWX_DOCUMENTS`, else
  `~/Documents/openswx`, created if missing) plus folders added in Preferences.
- Sync states (exact words): "Up to date", "N waiting", "Offline, N waiting", "Not on this computer",
  "View only", "Sync issue", "Out of date".
- View-only banners (exact words): "You can view this part. Ask a project owner for edit access." /
  "Made with a newer openswx: update to edit." / "Changes held from another account: Sync issues".
- Someone who never signs in: saving, opening and Recent behave as before; autosave off.
- The 2a release gate stands: no openswx release until `openswx-collab-core` and server 0.2 (with plan A)
  are on PyPI.
- Python 3.11+; Windows, macOS, Linux; ruff clean. Commit messages carry no Claude attribution. Push and
  PR only with the owner's go-ahead.

**Plan rulings (against the spec):**
- An issue's base is the engine's `live()` read right after the refusal, and the user's version is the
  event's `before`; Apply again is `diff(base, yours)` (plan A's `openswx_collab_core.diff`) applied with
  `patch.apply_ops` to the current part as one local change. (The spec's "confirmed state" would also
  carry the user's other pending changes.)
- `send2trash` is added to openswx's base dependencies (local deletes and moves into the Cloud need the
  system trash on all three systems, for users with no `collab` extra too).

## Review Focus

1. **A move into the Cloud interrupted** (app killed, or the network drops) after the upload but before the
   acknowledgement, or after it but before the trash: no local file is lost, a retry does not create a
   second cloud document, and the issue list shows the failed move. Test in Task 4.
2. **A cloud part renamed or moved by someone else while it is open here**: it stays open, the browser and
   the status bar follow it, Recent still opens it. Test in Task 2.
3. **Apply again after the thing the edit touched was deleted remotely**: it says so, applies nothing, and
   the issue stays with Open available. Test in Task 6.
4. **Autosave while a command is mid-flight or a preview has a clone in `APP.documents`**: the file written
   is the real document after the command, never a clone or a half-applied state. Test in Task 9.
5. **The browser offline with a stale listing and a document deleted on the server meanwhile**: opening it
   offline still works from the store; going online removes it from the list and its store, and no error
   loops. Test in Task 2.

---

### Task 1: Worktree, the `files` package and the Local provider

**Files:**
- Create: `openswx/files/__init__.py` (Entry, Provider, roots), `openswx/files/local.py`
- Modify: `pyproject.toml` (`send2trash`), `openswx/system/settings.py` (the extra Local roots list)
- Test: `tests/test_files_local.py`

**Interfaces:**
- Produces: `@dataclass(frozen=True) class Entry: root: str; key: str; name: str; kind: str` (`"folder"`,
  `"part"`, `"assembly"`, `"file"`)`; path: tuple[str, ...]; size: int | None; modified: float | None;
  doc_id: str | None = None; role: str | None = None; online: tuple = (); sync: dict | None = None;
  can: frozenset[str] = frozenset()` (subset of `{"open","rename","move","delete","mkdir","create"}`).
- Produces: `class Provider(Protocol)` with `id: str`, `list(key: str | None) -> list[Entry]`,
  `stat(key) -> Entry`, `mkdir(parent_key, name) -> Entry`, `rename(key, name) -> Entry`,
  `move(key, new_parent_key) -> Entry`, `delete(key) -> None`.
- Produces: `local.Local(root_path: Path, root_id: str)`; `files.roots() -> list[Provider]` (Local roots
  from settings, then Cloud when available, Task 2).

- [ ] **Step 1:** Create the worktree and branch; install the wheel and dev extras; run the existing suite
  once to know the baseline.
- [ ] **Step 2:** Failing tests in a temp folder: list shows folders first then openswx files
  (`.oswprt`, `.oswasm`, and the importable extensions `open_part` accepts), hides others; mkdir, rename,
  move (into a subfolder, refusing a move into itself or a descendant, name clash → `" (2)"` suffix);
  delete calls `send2trash` (monkeypatched) and never `unlink`; a key escaping the root (`..`, absolute,
  symlink out) is refused with `ValueError`; an unreadable folder lists as empty with a flag, not a crash.
- [ ] **Step 3:** Implement; the documents folder is created when missing.
- [ ] **Step 4:** `pytest tests/test_files_local.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: the file tree and the Local provider`.

### Task 2: The Cloud provider, folders and Recent by id

**Files:**
- Create: `openswx/files/cloud.py`
- Modify: `openswx/collab/commands_collab.py` (listing helpers reused, folders added), `openswx/collab/store.py`
  (listing cache gains folders; removing a document's store when the server says it is gone),
  `openswx/system/recent.py` (cloud entries keyed by `doc_id`), `openswx/commands/document.py`
- Test: `tests/test_files_cloud.py` (fake server), `tests/test_collab_cloud_home.py` (live)

**Interfaces:**
- Consumes: Task 1's `Entry`/`Provider`; REST rows in `docs/protocol.md` (folders, documents with
  `?folder=`, `PATCH /api/documents/{id}`, `DELETE /api/folders/{id}?contents=delete`).
- Produces: `cloud.Cloud(host, account)` implementing `Provider`; keys `org:<id>`, `project:<id>`,
  `folder:<id>`, `doc:<id>`; organisations and projects are listed but not renamable here (`can` empty of
  rename/move/delete); viewer projects' entries carry no write abilities. `delete` of a folder uses
  `contents=delete`. Offline: `list` serves the saved listing with `sync={"offline": True, "saved_at": …}`
  on the parent, write operations raise `OfflineError`.
- Produces: `recent.add(path=None, doc_id=None, kind=…)`; entries with `doc_id` survive renames and moves.

- [ ] **Step 1:** Failing tests against a fake server: listing org › project › folders › documents; mkdir,
  rename, move (`folder_id`), delete document, delete folder with `contents=delete`; offline listing from
  the cache with write operations refused; a 404 for a document while online removes it from the cache
  and its local store (Review Focus 5); Recent keeps a cloud entry across a rename and a move.
- [ ] **Step 2:** Implement; network calls run outside `APP.lock`.
- [ ] **Step 3:** Live test (Rust server): rename and move a document while it is open here; it stays open
  and its status, tab title and Recent entry follow (Review Focus 2).
- [ ] **Step 4:** Run both test files. Expected: PASS.
- [ ] **Step 5:** Commit: `files: the Cloud provider with folders`.

### Task 3: File commands for the page and MCP

**Files:**
- Create: `openswx/commands/files.py`
- Modify: `openswx/commands/__init__.py` (registration), the MCP instructions/docs that list commands
  (`docs/commands.md`)
- Test: `tests/test_files_commands.py`

**Interfaces:**
- Produces commands: `files_roots`, `files_list {root, key?}`, `files_mkdir {root, parent?, name}`,
  `files_rename {root, key, name}`, `files_move {root, key, to_root, to_key}` (same-root moves; cross-root
  is Task 4), `files_delete {root, key}`, `files_open {root, key}`. Each returns entries as plain dicts.
  Errors are the command layer's usual errors with a readable message.

- [ ] **Step 1:** Failing tests calling the commands through the command registry with a Local root and a
  fake Cloud: each operation, its error for a missing key, and that no command holds `APP.lock` while the
  fake server is slow (assert the lock is free from another thread during the call).
- [ ] **Step 2:** Implement; `files_open` opens local files through the existing open path and cloud
  documents through `collab_open`.
- [ ] **Step 3:** Run. Expected: PASS. Commit: `commands: files_*`.

### Task 4: Moving between Local and Cloud

**Files:**
- Create: `openswx/files/transfer.py`
- Modify: `openswx/collab/commands_collab.py` (`collab_enable` stops holding `APP.lock` during the
  upload), `openswx/commands/files.py` (`files_move` across roots, `files_copy`, a background job with
  progress), `openswx/core/assembly.py` (a read-only helper to list the part files an `.oswasm` references,
  if none exists)
- Test: `tests/test_files_transfer.py`, `tests/test_collab_commands.py`

**Interfaces:**
- Produces: `transfer.move_in(entries, cloud_folder_key, *, on_progress) -> TransferResult`,
  `transfer.copy_out(entries, local_folder_key, *, on_progress) -> TransferResult`,
  `transfer.assemblies_using(paths: list[Path]) -> list[Path]` (scans Local roots, skips unreadable files).
  `TransferResult` lists per item `ok | skipped (reason) | failed (reason)`.
- Produces: `files_move` across roots requires `confirm_assemblies: "copy" | "move"` when
  `assemblies_using` is non-empty, and otherwise answers with the list so the page can ask.

- [ ] **Step 1:** Failing tests (fake server, temp folders):
  - move in a part: document created in the target folder, local file sent to trash **after** the create
    returned, an open part becomes the cloud part;
  - move in a folder tree: folders created first, parts moved, assemblies and other files skipped and
    listed;
  - failure after upload but before acknowledgement, and app restart between acknowledgement and trash:
    no file lost, a retry skips what is already in the Cloud (match by a transfer id recorded in the local
    store before the create), and a failed-move issue is recorded (Review Focus 1);
  - assembly check: an `.oswasm` in a Local root referencing the part → the command answers with it;
    `"copy"` leaves the local file; `"move"` trashes it;
  - copy out a part and a folder: `.oswprt` written with blobs restored, from the store when offline;
    name clash → `" (2)"`;
  - `collab_enable` with a slow server: `APP.lock` is free during the upload; an edit made meanwhile is in
    the first change.
- [ ] **Step 2:** Implement.
- [ ] **Step 3:** Run both test files and `tests/test_collab_live.py`. Expected: PASS.
- [ ] **Step 4:** Commit: `files: move parts into the Cloud and copy them out`.

### Task 5: Sync state per file and in the status bar

**Files:**
- Modify: `openswx/collab/doc.py` (`status()` gives the state word and keys by document id; "Out of date"
  for a diverged part that cannot reload), `openswx/collab/store.py` (state of a part that is not open:
  pending count, held, issue count), `openswx/files/cloud.py` (fills `Entry.sync`),
  `openswx/server/web_server.py` (pushed status keyed by id), `openswx/web/js/collab.js` (drop the name
  match in `collabDoc`), `openswx/web/js/mixins/panels.js` and `openswx/web/index.html` (status bar item)
- Modify: `openswx/collab/doc.py` and `openswx/collab/commands_collab.py`: `can_undo`/`can_redo` read the
  engine's properties (plan A) instead of counting
- Test: `tests/test_collab_doc.py`, `tests/test_files_cloud.py`, `tests/ui/test_ui_collab.py`

- [ ] **Step 1:** Failing tests: each of the seven states, with its exact word, for an open part and for a
  closed part read from its store; two open parts with the same name keep separate status; `can_undo`
  follows the engine after an undo of a change whose inverse no longer applies.
- [ ] **Step 2:** Implement; the status bar shows the open part's state and clicking it opens Sync issues
  (state "Sync issue") or the People pane (others).
- [ ] **Step 3:** Run. Expected: PASS. Commit: `collab: sync state per file, by document id`.

### Task 6: Sync issues

**Files:**
- Create: `openswx/collab/issues.py`
- Modify: `openswx/collab/doc.py` (every rollback records an issue; held queues; the toast links to the
  issue), `openswx/collab/copies.py` (kept copy file still made only under 2a's rule),
  `openswx/files/transfer.py` (failed moves), `openswx/collab/commands_collab.py` (commands)
- Test: `tests/test_collab_issues.py`, `tests/test_collab_live.py`

**Interfaces:**
- Produces: issue store at `~/.openswx/collab/docs/<host>/issues/` (one record per issue: id, kind
  `refused | held | kept_copy | move_failed`, doc_id, part name, when, why (clash text and who), copy path
  if any, and for `refused` the base and yours as engine-format bytes).
- Produces commands: `collab_issues`, `collab_issue_open {id}`, `collab_issue_apply {id}`,
  `collab_issue_dismiss {id, delete_copy?: bool}`.

- [ ] **Step 1:** Failing tests:
  - an online refusal and an offline one each record an issue; only the offline one (or one older than
    30 s) also writes a Sync copies file;
  - a held queue appears as an issue; dismissing it is `collab_discard_held`;
  - Apply again: the refused edit re-applied on top of a newer remote change as one local change, judged
    by the engine, undoable in one step;
  - Apply again when the edited feature was deleted remotely: a clear message, nothing applied, issue
    kept (Review Focus 3);
  - issues survive a restart; deleting the document or losing access removes its issues but not copy
    files.
- [ ] **Step 2:** Implement (`diff` from `openswx_collab_core`, `patch.apply_ops`, the part's engine).
- [ ] **Step 3:** Live test: a real refusal against the Rust server, then Apply again accepted.
- [ ] **Step 4:** Run. Expected: PASS. Commit: `collab: the Sync issues list with Apply again`.

### Task 7: The browser on the page

**Files:**
- Create: `openswx/web/js/files.js` (the browser component), CSS beside the existing styles
- Modify: `openswx/web/js/home.js` (Home renders the browser; Recent and Tutorials become sections),
  `openswx/web/js/collab.js` (`collabHome`, `collabDocTable`, `collabDrawDocs` removed or reduced to the
  People/members/history parts), `openswx/web/index.html`, `pyproject.toml` package-data if a new folder
- Test: `tests/ui/test_ui_files.py`, `tests/ui/test_ui_collab.py`

- [ ] **Step 1:** UI tests (Playwright): the tree shows Local roots, Cloud (or the sign-in prompt), and
  Sync issues with a count; breadcrumbs; double click opens; F2 renames; Del deletes (a confirmation for
  Cloud, naming the folder and the number of parts for a cloud folder); New Folder; drag a local part onto
  a cloud folder shows "Move to Cloud" and moves it; drag a cloud part onto a local folder shows "Copy to
  this computer"; the assembly prompt offers "Copy to Cloud instead" and "Move anyway"; progress for a
  folder move; offline banner and disabled write actions; the sync state column for each state;
  "Show in Explorer/Finder" on a local entry; Preferences → "Add folder…" adds a Local root that appears in
  the tree (and can be removed).
- [ ] **Step 2:** Implement the component on the `files_*` and `collab_issue*` commands and the pushed
  status; New Part / New Assembly / Open / Tutorials stay reachable; New Assembly hidden in Cloud.
- [ ] **Step 3:** Run the UI tests. Expected: PASS. Commit: `web: Home is a file browser`.

### Task 8: View-only mode

**Files:**
- Modify: `openswx/web/js/app.js`, `openswx/web/js/mixins/ui.js` and the toolbar/panel modules that show
  edit tools, `openswx/web/js/collab.js` (the chip becomes the banner), `openswx/collab/doc.py` (a
  `view_only` reason in the status), `openswx/commands/document.py` and `openswx/exchange/migrate.py`
  (a local file of a newer format, or one the user cannot write, opens view-only instead of failing)
- Test: `tests/ui/test_ui_viewonly.py`, `tests/test_collab_doc.py`

- [ ] **Step 1:** Failing tests: for each reason (viewer role, server `read_only`, newer format cloud,
  held changes, newer format local file, read-only local file) the banner shows its exact words, the
  feature toolbar, sketch tools, edit panels and undo/redo are hidden or disabled, and viewing, measuring,
  section views, export and "Save a copy" still work. Commands that edit refuse with the same reason
  (agents).
- [ ] **Step 2:** Implement. Step 3: Run. Expected: PASS. Commit: `view-only mode`.

### Task 9: Autosave of local parts

**Files:**
- Modify: `openswx/system/settings.py` (`autosave_local: bool = False`), `openswx/web/js/mixins/settings.js`
  (the Preferences switch "Save local parts automatically"), `openswx/commands/document.py` and the command
  hook (debounced save after an outermost command, and on close)
- Test: `tests/test_autosave.py`

- [ ] **Step 1:** Failing tests: off by default and nothing changes; on: a local part with a path is written
  about 2 s after the last command (debounce injectable), atomically (temp + replace with the Windows
  retry), and on close; an untitled part is not written; the save never runs inside a command and never
  writes a preview clone (Review Focus 4); cloud parts are unaffected; `doc.dirty` clears after the write.
- [ ] **Step 2:** Implement. Step 3: Run. Expected: PASS. Commit: `autosave for local parts (off by default)`.

### Task 10: Format upgrade, and the 2a leftovers

**Files:**
- Modify: `openswx/collab/doc.py` (on a welcome with `upgradable` and no pending changes, an editor's
  client migrates the content with `exchange/migrate.py` and sends `Engine.upgrade`; the banner says it
  was updated; a 4403 after someone else's upgrade leads to view-only and held changes become issues),
  `openswx/exchange/migrate.py` (a test-only migration hook and format override, set only by tests),
  `openswx/collab/store.py` (the refused-upload hold persists across restarts; blob files no longer
  referenced by the snapshot or queue are removed on snapshot rewrite and store removal)
- Test: `tests/test_collab_upgrade.py`, `tests/test_collab_live.py`, `tests/test_collab_blobs.py`,
  `tests/test_collab_cloud_home.py` (its server stop/start moves into `try/finally`)

- [ ] **Step 1:** Failing tests: with the test hook (format 3, a 2 → 3 migration), an editor opening a
  version-2 cloud part upgrades it once and edits; a viewer does not upgrade (the part stays view-only for
  them with the viewer banner); a part newer than the app shows "Made with a newer openswx: update to
  edit."; an old-format client
  connected during the upgrade becomes view-only and its pending changes become issues with copies; a
  refused (`stale`) upgrade retries after the next welcome; the upload hold is still there after a
  restart; unreferenced blob files are removed and referenced ones kept.
- [ ] **Step 2:** Implement. Step 3: Run the collab tests against the Rust server. Expected: PASS.
- [ ] **Step 4:** Commit: `collab: upgrade a cloud part's format; persist the upload hold; clean up blobs`.

### Task 11: End to end, CI and docs

**Files:**
- Modify: `.github/actions/collab-core` (pin plan A's merge commit), `.github/workflows/test.yml` if the
  `collab` job needs the new test files, `tests/test_collab_e2e.py`, `docs/` user docs for the browser,
  `CHANGELOG.md`, the MCP instructions that mention the Cloud tab

- [ ] **Step 1:** End-to-end test with two openswx processes and the Rust server: A moves a local folder
  into the Cloud; B sees it, opens a part offline later, edits; A deletes a sibling folder with contents;
  B's conflicting edit becomes an issue and Apply again succeeds; format upgrade with B on the old format.
- [ ] **Step 2:** Docs and changelog; MCP instructions name `files_*` and the issue commands.
- [ ] **Step 3:** Full suite, ruff, UI tests. Expected: PASS. Commit: `collab: end to end for the synced drive`.
