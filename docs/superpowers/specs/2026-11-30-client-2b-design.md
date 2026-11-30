# Client rework 2b: the synced drive

Date: 2026-11-30. Status: draft for the owner's approval.

Builds on `2026-11-29-client-2a-design.md` (2a, merged as openswx-collab #26 and openswx #60) and
`2026-11-25-collab-rebuild-design.md`. Where this document and those differ, this one is newer.

## Intent

2a made cloud parts fast and offline-capable, but they still live on a separate Cloud screen, apart from
the files people work with. 2b makes the Cloud feel like a synced drive inside openswx: one file browser
where local files and cloud files sit side by side, with folders, moving files in and out, saving without
thinking about it, a sync state on every file, one place for problems, and a clear view-only mode.

Why (rebuild design, "Feel"): collaboration should feel like part of openswx, not an add-on.

## Decisions with the owner (2026-11-30)

| Topic | Decision |
|---|---|
| Where the drive lives | Inside openswx: a file browser on Home with Local and Cloud roots. No folder on disk mirrored by the OS. |
| Local → Cloud | A move: upload, and once the server has it the local file goes to the system trash. |
| Cloud → Local | A copy: save a local file, leave the cloud part alone. Deleting from the Cloud is its own action. |
| Autosave of local parts | A Preferences switch, off by default. Cloud parts save every change, as in 2a. |
| A part used by a local assembly | Before moving it in, list the local assemblies that use it and offer "Copy to Cloud instead". |
| Sync issues | One list, with Open, Apply again, Dismiss. "Apply again" is in 2b. |
| Deleting a cloud folder | Deletes what is in it too, for everyone in the project, all or nothing, after a confirmation naming the folder and how many parts it removes. |
| Approach | One file tree in Python with a provider per root (below). |

## Goals

1. Home shows one browser with Local (the documents folder and its subfolders) and Cloud (organisation ›
   project › folders › documents) side by side, online and offline.
2. Files and folders can be opened, created, renamed, moved and deleted in either root, and dragged
   between roots with the semantics above.
3. Every cloud file shows its sync state in the list, and the open part's state shows in the status bar.
4. Every refused change, kept copy and held queue is in one Sync issues list, from which it can be opened,
   applied again on top of the latest version, or dismissed.
5. A part the user cannot edit opens in view-only mode: edit tools hidden, a banner saying why.
6. A cloud part made with an older part format can be moved to the current one by the first client that
   has it, without losing anyone's work.
7. The 2a follow-ups that touch the same code are done (see "Carried from 2a").

## Non-goals

- Cloud assemblies, and turning local assembly references into cloud references (2c).
- A folder on disk that mirrors the Cloud, or watching the disk for changes made by other programs.
- Selective sync settings ("keep this folder offline"). A cloud part is available offline once it has been
  opened, as in 2a. *(Author's call: 2b may add "Make available offline" on a file or folder if it falls
  out of the store cheaply; not required.)*
- Sharing UI beyond what exists (members, invites, roles stay where they are, reached from the project).
- Searching across files.

## Anti-goals

- A move that loses the only copy: the local file is never removed before the server has acknowledged the
  document, and it goes to the system trash, never deleted outright.
- A delete in the Cloud that surprises collaborators: it needs editor rights and a confirmation naming the
  file, and it says that it removes the part for everyone in the project.
- Two implementations of the same list (a Local tab and a Cloud tab that drift apart).
- Changed behaviour for someone who never signs in: their Home becomes a folder view of the documents
  folder, but saving, opening and Recent work as before, and autosave stays off unless they turn it on.
- Network calls under `APP.lock` (2a rule).

## Constraints

As 2a: openswx is Python 3.11+, one process, `APP.lock`, a local web page in pywebview, MCP uses the same
commands, ships on Windows, macOS and Linux via PyPI and PyInstaller. Server is the Rust server and
`docs/protocol.md`; `AGENTS.md` rules hold. openswx work goes on a branch from openswx main in its own
worktree (the owner's main checkout is not touched). The release gate from 2a still applies: openswx is
not released until `openswx-collab-core` and server 0.2 are on PyPI.

What exists today (read on 2026-11-30):

- **Server:** folders already exist (`GET/POST /api/projects/{id}/folders`, `PATCH/DELETE
  /api/folders/{id}`, nested at most 32 deep, deleting one moves its contents to its parent); documents
  list by folder (`?folder=<id>|root`) and move by `PATCH /api/documents/{id}` with `folder_id`.
- **openswx has no file browser.** Home's Local tab (`web/js/home.js`) has New, Open, Recent (15 entries,
  `system/recent.py`) and Tutorials. The Cloud tab (`web/js/collab.js`, `collab/commands_collab.py`) lists
  organisations › projects › a flat list of parts, cached in `<host>/listings.json` for offline use.
  Collab status is matched to documents by name (`collabDoc`), not by id.
- **Move to Cloud** (`collab_enable`) uploads a copy and leaves the local file; it holds `APP.lock` during
  the upload; it refuses assemblies.
- **Saving:** local parts save explicitly (`save_part`, `doc.dirty`, a prompt on close);
  `system/recovery.py` writes crash-recovery copies every 60 s. Cloud parts save every change through the
  2a store; `backup.py` writes timed `.oswprt` backups of cloud parts.
- **View-only today:** the welcome's `read_only`/`read_only_reason` gives a chip in the People pane and
  toasts when the user tries to edit; edit tools stay visible.
- **Kept copies** go to `<documents>/Sync copies/` and are announced by a toast only.
- **Assemblies** reference parts by file path relative to the `.oswasm`, with an embedded fallback copy.

## Approaches considered

| | How | Trade-off |
|---|---|---|
| **One tree, a provider per root** (chosen) | A Python `files` package with one interface (list, stat, mkdir, rename, move, delete, open, import, export) and providers for Local (filesystem) and Cloud (REST + saved listing). One browser component on the page. | Cross-root moves, status and Sync issues live once. 2c's cloud assemblies are one more kind; extra local roots are more providers. More upfront structure. |
| Grow the two tabs | Folder view in Home Local, folders and status in the Cloud tab. | Quicker to start; drag between roots, status and issues written twice; does not feel like one drive. |
| Page talks to the server directly | The browser calls REST from JavaScript. | Dropped: sign-in, networking and the offline cache are in Python; splitting them repeats the two-implementations problem 2a removed. |

Where the drive lives was decided first: inside openswx, not a real folder mirrored on disk (which would
mean watching the disk on three systems and handling files other programs change or lock).

## Design

### The file tree (`openswx/files/`)

- **Entries.** Each entry has a root, a stable key (a path relative to the root for Local; a document or
  folder id for Cloud), a display path, a name, a kind (folder, part, assembly, other openswx file), size
  and modified time where known, and for cloud documents: role, who is here now, and the sync state.
- **Providers.** `Local(root_path)` and `Cloud(host, account)`. Same operations; each says what it
  supports for an entry (a viewer's cloud entries cannot be renamed, moved or deleted; an organisation or
  project is not a folder that can be renamed from here).
- **Roots.** Local: the documents folder (`OPENSWX_DOCUMENTS`, else `~/Documents/openswx`, created if
  missing), plus folders the user adds in Preferences ("Add folder…"). Cloud: one root for the server the
  user is signed in to (one at a time, as today's `auth.py`; several servers at once is not in 2b), showing
  organisations › projects › folders › documents. Signed out: the Cloud root shows a
  sign-in prompt.
- **Local listing** shows folders and openswx files (`.oswprt`, `.oswasm`, and importable files openswx
  opens, e.g. STEP) and hides the rest *(author's call; a "show all files" toggle is optional)*. Deletes go
  to the system trash (`send2trash` or equivalent). No disk watcher: the list refreshes when shown, when
  the window regains focus, and after the app's own operations.
- **Cloud listing** comes from REST, saved to disk as it loads (2a's `listings.json`, extended with folders)
  and shown from disk when offline, marked as such. Operations that need the server (new folder, rename,
  move, delete) are disabled offline with a tooltip; opening a part kept offline works.
- **Commands.** Each operation is an openswx command (`files_list`, `files_move`, …) so MCP agents get the
  same abilities; network work happens outside `APP.lock` (a command may take the lock only for the parts
  that touch open documents). Names are the builder's.
- **Recent** stays (now a section of the browser), keyed by path for local files and by document id for
  cloud files so a cloud entry survives renames and moves.

### The browser (page)

```
┌ Home ──────────────────────────────────────────────────────────────┐
│ ▸ Recent           │ Cloud › Org › Project › Folder                │
│ ▾ Local            │ Name            Status        Here now Changed│
│   Sync copies      │ 📁 Brackets                                   │
│   …                │ ▣ Base plate    ✓ Up to date   AL SK   2 min  │
│ ▾ Cloud            │ ▣ Motor mount   ↑ 3 waiting            now    │
│   ▾ Org            │ ▣ Wheel hub     👁 View only           1 day  │
│     ▸ Project      │ ▣ Lid           ⚠ 1 sync issue         5 min  │
│ ⚠ Sync issues (1)  │                                               │
└────────────────────────────────────────────────────────────────────┘
```

- A tree of roots on the left, the current folder on the right, breadcrumbs above. New Part, New Assembly,
  New Folder, Open (file picker), and Tutorials remain reachable from it.
- Double click opens; context menu and keyboard: rename (F2), delete (Del), new folder, copy to /
  move to…, show in Explorer/Finder (Local). Drag and drop within and between roots; a drop target shows
  what will happen ("Move to Cloud", "Copy to this computer").
- One component for every root; it replaces `homeLocal` and `collabHome`. The People pane, project
  members, invites and history keep their current places.
- New Part / New Assembly in a cloud folder create there (assemblies: not until 2c, so the action is
  hidden in Cloud).

### Moving between roots

- **Local → Cloud (move).** For each part: upload (2a's `collab_enable` path, with blobs), create it in
  the target folder, wait for the server to acknowledge the document, then send the local file to the
  system trash. A part open in openswx stays open and becomes the cloud part (as `collab_enable` does
  today). A folder goes in with its structure (folders created first), part by part; non-part files
  (assemblies, other files) are skipped and listed in the result.
- **Assembly check.** Before a move in, openswx looks for `.oswasm` files in the Local roots that reference
  any of the moving parts (by resolved path). If any do, it lists them and offers **Copy to Cloud
  instead** (the local file stays and the assemblies keep working) or **Move anyway** (they fall back to
  their embedded copy, shown as missing, as today). The scan is bounded (Local roots only, skips
  unreadable files).
- **Cloud → Local (copy).** Saves the part's current content (from the local store when offline, else the
  server) as `.oswprt` in the target folder, with large data restored from blobs. A cloud folder copies
  with its structure. Name clashes get " (2)" as elsewhere.
- **Deleting a cloud folder** deletes its subfolders and documents too (the owner's choice), for everyone
  in the project, in one server operation that is all or nothing. The confirmation names the folder and
  says how many parts it removes. Editors and owners only. **Server change:** today `DELETE
  /api/folders/{id}` moves the contents to the parent; 2b adds a way to delete a folder with its contents
  (documents go through the same two-step deletion as a document delete, `purge.rs`, and their open rooms
  close as for a document delete), with `docs/protocol.md` and hostile tests (a viewer, a folder in a
  project you cannot open answers 404, a folder with a document someone has open). Whether it is a new
  parameter or a changed default is the builder's call; nothing released depends on the old behaviour.
- **Within a root.** Local: a filesystem move or rename (an open part's path is updated). Cloud: `PATCH`
  of `folder_id` / `name`; open parts keep working (they are keyed by id).
- **Progress and failure.** Multi-file operations run in the background with progress in the browser; each
  file succeeds or fails on its own, and the result lists failures with reasons. A move in that fails
  partway never trashes the local file of a part the server has not acknowledged. Retrying is safe (a part
  already moved is skipped).
- `collab_enable` stops holding `APP.lock` during the upload (carried from 2a): it takes the document's
  content under the lock, uploads without it, then takes the lock again to switch the open document over;
  edits made meanwhile are diffed into the first change.

### Sync state

- States for a cloud file: **Up to date**, **N waiting** (pending changes, online), **Offline, N waiting**,
  **Not on this computer** (never opened; opens only online), **View only** (with the reason), **Sync
  issue** (an entry in the list below), **Out of date** (a diverged part that cannot reload: carried from
  2a).
- The source is the engine's state via `collab_status`, pushed to the page as today, **keyed by document
  id** instead of name (the name match in `collabDoc` goes). For parts not open, the state comes from the
  local store (pending queue length, held, issues) without opening them.
- The status bar shows the open part's state with a click-through to Sync issues or the People pane.

### Sync issues

- One list, shown as an entry in the browser's tree with a count, and reachable from the status bar.
- Entries: a **refused change** (from 2a's rollback, with what clashed and who, and its kept copy if one
  was made), a **held queue** (changes queued under another account, today's `collab_discard_held`), a
  **kept copy** in Sync copies, and a **move that failed**. Each says when, which part, and why.
- Actions per entry:
  - **Open** — opens the kept copy (or the part).
  - **Apply again** — re-makes the user's refused edit on top of the latest version: openswx takes the
    kept copy and the document as it was when the change was made (its base, saved with the issue), diffs
    base → copy, and applies those operations to the current cloud part as one new local change (the
    engine judges it as usual). If the operations no longer apply (the thing they edit is gone), it says so
    and leaves the issue in place with Open still available. *(Mechanism is the builder's; the behaviour is
    fixed: one undoable change, through the engine, never bypassing the conflict check.)*
  - **Dismiss** — removes the entry; the kept copy file stays in Sync copies unless the user chooses to
    delete it too.
- **Which rollbacks become issues:** every rollback of a refused change (online or offline), so Apply
  again is always possible; the toast for an online refusal links to its issue. The kept copy *file* in
  Sync copies is still made only under 2a's rule (offline, or older than 30 s); for the rest the issue
  keeps the user's version in the issue store, not as a user-visible file. *(Author's call.)*
- **The base** saved with an issue is the engine's confirmed document at the moment of the rollback. The
  engine today exposes only the document before the rollback, so `crates/core` gains an accessor for the
  confirmed state (and the wheel exposes it): the core and wheel are in 2b's scope. No 2a-era copies
  exist in users' hands (2a is unreleased), so no issue lacks a base.
- Issues persist on disk per server (beside the store), survive restarts, and are removed when their part
  is deleted or access is lost (the copy file stays).

### View-only mode

- A part is view-only when: the role is viewer; the server says `read_only` (with its reason); the part's
  format is newer than this openswx; or changes are held under another account.
- In view-only mode the edit tools (feature toolbar, sketch tools, edit panels, property edits, undo/redo)
  are hidden or disabled, not refused after the fact; a banner at the top says why and what would change
  it ("You can view this part. Ask a project owner for edit access." / "Made with a newer openswx: update
  to edit." / "Changes held from another account: Sync issues"). Viewing, measuring, section views,
  exporting and Save a copy still work.
- The same mode is available for local files opened read-only (a file the user cannot write, or a newer
  format, which today is an error) *(author's call)*.

### Autosave of local parts

- Preferences → "Save local parts automatically", off by default. When on, a local part with a path writes
  its file after each change, debounced (about 2 s idle) and on close; an untitled part asks for a name on
  first save as today. The write is atomic (temp file + replace, with 2a's Windows replace retry) and does
  not block the command (it runs after the command, off the command path).
- When off, behaviour is as today. Cloud parts never ask to be saved (as 2a). Crash recovery stays for
  local parts either way.

### Moving a cloud document to a newer part format

2a deferred this; 2b needs it before openswx's part format next changes, so it lands now even though the
format is still 2.

- **Where the version lives:** as today, the document's top-level `version` field is its format version;
  the server reads it at creation (`content.rs`) into a column and compares that with `hello`. 2b keeps
  that: the server reads only this one integer, as it already does, and never interprets anything else
  (rule 1 holds). *(Author's call.)*
- A client whose `format_version` is newer than the document's joins read-only (as now), with a reason the
  server marks as upgradable, and may send **one upgrade**: an ordinary whole-document change, marked as an
  upgrade, whose result sets `/version` to its `hello` version. Only editors and owners may; the server
  checks the new version is greater than the document's and equal to the client's `hello`, then updates the
  column with the change. Any other change that touches `/version` is refused `invalid`.
- It is judged like a whole-document change (refused if the base is stale, so the client reloads, migrates
  again and retries). On acceptance the server records the new version with the change, atomically in the
  journal, and tells every connected client; those with the old version become read-only ("Made with a
  newer openswx: update to edit"), and their pending changes are kept as sync issues with kept copies.
- openswx does this without asking when an editor opens such a part and has no pending changes on it; the
  banner says it was updated.
- **Compatibility:** protocol 2 has no release yet, so these are additions to protocol 2, not a new
  protocol. The server, the `openswx-collab-core` wheel and openswx 2b ship together; the 2a release gate
  extends to them. *(Author's call.)*
- **Testing before a format 3 exists:** openswx's tests add a test-only migration (2 → 3) and a format
  override, set only by the tests, so the live and UI tests exercise a real upgrade with an old client
  connected. Nothing in the shipped app uses them.
- **Protocol change:** new fields or messages in `docs/protocol.md`, the server's handling in
  `room/change.rs` (through the journal like every change), a migration if the version needs a column it
  does not have, and the hostile tests (a viewer upgrading, a lower or equal version, a version not equal
  to `hello`, an upgrade from a client whose hello was old, two upgrades racing). The convergence tests
  include an upgrade mid-run. Frame and field names are the builder's.

### Carried from 2a

Done in 2b because they touch the same code:

- "Out of date" in the status for a diverged part that cannot reload (above).
- The upload hold after a refused upload persists across restarts.
- Blob file cleanup: blob files in a document's store no longer referenced by its snapshot or queue are
  removed (when the snapshot is rewritten, and when a store is removed).
- `collab_enable` does not hold `APP.lock` during uploads (above).
- `can_undo`/`can_redo` come from an engine accessor instead of counting in the client.
- Server: in-order delivery in the duplicate-refusal path, and undo answered `too_old` when only the base
  is old — unless the separate task already proposed for them has landed.

Left for later (not 2b): SHA-1 in older main-line code (session, recovery, cache, document).

### Tests

- openswx unit tests: each provider against a temp folder and a fake server; cross-root moves including a
  failure partway (no local file trashed before acknowledgement); the assembly check; Recent keyed by id;
  autosave's debounce and atomic write; view-only mode for each reason; Sync issues persistence and each
  action, including Apply again when it applies and when it no longer applies.
- Live tests against the Rust server (the `collab` CI job): move a folder in, rename and move in the Cloud
  with the part open, copy out offline, status per file, an issue from a real refusal applied again, a
  format upgrade with an old client connected.
- UI tests (`tests/ui/`): the browser in both roots, drag between roots, the view-only banner and hidden
  tools, the status bar.
- Server: the upgrade's friendly and hostile tests; `docs/protocol.md`'s doc tests; both convergence
  suites.

## Left to the builder

Names of commands, modules, frames and fields; the issue store's layout; how the page component is split;
the debounce interval; whether "show all files" and "Make available offline" make it; the order of work
(the server's format upgrade can go first as its own PR in openswx-collab, then openswx).
