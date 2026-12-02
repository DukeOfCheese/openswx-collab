# Client 2c, plan C: moving local assemblies into the Cloud, and copying cloud assemblies out

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local assembly moves into the Cloud with its parts and subassemblies (each once, reusing what
earlier moves and unchanged copies put there, embedded copies made into parts, the folder layout kept), its
local files going to the trash only after the server has acknowledged the top assembly; `collab_enable` does
the same as a copy; a cloud assembly copies out Pack-and-Go style; a local folder moved in takes its
assemblies.

**Architecture:** Three new modules under `openswx/files/`: `asmplan.py` reads the local tree into a `Plan`
(one `Source` per distinct file or embedded copy, the reuse found from `transfers.json`, the layout), with
no lock and no writes; `asmmove.py` sends a `Plan` bottom-up (folders, parts, subassemblies deepest first,
then the tops) with a record per document and one record for the move, then, with `APP.lock` held once,
re-checks and trashes the leaving files and reopens moved open assemblies as cloud assemblies;
`asmcopy.py` resolves a cloud assembly's pinned tree (Plan B's state cache) and writes one file per
document. `transfer.move_in`, `transfer.copy_out`, `_across` (`files_move`, `files_copy`) and
`collab_enable` route assemblies to them; parts keep 2b's path.

**Tech Stack:** Python 3.11+, `openswx-collab-core` with Plan A's additions, `httpx`, `send2trash`, pytest,
Playwright (UI tests), the Rust server from Plan A for live tests.

**Spec:** `docs/superpowers/specs/2026-12-02-client-2c-design.md` (openswx-collab): "Moving a local assembly
in" (steps 1–7), "Copying a cloud assembly out", "The drive" (the folder move), "Agent commands"
(`collab_enable`, `files_move`, `files_copy`), the move-in and copy-out items of "Review focus" and "Tests",
"Release". Plan A: `docs/superpowers/plans/2026-12-02-client-2c-server.md`. Plan B:
`docs/superpowers/plans/2026-12-02-client-2c-openswx.md`. 2b's move: `docs/superpowers/plans/2026-11-30-
client-2b-openswx.md` Task 4 and `openswx/files/transfer.py`.

**Where:** the openswx repository, a worktree from `origin/main` **after Plan B's B2 is merged**, on a new
branch `collab/assembly-move` (`C:/Users/sjsev/Documents/GitHub/openswx/.claude/worktrees/assembly-move`).
Never the owner's main checkout `C:/Users/sjsev/Documents/GitHub/openswx`. One PR.

## Global Constraints

- **Interfaces consumed from Plan B, exactly:** `AssemblyDocument.to_dict(cloud=True)`, `load_dict(d,
  solve=False)`, `Component.id`/`ref`/`placeholder`, `_ensure_ids()`; `openswx.collab.asmform`: `fill(content,
  state, why)`, `refs_of(content)`, `valid_ref(ref)`, `placeholder_part()`, `MAX_NESTING = 16`, `MAX_STATES =
  4096`, `WHY`; `openswx.collab.states`: `StateCache(host)` `.get/.put/.has/.drop`, `from_store`, `Gone`,
  `Offline`; `openswx.collab.resolve`: `resolve(roots, cache, fetch, *, keep_deleted, workers, on_progress) ->
  Resolved` (`states`, `missing`, `kinds`, `contains`), `http_fetch(server)`; `commands_collab.create_document(
  project_id, name, content, sink, folder_id=None, url=None, kind="part")`, `open_cloud_document(document_id)`,
  `share_part(...)`, `part_content(doc)`, `_server()`, `_ID`; `asmdoc.AsmClient`; `session.lock_held()`;
  `openswx.collab.protected.strip`; `tests/collab_fakes.py` (`FakeNet`, `FakeServer`).
- **No data loss** (spec anti-goal and step 6): no local file goes to the trash before every document of
  the move is acknowledged by the server, every top assembly included; then, with `APP.lock` held for the
  whole check-and-trash, each leaving file is trashed only if it still has the SHA-256 it had when the move
  read it, no open document (part or assembly) has it as its file, and no assembly the person was not shown
  started using it (`transfer.used_since`); otherwise that file is kept and the move is a failed move. Files
  go to the system trash (`transfer.trash`), never deleted.
- **No network call under `APP.lock`.** Gathering reads the disk with the lock let go (`session.unlocked()`,
  as 2b's assembly check); every server call goes through `commands_collab._server()` or `cloud._request`
  (which let go); `resolve` is never called with the lock held (`session.lock_held()`); in a nested command
  that cannot let go, copy out reads the state cache only.
- **Agent workspace** (`session.agent_workspace()` → `within`): an agent's move never reads, uploads or trashes
  a file outside `within`. A component whose file resolves outside it (an absolute path, `..`, or a link
  inside the workspace or inside a moved folder that leads out) is made from the assembly's embedded copy and
  that file is never opened; a file in a moved folder that is a link out is skipped as in 2b.
- **Records** (`transfers.json`, `transfer._put` / the new `_put_many`, under `_file_lock`): written before
  anything is sent and after each answer; a retry adopts what an earlier attempt made (by the record's
  document id, else by `_find_made` with a content hash) and never creates a document twice. Document ids read
  from records match `commands_collab._ID` (`[0-9a-f]{32}`) before they go into a URL.
- **Limits:** at most `asmform.MAX_NESTING` (16) assembly levels and `asmform.MAX_STATES` (4,096) distinct
  sources in one move; no `.oswasm` or `.oswprt` larger than `transfer.MAX_ASSEMBLY_BYTES` (256 MB) is read.
- **UI and command copy** is exact where this plan quotes it (Tasks 3–10). The spec's: **Copy to Cloud
  instead** / **Move anyway**; **Use the cloud part** / **Upload this file as a new part**.
- A hostile test beside each friendly one for everything read from disk, from `transfers.json` and from an
  agent's arguments.
- openswx AGENTS.md: every action a `@command` with an agent-ready docstring; `python tools/gen_command_docs.py`
  after command changes; every command named in a test; UI plain ES modules with unique mixin method names;
  ruff clean; Windows, macOS, Linux.
- Commit messages carry no Claude attribution (owner's global rule). No push, PR, merge or release without the
  owner's go-ahead. The release gate stands.

**Plan rulings (against the spec):**
1. *Reuse when the record's document is gone* (spec step 2: "made again from the embedded copy"): made again
   **from the file when it is there and readable**, else from the embedded copy (step 1's rule).
2. *A move record whose path now holds other bytes* (the spec does not say): reused only when the file is
   gone or still has the bytes recorded at that move; a different file at that path is uploaded as a new part
   (reusing would trash bytes the Cloud does not have).
3. *"Use the cloud part" for a file changed since its copy* keeps that local file (its changes are not in
   the Cloud); only unchanged reused files go to the trash.
4. *A reused document in another organisation* (not in the spec; the server would refuse it with
   `no_part`): made again, as for a deleted one. Reuse also needs the same kind.
5. *Files outside the Local roots* (step 4 does not place them): beside the assembly that holds them, as
   embedded copies are.
6. *"Together"* (step 6): one `APP.lock` hold re-checks and trashes every leaving file; a file that fails its
   check is kept (others still go) and the move becomes a failed move naming it. Splitting "trash all or
   none" further would keep files whose content the Cloud has, for no gain.
7. *Records growth.* 2b keeps 200 finished records (`KEEP_DONE`); an assembly move of hundreds of documents
   would push its own and earlier records out, and reuse depends on them. Each document of an assembly move
   has its own `asm-doc` record while the move runs (spec step 5); when the move is done they are folded into
   the move's record (`map`: source → document, kind, sha, origin) and removed. Finished assembly-move records
   are kept up to `KEEP_ASSEMBLY_MOVES = 200`, counted apart from `KEEP_DONE`.
8. *Folder moves with several assemblies* (spec: each part once): one `Plan` for every assembly in the moved
   folder; an assembly used by another one in the folder is a subassembly, not a top; nothing of the plan is
   trashed until every top is acknowledged. Parts no assembly of the plan uses move one by one as in 2b.
9. *Unsaved changes* (step 3, "saved first (asked)"): `files_move` lists them in its confirmation answer and
   confirming saves them; `collab_enable` and `files_copy` trash nothing, so they send what is on screen (as
   2b's `collab_enable` does) and save nothing.
10. *`collab_enable` on an assembly* ("as it does for parts"): nothing is trashed, and the open assembly
    becomes the cloud assembly (its tab replaced by the cloud assembly, as a shared part becomes the cloud
    part); its open parts stay local.
11. *A reused subassembly's own components* are not gathered for upload (the cloud subassembly has its own
    pins); a local file reachable only through it stays where it is.
12. *Agent workspace* (not in the spec): ruled above in Global Constraints. Reuse through a **move** record
    is still allowed for such a file (no read needed); through a copy record it is not (its SHA-256 would need
    a read).
13. *Asked words for a subassembly*: **Use the cloud assembly** / **Upload this file as a new assembly**.
14. *Copied-out files carry no `ref`* (a plain copy; converting back is a non-goal) and keep Plan B's ids.

**What Plan B does not give, and this plan adds:**
- A file-form → cloud-form conversion that builds no geometry: `load_dict(d, solve=False)` still runs
  `evaluate()`, which rebuilds every part, too costly for a move of hundreds of parts. Task 2 adds
  `asmform.cloud_form`, tested equal to `load_dict(solve=False)` + `to_dict(cloud=True)`.
- Document names for copy out: a state's content has no `name` (a per-user key) and `Resolved` carries none;
  Task 8 asks the server, then the saved listing.
- Tab replacement: `open_cloud_document` opens a new tab; Task 6 closes the local one and puts the cloud tab in
  its place.
- Plan C relies on `resolve` writing each fetched state to the cache (the spec says it does) and on
  `StateCache.get` returning content with blobs back in.

## Review Focus

1. **One file named two ways** (a relative path in one assembly, an absolute one or a path through a link in
   another, or different case on Windows): one document, trashed once. Test in Task 3 and Task 6.
2. **A move cancelled from the job's Cancel between documents**: nothing trashed, a failed move listing what
   was and was not created, a retry finishing without a second document. Test in Task 5.
3. **A reused part whose latest state lacks faces the assembly's mates use**: the uploaded assembly's mates are
   exactly the file's (none deleted or rewritten), the listing says the part comes in at its latest state.
   Test in Task 5.
4. **An embedded subassembly copy whose own components name files relative to its gone `.oswasm`**: they are
   resolved against the folder that file was in, not the holder's. Test in Task 3.
5. **Copying out into a folder that already holds the assembly's name, with document names Windows forbids**
   (`a/b`, `C:`, `con`): a `(2)` folder, safe file names, every component's `file` matching the file written.
   Test in Task 8.

---

### Task 1: Worktree, and the records an assembly move needs

**Files:**
- Modify: `openswx/files/transfer.py` (record kinds, `_put_many`, `content_sha`, `_find_made`, `failed`,
  `drop`, `earlier`, `open_move`, `KEEP_ASSEMBLY_MOVES`, the module docstring)
- Modify: `tests/test_files_transfer.py` (`Server` gains `kinds`, `refuse`, `down_after`)
- Test: `tests/test_files_asm_records.py`

**Interfaces:**
- Produces (`openswx/files/transfer.py`):
  - Record kinds `"asm-move"` and `"asm-doc"`. An `asm-move` record: `{"id", "kind": "asm-move", "tops":
    [source keys], "source": <the first top's path, for display>, "name": <the first top's name>, "target",
    "project_id", "user", "state": "started" | "created" | "done" | "dropped", "keep_local": bool, "started",
    "plan": [{"key", "name", "kind"}], "map": {source key: {"doc_id", "kind", "seq", "origin", "sha", "kept",
    "via": "new" | "reused"}}, "error"?, "failed_at"?}`. An `asm-doc` record: `{"id", "kind": "asm-doc",
    "move": <asm-move id>, "source": <source key>, "doc_kind", "name", "target", "project_id", "folder_id",
    "user", "state": "started" | "created", "sha", "content_sha"?, "doc_id"?, "started"}`.
  - `KEEP_ASSEMBLY_MOVES = 200`; `_put` and `_put_many` drop finished `asm-move` records beyond it, oldest
    first; `asm-move` and `asm-doc` records never count toward `KEEP_DONE`.
  - `_put_many(server: str | None, recs: list[dict], remove: frozenset[str] = frozenset()) -> None`: one locked,
    atomic rewrite that replaces `recs` by id and removes the ids in `remove`.
  - `content_sha(content: dict, kind: str) -> str`: `"part"` → `_features_sha(content)`; `"assembly"` →
    SHA-256 of the canonical JSON (`sort_keys`, compact) of `{"components", "mates", "features"}` with each
    item's top-level `"id"` removed (ids are made afresh by every gather; refs stay).
  - `_find_made(server, rec)`: a record with `content_sha` compares `content_sha(body.content,
    rec.get("doc_kind", "part"))`; one without keeps 2b's `features_sha` comparison.
  - `failed()` lists `asm-move` records as well (not `asm-doc`). `drop(server, id)` on an `asm-move` also marks
    its `asm-doc` records `"dropped"`.
  - `open_move(server: str | None, tops: list[str]) -> dict | None`: this account's newest `asm-move` with the
    same set of `tops`, state `"started"` or `"created"`.
  - `move_docs(server: str | None, move_id: str) -> dict[str, dict]`: that move's `asm-doc` records by source.
  - `earlier(server: str | None, source: str) -> dict | None`: the newest finished record of this account for
    `source`: 2b `move`/`copy` records with `state == "done"` and that `source`, and `done` `asm-move` records'
    `map[source]`; returns `{"doc_id", "kind", "via": "move" | "copy", "sha"}` (`via` is `"move"` for a 2b
    `move` or a map entry with `origin == "file"` and not `kept`, else `"copy"`; `kind` `"part"` for 2b
    records). Entries whose `doc_id` does not match `_ID`, or whose `sha` is not a 64-character hex string or
    `None`, are passed over.

- [ ] **Step 1:** In openswx: `git fetch origin && git worktree add .claude/worktrees/assembly-move -b
  collab/assembly-move origin/main` (check `git log origin/main` shows B2's merge). In the worktree: `python -m
  venv .venv`, activate, `pip install -e .[dev,collab] playwright maturin`, `maturin develop -m
  C:/Users/sjsev/Documents/GitHub/openswx-collab-2c/crates/core-py/Cargo.toml` (the Plan A worktree from Plan B
  Task 1; make it with `git -C C:/Users/sjsev/Documents/GitHub/openswx-collab worktree add ../openswx-collab-2c
  <PLAN_A_MERGE_SHA>` and `cargo build -p oswx-serverd` if it is gone), `python -m playwright install
  chromium`, `OPENSWX_COLLAB_SERVER_BIN` set to its `target/debug/openswx-collab-server(.exe)`. Run `python -m
  pytest -q` once and note the baseline.
- [ ] **Step 2: Extend the fake** (`tests/test_files_transfer.py` `Server`): creation stores `body.get("kind",
  "part")` in `self.kinds[did]` and the docs row's `kind`; `self.refuse: dict[str, tuple[int, str]]` (by
  document name → status and `detail`, answered instead of creating); `self.down_after: int | None` (after that
  many creations every request raises `httpx.ConnectError`). Existing tests unchanged.
- [ ] **Step 3: Failing tests** (`tests/test_files_asm_records.py`, the `server` fixture):
  - `test_put_many_writes_and_removes_in_one_go` (three records written, one removed; one rewrite: a counter on
    `store._write_atomic` is 1).
  - `test_assembly_records_do_not_push_out_part_records` (250 `done` asm-moves and 200 `done` 2b moves written →
    the newest 200 of each kept; 300 running `asm-doc` records → none dropped).
  - `test_content_sha_ignores_item_ids_but_not_refs` (same components with other ids → equal; a component's
    `ref.seq` changed → different; a part → `_features_sha`).
  - `test_find_made_adopts_an_assembly_by_its_content_hash` (a document of the record's name, made by `u1`
    after the start, content at seq 0 with other ids → found).
  - `test_a_failed_assembly_move_is_one_failed_move` (one `asm-move` started + three `asm-doc` → `failed()` has
    one entry); `test_dropping_it_drops_its_document_records`.
  - `test_earlier_finds_moves_copies_and_assembly_moves` (a 2b move → `via "move"`; a 2b copy → `"copy"` with
    its sha; an asm-move map entry `origin "copy"` → `"copy"`, `origin "file", kept false` → `"move"`; the
    newest wins).
  - Hostile: `test_damaged_assembly_records_are_passed_over` (`map` a list, an entry with `doc_id "../x"`, a
    33-character id, `sha 5`, `tops` not a list → `earlier`, `open_move` and `failed` return nothing for them
    and raise nothing).
- [ ] **Step 4:** Run `python -m pytest -q tests/test_files_asm_records.py`. Expected: FAIL.
- [ ] **Step 5:** Implement.
- [ ] **Step 6:** Run it and `tests/test_files_transfer.py tests/test_collab_issues.py`. Expected: PASS.
- [ ] **Step 7:** Commit: `files: transfer records for assembly moves`.

### Task 2: A local assembly's cloud form without loading it

**Files:**
- Modify: `openswx/collab/asmform.py`
- Test: `tests/test_collab_asmform.py`

**Interfaces:**
- Produces: `asmform.cloud_form(data: dict, ref_of: Callable[[int, dict], dict], new_id: Callable[[], str] |
  None = None) -> dict`: a local assembly in file form (migrated with `migrate.migrate(..., assembly.FORMAT)`,
  `FormatError` → `ValueError`) as `AssemblyDocument.to_dict(cloud=True)` would give it, with no geometry
  built: ids made with `new_id` (default `ids.new_id`) where a component, mate or feature has none; component
  `i` gets `ref = ref_of(i, component)` and loses `part`, `file`, `link`. A component whose `name` repeats
  another's → `ValueError("two components are named <name>")`.

- [ ] **Step 1: Failing tests:**
  - `test_cloud_form_matches_the_loaded_document`, parametrized over `tests/data/native/v1_pair.oswasm` and two
    assemblies built in the test (a linear pattern and a mirror with configurations, a display state, explode
    steps and an alternate position; one holding a subassembly): with `ids.new_id` monkeypatched to a counter
    for both paths, `cloud_form(d, refs)` equals `AssemblyDocument()` → `load_dict(d, solve=False)` → each
    component's `ref` set from `refs` → `to_dict(cloud=True)`.
  - `test_cloud_form_builds_no_geometry` (`PartDocument.load_dict` monkeypatched to raise → `cloud_form` runs).
  - `test_existing_ids_are_kept`; `test_duplicate_component_names_are_refused`; `test_a_newer_format_is
    _refused` (`version` = `CURRENT + 1` → `ValueError`).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_collab_asmform.py -k cloud_form`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_collab_asmform.py tests/test_assembly_cloud_form.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: a local assembly's cloud form without building it`.

### Task 3: Gathering a local assembly, and its layout

**Files:**
- Create: `openswx/files/asmplan.py`
- Test: `tests/test_files_asm_plan.py`, `tests/data/asm/` (small `.oswasm`/`.oswprt` fixtures written by the
  test helpers, not committed geometry)

**Interfaces:**
- Produces (`openswx/files/asmplan.py`; disk only, no lock, no network):
  - Constants: `MAX_SOURCES = asmform.MAX_STATES`; the reasons a copy is used, exact: `WHY_GONE = "its file is
    gone"`, `WHY_IMPORTED = "it was imported, so it lives only in the assembly"`, `WHY_UNREADABLE = "its file
    cannot be read"`, `WHY_WORKSPACE = "its file is outside the agent workspace"`, `WHY_NOT_OPENSWX = "its file
    is not an openswx file"`, `WHY_UNSAVED = "it was never saved to a file"`.
  - `@dataclass class Top: path: Path | None; link: Path | None; data: dict | None = None; live: dict | None =
    None; name: str | None = None` (`data`/`live`: an open assembly sent as it is on screen, Task 7).
  - `@dataclass class Reuse: doc_id: str; seq: int; via: str; changed: bool = False; answer: str | None =
    None` (filled by Task 4).
  - `@dataclass class Source: key: str; kind: str; name: str; origin: str; path: Path | None; link: Path |
    None; why: str | None; data: dict; sha: str | None; holder: str | None; depth: int; uses: list[str];
    folder: tuple[str, ...] = (); doc_name: str = ""; reuse: Reuse | None = None`. `key` is `"file:" +
    os.path.normcase(str(resolved path))` whenever the component names a file (whether or not it exists), else
    `"copy:" + SHA-256 of the copy's canonical JSON`; `origin` is `"file"` (a readable file in a Local root:
    it leaves on a move), `"outside"` (a readable file outside the Local roots: uploaded, kept) or `"copy"`
    (the embedded copy, with `why`); `uses`: an assembly's source key per component, in component order (an
    instance takes its seed's); `depth`: 0 for a part, else 1 + the deepest subassembly it uses.
  - `@dataclass class Plan: tops: list[str]; sources: dict[str, Source]; folders: dict[tuple[str, ...], Path |
    None]` with `order() -> list[Source]` (parts in gather order, then assemblies by `depth`, tops last),
    `leaving() -> list[Source]` (origin `"file"`, not reused-and-changed), `assembly_paths() -> list[Path]`.
  - `gather(tops: list[Top], *, roots: list[Path], within: Path | None) -> Plan`: reads each `.oswasm`
    (`referenced_files`' path rules: a component `file` relative to its assembly's folder; an embedded
    subassembly copy's components relative to the folder its gone file was in, else its holder's), each part
    file with `transfer._file_content`'s checks, recursively; every distinct key once.
  - `lay_out(plan: Plan, *, anchor: Path | None, roots: list[Path]) -> None`: sets `folder`, `doc_name` and
    `plan.folders` (each cloud folder path → the local folder it stands for, `None` for the root-named ones'
    parents), by the rules below.
  - `anchor_of(plan: Plan, roots: list[Path]) -> Path | None`: the deepest folder shared by the origin
    `"file"` sources in the first top's Local root, the top's own folder included; `None` when the top has no
    path.
- Refusals (`DocumentError`, exact; nothing is sent):
  - `{file}: {name} uses itself through {a} → {b} → …; openswx cannot put it in the Cloud` (a cycle of files or
    copies).
  - `{file}: subassemblies are nested more than 16 deep; openswx cannot put it in the Cloud`.
  - `{file}: it uses more than 4096 parts and subassemblies; move it in smaller pieces`.
  - `{file}: two components are named {name!r}; openswx cannot put it in the Cloud`.
  - `{name} was made with a newer openswx: update to put it in the Cloud (this version would change it on the
    way)` (a part or subassembly, file or copy, of a newer format).
  - `{file} cannot be read as an openswx assembly: {why}` (a top; a subassembly file that cannot be read is made
    from its copy with `WHY_UNREADABLE`, its file kept).
- Layout rules (`lay_out`): a file source under `anchor` → its folder relative to `anchor`; a file source in a
  Local root but not under `anchor` → `(<that root's folder name>, *relative to the deepest folder shared by
  such sources of that root>)`; an `"outside"` or `"copy"` source → its `holder`'s folder (an embedded holder's
  own holder's, and so on); the tops follow the same rules. Within one folder a repeated `doc_name` gets
  ` (2)`, ` (3)`… in `order()`.

- [ ] **Step 1: Failing tests** (`tests/test_files_asm_plan.py`; helpers `part_file(path, depth)`,
  `asm_file(path, components)` writing real `.oswprt` / `.oswasm` with embedded copies):
  - `test_each_file_and_copy_is_one_source` (two assemblies using one part, an imported part twice → 3
    sources; `uses` per component; instances take their seed's key).
  - `test_one_file_named_two_ways_is_one_source` (Review Focus 1: relative, absolute, through a folder link,
    and upper-case on Windows → one key).
  - `test_origins` (a file in the root → `"file"`; a file outside the roots → `"outside"` with its sha; a gone
    file → `"copy"`, `WHY_GONE`, key still `file:`; no `file` → `copy:` key, `WHY_IMPORTED`; a `.step` file →
    `WHY_NOT_OPENSWX`; garbage JSON → `WHY_UNREADABLE`).
  - `test_an_embedded_subassembly_resolves_its_parts_from_its_own_folder` (Review Focus 4).
  - `test_order_is_bottom_up` (parts, then depth 1, depth 2, top).
  - Layout: `test_layout_keeps_folders_under_the_deepest_shared_folder` (`Robot/Robot.oswasm`,
    `Robot/parts/Arm.oswprt`, `Robot/parts/bolts/M3.oswprt` → `()`, `("parts",)`, `("parts", "bolts")`);
    `test_files_of_another_root_go_into_a_folder_named_after_it`; `test_copies_and_outside_files_go_beside
    _their_assembly`; `test_names_repeated_in_a_folder_get_a_number`; `test_a_folder_move_anchor_keeps_the
    _folder` (anchor = the moved folder's parent; a part in a sibling folder → that sibling's name).
  - Agent workspace: `test_an_agent_never_reads_a_file_outside_the_workspace` (components naming an absolute
    path, `../out/P.oswprt`, and a link inside the workspace to a file outside; `Path.read_text`/`open` wrapped
    to record paths → none outside `within` read; each source `"copy"` with `WHY_WORKSPACE`; never in
    `leaving()`).
  - Hostile: `test_a_cycle_of_files_is_refused` (A→B→A, and A→A); `test_seventeen_levels_are_refused`;
    `test_more_than_4096_sources_are_refused`; `test_duplicate_component_names_are_refused`; `test_a_newer
    _part_is_refused` (file and copy); `test_component_files_that_are_not_paths` (`file` = `5`, `""`, `"a\0b"`,
    a 5,000-character string → treated as no file, `WHY_IMPORTED`); `test_an_oversized_file_is_not_read`
    (`MAX_ASSEMBLY_BYTES` monkeypatched to 100 → a subassembly file over it is made from its copy, a top over it
    refused).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_files_asm_plan.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it. Expected: PASS.
- [ ] **Step 5:** Commit: `files: gather a local assembly and lay it out for the Cloud`.

### Task 4: Reuse, the asked files, and the listing

**Files:**
- Modify: `openswx/files/asmplan.py`
- Test: `tests/test_files_asm_plan.py`

**Interfaces:**
- Consumes: `transfer.earlier`, `cloud._doc`, `cloud._project`, `transfer._sha_file`.
- Produces (`openswx/files/asmplan.py`):
  - `find_reuse(plan: Plan, cloud, org_id: str) -> None` (talks to the server; never under the lock): for each
    source, `earlier(server, key)`; a candidate is kept only if `GET /api/documents/{id}` answers (404 → none),
    its `kind` is the source's, and its project's organisation (`cloud._project(pid)[0]["id"]`;
    `FileNotFoundError` → none) is `org_id`; then `Reuse(doc_id, seq=row["seq"], via)`:
    - `copy:` key: always (same bytes by construction).
    - `via "move"`: when the file is gone, or `_sha_file(path)` equals the record's `sha` (never read for a
      `WHY_WORKSPACE` source).
    - `via "copy"`: when `_sha_file(path)` equals the record's `sha`; otherwise `changed=True` (asked). Never for
      `WHY_WORKSPACE`.
    - No candidate: the source keeps its origin (from the file when readable, else its copy; ruling 1).
    Network trouble raises `DocumentError` (nothing starts).
  - `prune(plan: Plan) -> None`: drops sources reachable only through reused assemblies (ruling 11).
  - `answer(plan: Plan, answers: dict[str, str]) -> list[dict]`: applies `{"<path>": "cloud" | "upload"}` to the
    changed sources (`"cloud"` → reused, its file kept (ruling 3); `"upload"` → `reuse = None`, uploaded from
    the file); returns the changed sources still unanswered as `[{"path", "name", "kind", "doc_id"}]`.
  - `plan_for(tops: list[Top], cloud, org_id: str, *, roots, within, anchor, answers) -> Plan`: `gather`,
    `find_reuse`, `prune`, `lay_out`, `answer` (in that order).
  - `listing(plan: Plan) -> dict`: `{"moving": [{"name", "kind", "source", "how", "detail", "folder",
    "leaves": bool}], "changed": [...unanswered...], "leaving": [paths]}`: `how` ∈ `"new" | "reused" |
    "from_copy" | "from_outside"`; `folder` the cloud path joined by `/` (`""` for the target); `detail`,
    exact: `reused` → `comes in at its latest cloud state (seq {n}), which may differ from this assembly's copy`;
    `from_copy` → `made from the copy in {holder file name}: {why}`; `from_outside` → `uploaded from {path};
    that file stays`; `new` → `""`.

- [ ] **Step 1: Failing tests** (fake `Server`; records written with `transfer._put`):
  - `test_a_part_moved_earlier_is_reused_at_its_latest_state` (a 2b move record, file gone; the doc's `seq` 7 →
    `Reuse(seq=7, via="move")`, `how == "reused"`, the detail text exact).
  - `test_a_moved_path_holding_other_bytes_is_uploaded_new` (ruling 2).
  - `test_an_unchanged_copy_is_reused_and_leaves` (2b copy record with the file's sha → reused; in `leaving()`).
  - `test_a_changed_copy_is_asked_and_the_answers_apply` (`changed` lists it; `"cloud"` → reused, not in
    `leaving()`; `"upload"` → new from the file).
  - `test_a_reused_document_deleted_since_is_made_again` (404 → from the file when present, else from the copy:
    `how == "from_copy"`, `WHY_GONE`).
  - `test_a_document_of_another_organisation_or_kind_is_not_reused`.
  - `test_an_embedded_copy_made_earlier_is_reused` (`copy:` key in a done asm-move map).
  - `test_a_reused_subassembly_leaves_its_own_parts_alone` (ruling 11).
  - `test_reuse_is_looked_up_without_the_command_lock` (the fake asserts `not S.lock_held()`).
  - `test_offline_nothing_is_planned` (`server.down = True` → `DocumentError`).
  - Hostile: `test_hostile_answers` (`answers` with an unknown path, `"maybe"` → unknown ignored, a bad value
    → `DocumentError("changed_files: each value is 'cloud' or 'upload'")`).
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_files_asm_plan.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: reuse what earlier moves and copies put in the Cloud`.

### Task 5: Sending a plan bottom-up, with a record per document

**Files:**
- Create: `openswx/files/asmmove.py`
- Modify: `openswx/collab/issues.py` (`_move_issue` for `asm-move` records)
- Test: `tests/test_files_asm_move.py`

**Interfaces:**
- Consumes: Tasks 1–4; `create_document(..., kind=)`, `share_part`, `part_content`, `transfer._file_content`,
  `transfer._cloud_folder`, `transfer._exists`, `transfer._find_made`, `asmform.cloud_form`, `blobs.externalize`,
  `doc.plain`.
- Produces (`openswx/files/asmmove.py`):
  - `class Stopped(DocumentError)`: the move stopped before every document was acknowledged.
  - `send(plan: Plan, target_key: str, *, keep_local: bool, result: TransferResult, on_progress: Progress |
    None = None) -> dict`: returns the `asm-move` record with `state "created"`, or raises `Stopped` after
    writing the record's `error` and `failed_at` and adding the items. Steps:
    1. Target checks as `move_in` (`create` in `can`, the project's folders asked of the server). The move's
       record: `transfer.open_move(server, plan.tops)` (a retry) or a new one with `plan` filled; written
       before anything is sent. Every `"file"` and `"outside"` source path goes into `transfer._BUSY` for the
       move (one already there → `Stopped("{name} is being moved already")`).
    2. Folders, parents first: `transfer._cloud_folder(cloud, server, <local folder or root folder>, parent_key,
       pid)` for each `plan.folders` path.
    3. Each source in `plan.order()`: reused → its `map` entry (`via "reused"`, `seq` its `Reuse.seq`). Else its
       `asm-doc` record from `transfer.move_docs` or a new one: with a `doc_id` that `_exists` → adopted
       (`seq` 0) unless its `sha` differs from the source's (`Stopped("{name} changed after it was put in the
       Cloud as {doc_name!r}, so the move stopped and nothing went to the trash: delete that cloud {kind} to move
       this file again, or open both to compare")`); without one → `_find_made`; else created: a part open here
       (by path) → `share_part(doc, project, name=doc_name, folder_id=..., before_create=..., on_created=...)` on
       a move (it becomes the cloud part), `part_content(doc)` under the lock on a copy; a closed part file →
       `_file_content(path)`; a copy → validated (`PartDocument._validate`, migrated) and externalized; an
       assembly → `cloud_form(data, ref_of)` with `ref_of(i, c) = {"document": map[uses[i]].doc_id, "seq":
       map[uses[i]].seq}`, externalized, `create_document(..., kind="assembly")`. `before_create` writes
       `content_sha`; `on_created` writes `doc_id`, `state "created"` and the move's `map` entry in one
       `_put_many`.
    4. A progress report per document; a cancel between documents → `Stopped(transfer.CANCELLED)`.
    5. All acknowledged → `state "created"`, written.
  - Items on `Stopped`: every created or adopted document `"failed"` with `doc_id` and reason `in the Cloud;
    the move stopped before the end, so its local file stays: move it again to finish`; the one that failed
    `"failed"` with the error; the rest `"failed"` with `not sent: the move stopped at {name}`.
- Produces (`openswx/collab/issues.py`): an `asm-move` failed move's issue has `part` = the top's name, `why` =
  the record's error, and `created: [names]`, `not_created: [names]` (from `plan` and `map`), `source` = the
  first top's path.

- [ ] **Step 1: Failing tests** (`tests/test_files_asm_move.py`; `send` called directly on a `plan_for` plan;
  an assembly `Robot` with a subassembly `Wrist` (one part `Arm`), a part `Base`, an imported part):
  - `test_documents_are_made_bottom_up_with_refs_to_what_was_made` (creation order: parts, `Wrist`, `Robot`;
    `Wrist`'s component ref `{Arm's id, seq 0}`; `Robot`'s refs to `Wrist`, `Base`, the imported part at 0;
    bodies `kind` right; folders made first).
  - `test_a_reused_part_is_pinned_at_its_latest_state_and_the_mates_are_kept` (Review Focus 3: `Robot`'s
    `mates` equal the file's, by name, field for field).
  - `test_the_server_refusing_midway_stops_the_move` (`server.refuse["Wrist"] = (422, "component c1: that
    assembly uses this one")`: `Stopped` with that message; `Robot` not created; issue `created: ["Arm",
    "Base", ...]`, `not_created: ["Wrist", "Robot"]`; nothing trashed).
  - `test_offline_midway_stops_the_move` (`down_after = 2`).
  - `test_a_retry_adopts_what_was_made_and_makes_nothing_twice` (after each of the two above, fix the cause
    and send again: each document created once in all; the issue gone once done).
  - `test_an_answer_lost_for_the_top_is_adopted_on_retry` (`lose_answer` on `Robot`'s creation → retry finds it
    by content hash, though ids were made afresh).
  - `test_a_crash_after_a_creation_is_adopted_on_retry` (`Killed` raised in `on_created` after the record write
    → `transfer._reset()`, retry → no second document).
  - `test_a_file_changed_after_its_document_was_made_stops_the_retry` (the message above, nothing trashed).
  - `test_a_cancel_between_documents_stops_and_a_retry_finishes` (Review Focus 2).
  - `test_an_open_part_becomes_the_cloud_part_on_a_move_and_stays_local_on_a_copy`.
  - `test_a_file_being_moved_elsewhere_is_refused` (`_BUSY`).
  - `test_nothing_is_sent_under_the_command_lock` (every fake request asserts `not S.lock_held()`).
  - `test_records_are_written_before_each_send` (a `create` event is always preceded by the `asm-doc` record
    holding its `content_sha`).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_files_asm_move.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it and `tests/test_collab_issues.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: send an assembly move bottom-up, recorded and resumable`.

### Task 6: The end of a move: reopen, re-check, trash

**Files:**
- Modify: `openswx/files/asmmove.py`, `openswx/files/transfer.py` (`_open_doc`)
- Test: `tests/test_files_asm_move.py`

**Interfaces:**
- Produces:
  - `transfer._open_doc(path: Path)`: the open document of any kind whose file is `path` (lock held), or `None`.
  - `asmmove.finish(plan: Plan, rec: dict, *, keep_local: bool, reopen: str, accepted: list[Path], since: float |
    None, result: TransferResult) -> None`. `reopen`: `"moved"` (every open assembly of the plan whose file
    leaves), `"top"` (the first top, `collab_enable`) or `"none"`. Steps:
    1. Reopen, outside the lock: `open_cloud_document(doc_id)` for each; then under the lock the local tab is
       closed if it is not dirty (the cloud tab takes its place in `APP.documents` order and is active if it
       was); a dirty one stays open and its file is kept (`it was changed while it was being moved, so it stays
       open here and its file was kept; the cloud assembly {name!r} holds it as it was when the move began`); an
       open that fails keeps the local tab and its file (`it is in the Cloud, but it could not be opened from
       there ({why}), so it stays open here and its file was kept`).
    2. Unless `keep_local`, with `APP.lock` held once for all: each `plan.leaving()` source is kept when its
       SHA-256 differs from `sha` or `_open_doc(path)` is not `None` (2b's words: `it changed while it was being
       moved (opened or saved meanwhile), so the local file was kept; the cloud {kind} {name!r} holds it as it
       was when the move began`), or when `transfer.used_since(path, since, accepted + plan.assembly_paths())`
       names an assembly (2b's words); otherwise `trash(link)` (`FileNotFoundError` is fine; another `OSError`
       keeps it: `it is in the Cloud, but the local file could not be put in the trash: {exc}`). A reused source
       answered `"cloud"` is kept with `it changed since it was copied to the Cloud, and you chose the cloud
       part, so the local file was kept`. Trashed paths leave Recent.
    3. Nothing kept → `state "done"`, the `asm-doc` records folded into `map` and removed (one `_put_many`).
       Something kept → `state` stays `"created"`, `error` = the first reason (a failed move; a retry adopts
       every document and trashes what still may go).
    4. Items: `"ok"` per document whose file went (or that had none to go, or kept on a copy), with `doc_id`;
       `"failed"` with the reason for a kept file.
  - `asmmove.move(tops: list[Top], target_key: str, *, keep_local: bool, answers: dict[str, str], within:
    Path | None, anchor: Path | None, accepted: list[Path], since: float | None, reopen: str, on_progress,
    result: TransferResult) -> Plan | None`: `plan_for` (lock let go), `send`, `finish`; `Stopped` ends it
    (items added, nothing trashed). Unanswered changed files → `DocumentError("say for each changed file
    whether to use the cloud part or upload it (changed_files): {paths}")`.

- [ ] **Step 1: Failing tests:**
  - `test_files_go_to_the_trash_only_after_the_top_is_acknowledged` (events: every `create`, then every
    `trash`; the outside-root file stays; sources made from copies trash nothing; a gone file is not an
    error).
  - `test_a_part_changed_during_the_move_is_kept_and_the_rest_go` (the part file rewritten from the fake's
    `Robot` creation hook: that file kept with the reason, the others trashed, a failed move; a retry with the
    file restored trashes it and the move is done, nothing created twice).
  - `test_a_file_opened_during_the_move_is_kept`; `test_an_assembly_that_started_using_a_part_keeps_it` (saved
    during the upload, not accepted); `test_the_moving_assemblies_saved_first_do_not_keep_their_parts`.
  - `test_an_open_moved_assembly_reopens_as_the_cloud_assembly` (`net`: after the move the active document is
    an `AsmClient` document of `Robot`'s id; the local tab gone; its file in the trash).
  - `test_an_open_assembly_edited_during_the_move_stays_and_keeps_its_file`.
  - `test_a_reopen_that_fails_keeps_the_tab_and_the_file`.
  - `test_one_file_named_two_ways_is_trashed_once` (Review Focus 1).
  - `test_a_copy_trashes_nothing_and_reopens_nothing`.
  - `test_the_trash_check_runs_under_one_lock_hold` (a counter on `APP.lock` acquisitions inside `finish`'s
    trash step is 1; `trash` asserts `S.lock_held()`).
  - `test_records_are_folded_when_done` (no `asm-doc` left; `earlier()` finds every source through `map`).
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_files_asm_move.py tests/test_files_transfer.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: an assembly move ends with one checked trash and the cloud assembly open`.

### Task 7: Commands: `files_move`, `files_copy`, folder moves, `collab_enable`

**Files:**
- Modify: `openswx/commands/files.py` (`files_move`, `files_copy`, `_across`), `openswx/files/transfer.py`
  (`move_in` routes assemblies; `assemblies_in`), `openswx/collab/commands_collab.py` (`collab_enable` on an
  assembly), `openswx/server/mcp_server.py` (toolset text), `docs/commands.md` (generated)
- Test: `tests/test_files_asm_commands.py`, `tests/test_files_transfer.py` (the 2b expectations that
  assemblies are skipped change), `tests/test_collab_asm_commands.py` (`test_enable_on_an_assembly_says_where
  _to_go` is replaced)

**Interfaces:**
- Produces:
  - `files_move(root: str, key: str, to_root: str, to_key: str | None = None, confirm_assemblies:
    Literal["copy", "move"] | None = None, changed_files: dict[str, Literal["cloud", "upload"]] | None = None)
    -> dict` and `files_copy(root, key, to_root, to_key=None, changed_files=None) -> dict`.
  - Local → Cloud with an `.oswasm` among the entries (`transfer.assemblies_in(entries) -> list[Path]`):
    1. With the lock let go: `asmplan.plan_for` over the tops (a single `.oswasm`: `anchor_of`; a folder: the
       folder's parent), then `transfer.assembly_check([s.path for s in plan.leaving()])` without the plan's own
       assemblies; under the lock, the unsaved open documents of the plan (`dirty` parts and assemblies whose
       file is a source, and open assemblies of the plan linking an unsaved document).
    2. `files_move` without `confirm_assemblies` answers `{"needs": "confirm_assemblies", "moved": False,
       **asmplan.listing(plan), "unsaved": [names], "assemblies": [other users], "parts": [leaving paths],
       "complete": bool}` (plus 2b's `message` when incomplete). Every assembly move asks once (spec step 3).
    3. Changed files not answered by `changed_files` → `{"needs": "changed_files", "moved": False, "changed":
       [...]}` (`files_copy` and a confirmed `files_move` alike).
    4. Confirmed: the unsaved documents are saved (`AssemblyDocument.save()` for assemblies, `save()` for
       parts) under the lock, then `transfer.move_in(...)` with `keep_local = confirm == "copy"` (`files_copy`:
       `True`, no confirmation, nothing saved) does the rest.
    - `changed_files` validated: a dict of at most 4,096 entries, string keys of at most 4,096 characters
      without `\0`, values `"cloud"`/`"upload"` (else `DocumentError("changed_files: each value is 'cloud' or
      'upload'")`).
  - `transfer.move_in(entries, cloud_folder_key, *, on_progress=None, keep_local=False, within=None,
    accepted=(), since=None, changed_files=None) -> TransferResult`: folders made first as in 2b; the folder's
    and entries' `.oswasm` files go to one `asmmove.move` (tops: those no other `.oswasm` of the move uses;
    anchor as above; `reopen "moved"` unless `keep_local`); `.oswprt` files no assembly of the plan uses move
    one by one as in 2b (`_move_part`); the plan's own parts are not moved twice; `.sldasm` is skipped with
    `SOLIDWORKS assemblies go into the Cloud once imported: open it, save it as an openswx assembly, then move
    that`. Emptied folders go to the trash as in 2b, after the assembly move finished.
  - `collab_enable(project: str, name: str | None = None, changed_files: dict[str, Literal["cloud",
    "upload"]] | None = None) -> dict` on an active assembly: `asmmove.move([Top(path, link, data=doc.to_dict(),
    live=doc.live_docs, name=name)], <project key>, keep_local=True, reopen="top", within=agent_workspace(),
    ...)`; components linked to open documents are sent as those documents are on screen (an unsaved one is a
    copy with `WHY_UNSAVED`); unanswered changed files → `{"needs": "changed_files", "shared": False,
    "changed": [...]}`. Returns `{"document_id", "name", "project", "items", **status}`. Its docstring and the
    `files_move`/`files_copy` docstrings say all of this for an agent. A part keeps 2b's path.

- [ ] **Step 1: Failing tests** (`tests/test_files_asm_commands.py`, through `S.call`):
  - `test_moving_an_assembly_asks_first_with_what_will_go` (the answer lists `Robot`, `Wrist`, `Arm`, `Base`,
    the imported part with `how`, `detail`, `folder`, `leaves`; nothing created).
  - `test_other_assemblies_using_its_parts_are_named` (a local `Other.oswasm` using `Base`; the plan's own
    assemblies not named); `"copy"` keeps every file, the moved assembly included; `"move"` trashes them.
  - `test_unsaved_changes_are_listed_and_saved_on_confirm` (an open dirty `Arm`: named in `unsaved`; after
    confirming, the cloud `Arm` has the edit and the file in the trash holds it too).
  - `test_changed_copies_must_be_answered` (`needs: "changed_files"`; answered → moves).
  - `test_moving_a_folder_moves_its_assemblies_with_each_part_once` (two assemblies sharing `Base` and a loose
    part: one `Base` document; the loose part moved as in 2b; folders kept).
  - `test_files_copy_of_an_assembly_keeps_every_file`.
  - `test_collab_enable_on_an_assembly_copies_and_opens_it_as_the_cloud_assembly` (nothing trashed; the local
    tab replaced by the cloud assembly; an unsaved linked part sent as on screen).
  - `test_an_agent_s_assembly_move_stays_in_the_workspace` (`OPENSWX_WORKSPACE`: a component file outside →
    made from the copy, never read or trashed; a link inside a moved folder leading out → skipped; the user's
    own move of the same is not limited).
  - Hostile: `changed_files` = a list, 5,000 entries, a key with `\0`, a value `"both"` → `DocumentError`,
    nothing created; `confirm_assemblies="yes"` → 2b's refusal.
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3:** Implement; update the 2b tests that expected `assemblies stay on this computer for now`;
  `python tools/gen_command_docs.py`.
- [ ] **Step 4:** Run the new file, `tests/test_files_transfer.py`, `tests/test_files_commands.py`,
  `tests/test_collab_asm_commands.py`, `tests/test_docs.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: move and copy local assemblies into the Cloud; collab_enable takes them`.

### Task 8: Copying a cloud assembly out

**Files:**
- Create: `openswx/files/asmcopy.py`
- Modify: `openswx/files/transfer.py` (`copy_out` routes assemblies; `_write_part(folder, name, data, suffix=
  PART)` writes `.oswasm` too, with `assembly.FORMAT` and version 1 as the header when missing)
- Test: `tests/test_files_asm_copy.py`

**Interfaces:**
- Consumes: `StateCache`, `resolve`, `http_fetch`, `Gone`, `Offline`, `asmform.refs_of`, `fill`,
  `placeholder_part`, `WHY`, `AsmClient`, `transfer._new_folder`, `_write_part`, `_with_blobs`,
  `_stored_content`'s pattern.
- Produces (`openswx/files/asmcopy.py`):
  - `copy_assembly(cloud, entry: Entry, into: Path, result: TransferResult) -> None`:
    1. The top's cloud-form content: the open `AsmClient`'s `doc.to_dict(cloud=True)` (under the lock) when it
       is open here, else `GET /api/documents/{id}/content`, else (offline) its store's `live()`.
    2. With the lock let go and not held, `resolve(refs_of(top), cache, http_fetch(server))` (offline: a fetch
       raising `Offline`); when the lock cannot be let go, the cache alone. Then every state is read with
       `cache.get(doc, seq)` (blobs back in); `None` → unavailable with `resolved.missing` or `"not_here"`.
    3. One file per `(document, seq)`: the name is the document's (`cloud._doc(id)["name"]` online, else the
       saved listing, else the first component's name without its `-<n>`), `.oswprt` or `.oswasm` by the state's
       `format`; a second state of one document, or another document of the same name, gets ` (2)`; everything
       in `_new_folder(into, <top's name>)`; names through `copies._safe`.
    4. Parts written first (`_write_part`), then assemblies deepest first: `asmform.fill` gives the embedded
       copies; every component, nested ones in embedded subassembly copies included, gets `file` = its state's
       file name and loses `ref`, `~placeholder`, `~deleted`; an unavailable one gets `part =
       placeholder_part()` and no `file`.
    5. Items: `"ok"` per file written (`path`, `doc_id`); `"skipped"` per unavailable state with reason `not
       available: {WHY[why]}`. The cloud assembly is not changed.
  - `copy_out` gives an `assembly` entry (alone or in a copied folder) to `copy_assembly`; parts as in 2b.

- [ ] **Step 1: Failing tests** (`tests/test_files_asm_copy.py`; the fake server with content, `content?seq=`
  and blob routes; a cloud `Robot` with `Wrist` (one `Arm`), three instances of `Base`, two pins of `Arm` at
  seqs 1 and 2):
  - `test_copy_out_writes_one_file_per_document_state` (`Robot.oswasm`, `Wrist.oswasm`, `Base.oswprt`,
    `Arm.oswprt`, `Arm (2).oswprt` in `Robot/`; instances share `Base.oswprt`).
  - `test_the_copy_opens_as_a_working_local_assembly` (`open_part` on it: `missing` empty; the volume equals the
    sum of the parts' volumes computed from the states independently; components carry `file` and `part`, no
    `ref`).
  - `test_imported_bodies_are_restored_from_blobs`.
  - `test_offline_the_copy_comes_from_the_cache` (`server.down`; states cached → written; one not cached →
    skipped `not available: Not on this computer`, a placeholder component without `file`).
  - `test_a_state_that_404s_is_listed_and_left_missing`.
  - `test_copying_an_open_assembly_uses_what_is_on_screen`.
  - `test_a_cloud_folder_with_an_assembly_copies_it_too`.
  - `test_nothing_is_fetched_under_the_command_lock`; `test_inside_a_batch_only_the_cache_is_used`.
  - `test_name_clashes_and_unsafe_names` (Review Focus 5).
  - Hostile: `test_hostile_cloud_content` (a component `ref` with `document "../x"`, seq `-1`, a name of 5,000
    characters, a state whose `format` is neither part nor assembly → placeholders and safe names, no file
    outside the new folder, no exception).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_files_asm_copy.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it and `tests/test_files_transfer.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `files: copy a cloud assembly out, one file per document`.

### Task 9: The page: the move confirmation, changed files, the failed move, copy out

**Files:**
- Modify: `openswx/web/js/files.js` (`fbTransfer`, new `fbAskMove`, `fbAskChanged`, the Sync issues row of a
  failed assembly move, toasts), `openswx/web/css/files.css` (or the drive's stylesheet)
- Test: `tests/ui/test_ui_files.py`

**Interfaces:**
- Consumes: Task 7's answers (`needs`, `moving`, `changed`, `unsaved`, `assemblies`, `complete`), the issue's
  `created`/`not_created`.
- UI copy (exact):
  - Dialog **Move to the Cloud**: `These go to {target name}:`; one row per `moving` item: name, kind, the
    `detail` (or `new`), `in {folder}` when not `""`; `Unsaved changes to {names} are saved first.` when
    `unsaved`; `The files go to the recycle bin once the server has the whole assembly.`; when `assemblies`:
    2b's list and words, buttons **Copy to Cloud instead**, **Move anyway**, **Cancel**; otherwise **Move**,
    **Cancel**.
  - Dialog **Changed since copied**: per file `{file name} changed since it was copied to the Cloud as {name}.`
    with **Use the cloud part** / **Upload this file as a new part** (assembly: **Use the cloud assembly** /
    **Upload this file as a new assembly**), then **Continue**, **Cancel**; the answers go back as
    `changed_files`.
  - Sync issues, a failed assembly move: `In the Cloud: {names}` and `Not sent: {names}` under 2b's row.
  - Toast when nothing went: `Nothing to move: only parts and assemblies go into the Cloud`.

- [ ] **Step 1: UI tests** (stubbed command API as the other drive tests): dragging a local `.oswasm` onto a
  cloud folder shows **Move to the Cloud** with the rows, the folder, `Unsaved changes to Arm are saved first.`
  and **Move** / **Cancel**; with other users, **Copy to Cloud instead** / **Move anyway**; **Move** calls
  `files_move` again with `confirm_assemblies: "move"`; a `needs: "changed_files"` answer shows **Changed since
  copied** and sends the picked answers; Cancel sends nothing; a failed assembly move in Sync issues shows both
  lines; copying a cloud assembly out toasts `Copied to this computer: Robot` and lists skipped states.
- [ ] **Step 2:** Run `python -m pytest -q tests/ui/test_ui_files.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it with `tests/test_web_mixins.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `web: confirm an assembly move, ask about changed copies, show a failed move`.

### Task 10: Live tests, docs, and the final checks

**Files:**
- Modify: `tests/test_collab_assembly_live.py` (Plan B's; the Rust server, Ada and Bob), `CHANGELOG.md`, the
  user docs that describe moving between Local and the Cloud (`git grep -l "Copy to Cloud instead" docs`),
  `openswx/server/mcp_server.py` (the `collab` and files toolset text), `docs/commands.md` (generated)

- [ ] **Step 1: Live tests** (in order, one server): Ada saves `Bolt.oswprt` and moves it in (2b); builds a
  local `Robot.oswasm` using `Bolt` (now only its copy and the move record), `Arm.oswprt` in `parts/`, a
  STEP-imported part, and a subassembly `Wrist.oswasm` using `Arm`, and keeps `Robot` open; `files_move`
  answers the listing (`Bolt` reused at its latest seq, the import `from_copy`); confirmed: four documents made
  (`Robot`, `Wrist`, `Arm`, the import), `Bolt` pinned at its head, the local files in the trash, `parts/` a
  cloud folder, Ada's active document the cloud `Robot`; Bob opens `Robot`: the volume equals the local
  assembly's before the move; a second move attempt of a restored `Arm.oswprt` copy is answered with
  `changed_files`; Bob copies `Robot` out online and, with the server unreachable (`auth.server` pointed at a
  closed port), again from the cache: both open with the same volume and no missing component.
- [ ] **Step 2:** Run `python -m pytest -q -rs tests/test_collab_assembly_live.py` with
  `OPENSWX_COLLAB_SERVER_BIN` set. Expected: PASS, nothing skipped.
- [ ] **Step 3:** `CHANGELOG.md` (moving local assemblies into the Cloud with their parts, reuse of earlier
  moves and copies, `collab_enable` on assemblies, copying cloud assemblies out, folders moving their
  assemblies); the user docs; the toolset text; `python tools/gen_command_docs.py`.
- [ ] **Step 4:** `ruff check .`. Expected: clean.
- [ ] **Step 5:** `python -m pytest -q`. Expected: PASS (Task 1's baseline plus the new tests).
- [ ] **Step 6:** `python -m pytest -q tests/ui`. Expected: PASS.
- [ ] **Step 7:** With `OPENSWX_COLLAB_SERVER_BIN` set to the server built from `<PLAN_A_MERGE_SHA>`, the
  `collab` job's list (`tests/test_collab_live.py tests/test_collab_cloud_home.py tests/test_collab_e2e.py
  tests/test_collab_upgrade.py tests/test_collab_assembly_live.py tests/ui/test_ui_collab.py
  tests/ui/test_ui_files.py tests/ui/test_ui_cloud_assembly.py`) with `-rs`. Expected: PASS, nothing skipped.
- [ ] **Step 8:** Commit: `files: assemblies move into the Cloud and copy out, end to end`. **The branch is
  ready to publish**: no push, PR, merge or release without the owner's go-ahead.

## Release checklist (for the owner; not a task of this plan)

From the spec's "Release". Everything below waits for the owner's go-ahead; openswx's release waits for all of
2c (Plans A, B1, B2 and C merged).

1. **openswx-collab 0.2.0**, with Plan A's server work in it: tag and publish the server (release binaries and
   the container image) and the `openswx-collab-core` 0.2.0 wheel on PyPI.
2. **openswx, pointed at the published wheel**: drop `.github/actions/collab-core` (CI builds the wheel from a
   pinned openswx-collab commit today) and pin `openswx-collab-core>=0.2` in the `collab` extra; CI green
   against the PyPI wheel and the released server.
3. **openswx release** with cloud parts and assemblies (PyPI, then the PyInstaller builds), which clears the
   2a release gate and ends project 2.
4. **Afterwards** (the owner's "clean it up afterwards"): once openswx no longer installs
   `openswx-collab-protocol`, remove the Python server, its tests, its CI and the `v0.1.*` release path from
   openswx-collab.
