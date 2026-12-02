# Client 2c, plan B: cloud assemblies in openswx

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cloud assemblies in openswx: create and open them, edit them live and offline, components pinned to
part or subassembly states with placeholders for what cannot be had, an update check with markers, a banner
and a review, Insert Component from the Cloud, edit in context on the cloud part with a re-pin that survives
a restart, and assemblies in the drive.

**Architecture:** A cloud assembly is `AssemblyDocument` in a cloud form (ids on components, mates and
features; `ref` instead of `part`/`file`/`link`). Opening resolves the pinned tree off `APP.lock` into a
per-server **state cache**, then fills each component's `part` from it and loads the assembly **without
solving**. The 2a client is split into a part half (`DocClient`, unchanged behaviour) and an assembly half
(`AsmClient`, `openswx/collab/asmdoc.py`) behind a few overridable hooks; the assembly applier shows the
engine's `live()` with positions as given. The network fetches re-pinned states before a frame reaches the
applier, as it fetches blobs. A checker thread calls `/references` per open assembly.

**Tech Stack:** Python 3.11+, `openswx-collab-core` with plan A's additions, `httpx`, `websockets`, pytest,
Playwright (UI tests), the Rust server from plan A for live tests.

**Spec:** `docs/superpowers/specs/2026-12-02-client-2c-design.md` (openswx-collab), sections "openswx: the
cloud assembly", "Updates", "Edit in context", "Offline and sync state", "The drive" (all but moving in),
"Agent commands" (all but `files_move`/`files_copy`), "Performance bounds", the openswx items of "Review focus"
and "Tests". Plan A: `docs/superpowers/plans/2026-12-02-client-2c-server.md`. Protocol: `docs/protocol.md`.
Plan C (moving local assemblies in, `collab_enable` on an assembly, copying out, folder moves with assemblies)
is **not** in this plan.

**Where:** the openswx repository, a worktree from `origin/main` on a new branch `collab/cloud-assemblies`
(`C:/Users/sjsev/Documents/GitHub/openswx/.claude/worktrees/cloud-assemblies`). Never the owner's main
checkout `C:/Users/sjsev/Documents/GitHub/openswx`. Two PRs from that branch: **B1** (Tasks 1–11: open,
edit, update) and **B2** (Tasks 12–15: edit in context, the drive, end to end). B2's branch is
`collab/cloud-assemblies-2`, cut from B1's merge on `origin/main`.

## Global Constraints

- **Plan A first.** Plan A is merged in openswx-collab before Task 1; `<PLAN_A_MERGE_SHA>` is its merge
  commit (the executor fills it in from `git -C openswx-collab log origin/main`). The CI pin
  (`.github/actions/collab-core`, input `ref` default) moves to it in Task 1.
- Interfaces consumed from plan A, exactly: wire `change.rejected.list` (only with `name_taken`:
  `features` / `components` / `mates`); the wheel's `name_taken` event dict key `"list"`;
  `openswx_collab_core.PROTECTED: tuple[tuple[str, ...], ...]` (per-user keys as one-segment paths, then
  `("explode", "active")`); `diff()` and `Engine.local_change()` leave per-user paths alone. Per-user keys:
  `rollback, active_config, display_state, journal, name, large_assembly_mode, mate_counter,
  active_alternate_position` and `explode.active`. REST: a component `ref.document` may name an assembly of the
  same organisation; `/references` rows `{"component", "document": {"id", "name", "project_id", "kind",
  "accessible": true, "deleted"}, "pinned": {"seq", "versions"}, "head_seq", "latest_version": {"id", "name",
  "seq"} | null, "update_available", "newer_edits", "changes_since_pinned"}` (inaccessible: `{"id",
  "accessible": false}`, no `kind`); `/used-in` on assemblies; the delete 409 body `{"message", "assemblies":
  [{"id", "name"}], "in_projects_you_cannot_open"}` with message `assemblies use this part or subassembly;
  remove it from them first`; `invalid` messages `component {c}: there is no part or assembly you can use at
  that state`, `component {c}: that assembly uses this one`, `component {c}: that assembly is nested too deeply
  to use here`, `component {c}: that assembly is too large to check`.
- Limits (exact): at most **8** state fetches at a time per server; each `(document, seq)` fetched once per
  process; the client walk stops at **16** levels and **4,096** assembly states; `/references` on open, after a
  reconnect, on `reference.update`, and every **5 minutes** while open; state cache cap **1 GB** (the
  Preferences value `state_cache_mb`, default `1024`).
- **No network call under `APP.lock`**: tree resolving, `/references`, review fetches, remote re-pins and
  insert fetches run with the lock let go. Every fetching function raises `RuntimeError("network call under
  the command lock")` when this thread holds `APP.lock` (`session.lock_held()`, Task 4). Inside a command that
  cannot let go of the lock (`session.unlocked()` keeps it when nested or in a preview), states come from the
  cache only.
- UI copy (exact): banner `N parts have newer changes` (`1 part has newer changes`) with **Review** and
  **Update all**, `(as of <time>)` appended when the result is from an earlier check while offline; Review
  panel title `Newer changes`, rows `pinned <Rev A (seq 41) | seq 12> → <latest | Rev B> (seq N)`, `N changes · by
  <initials> · <age>` with **History**, `⚠ N mate(s) would fail: <names>`, `✓ all mates still resolve`,
  `latest uses this assembly: cannot update`, buttons **Cancel** and **Update N components**; placeholders
  `Not available` with `This part is not available to you` (404, any reason) or `Not on this computer`
  (offline, not cached); `Deleted` marker; edit in context `Your edits will be used once sent`; view-only
  `Contains a part made with a newer openswx: update to edit`; sync state `Partly on this computer`.
- Hostile tests beside friendly ones for everything a peer or the server sends: refs, positions, references
  rows, fetched contents, `name_taken` events.
- A refused change rolls back as in 2a and is a Sync issue; no new issue kinds.
- AGENTS.md (openswx) holds: every action a `@command` with an agent-ready docstring;
  `python tools/gen_command_docs.py` after command changes; every command named in a test; UI is plain ES
  modules, mixin method names unique; ruff clean; Windows, macOS, Linux.
- Commit messages carry no Claude attribution (owner's global rule). No push, PR, merge or release without
  the owner's go-ahead. The 2a release gate stands (no openswx release until the wheel and server 0.2.0 are
  published).

**Plan rulings (against the spec):**
- *Applying remote changes to an assembly.* The spec says paths "patch the assembly in place". The
  assembly applier instead shows the engine's `live()` (`AsmClient._show`): the component list is rebuilt
  from it, reusing each existing `Component`'s rebuilt part when its `(document, seq)` is unchanged, with no
  solve. Same result (positions as given, no rebuild of unchanged parts), one code path for welcome, remote
  change, rollback and undo, and nothing that can half-apply. Apply again, which needs ops on a document that
  is not `live()`, uses a small dict patcher (`asmform.apply_ops`).
- *A remote re-pin that cannot be fetched.* A 404 is final: the frame goes on and the component is a
  placeholder. A network failure is retried with back-off while the socket is open (as blobs are), so a
  momentary failure never becomes a placeholder; when the socket closes the frame goes with it and comes again
  in the catch-up.
- *The re-pin target after edit in context* is the seq the server gave the user's **last** part change
  made in context (at the moment it is accepted, the part's confirmed head, as the spec says); recorded by
  change id, so a re-pin made later or after a restart picks the same state.
- *`collab_enable` on an assembly* is Plan C (its semantics are the move's, "with Copy to Cloud semantics").
  Plan B removes the open and new-document refusals; `collab_enable`/`share_part` on an assembly keeps a
  refusal reworded to `an assembly goes to the Cloud with its parts: use files_move or files_copy` (Plan C
  replaces it).
- *View-only words for an assembly* read "assembly" where 2b's say "part" (`You can view this assembly. Ask a
  project owner for edit access.`, `Made with a newer openswx: update to edit.` unchanged).
- *Backups* (`collab/backup.py`) skip assemblies: their content is a list of pins (each part has its own
  backups; Plan C's copy out makes a working local assembly).
- *Nested-updates hint* in the review costs one `/references` call per subassembly with an update, made only
  when Review opens.

## Review Focus

1. **A remote change while this user has their own view set** (a configuration, a display state, exploded,
   large assembly mode): the view stays, and the next command's change carries no per-user path and no
   position this client did not move. Test in Task 5.
2. **Many instances of few parts** (300 components of 60 states): each distinct state is loaded and rebuilt
   once, not once per instance, on open and after a remote change. Test in Tasks 2 and 5.
3. **A newer-format part inside a subassembly** (nested two levels): the cloud assembly opens view-only with
   the newer-parts banner and refuses edits, for an agent too. Test in Task 6.
4. **Undo of an update while offline**: the earlier states come from the cache with no network, and the
   geometry is the earlier part's. Test in Task 9.
5. **The state cache emptied under an open assembly** (folder deleted, or trimmed): no exception; reopening
   offline shows `Not on this computer` placeholders and the sync state `Partly on this computer`; online the
   states come back. Test in Tasks 4 and 6.

---

# Part B1: open, edit, update (first PR)

### Task 1: Worktree, CI pin, per-user paths from the wheel

**Files:**
- Modify: `.github/actions/collab-core/action.yml` (`ref` default → `<PLAN_A_MERGE_SHA>`)
- Create: `openswx/collab/protected.py`
- Modify: `openswx/collab/doc.py` (`PROTECTED` and its three uses), `tests/collab_server.py` (`PROTECTED`
  from the wheel)
- Test: `tests/test_collab_protected.py`

**Interfaces:**
- Produces (`openswx/collab/protected.py`):
  - `PATHS: tuple[tuple[str, ...], ...]` = `openswx_collab_core.PROTECTED`.
  - `strip(d: dict) -> dict`: a shallow copy of `d` without any of `PATHS` (a nested path removed from a copy
    of its parent map; everything else shared).
  - `same(a: dict, b: dict) -> bool`: `strip(a) == strip(b)`.
  - `carry(target: dict, current: dict) -> dict`: `target` with every `PATHS` value present in `current`
    copied in (this user's own view kept across a whole reload).

- [ ] **Step 1:** In openswx-collab, make a worktree at plan A's merge: `git -C
  C:/Users/sjsev/Documents/GitHub/openswx-collab worktree add ../openswx-collab-2c <PLAN_A_MERGE_SHA>`; build
  the server there: `cargo build -p oswx-serverd`. In openswx: `git fetch origin && git worktree add
  .claude/worktrees/cloud-assemblies -b collab/cloud-assemblies origin/main`; in the worktree `python -m venv
  .venv`, activate it, `pip install -e .[dev,collab] playwright maturin`, `maturin develop -m
  C:/Users/sjsev/Documents/GitHub/openswx-collab-2c/crates/core-py/Cargo.toml`, `python -m playwright
  install chromium`. Set `OPENSWX_COLLAB_SERVER_BIN` to the built `target/debug/openswx-collab-server(.exe)`.
  Run `python -m pytest -q` once and note the baseline.
- [ ] **Step 2: Failing tests** (`tests/test_collab_protected.py`):
  - `test_paths_come_from_the_wheel`: `("mate_counter",)`, `("large_assembly_mode",)`,
    `("active_alternate_position",)`, `("explode", "active")`, `("rollback",)` are in `PATHS`.
  - `test_strip_removes_nested_paths_only`: `strip({"explode": {"steps": [1], "active": True}, "mate_counter":
    3, "x": 1}) == {"explode": {"steps": [1]}, "x": 1}`, and the input is unchanged.
  - `test_same_ignores_per_user_paths`; `test_carry_keeps_this_users_view`: `carry({"explode": {"steps": []}},
    {"explode": {"steps": [9], "active": True}, "active_config": "Big"}) == {"explode": {"steps": [],
    "active": True}, "active_config": "Big"}`.
- [ ] **Step 3:** Run `python -m pytest -q tests/test_collab_protected.py`. Expected: FAIL (no module).
- [ ] **Step 4:** Implement; `doc.py` drops its `PROTECTED` tuple: `_fill` uses `protected.strip` then
  `carry` (keeping the rollback clamp and the active-config check), the two whole-document comparisons use
  `protected.same`. Move the pin.
- [ ] **Step 5:** Run the new file and `tests/test_collab_doc.py tests/test_collab_commands.py
  tests/test_collab_issues.py`. Expected: PASS.
- [ ] **Step 6:** Commit: `collab: per-user paths from the wheel; CI builds plan A's wheel`.

### Task 2: The assembly model: ids, the cloud form, mate names, positions as given

**Files:**
- Modify: `openswx/core/assembly.py`, `openswx/commands/more/assembly_tools.py` (`show_alternate_position`)
- Test: `tests/test_assembly_cloud_form.py`

**Interfaces:**
- Produces (`openswx/core/assembly.py`):
  - `Component.id: str` (from `openswx.collab.ids.new_id()`), `Component.ref: dict | None`
    (`{"document", "seq", "version"?}`), `Component.placeholder: str | None` (`"no_access"` or `"not_here"`),
    `Component.deleted: bool`, `Component.raw: dict` (fields that came in a shape openswx cannot show,
    written back unchanged).
  - `AssemblyDocument.to_dict(cloud: bool = False) -> dict`: components, mates and features always carry
    `id`; a component with `ref` carries it. `cloud=True`: each component is exactly `{"id", "name", "ref", "x",
    "fixed"}` plus `derived` / `envelope` / `speedpak` when set and any `raw` fields (no `part`, `file`,
    `link`). Pattern and mirror instances carry their seed's `ref`.
  - `AssemblyDocument.load_dict(d: dict, solve: bool = True) -> None`: ids made where missing
    (`_ensure_ids()`); with `solve=False` positions stay as given and `evaluate()` sets the status.
  - `AssemblyDocument.evaluate() -> dict`: the status `{failing, dof, state}` at the current positions; moves
    nothing and leaves mates' `unwrap` alone (factored out of `solve`).
  - `AssemblyDocument._mate_name(label: str) -> str`: `f"{label}{n}"`, `n` = one past the highest number
    among mate names `label<digits>` (parked mates included), 1 when none; `add_mate` uses it and sets
    `mate_counter = max(mate_counter, n)`; the over-defined rollback restores the previous `mate_counter`.
  - `AssemblyDocument.share_state_docs() -> None`: components with the same `ref` `(document, seq)` share one
    `_doc`. `Component.doc()` loads a subassembly with `solve=False` when the component has a `ref`.
  - A component whose `x` is not 6 numbers is placed at the origin for geometry, its mates fail, and the
    value goes to `raw["x"]` until a local command moves it.
  - `load_dict` reads a component's `"~placeholder"` and `"~deleted"` keys (put there by `asmform.fill`, Task
    3) into `placeholder` / `deleted`; neither form ever writes them.
  - `AssemblyDocument.active_alternate_position: str | None` (read and written as the top-level key, a
    per-user key): when set, `world_shapes()`, `mesh()` and `summary()` poses use that alternate position's
    poses (components it lacks stay where they are) and no `x` changes. `show_alternate_position`
    (`openswx/commands/more/assembly_tools.py`) in a cloud assembly sets it instead of writing `x` and
    solving; `show_alternate_position(name=None)` clears it (in any assembly).

- [ ] **Step 1: Failing tests** (`tests/test_assembly_cloud_form.py`):
  - `test_ids_are_made_once_and_kept`: two parts inserted, a mate, a linear pattern → every component, mate
    and feature has a distinct `str` id; `to_dict()` → `load_dict()` keeps them; `tests/data/native/
    v1_pair.oswasm` gets ids on load.
  - `test_cloud_form_has_refs_and_no_part_copies`: components given refs → `to_dict(cloud=True)` component
    keys are exactly `{"id", "name", "ref", "x", "fixed"}` (plus `derived` for the instances, carrying the
    seed's `ref`); mates and features equal the file form's.
  - `test_mate_names_take_the_next_free_number`: with `Coincident1`, `Coincident3` the next coincident is
    `Coincident4`; a first distance is `Distance1`; `mate_counter == 4`; an over-defined mate leaves names and
    `mate_counter` as they were.
  - `test_loading_without_solving_keeps_positions_as_given`: a content whose positions break a mate →
    `load_dict(d, solve=False)`: every `x` equals the input exactly, `evaluate()["failing"]` names the mate,
    `to_dict(cloud=True)["components"]` positions equal the input.
  - `test_evaluate_moves_nothing`: after `solve()`, `evaluate()` gives the same `failing`/`state`, every `x`
    and every mate's `unwrap` unchanged.
  - `test_instances_of_one_state_share_one_document` (Review Focus 2): 5 components on ref `(A, 3)` and 2 on
    `(B, 1)`, `share_state_docs()` → 2 distinct `_doc` objects; `PartDocument.load_dict` called twice
    (monkeypatched counter) while computing `body`.
  - `test_unshowable_positions_are_written_back_unchanged` (hostile): `x` = `"junk"`, `[1, 2]`, `[1, 2, 3,
    4, 5, "6"]` → loads, the component sits at the origin, mates on it fail, `to_dict(cloud=True)` gives the
    same value back.
  - `test_an_active_alternate_position_shows_poses_without_moving` (set → `summary()` poses are the
    alternate's, every `x` and `to_dict(cloud=True)["components"]` unchanged; cleared → back).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_assembly_cloud_form.py`. Expected: FAIL.
- [ ] **Step 3:** Implement. `to_dict()` (file form) keeps every key it writes today.
- [ ] **Step 4:** Run the new file and `tests/test_assembly.py tests/test_assembly_configurations.py
  tests/test_assembly_files.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `assembly: ids, a cloud form, mate names from the next free number, loading without
  solving`.

### Task 3: Filling a cloud assembly, and renaming inside one

**Files:**
- Create: `openswx/collab/asmform.py`
- Test: `tests/test_collab_asmform.py`

**Interfaces:**
- Produces (`openswx/collab/asmform.py`, stdlib and `openswx.core` only):
  - `MAX_NESTING = 16`, `MAX_STATES = 4096`, `PLACEHOLDER = "Not available"`, `WHY = {"no_access": "This part
    is not available to you", "not_here": "Not on this computer"}`.
  - `valid_ref(ref) -> tuple[str, int] | None`: `document` matches `[0-9a-f]{32}`; `seq` an `int`, not
    `bool`, `0 <= seq <= 2**53 - 1`; `version` absent, `None`, or a `str` of 1–200 characters without `\0`.
  - `refs_of(content: dict) -> list[tuple[str, int]]`: the valid refs of the direct components, first met
    first, without repeats. `refs_in(obj) -> list[tuple[str, int]]`: every valid `ref` found anywhere in
    `obj` (frames), at most `MAX_STATES`.
  - `fill(content: dict, state: Callable[[str, int], dict | None], why: Callable[[str, int], str]) -> dict`:
    `content` (cloud form) in `load_dict` form: each component's `part` is `state(doc, seq)`, a subassembly's
    content filled the same way (recursively, at most `MAX_NESTING` levels deep); an invalid ref, a `None`
    state or a level past the limit gives `placeholder_part()` and `component["~placeholder"] = why(..)`
    (`"no_access"` for an invalid ref or past the limit). Each distinct `(doc, seq)` is asked for once.
  - `placeholder_part() -> dict`: an empty `PartDocument(PLACEHOLDER).to_dict()`.
  - `rename_component(d: dict, live: dict, old: str, new: str) -> None` and `rename_mate(d, live, old, new)`:
    rewrite `old` to `new` in place, only inside what our changes wrote (a mate, feature or component whose
    value differs from `live`'s item with the same id or is not in `live`; a key of `configurations`,
    `display_states`, `alternate_positions`, or `explode` that differs from `live`'s). Component references:
    mates' `a`/`b`/`a2`/`b2` `component`, features' `seeds` and `components`, instances' `derived.seed`,
    `configurations[*].suppressed`, `display_states[*].hidden`, `explode.steps[*].components`,
    `alternate_positions[*]` keys. Mate references: `configurations[*].mate_values` keys.
  - `apply_ops(d: dict, ops: list[dict]) -> dict`: a copy of `d` with the engine's operations applied
    (`set`, `unset`, `insert`, `remove`, `move` on maps and keyed lists by id, `index` as in `patch.py`);
    raises `patch.PatchError` when one does not fit.

- [ ] **Step 1: Failing tests** (`tests/test_collab_asmform.py`):
  - `test_fill_puts_each_state_in_its_components` (two parts, three components; `state` called once per
    `(doc, seq)`); `test_a_subassembly_is_filled_recursively`.
  - `test_unavailable_states_become_placeholders_with_the_reason` (`state` → `None`, `why` → `"not_here"`).
  - `test_hostile_refs_are_never_asked_for`, parametrized: document `"../x"`, 33 hex characters, `""`,
    `"a\0b"`, a number; seq `-1`, `True`, `1.5`, `2**60`, `"3"`; version of 201 characters, `5` → `state`
    never called, the component is a placeholder `"no_access"`.
  - `test_a_state_that_contains_itself_stops_at_the_limit` (a fake assembly state pinning itself) → returns;
    `state` called once; the 16th level is a placeholder.
  - `test_refs_in_finds_refs_in_any_frame_and_caps_them` (a `change` frame's ops; 5,000 refs → 4,096).
  - `test_renaming_a_component_rewrites_every_reference_it_wrote` (each reference kind above) and
    `test_references_written_by_others_keep_the_old_name` (a mate equal to `live`'s keeps `Bracket-2`).
  - `test_renaming_a_mate_rewrites_mate_values`.
  - `test_apply_ops_on_a_dict` (each operation; an id that is not there → `PatchError`; input unchanged).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_collab_asmform.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: fill a cloud assembly from pinned states; rename components and mates`.

### Task 4: The state cache and tree resolving

**Files:**
- Create: `openswx/collab/states.py`, `openswx/collab/resolve.py`
- Modify: `openswx/session.py` (`lock_held()`), `openswx/system/settings.py` (`state_cache_mb`),
  `openswx/web/js/mixins/settings.js` (the Preferences field), `openswx/collab/store.py` (`_META_KEYS` gains
  `"kind"` and `"tree"`: an assembly store's every `[doc, seq]` of its pinned tree, written in Task 5)
- Test: `tests/test_collab_states.py`

**Interfaces:**
- Produces (`openswx/session.py`): `lock_held() -> bool` (this thread holds `APP.lock`).
- Produces (`openswx/system/settings.py`): `"state_cache_mb": {"default": 1024, "doc": "Space for parts kept
  for cloud assemblies (MB)"}`; Preferences shows it as "Space for parts of cloud assemblies (MB)".
- Produces (`openswx/collab/states.py`):
  - `class StateCache(host: str)`, folder `<home>/collab/docs/<host>/states/`: `<doc>/<seq>.json` (content
    with blob references), `blobs/<sha>` (shared, content-addressed, `blobs.Blobs`), `index.json`
    (`{"<doc>/<seq>": {"bytes", "used"}}`). Methods: `get(doc, seq) -> dict | None` (blobs back in; an
    unreadable file is removed and `None`), `has(doc, seq) -> bool`, `put(doc, seq, content: dict, blobs:
    dict[str, bytes]) -> None` (blobs first, fsynced, then the content atomically; `ValueError` for a doc id
    not `[0-9a-f]{32}` or a bad seq), `drop(doc) -> int`, `trim(cap_bytes: int, keep: set[tuple[str, int]])
    -> int` (least recently used first, never what `keep` holds), `size() -> int`.
  - `kept_states(host: str) -> set[tuple[str, int]]`: the `tree` meta (Task 5) of every assembly store on
    this computer, plus the trees of open assemblies.
  - `from_store(host: str, doc_id: str) -> tuple[int, dict] | None`: a kept document's confirmed seq and
    content (the open client's engine when it is open, else `Engine.load` of its store), for offline inserts.
  - `class Gone(Exception)` (404), `class Offline(Exception)` (no answer, 5xx).
  - Trimming runs at start-up of the first assembly client and when a resolve adds more than 64 MB, to
    `state_cache_mb`, keeping `kept_states`.
- Produces (`openswx/collab/resolve.py`):
  - `@dataclass class Resolved: states: dict[tuple[str, int], dict]; missing: dict[tuple[str, int], str];
    kinds: dict[str, str]; contains: set[str]` (every document id met in the tree).
  - `resolve(roots: list[tuple[str, int]], cache: StateCache, fetch: Callable[[str, int], tuple[dict,
    dict[str, bytes]]], *, keep_deleted: frozenset[str] = frozenset(), workers: int = 8, on_progress:
    Callable[[int, int], None] | None = None) -> Resolved`: level by level from `roots`, each `(doc, seq)` once,
    from the cache first, at most `workers` fetches in flight; `Gone` → `missing[...] = "no_access"` and
    `cache.drop(doc)` unless `doc in keep_deleted` (then the cached copy is used if there is one); `Offline` →
    `"not_here"`; stops at `MAX_NESTING` levels and `MAX_STATES` states (the rest `"no_access"`). Raises
    `RuntimeError` when `session.lock_held()`.
  - `http_fetch(server: str) -> Callable`: `GET /api/documents/{id}/content?seq=` (404 → `Gone`; network
    error or 5xx → `Offline`), the document's project from `GET /api/documents/{id}` once per document per
    process (for blob routes), missing blobs through `blobs.Http.get`.
  - Per process, `(host, doc, seq)` is fetched once: `_ONCE: dict[tuple[str, str, int], Future]`.

- [ ] **Step 1: Failing tests** (`tests/test_collab_states.py`, a fake `fetch`):
  - `test_a_state_round_trips_with_its_blobs` (a new `StateCache` reads it back; the blob file exists once
    for two states that share it).
  - `test_bad_ids_never_become_paths` (`put("../x", 1, ...)`, a 33-character id, seq `-1` → `ValueError`).
  - `test_an_unreadable_state_is_dropped` (garbage in the file → `get` is `None`, the file gone).
  - `test_trim_keeps_what_assemblies_here_use` (`keep` set kept; least recently used removed first, down
    to the cap).
  - `test_resolve_fetches_each_state_once` (a part used by three subassemblies: one fetch; a second
    `resolve` in the same process: none).
  - `test_resolve_has_at_most_eight_fetches_in_flight` (fake fetch counting concurrency with a short sleep;
    40 states → peak 8).
  - `test_a_404_drops_the_cached_document_unless_it_is_deleted_but_pinned`.
  - `test_offline_states_are_not_on_this_computer`.
  - `test_resolve_stops_at_the_limits` (a chain of 20 levels → 16 fetched levels; one assembly pinning
    5,000 subassembly states → 4,096 fetched).
  - `test_resolving_under_the_command_lock_is_refused` (`with S.APP.lock:` → `RuntimeError`).
  - `test_the_cache_folder_removed_while_in_use` (Review Focus 5: folder deleted → `get` is `None`, `put`
    makes it again, no exception).
- [ ] **Step 2:** Run `python -m pytest -q tests/test_collab_states.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it and `tests/test_settings.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: the state cache and resolving a pinned tree, off the command lock`.

### Task 5: The assembly client: open, local changes, remote changes as given

**Files:**
- Modify: `openswx/collab/doc.py` (overridable hooks; `DocClient.open` picks the class by kind)
- Create: `openswx/collab/asmdoc.py`
- Modify: `openswx/collab/backup.py` (skips assemblies), `openswx/collab/__init__.py` (module list)
- Create: `tests/collab_fakes.py` (`FakeNet`, the frame helpers, `settle`, and `FakeServer` moved from
  `tests/test_collab_doc.py` and `tests/test_files_cloud.py`, which import them from there; `FakeServer`
  gains `content?seq=`, `/references`, `/versions`, `/history` routes)
- Test: `tests/test_collab_asm_doc.py`

**Interfaces:**
- Consumes: Tasks 2–4.
- Produces (`openswx/collab/doc.py`), the part behaviour unchanged:
  - Class attributes `KIND = "part"`, `FORMAT = "openswx-part"`; methods a subclass overrides:
    `_format_now() -> int` (sent in `hello`; upgrades use `self.FORMAT`), `_new_doc()`, `_content() -> dict`
    (the open document as it travels, blobs out), `_show(target: dict) -> None` (load whole; `_fill` is
    `live()` → blobs in → `protected.carry` → `_show`), `_patch(ops) -> bool | None`, `_prime()`,
    `_written(after)`, `_reads(after, written)`, `_renamed(before, list_name, name, live)`,
    `_fix_labels(fids)`, `_what(path, before)`, `feature_target(name)`, `lock_target(path)`, `_report()`,
    `backup_snapshot()`, `view_only()`, `sync_status()`.
  - `client_class(kind: str) -> type[DocClient]`; `DocClient.open(...)` is a classmethod that returns the
    document of the class for `meta["kind"]` (default `"part"`).
- Produces (`openswx/collab/asmdoc.py`):
  - `class AsmClient(DocClient)`: `KIND = "assembly"`, `FORMAT = "openswx-assembly"`; `cache: StateCache`;
    `resolved: Resolved | None`; `loading: dict | None` (`{"done", "total"}` while resolving, in `status()`).
  - Opening: after the welcome (or the store), with the lock let go (`S.unlocked()`), `_resolve(refs)`
    resolves the tree of `live()`; then, under the lock, `_fill`.
  - `_show(target)`: `asmform.fill(target, cache.get-or-resolved, why)`, `AssemblyDocument.load_dict(filled,
    solve=False)` reusing the previous `Component._doc` for each unchanged `(doc, seq)`, `share_state_docs()`,
    `evaluate()`, each component's `placeholder`/`deleted` set; writes the store meta `tree` (every `[doc,
    seq]` of the tree).
  - `_patch(ops) -> False`: `_fill` (shows `live()`, positions as given; never solves, never regenerates
    instances).
  - `_content()`: `doc.to_dict(cloud=True)` as it travels.
  - `_written(after)`: `["components" | "mates" | "features", id]` of every item whose JSON changed since
    `_prime()`; `_reads(after, written)`: `["components", id]` of each component a written mate names (`a`,
    `b`, `a2`, `b2`), of a written pattern's or mirror's seeds, and of a written instance's seed, when not
    written itself (at most `MAX_READS`).
  - `feature_target(name)`: a component, mate or assembly feature name → `["components" | "mates" |
    "features", id]`; `"structure"` → `["components"]`. `lock_target(path)` gives the name back.
  - `_report()`: nothing (assemblies have no rebuild report). `backup_snapshot()`: `None`.

- [ ] **Step 1:** Move the fakes into `tests/collab_fakes.py`; run `tests/test_collab_doc.py
  tests/test_files_cloud.py tests/test_collab_commands.py`. Expected: PASS (nothing else changed).
- [ ] **Step 2: Failing tests** (`tests/test_collab_asm_doc.py`, `FakeNet` and a fake fetch on the
  client's cache; an assembly of a fixed `Base-1` and a `Bracket-1` mated coincident, two part states):
  - `test_opening_resolves_the_tree_without_the_command_lock` (the fake fetch asserts
    `not S.lock_held()`; the opened assembly shows both parts; `status()["loading"]` is `None` after).
  - `test_a_local_move_sends_one_change_with_what_the_solve_moved` (`move_component` of a component mated to
    another free one → one frame; its ops write `components/<id>/x` of both and nothing else).
  - `test_adding_a_mate_reads_the_components_it_names` (reads `[["components", base_id], ["components",
    bracket_id]]` minus what it wrote).
  - `test_a_remote_change_is_shown_as_given_and_sends_nothing_back` (a remote frame moves `Bracket-1` off its
    mate: the open `x` equals the frame's; the mate is failing in `summary()`; a following non-editing command
    sends no frame).
  - `test_a_remote_change_keeps_my_view` (Review Focus 1: `active_config`, `display_state`,
    `explode.active`, `large_assembly_mode` set here; remote change → all kept; the next local change's ops
    touch no per-user path and no `x` this client did not move).
  - `test_many_instances_rebuild_each_state_once` (Review Focus 2: 300 components on 60 states → open, then a
    remote change moving one component: `PartDocument.load_dict` called 60 times in all).
  - `test_a_refusal_rolls_back_without_fetching` (fetch count unchanged by the rollback).
  - `test_reopening_offline_uses_the_store_and_the_cache` (no network: opens, parts shown, edits queue).
  - `test_component_names_are_lock_targets` (`feature_target("Bracket-1") == ["components", id]`,
    `lock_target("components/<id>") == "Bracket-1"`, `"structure"` → `["components"]`).
  - `test_backups_skip_assemblies`.
  - `test_showing_an_alternate_position_sends_nothing` (`show_alternate_position` in the cloud assembly → no
    frame; `set_exploded(True)` → no frame).
- [ ] **Step 3:** Run `python -m pytest -q tests/test_collab_asm_doc.py`. Expected: FAIL.
- [ ] **Step 4:** Implement the hooks in `doc.py` first, then `AsmClient`.
- [ ] **Step 5:** Run the new file and every `tests/test_collab_*.py`. Expected: PASS.
- [ ] **Step 6:** Commit: `collab: the assembly client; remote changes shown as given`.

### Task 6: Name clashes, Apply again, view-only and sync state for assemblies

**Files:**
- Modify: `openswx/collab/doc.py` (`_name_taken` passes `ev.get("list") or "features"`), `openswx/collab/
  asmdoc.py`, `openswx/session.py` (`VIEW_ONLY_WORDS`), `openswx/collab/syncstate.py`
- Test: `tests/test_collab_asm_doc.py`, `tests/test_collab_issues.py`

**Interfaces:**
- Consumes: the wheel's `name_taken` event `"list"`; `asmform.rename_component`, `rename_mate`, `apply_ops`.
- Produces:
  - `DocClient._renamed(before, list_name, name, live)`: `"features"` as today. `AsmClient`: `"components"`
    and `"mates"` → the item of ours named `name` gets `_next_free(name, taken in that list)` (`Bracket-2` →
    `Bracket-3`, `Coincident3` → `Coincident4`) and the references are rewritten (`rename_component` /
    `rename_mate`); `"features"` → the assembly feature, as for parts.
  - `AsmClient.apply_again(base, yours)`: `diff(base, yours)` (without `VIEW_KEYS`) applied with
    `asmform.apply_ops` to `doc.to_dict(cloud=True)`, shown with `_show`, sent as one local change `apply
    again`; an op that does not fit → `DocumentError` (the 2b wording, "what it changed is no longer in
    <name> ..."), nothing applied.
  - `VIEW_ONLY_WORDS["newer_parts"] = "Contains a part made with a newer openswx: update to edit"`,
    `VIEW_ONLY_WORDS["viewer_assembly"] = "You can view this assembly. Ask a project owner for edit access."`;
    `AsmClient.view_only()`: 2b's order, then `{"reason": "newer_parts", ...}` when `doc.has_newer_parts()`.
  - `syncstate.PARTLY = "Partly on this computer"`; `word(..., partly: bool = False)`; order: Out of date,
    Sync issue, Not on this computer, Partly on this computer, View only, the waiting ones, Up to date.
    `AsmClient.sync_status()` is partly when a shown state is missing `"not_here"`.

**Known case (requirement on this task): a rename remade after a refused undo loses the undo.** An
undo that restores another client's item (the user removes Bob's `Bracket1`, then undoes it) is refused
`name_taken` when someone has since taken the name (Carol adds a new `Bracket1`). The remade change (ours
renamed to `Bracket-2`) carries Bob's item id, a foreign id that a plain change may not create, so the
server refuses it `invalid` and the undo is lost, silently from the user's side. This is an engine gap,
not an app one. Before this task is done, one of these must hold, with a test that reproduces the
sequence above (`test_a_renamed_undo_that_restores_someone_elses_component_is_kept`):
(a) the engine is fixed first (in openswx-collab: for example, a remake of a refused undo keeps `undo_of`,
so the server judges it as the undo it is), and this task consumes that fix; or (b) `AsmClient` handles
it explicitly: it recognises a `name_taken` on a change that is an undo restoring a foreign id, does not
remake it as a plain change, and tells the user the undo could not be applied (a Sync issue naming the
component), never a silent `invalid`.

- [ ] **Step 1: Failing tests** (`tests/test_collab_asm_doc.py`):
  - `test_name_taken_on_components_renames_and_rewrites_my_references` (two clients' `Bracket-2`; a
    `change.rejected` with `code: name_taken, list: components` → ours becomes `Bracket-3`, our mate naming
    it is rewritten, theirs is not; one new change sent; no toast, no issue).
  - `test_name_taken_on_mates_renames_and_rewrites_mate_values`.
  - `test_name_taken_on_assembly_features` (`LocalLPattern1`, `list: features`).
  - `test_a_name_taken_event_without_list_is_a_feature_clash` (hostile: no `list` → features; `list:
    "parts"` → treated as a refusal with its message, rolled back, a Sync issue).
  - `test_a_refused_assembly_change_is_a_sync_issue_and_applies_again` (in `tests/test_collab_issues.py`).
  - `test_apply_again_after_the_component_was_removed_says_so`.
  - `test_view_only_for_a_newer_part_inside_a_subassembly` (Review Focus 3: part state of format version
    `migrate.CURRENT + 1` two levels down → `view_only()["reason"] == "newer_parts"`; `move_component`
    refused with the banner's words).
  - `test_viewer_banner_says_assembly`.
  - `test_partly_on_this_computer` (Review Focus 5: one state missing `not_here` → `Partly on this
    computer`; after it is fetched, `Up to date`).
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_collab_asm_doc.py tests/test_collab_issues.py tests/test_collab_doc.py
  tests/ui/test_ui_viewonly.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: name clashes, Apply again, view-only and sync state in cloud assemblies`.

### Task 7: Re-pinned states fetched before the applier sees them

**Files:**
- Modify: `openswx/collab/net.py` (`_incoming`), `openswx/collab/asmdoc.py`
- Test: `tests/test_collab_net.py`, `tests/test_collab_asm_doc.py`

**Interfaces:**
- Consumes: `asmform.refs_in`, `resolve.resolve`, `blobs.TransferError`.
- Produces:
  - `AsmClient.prefetch_states(msg: dict) -> None` (network thread, never under `APP.lock`): resolves the
    trees of `refs_in(msg)` that are not cached; `Gone` is recorded (placeholder) and is not an error;
    `Offline` raises `TransferError(str, final=False)`.
  - `net.Network._incoming`: after the blobs, when the client has `prefetch_states` and `b"ref" in frame`,
    the decoded message goes through `_retrying(conn, "downloading", ...)`; `False` (socket gone) → `None`.
    A part client's frames are never decoded for this.

- [ ] **Step 1: Failing tests:**
  - `tests/test_collab_net.py`: `test_a_repin_is_fetched_before_the_frame_is_handed_over` (fetch done
    before `on_frame`; the next frame still arrives after it); `test_a_failed_fetch_is_retried_and_shown_as
    _downloading`; `test_a_404_lets_the_frame_through`; `test_part_frames_are_not_decoded_for_refs` (a client
    without `prefetch_states`: `decode_server` not called for a frame without blob refs).
  - `tests/test_collab_asm_doc.py`: `test_a_remote_repin_to_a_state_that_404s_is_a_placeholder` (the change
    applies; the component shows `Not available` / `This part is not available to you`; its mates fail and
    stay; the component can still be moved, renamed and removed, each sent as a change);
    `test_a_frame_with_thousands_of_refs_fetches_at_most_4096` and `test_bad_refs_in_a_frame_are_not
    _fetched` (hostile).
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_collab_net.py tests/test_collab_asm_doc.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: fetch re-pinned states before a remote change is applied`.

### Task 8: Commands: open, new, insert, replace, fetch

**Files:**
- Modify: `openswx/collab/commands_collab.py` (`_open` takes assemblies; `collab_new_assembly`;
  `create_document(kind=)`; `collab_fetch_state`; `collab_insertable`; `collab_history` arguments; the
  `share_part` refusal reworded; `_remember` keeps the kind), `openswx/commands/assembly.py`
  (`insert_component`, `replace_component`), `openswx/server/mcp_server.py` (the `collab` toolset text),
  `docs/commands.md` (generated)
- Test: `tests/test_collab_asm_commands.py` (the `FakeServer`)

**Interfaces:**
- Produces (commands; docstrings written for agents):
  - `collab_new_assembly(project: str, name: str = "Assem1", folder: str | None = None) -> dict`: creates
    `{name, kind: "assembly", content: AssemblyDocument(name).to_dict(cloud=True), folder_id?}` and opens it;
    nothing is made offline. Returns `{document_id, name, project, ...status}`.
  - `create_document(project_id, name, content, sink, folder_id=None, url=None, kind: str = "part") -> dict`.
  - `collab_fetch_state(document_id: str, seq: int | None = None, version: str | None = None) -> dict`
    (`mutates=False`; fetches the state's tree into the cache with the lock let go; `seq` None: the open
    client's confirmed seq, else the server's `seq` from `GET /api/documents/{id}`; `version`: its seq from
    `/versions`; offline: `states.from_store`). Returns `{document_id, seq, version, kind, name}`.
  - `collab_insertable() -> dict`: `{"documents": [{id, name, kind, project_id, project, path, seq, kept}],
    "offline": bool}`: parts and assemblies of the active cloud assembly's organisation, from the Cloud
    listings (`files/cloud.py`), without the assembly itself and without assemblies whose cached latest state
    contains it (`Resolved.contains`); offline, only documents kept here, at their confirmed seq.
  - `insert_component(source: str | None = None, position=None, rotation_deg=None, fixed=None, document_id:
    str | None = None, seq: int | None = None, version: str | None = None) -> dict`: in a cloud assembly
    `document_id` (a file or open local document refused: `a local file cannot go into a cloud assembly:
    move it to the Cloud first`); in a local assembly `document_id` refused (`cloud parts go into cloud
    assemblies`). The state comes from the cache, fetched first with the lock let go when the command can let
    go (else `DocumentError("this part is not on this computer yet: collab_fetch_state first")`). The component
    is named after the state's `name`, `ref` set (`version` when given), parts filled from the cache.
  - `replace_component(name: str, source: str | None = None, all_instances: bool = False, document_id: str |
    None = None, seq: int | None = None, version: str | None = None) -> dict`, the same rules.
  - `collab_history(limit: int = 50, document_id: str | None = None, after: int | None = None, before: int |
    None = None) -> dict` (another cloud document's history, as Review's History needs).
  - `collab_open` opens assemblies (`AsmClient`); Recent keeps `kind="assembly"`.

- [ ] **Step 1: Failing tests** (`tests/test_collab_asm_commands.py`):
  - `test_new_assembly_in_a_project_and_in_a_folder` (the request body has `kind: "assembly"`, content
    without per-user keys' effect on the test, `folder_id`; it opens as an `AssemblyDocument` client).
  - `test_open_an_assembly_from_its_id` and `test_open_offline_from_the_store`.
  - `test_insert_a_cloud_part_pinned_to_its_latest_state` (seq from the server's row; with `seq=2` and with
    `version="Rev A"`; the change written carries `ref`).
  - `test_insert_is_refused_for_a_local_file_in_a_cloud_assembly_and_the_reverse`.
  - `test_insert_inside_a_batch_needs_the_state_cached` (nested call cannot let go of the lock → the
    message; after `collab_fetch_state`, the same batch works).
  - `test_insertable_leaves_out_the_assembly_and_those_that_use_it`.
  - `test_insertable_offline_lists_only_kept_documents`.
  - `test_replace_with_a_cloud_part_all_instances`.
  - `test_enable_on_an_assembly_says_where_to_go` (the reworded refusal).
  - Hostile: `insert_component(document_id="../x")`, `seq=-1`, `seq=True`, `version` of 201 characters →
    `DocumentError`, nothing fetched.
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3:** Implement; `python tools/gen_command_docs.py`.
- [ ] **Step 4:** Run the new file, `tests/test_docs.py`, `tests/test_collab_commands.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: new, open and insert for cloud assemblies`.

### Task 9: The update check, review and update

**Files:**
- Create: `openswx/collab/updates.py`
- Modify: `openswx/collab/asmdoc.py` (`reference.update` in `DIRECT`, handled in `_other`; the check after a
  welcome), `openswx/collab/store.py` (`_META_KEYS` gains `"references"`), `openswx/core/assembly.py`
  (`summary()` components gain `cloud`), `openswx/collab/commands_collab.py` (`collab_updates`,
  `collab_update`)
- Test: `tests/test_collab_updates.py`

**Interfaces:**
- Produces (`openswx/collab/updates.py`):
  - `CHECK_EVERY = 300.0`; `CHECKER` (one daemon thread for every open assembly; `poke(client)` checks it now).
  - `check(client: AsmClient, get: Callable[[str], list[dict]] | None = None) -> None`: off the lock,
    `GET /api/documents/{id}/references`; rows validated (hostile: a row that is not a dict, a component id
    that is not in the assembly, non-int seqs, a `kind` other than `part`/`assembly` → dropped); kept as
    `client.references = {"time": float, "rows": [...]}` and in the store meta; offline keeps the last.
    Deleted-and-accessible documents feed `keep_deleted`.
  - `newer(client) -> list[dict]`: one entry per document with `newer_edits` or `update_available` that the
    user can open: `{document, name, kind, components: [names], pinned: {seq, versions}, head_seq,
    latest_version, update: "version" | "edits", changes}`.
  - `banner(client) -> dict | None`: `{"text": "N parts have newer changes" | "1 part has newer changes",
    "as_of": float | None, "review": bool}` (`review` false for a viewer and offline).
  - Summary: each component `cloud: {"document", "seq", "version", "placeholder", "deleted", "update":
    "version" | "edits" | None, "pending_repin": False}`; the assembly summary gains `cloud_updates`
    (`banner()`).
- Produces (commands):
  - `collab_updates(components: list[str] | None = None) -> dict` (`mutates=False`): the review's data:
    `{"as_of", "documents": [{...newer() entry, "targets": [{"seq", "label": "latest" | <version name>}],
    "authors": [names], "last_time", "failing": {"<seq>": [mate names]}, "cannot": str | None,
    "nested_updates": int | None}]}`. Each target state is fetched (off the lock), a scratch copy of the
    assembly is filled with it and solved, and the mates naming one of that document's components that fail
    are listed; `cannot` is `latest uses this assembly: cannot update` when the target's tree contains this
    assembly; `authors`/`last_time` from one `history?after=<pinned>&before=<target + 1>` call; for a
    subassembly, `nested_updates` from its own `/references`.
  - `collab_update(components: list[str] | None = None, target: Literal["latest", "version"] | int =
    "latest") -> dict`: one change: each chosen component's `ref` set to the target (`version` set to the
    version's name when the target is a named one), every instance at the same pin of that document with it;
    states fetched first with the lock let go; solved; failing mates left failing. `None` = every component
    with an update. Offline → `DocumentError("updating needs the collaboration server")`. Returns
    `{"updated": [names], "failing_mates": [...], "assembly": summary}`.

- [ ] **Step 1: Failing tests** (`tests/test_collab_updates.py`, `FakeServer` with references, versions,
  history and content routes):
  - `test_check_runs_on_open_after_a_welcome_and_on_reference_update` (call count 1, 2, 3).
  - `test_markers_and_banner_count_documents_not_components` (3 instances of one part + 1 other → `2 parts
    have newer changes`; a version update marks `update: "version"`; an inaccessible row never counts).
  - `test_offline_shows_the_last_check_as_of_its_time` (after a restart, from the store meta).
  - `test_review_lists_mates_that_would_fail` (the target state lacks the face a mate uses → that mate in
    `failing`; another document `✓`-empty).
  - `test_review_says_a_newer_subassembly_that_uses_this_one_cannot_be_used`.
  - `test_update_moves_every_instance_at_that_pin_in_one_change_and_undoes` (one frame; `undo` restores the
    earlier refs and geometry).
  - `test_undo_of_an_update_offline_needs_no_network` (Review Focus 4: network down after the update; undo
    → earlier part shown from the cache, the fake fetch not called).
  - `test_update_offline_is_refused`; `test_update_to_the_latest_version_sets_its_name`.
  - Hostile: `test_malformed_references_rows_are_dropped` (rows above); `test_references_never_fetched
    _under_the_lock`.
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3:** Implement; `python tools/gen_command_docs.py`.
- [ ] **Step 4:** Run the new file, `tests/test_collab_asm_doc.py`, `tests/test_docs.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: the update check, review and update for cloud assemblies`.

### Task 10: The page: markers, placeholders, banner, review, Insert Component, drag locks

**Files:**
- Create: `openswx/web/js/asmcloud.js` (mixin `installAsmCloud`: banner, Review panel, cloud Insert
  Component list), CSS in `openswx/web/css/collab.css`
- Modify: `openswx/web/js/app.js` (install the mixin), `openswx/web/js/mixins/tree.js` (markers,
  placeholders, `Deleted`, context menu **Open Subassembly** on a cloud subassembly → `collab_open`),
  `openswx/web/js/mixins/input.js` (a component drag in a cloud assembly takes `collab_lock` on its name at
  start and releases it after `move_component`)
- Test: `tests/ui/test_ui_cloud_assembly.py` (the page with a stubbed command API, as the other UI tests)

**Interfaces:**
- Consumes: `summary().cloud_updates`, components' `cloud`, `collab_updates`, `collab_update`,
  `collab_insertable`, `collab_fetch_state`, `insert_component(document_id=...)`, `collab_history(document_id,
  after, before)`, `collab_lock`/`collab_unlock`.

- [ ] **Step 1: UI tests:** while the open assembly's status has `loading`, the page shows `Loading parts
  N of M`; the banner shows `2 parts have newer changes` with Review and Update all, and `(as
  of <time>)` offline; a viewer's banner has neither button; Update is disabled offline with a tooltip; a
  component with `update: "version"` and one with `"edits"` show different markers; a placeholder row reads
  `Not available` with `This part is not available to you` (or `Not on this computer`); `Deleted` shows;
  Review lists rows as in the spec's sketch (pinned → target, changes · by · age, History, `⚠ 1 mate would
  fail: Concentric3`, `✓ all mates still resolve`, `latest uses this assembly: cannot update` with its box
  disabled), the target dropdown offers the latest version, and **Update 2 components** calls `collab_update`
  with the checked names; Update all with no failing mates updates at once, with failing mates asks first;
  Insert Component in a cloud assembly lists the Cloud documents and a local path field is replaced by `a
  local file cannot go into a cloud assembly: move it to the Cloud first`; dragging a component calls
  `collab_lock` then `move_component` then `collab_unlock`.
- [ ] **Step 2:** Run `python -m pytest -q tests/ui/test_ui_cloud_assembly.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run it with `tests/test_web_mixins.py tests/ui/test_ui_collab.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `web: cloud assemblies: markers, update banner, review, insert from the Cloud`.

### Task 11: Live tests, docs, and the B1 checks

**Files:**
- Create: `tests/test_collab_assembly_live.py` (module fixture as `tests/test_collab_live.py`: the Rust server,
  Ada and Bob)
- Modify: `.github/workflows/test.yml` (the `collab` job's list gains `tests/test_collab_assembly_live.py`),
  `CHANGELOG.md`, the user docs that describe collaboration, the MCP `collab` toolset text

- [ ] **Step 1: Live tests** (in order, sharing the server): Ada makes two parts and a subassembly in the
  Cloud, `collab_new_assembly`, inserts them, mates them; Bob opens it, both agree (same refs, positions,
  volume); Bob moves a component and Ada sees the same positions with no frame sent back; Ada edits a part
  and names a version: Bob's assembly gets `reference.update` and the banner; Bob's `collab_updates` lists a
  failing mate, `collab_update()` then `undo` restores; a refused cycle (inserting the assembly into its
  subassembly) rolls back with `that assembly uses this one` and a Sync issue; two offline inserts of
  `Bracket-2` → one renamed `Bracket-3` with its mate rewritten; a viewer gets view-only and the banner without
  Review; Bob offline opens the assembly from the store and edits, the change goes when back.
- [ ] **Step 2:** Run `python -m pytest -q -rs tests/test_collab_assembly_live.py` with
  `OPENSWX_COLLAB_SERVER_BIN` set. Expected: PASS (no skips).
- [ ] **Step 3:** `CHANGELOG.md` (cloud assemblies: open, edit, offline, placeholders, updates, insert from
  the Cloud); docs; `python tools/gen_command_docs.py`.
- [ ] **Step 4:** `ruff check .`, `python -m pytest -q`, `python -m pytest -q tests/ui`, and the `collab` job's
  list. Expected: all PASS, ruff clean.
- [ ] **Step 5:** Commit: `collab: cloud assemblies end to end`. **PR boundary (B1):** the branch is ready for
  the owner; no push or PR without the go-ahead.

---

# Part B2: edit in context and the drive (second PR)

Branch `collab/cloud-assemblies-2` from `origin/main` after B1 is merged, same worktree setup.

### Task 12: Edit in context on a cloud component, with a re-pin that survives a restart

**Files:**
- Modify: `openswx/commands/assembly.py` (`edit_in_context`, `return_to_assembly`), `openswx/collab/doc.py`
  (`own_changes`, and the accepted and refused change ids in the store meta), `openswx/collab/store.py`
  (`_META_KEYS` gains `"accepted"`, `"refused"`, `"repins"`), `openswx/collab/asmdoc.py` (pending re-pins),
  `openswx/collab/commands_collab.py` (`collab_apply_repins`), `openswx/web/js/mixins/tree.js` (`Your edits
  will be used once sent`)
- Test: `tests/test_collab_repin.py`

**Interfaces:**
- Produces:
  - `DocClient.own_changes: list[str]` (change ids of this user's local changes, appended in `_local` and
    in the name-taken and missing-blob re-sends); the part store meta `accepted: {change_id: seq}` and
    `refused: [change_id]`, each the last 500, written when the answer is received.
  - `edit_in_context(component)` on a cloud component: opens the part's cloud document
    (`open_cloud_document(ref.document)`, live, its latest state; view-only when the user may only view);
    every component with the same `(document, seq)` follows it (`link` to the open part, never written:
    the cloud form has no `link`); `APP.context` gains `"cloud": {"document", "components": [ids], "from_seq",
    "since": len(own_changes)}`. A subassembly component: the message as today.
  - `return_to_assembly()`: `waits` = the part's `own_changes` after `since`. None → nothing changes. All
    accepted → one assembly change setting those components' `ref` to `{document, seq: the seq of the last of
    them}` (state from the part's engine when it is that seq, else fetched with the lock let go). Else a
    pending re-pin `{"components": [ids], "document", "from_seq", "waits": [change ids]}` is written to the
    assembly store meta `repins`, and those components keep showing the live part with `pending_repin: true`.
  - `collab_apply_repins(document: str | None = None) -> dict`: makes every pending re-pin whose waits are all
    accepted (read from the open part client, else the part's store meta); a refused one is dropped (the
    refusal is the part's Sync issue); components removed, or re-pinned away from `from_seq` by someone
    meanwhile, are dropped from it. Called by the assembly client when a part client in this process reports
    `accepted`, and when the assembly opens. Returns `{"made": [...], "dropped": [...], "waiting": [...]}`.

- [ ] **Step 1: Failing tests** (`tests/test_collab_repin.py`, `FakeNet` for the part and the assembly):
  - `test_editing_in_context_opens_the_cloud_part_and_instances_follow_it`.
  - `test_returning_after_accepted_edits_repins_in_one_undoable_change` (`ref.seq` = the last edit's
    accepted seq; one assembly frame; `undo` puts the old pin back).
  - `test_returning_with_no_edits_changes_nothing`.
  - `test_edits_not_yet_accepted_leave_a_pending_repin_made_on_acceptance` (`pending_repin` true; the part's
    `accepted` frame → the re-pin change is sent).
  - `test_a_pending_repin_survives_a_restart` (close both, `ids._forget()`, reopen the assembly: made at open
    from the part store meta).
  - `test_a_refused_part_edit_drops_the_repin` and `test_components_removed_meanwhile_are_dropped`.
  - `test_edit_in_context_offline_then_return` (queued; made after reconnect and acceptance).
  - `test_a_viewer_edits_in_context_view_only`.
  - Hostile: `test_damaged_repins_meta_is_ignored` (non-list, ids that are not strings, 10,000 entries →
    ignored or capped at 100, no exception).
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3:** Implement; `python tools/gen_command_docs.py`.
- [ ] **Step 4:** Run the new file, `tests/test_assembly.py`, `tests/test_collab_asm_doc.py`,
  `tests/test_docs.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `collab: edit in context on the cloud part, re-pinned on return`.

### Task 13: The drive: New Assembly in the Cloud, assemblies as a kind, deletion of used documents

**Files:**
- Modify: `openswx/web/js/files.js` (New Assembly shown in cloud projects and folders where `create`
  applies: `collab_new_assembly` with the folder, then open; the assembly icon), `openswx/files/cloud.py`
  (a 409 with `assemblies` becomes the readable message; an assembly entry's `sync` from
  `syncstate.file_state`), `openswx/collab/syncstate.py` (`file_state` of a closed assembly: partly when a
  state of its store meta `tree` is not in the cache), `openswx/system/recent.py` (cloud assemblies reopen
  through `collab_open`), `openswx/commands/files.py` (`files_open` of a cloud assembly)
- Test: `tests/test_files_cloud.py`, `tests/test_collab_store.py` (or the syncstate tests' file),
  `tests/ui/test_ui_files.py`

**Interfaces:**
- Produces:
  - The 409 message, exact: `{message}. Used in: {names}` (names joined by `, `), plus ` and others in
    projects you cannot open` when `in_projects_you_cannot_open`; with no names: `{message}. Used in
    assemblies in projects you cannot open`.
  - `syncstate.file_state(server, doc_id, role, online, kind="part")`: for `kind="assembly"` with a store,
    `Partly on this computer` when its `tree` meta holds a state the cache lacks.

- [ ] **Step 1: Failing tests:**
  - `tests/test_files_cloud.py`: `test_deleting_a_used_part_shows_who_uses_it` (both 409 shapes);
    `test_assemblies_are_listed_as_assemblies_with_a_sync_state`; `test_open_rename_move_delete_a_cloud
    _assembly`; `test_recent_reopens_a_cloud_assembly_by_id`.
  - syncstate: `test_a_closed_assembly_with_missing_states_is_partly_here`.
  - `tests/ui/test_ui_files.py`: New Assembly appears in a cloud folder for an editor (not for a viewer),
    asks for a name, creates in that folder and opens; the assembly icon and `Partly on this computer` show
    in the listing.
  - Hostile: a 409 body that is not a dict, `assemblies` not a list, names of 10,000 characters → the
    server's message alone, names cut to 200 characters, at most 20 listed then `and N more`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_files_cloud.py tests/test_files_commands.py tests/ui/test_ui_files.py`.
  Expected: PASS.
- [ ] **Step 5:** Commit: `files: cloud assemblies in the drive`.

### Task 14: Agent commands and docs for the whole of B

**Files:**
- Modify: `openswx/server/mcp_server.py` (`collab` toolset text names `collab_new_assembly`,
  `collab_insertable`, `collab_fetch_state`, `collab_updates`, `collab_update`, `collab_apply_repins`),
  `docs/commands.md` (generated), the user docs, `CHANGELOG.md`
- Test: `tests/test_mcp_agent.py` (or the toolset tests' file), `tests/test_docs.py`

- [ ] **Step 1: Failing test:** each new command is in the `collab` toolset and its docstring passes the
  docs checks; an agent session (the MCP test harness) makes a cloud assembly, inserts a cloud part by id
  with `seq`, lists updates, updates `all`, and gets the view-only refusal text on a viewer's assembly.
- [ ] **Step 2:** Run it. Expected: FAIL. **Step 3:** Update the toolset text and docs; regenerate. **Step 4:**
  Run. Expected: PASS.
- [ ] **Step 5:** Commit: `docs: cloud assemblies for agents and users`.

### Task 15: End to end and the final checks

**Files:**
- Modify: `tests/test_collab_assembly_live.py` (B2 steps), `tests/test_collab_e2e.py`, `.github/workflows/
  test.yml` (`tests/ui/test_ui_cloud_assembly.py` in the `collab` job if it needs the server)

- [ ] **Step 1: Live tests:** Ada edits a part in context from the assembly, returns: one re-pin change,
  Bob gets the update prompt in another assembly using that part; Ada edits in context offline, quits and
  restarts, goes online: the re-pin is made at the assembly's open; New Assembly in a cloud folder from
  `files_*`; deleting a used part shows `assemblies use this part or subassembly; remove it from them first.
  Used in: ...`. End to end (`tests/test_collab_e2e.py`, two processes): a subassembly updated in its own
  document shows as an update in the assembly above it, with the nested-updates hint.
- [ ] **Step 2:** `ruff check .`. Expected: clean.
- [ ] **Step 3:** `python -m pytest -q`. Expected: PASS (baseline from Task 1 plus the new tests).
- [ ] **Step 4:** `python -m pytest -q tests/ui`. Expected: PASS.
- [ ] **Step 5:** With `OPENSWX_COLLAB_SERVER_BIN` set to the server built from `<PLAN_A_MERGE_SHA>`: the
  `collab` job's list (`tests/test_collab_live.py tests/test_collab_cloud_home.py tests/test_collab_e2e.py
  tests/test_collab_upgrade.py tests/test_collab_assembly_live.py tests/ui/test_ui_collab.py
  tests/ui/test_ui_files.py tests/ui/test_ui_cloud_assembly.py`) with `-rs`. Expected: PASS, nothing skipped.
- [ ] **Step 6:** The performance target, measured once and noted in the PR (not a gate): a 300-component
  assembly of 60 distinct parts opens from a warm cache about as fast as the same local assembly, and from
  cold in under 10 s against a local server.
- [ ] **Step 7:** Commit: `collab: cloud assemblies, edit in context and the drive end to end`. **PR boundary
  (B2):** ready for the owner; no push, PR or release without the go-ahead. The release gate stands; openswx's
  release waits for plan C.
