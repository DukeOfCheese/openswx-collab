# Project 4b: Basic libraries (free) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave (and run the whole check of each repository touched on the merge) before the next wave
> starts.

**Goal:** Any organisation can flag a project as a library: every member of the org views it without a
project role and without a seat, assemblies anywhere in the org place and pin its parts, and the openswx
client shows libraries in the Cloud browser, offers them first when placing a component, shows "used in",
and moves local parts into them.

**Architecture:** Two columns on `projects` (`kind`, `org_visible`, migration `0006`, region scope). The one
access rule lives in `access.rs`: a member of the org with no project role gets `viewer` on a library whose
`org_visible` is true; an explicit project role wins; org admins and owners stay owners. Every place that
decides what a caller can open (`role_in_project`, `recheck_project`, `visible_projects`,
`assemblies::Access::of`) applies it, so the WebSocket join, the 30 s access recheck, `used-in` and the
reference checks follow without changes of their own. Routes take `kind` at creation and in `PATCH`, answer
it everywhere a project is answered, and list an org's libraries. The client reads `kind` and adds three
commands and their UI.

**Tech Stack:** Rust 2024, axum 0.8, sqlx 0.9 (server); Python 3.11+, plain ES modules (openswx).

**Spec:** `docs/superpowers/specs/2026-12-18-enterprise-design.md`: §8 "Libraries" (Free), "Public changes"
gap 16, "Migrations" `0006_libraries`, "Sub-projects" 4b, "Security" rule 6, both "Owner decisions" (6).

**Where:**
- Server: worktree `C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/4b`, branch
  `p4/4b-libraries` from `origin/main`; wave worktrees `p4/4b-tN`. One PR.
- Client: worktree `C:/Users/sjsev/Documents/GitHub/openswx/.claude/worktrees/libraries`, branch
  `collab/libraries` from openswx `origin/main` (never the main checkout: other work is in progress there).
  One PR, with the owner's go.
- 4a (`2026-12-18-enterprise-4a.md`) runs alongside on `p4/4a`; see Planner's call 1 for the merge order.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 4: `kind` is a typed, bounded field with hostile tests. Rule 6: a library
  the caller cannot open (not in its org, or `org_visible = false` with no role) is 404 everywhere, and is
  neither named nor counted in `used-in` or in a 409. Rule 8: migration `0006` in both dialects. Rule 9:
  a kind change that takes access away goes through `everywhere()`.
- Values (exact):
  - `projects.kind`: `'project'` or `'library'` (`VARCHAR(16) NOT NULL DEFAULT 'project'`; PostgreSQL
    `COLLATE "C"`); `projects.org_visible BOOLEAN NOT NULL DEFAULT TRUE`.
  - Request field `kind`: exactly `"project"` or `"library"`; anything else (another case, empty, a number,
    longer text, `'\0'`) 422 `kind must be "project" or "library"`; `null` means "not given".
  - `PATCH /api/projects/{id}` with neither `name` nor `kind`: 422 `nothing to change`.
  - When a library becomes a project, each of its open documents is closed with
    `everywhere().close_document(doc, "this library became a project; reconnect")`.
  - Migration `0006_libraries` starts with `-- scope: region`.
- Build environment (server): `CARGO_TARGET_DIR=C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/4b/target`,
  `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=line-tables-only`, `-j 2`; check `df -h /c` before a
  wave. Python for the server's PostgreSQL run: `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python`
  (`PY`). Client: the openswx `.venv` (`python -m pip install -e .[dev]` in the client worktree), with
  `OPENSWX_COLLAB_SERVER_BIN=C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/4b/target/debug/openswx-collab-server.exe`
  (built by `cargo build -p oswx-serverd -j 2` in the server worktree after wave 2), so the live tests run
  against this branch's server.
- "The whole check" (server): `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D
  warnings`, `cargo test --workspace -j 2`, `PY tools/test_postgres_rust.py`. (Client): `python -m pytest -q`
  with the server set, plus `python tools/gen_command_docs.py` leaving no diff.
- `CHANGELOG.md`, `docs/*.md` and `AGENTS.md` (server) change only in Task 4. openswx `docs/commands.md` and
  README counts change only through `tools/gen_command_docs.py`.
- Commit messages: no Claude attribution of any kind. No push, PR or release inside a task.

## Planner's calls (choices the spec leaves open)

1. **Migration number.** `0006_libraries` assumes 4a's `0005_ext_scope_jobs` merges first. If 4b must merge
   first, its file is renamed `0005_libraries` and 4a's becomes `0006_ext_scope_jobs` before 4a merges; the
   two never ship out of order. Whichever merges second rebases and adapts to the other's `ext.rs`
   (4a changes hook signatures; 4b adds one `Event`).
2. **Libraries are projects in every list.** `GET /api/orgs/{id}/projects` includes the libraries the
   caller can open (role `viewer` when it comes from the org), each answer carrying `kind` and
   `org_visible`, so clients that know nothing of libraries still open them. `GET /api/orgs/{id}/libraries`
   is the same list filtered to libraries.
3. **`org_visible` is not settable by any public route** (the spec makes restricting a library a paid
   feature, 4h). It is read everywhere and set only by SQL in tests here; the public answers report it.
4. **Turning a library back into a project** closes its open documents everywhere
   (`everywhere().close_document`); members who held them by the org rule are refused at the reconnect
   (404). Turning a project into a library closes nothing (no one loses access).
5. **The kind change is an owner's act** (project owner, which includes org admins and owners), like a
   rename, and emits `Event::ProjectKindChanged { org, project, kind, by }`.
6. **Client: libraries appear under their org** in the Cloud tree as one entry "Libraries"
   (key `libs:<org id>`, "open" only), present when the org has at least one library the user can open;
   library projects keep their `project:<id>` keys, so everything inside them (folders, documents, move-in)
   works unchanged. Library projects are not repeated among the org's ordinary projects.
7. **The server release** (version bump and tag) is not a task: after both PRs it is the coordinator's,
   with the owner's go, and carries whatever else is on `main` then.

## Review Focus

1. **A member removed from the org while a library document is open:** the connection closes (4403) within
   2 s, as for any project, though they never had a project row. Test
   `a_member_removed_from_the_org_loses_the_library_at_once` (Task 2).
2. **A library turned back into a project while members who view it by the org rule have documents open:**
   their connections close and their reconnects are 404; an explicit member stays. Test
   `an_owner_turns_a_project_into_a_library_and_back` (Task 4).
3. **A member with an explicit role in a library** (editor row, viewer row): the row wins (an editor edits),
   and the library is listed once, not twice. Tests `a_row_wins_over_the_org_view`,
   `a_library_is_listed_once_among_projects` (Task 2).
4. **A library part used by an assembly in a project the caller cannot open:** `used-in` and a deletion's
   409 neither name nor count that assembly. Test `used_in_shows_only_what_the_caller_opens` (Task 2).
5. **The client offline, or the server older than 4b** (no `kind` in answers): the Cloud tree shows the
   saved listing or no "Libraries" entry, and nothing raises. Tests
   `test_libraries_listing_served_offline`, `test_a_server_without_kinds_shows_no_libraries` (Task 5).

---

## Waves

| wave | task | repo | files it owns | why independent |
|---|---|---|---|---|
| 1 | 1 Columns, rows and queries | server | `migrations/{sqlite,postgres}/0006_libraries.sql`, `src/store/{mod,sql,shared}.rs`, `tests/common/mod.rs`; create `tests/schema_0006.rs` | the store alone |
| 2 | 2 The access rule | server | `src/access.rs`, `src/assemblies.rs`; create `tests/libraries_access.rs` | reading access; no route |
| 2 | 3 Routes | server | `src/routes/projects.rs`, `src/ext.rs` (one `Event`); create `tests/libraries.rs` | the project routes |
| 3 | 4 The whole flow, server docs | server | create `tests/libraries_flow.rs`; `docs/protocol.md`, `CHANGELOG.md`, `AGENTS.md` | a test of Tasks 2 and 3 together, and prose |
| 3 | 5 Client commands and the Cloud tree | openswx | `openswx/collab/commands_collab.py`, `openswx/files/cloud.py`, `docs/commands.md`, `README.md` (generated counts); create `tests/test_collab_libraries.py` | Python only |
| 4 | 6 Client UI | openswx | `openswx/web/js/{collab,asmcloud,files}.js`, `openswx/web/css/collab.css`, `tests/ui/test_ui_collab.py`; create `openswx/web/svgs/library.svg` | the browser side, on Task 5's commands |

(Server paths under `src/`, `tests/` and `migrations/` are in `crates/server/`.)

---

### Wave 1: Task 1

### Task 1: Columns, rows and queries

**Files:**
- Create: `crates/server/migrations/sqlite/0006_libraries.sql`, `.../postgres/0006_libraries.sql`,
  `crates/server/tests/schema_0006.rs`
- Modify: `crates/server/src/store/{mod,sql,shared}.rs`, `crates/server/tests/common/mod.rs`
  (`FlakyStore`/`FlakyTx` lines)

**Interfaces:**
- Migration: `-- scope: region`; `ALTER TABLE projects ADD COLUMN kind VARCHAR(16) NOT NULL DEFAULT
  'project'`; `ALTER TABLE projects ADD COLUMN org_visible BOOLEAN NOT NULL DEFAULT TRUE`; `CREATE INDEX
  ix_projects_org_kind ON projects (org_id, kind)`.
- Produces (`store/mod.rs`): `#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum ProjectKind { Project,
  Library }` with `as_str(self) -> &'static str` and `FromStr` (exactly `"project"`, `"library"`);
  `Project` gains `pub kind: String`, `pub org_visible: bool` (every query that reads projects selects
  them; `insert_project` binds them); `ProjectWithRole` gains `pub kind: String`, `pub org_visible: bool`;
  `Tx::set_project_kind(&mut self, id: &str, kind: ProjectKind) -> Result<()>`; `Store::org_libraries(&self,
  org: &str) -> Result<Vec<Project>>` (live libraries of the org, any `org_visible`, by name). (Task 3's
  closes use the existing `Store::documents_in_project`.)

- [ ] **Step 1: Failing tests** `tests/schema_0006.rs` (SQLite and PostgreSQL):
  `existing_projects_become_plain_visible_projects` (a project made through the route reads back `kind ==
  "project"`, `org_visible == true`); `set_project_kind_round_trips`;
  `org_libraries_lists_live_libraries_by_name` (libraries "B" and "A", a deleted library and a plain
  project → `["A", "B"]`); `the_migration_declares_its_scope` (first line of both
  `0006` files is `-- scope: region`); unit `project_kind_parses_exactly` (`"Library"`, `""`, `"library "`
  refused).
- [ ] **Step 2: Run** `cargo test -p oswx-server --test schema_0006 -j 2`: FAIL.
- [ ] **Step 3: Implement** the five-place way of `store/mod.rs`. Every route answer stays as it is (Task 3
  adds the fields to answers).
- [ ] **Step 4: Run** the test (PASS), then the whole check (server).
- [ ] **Step 5: Commit** `store: projects.kind and org_visible (migration 0006)`.

---

### Wave 2 (parallel): Tasks 2-3

### Task 2: The access rule

**Files:**
- Modify: `crates/server/src/access.rs`, `crates/server/src/assemblies.rs` (`Access::of`)
- Create: `crates/server/tests/libraries_access.rs`

**Interfaces:**
- Consumes: Task 1's `Project::{kind, org_visible}`, `Store::org_libraries`, `ProjectKind`.
- Produces (`access.rs`): `pub fn org_view(project: &Project, org_role: Option<OrgRole>) ->
  Option<ProjectRole>` (`Some(Viewer)` for a member of the project's org when the project is a library with
  `org_visible`, else `None`); `role_in_project` and `recheck_project` answer: org admin or owner →
  `Owner`; else the project role row; else `org_view`; `visible_projects` for a plain member adds the
  libraries of the org it has no row in and that are `org_visible`, with role `viewer`, merged by name with
  no repeats. `assemblies::Access::of` counts the same libraries as opened.

- [ ] **Step 1: Failing tests** `tests/libraries_access.rs` (SQLite and PostgreSQL; the library made by
  `UPDATE projects SET kind = 'library'` so this task does not wait for Task 3):
  - `an_org_member_views_a_library_without_a_row` (carol, a plain member: lists its documents, reads a
    document's content, joins it over the WebSocket as `viewer`; a change from her is refused as from any
    viewer; no `project_members` row exists for her);
  - `a_non_member_gets_404` (an account of another org: the project, its documents and the join → 404 /
    refused as for a project that does not exist);
  - `viewing_a_library_costs_no_seat` (a counting extension: no `may_add_member`, `quota` or
    `member_added` call while carol views and opens);
  - `a_row_wins_over_the_org_view` (an editor row edits; a viewer row stays viewer);
  - `a_library_is_listed_once_among_projects` (carol with and without a row: one entry, role as the rule
    says);
  - `a_member_removed_from_the_org_loses_the_library_at_once` (her socket closes 4403 within 2 s);
  - `a_hidden_library_is_404_for_members` (`org_visible = false` by SQL: carol 404, an org admin still
    owner);
  - `used_in_shows_only_what_the_caller_opens` (a library part used by assemblies in project A (carol has a
    row) and project B (she has none): carol's `used-in` lists A only; deleting the part as the library's
    owner while B uses it answers 409 naming only what that owner opens);
  - `an_assembly_pins_a_library_part_and_sees_update_available` (an assembly in project A pins the library
    part at named version v1; a newer named version v2 → `GET /api/documents/{asm}/references` has
    `update_available: true` for that component);
  - `a_library_of_another_org_cannot_be_placed` (an assembly in org X choosing a part of org Y's library is
    refused as today).
- [ ] **Step 2: Run** `cargo test -p oswx-server --test libraries_access -j 2`: FAIL.
- [ ] **Step 3: Implement.** The hub's recheck and the WebSocket join use `role_in_project` already; check
  with grep that no other place decides project access by `project_members` alone (`export.rs`,
  `routes/assemblies.rs`, `routes/documents.rs`), and route any that does through the same rule.
- [ ] **Step 4: Run** the test (PASS), `cargo test -p oswx-server --test convergence -j 2`, then the whole
  check (server).
- [ ] **Step 5: Commit** `access: org members view libraries without a project role`.

### Task 3: Routes

**Files:**
- Modify: `crates/server/src/routes/projects.rs`, `crates/server/src/ext.rs` (`Event::ProjectKindChanged`)
- Create: `crates/server/tests/libraries.rs`

**Interfaces:**
- Consumes: Task 1's `ProjectKind`, `Tx::set_project_kind`, `Store::org_libraries`;
  `Store::documents_in_project`; `Everywhere::close_document`.
- Produces:
  - `POST /api/orgs/{org}/projects` body `{name, kind?}` (default `project`).
  - `PATCH /api/projects/{project}` body `{name?, kind?}` (owner; both may come at once; 422 `nothing to
    change` for neither); answers the project.
  - Every project answer (list, create, patch) is `{id, name, org_id, role, kind, org_visible}`.
  - `GET /api/orgs/{org}/libraries` (member; else 404 `no such organisation`): the libraries the caller can
    open, as `visible_projects` decides, by name, same shape.
  - Library → project: after the commit (`commit_then`), `everywhere().close_document(doc, "this library
    became a project; reconnect")` for each live document of the project.
  - `Event::ProjectKindChanged { org: Id, project: Id, kind: &'static str, by: Id }`, emitted after the
    commit.

- [ ] **Step 1: Failing tests** `tests/libraries.rs` (SQLite and PostgreSQL):
  `a_project_is_created_as_a_library_and_listed` (for its creator, in `/projects` and `/libraries`, `kind:
  "library"`, `org_visible: true`); `turning_a_library_into_a_project_closes_its_documents` (dan, with a
  viewer row, has a library document open → closed with the reason within 2 s; he rejoins; turning a
  project into a library closes nothing). (Members without a row depend on Task 2's rule: Task 4 tests
  them.) `only_an_owner_changes_the_kind`
  (an editor 403 `needs the project role owner`; a non-member 404); `a_hostile_kind_is_refused` (`"Library"`,
  `""`, 1,000 × `"x"`, `"library\u0000"`, `7`, `["library"]` → 422 with the exact message; `null` → treated
  as not given); `patch_with_nothing_to_change_is_422`; `name_and_kind_change_together`;
  `the_kind_change_emits_an_event`; `libraries_route_is_404_for_non_members`;
  `a_hidden_library_is_listed_to_admins_only` (`org_visible = false` by SQL).
  Existing project tests keep passing with the two new answer fields.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test libraries -j 2`: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the test (PASS), then the whole check (server).
- [ ] **Step 5: Commit** `projects: kind at creation and in PATCH; the org's libraries`.

---

### Wave 3 (parallel): Tasks 4-5

### Task 4: The whole flow, server docs

**Files:**
- Create: `crates/server/tests/libraries_flow.rs`
- Modify: `docs/protocol.md` (the `kind` and `org_visible` fields of projects; `PATCH` with `kind`; `GET
  /api/orgs/{org}/libraries`; the access rule for libraries; the close reason), `CHANGELOG.md` (Unreleased,
  Added: libraries; migration `0006`), `AGENTS.md` (`access.rs`: the library rule and where it is applied)

**Interfaces:** consumes the merged Tasks 1-3.

- [ ] **Step 1: Test** `tests/libraries_flow.rs` (SQLite and PostgreSQL; two nodes on PostgreSQL for the
  last): `an_owner_turns_a_project_into_a_library_and_back` (through the routes: carol, a member with no
  row, lists it in `/libraries`, opens a document as viewer; back to a project → her socket closes with the
  reason within 2 s and her rejoin and `GET` are refused as for no project; dan with an editor row rejoins
  and edits); `a_member_sees_a_new_library_without_being_added`; `the_kind_change_reaches_the_other_node`
  (carol's socket on node B closes within 2 s when node A makes the library a project). It passes on the
  merge of wave 2; a failure goes back to the owner of Task 2 or 3.
- [ ] **Step 2:** Write the docs; every field, route and message is checked against the code (grep).
- [ ] **Step 3: Run** `cargo test -p oswx-server --test libraries_flow --lib protocol_doc -j 2` and `PY
  tools/test_postgres_rust.py --test libraries_flow` (PASS), then the whole check (server).
- [ ] **Step 4: Commit** `libraries: the whole flow tested; docs`.

### Task 5: Client commands and the Cloud tree

**Files (openswx):**
- Modify: `openswx/collab/commands_collab.py`, `openswx/files/cloud.py`, `docs/commands.md` and `README.md`
  (only through `python tools/gen_command_docs.py`)
- Create: `tests/test_collab_libraries.py`

**Interfaces:**
- Consumes: the server routes of Task 3.
- Produces (commands, category `collab`, docstrings written for an agent):
  - `collab_create_project(name: str, org: str | None = None, library: bool = False) -> dict` (sends `kind`).
  - `collab_libraries(org: str | None = None) -> dict`: `{"libraries": [{id, name, org_id, role}]}` from
    `GET /api/orgs/{org}/libraries` (the only org when `org` is omitted and there is one; else an error
    naming the choice); saved and served offline like the other listings (`offline: true, saved_at`).
  - `collab_set_library(project: str, library: bool) -> dict` (`PATCH` with `kind`).
  - `collab_used_in(document_id: str) -> dict`: `{"assemblies": [{id, name, project_id, components}]}` from
    `GET /api/documents/{id}/used-in`.
  - `collab_projects` and `_fetch_orgs` keep `kind` on each project (absent from an older server → treated
    as `"project"`).
  - `collab_insertable` gives each document `library: bool` (from its project's kind) and lists library
    documents first.
- Produces (`files/cloud.py`): key kind `libs` (`libs:<org id>`) accepted by `_parse`/`key_of`; an org's
  listing has the entry "Libraries" (`can` = {"open"}) when the org has a library the user can open, and
  leaves library projects out of the org's own list; listing `libs:<org>` gives the library projects as
  ordinary project entries (`project:<id>`, the same `can` as any project for that role).

- [ ] **Step 1: Failing tests** `tests/test_collab_libraries.py` (live, with the server; skipped without it,
  as `collab_server.py` does): `test_create_and_list_a_library`; `test_cloud_tree_shows_libraries_under_their_org`
  (org listing has "Libraries" and no library among projects; `libs:<org>` lists it);
  `test_member_opens_a_library_part_view_only` (a second account, member of the org with no project role,
  opens the part; its sync state is "View only"); `test_move_a_part_into_a_library` (`collab_enable` of a
  local part with the library as project → a document of the library);
  `test_insert_a_library_part_into_an_assembly_and_see_used_in` (`collab_insertable` lists it first with
  `library: true`; `insert_component(document_id=...)`; `collab_used_in` names the assembly);
  `test_set_library_and_back`; `test_libraries_listing_served_offline` (server stopped → saved listing,
  `offline: true`); `test_a_server_without_kinds_shows_no_libraries` (a fake answer without `kind`
  through `tests/collab_fakes.py` → no "Libraries" entry, no error); `test_libraries_of_another_org_is_an_error`
  (`collab_libraries(org=<not mine>)` → `DocumentError`).
- [ ] **Step 2: Run** `python -m pytest -q tests/test_collab_libraries.py`: FAIL.
- [ ] **Step 3: Implement**; then `python tools/gen_command_docs.py`.
- [ ] **Step 4: Run** `python -m pytest -q tests/test_collab_libraries.py tests/test_docs.py
  tests/test_collab_cloud_home.py` (PASS), then the whole check (client).
- [ ] **Step 5: Commit** (openswx) `collab: libraries in the Cloud tree, used-in and the library commands`.

---

### Wave 4: Task 6

### Task 6: Client UI

**Files (openswx):**
- Modify: `openswx/web/js/collab.js` (the two new-project dialogs, lines that call `collab_create_project`:
  a "Library" checkbox), `openswx/web/js/asmcloud.js` (`asmCloudInsertDialog`: a "Libraries" section
  before the other documents when any has `library: true`; the filter covers both), `openswx/web/js/files.js`
  (context menu of a cloud document: "Used in…" opening a modal from `collab_used_in`; of a project entry
  the user owns: "Make a library" / "Make a project" through `collab_set_library`; the "Libraries" entry's
  icon), `openswx/web/css/collab.css`, `tests/ui/test_ui_collab.py`
- Create: `openswx/web/svgs/library.svg` (a plain single-colour pictogram, the size of the others)

**Interfaces:** consumes Task 5's commands; no new mixin method reuses an `App` method name
(`tests/test_web_mixins.py`).

- [ ] **Step 1: Failing tests** in `tests/ui/test_ui_collab.py`: `test_new_project_dialog_makes_a_library`;
  `test_insert_dialog_offers_libraries_first`; `test_used_in_from_the_file_browser`;
  `test_owner_makes_a_project_a_library_from_the_file_browser` (the menu item absent for a viewer).
- [ ] **Step 2: Run** `python -m pytest -q tests/ui/test_ui_collab.py`: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `python -m pytest -q tests/ui tests/test_web_mixins.py` (PASS), then the whole check
  (client).
- [ ] **Step 5: Commit** (openswx) `web: libraries in the new-project, insert and file browser dialogs`.

---

## After the waves (coordinator)

1. Whole check of both repositories; a whole-branch review of each.
2. With the owner's go: server PR (merge order as Planner's call 1), then the openswx PR (its CI builds the
   server it tests against from `main`, so it merges after the server PR).
3. With the owner's go: the server release that carries libraries (version, tag, wheel as the release
   workflow does).
