# Client 2c, plan A: subassemblies, unique names and per-user keys on the server, engine and wheel

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give openswx 2c (plans B and C) what it needs from openswx-collab: components that point at
assemblies (with a cycle and depth check on pinned states), `kind` in `/references`, unique component and
mate names with the clashing list in `name_taken`, and the assembly's per-user keys, all in 0.2.0.

**Architecture:** The walk runs inside `assemblies::check_choices` (off the room's task, and in document
creation) over a new table `assembly_ref_history` that the journal writes in the same savepoint as
`assembly_refs`. Nothing new in the journal's checks or lock order. Unique names are two more entries in
`Rules::openswx()`; the list travels as one optional field on `change.rejected` and one field on the
engine's `Event::NameTaken`. Per-user keys grow from top-level keys to top-level keys plus nested paths,
in `oswx_core::op` (refused in operations, skipped and stripped by `diff`) and `content.rs` (stripped at
creation).

**Tech Stack:** Rust 2024 (workspace as is), sqlx (SQLite and PostgreSQL), PyO3 abi3-py311, maturin, pytest.

**Spec:** `docs/superpowers/specs/2026-12-02-client-2c-design.md` ("Server: subassemblies" in full, the
"Review focus (risky inputs)" server items, "Tests" › Server and Engine and wheel, "Plans" › Plan A).
Protocol contract: `docs/protocol.md`.

**Where:** openswx-collab, a worktree on a new branch `client-2c/server` from `spec/client-2c` (which holds
the spec and this plan). One PR.

## Global Constraints

- AGENTS.md rules 1–9 hold. Rule 1: the server reads a component's `ref` (as now) and a document's `kind`
  column, nothing else of an assembly's content.
- Every field a client sends keeps a type and a size limit; each new refusal gets a hostile test beside the
  friendly one (the `crates/server/tests/hardening.rs` and `tests/assemblies.rs` patterns).
- Protocol stays 2 (these are additions to the unreleased protocol 2); no compatibility with unreleased
  builds is kept. The server work goes into 0.2.0: `CHANGELOG.md` entries go under
  `### 0.2.0 (not yet released)`.
- Limits (exact): nesting at most **16** levels (an assembly holding only parts is level 1; choosing `Y@s`
  needs `Y@s`'s tree to be at most 15 deep); at most **4,096** distinct assembly states in one walk;
  unchanged: 1,024 distinct documents chosen per change (`MAX_CHOSEN_PARTS`), 100,000 rows per assembly
  (`MAX_ASSEMBLY_ROWS`).
- Messages (exact, `invalid` live, 422 at creation): `component {c}: there is no part or assembly you can
  use at that state` (every access-like failure, as today), `component {c}: that assembly uses this one`,
  `component {c}: that assembly is nested too deeply to use here`, `component {c}: that assembly is too
  large to check`. The last three only after the access check passed.
- Migration `0002_assembly_ref_history.sql`, in `crates/server/migrations/sqlite/` and `.../postgres/`;
  `0001_init.sql` is not edited.
- Column names stay (`assembly_refs.part_id` holds a part or an assembly); Rust names `Pin.part`,
  `ChosenPart`, `RefusedWhy::PartGone` stay (renaming buys nothing).
- 404 for what you cannot open (rule 6): `/references` keeps `{id, accessible: false}` with no `kind` for
  a document the caller cannot open or that does not exist.
- AGENTS.md "Before you finish" passes after every task; the wheel's pytest after any task touching
  `crates/core-py` or the engine; both convergence suites after any task touching `crates/core`, `room/`
  or `journal.rs`. `docs/protocol.md` and `CHANGELOG.md` change in the task that changes behaviour; both
  doc tests (`crates/core/tests/protocol_doc.rs`, `crates/server/src/protocol_doc.rs`) pass.
- Commit messages carry no Claude attribution (owner's global rule). No push, PR or release in this plan.

**Plan rulings (against the spec):**
- *The walk's dedupe.* The spec says "each distinct `(document, seq)` is visited once". Visiting a state
  once, breadth-first, measures the **shortest** path to it, so a state reached at level 2 and again at
  level 9 would hide the deeper path and a too-deep tree could pass. The walk dedupes **within a level**
  (each state expanded at most once per level, so at most 16 times in all) and counts distinct states
  across the whole walk for the 4,096 bound. Cost stays bounded: at most 15 levels of reads, each a few
  batched statements.
- *One walk per change.* All assembly states a change chooses start the walk together at level 1, each
  tagged with the first component (in the order given) choosing it; a nested state carries the tag of the
  first state (in level order) that reached it, and a refusal names the tag of the state that caused it.
  So a change choosing 1,000 subassemblies costs one walk, not 1,000.
- *Per-user keys "by document kind".* The spec extends the per-user handling for assemblies. Operations
  are parsed (`Op::from_wire`) and diffed (`diff`) without knowing the document's kind, in the server, the
  engine and the wheel alike; threading the kind through all three buys nothing because a part never has
  these keys (`PartDocument.to_dict()` has no `large_assembly_mode`, `mate_counter`, `explode` or
  alternate positions). So the new keys are protected **for every document**. The behaviour for
  assemblies is exactly the spec's.
- *The active alternate position* gets the top-level key `active_alternate_position` (the spec leaves the
  name to the builder; plan B uses it).
- *The list in `name_taken`* is the field `list` on `change.rejected`: the clashing list's path, segments
  joined by `/` (`features`, `components`, `mates`). `change.revert.result` does not gain it (the spec asks
  only for the refusal and the event; a revert's clash is shown from its message).

## Review Focus

1. **A wide subassembly reached by a short and a long path** (a diamond: `Y@0` pins `D@0` directly and
   through a 14-level chain): the walk must count the long path (refuse at 16), not stop at the first
   visit. Test in Task 2 (unit) and Task 3 (server).
2. **A journal record refused after its history rows were written** (`PartGone`, a duplicate change id,
   a failed extra): `assembly_ref_history` keeps no row of it, and its open rows still equal
   `assembly_refs`. Test in Task 1 (savepoint) and Task 3 (`PartGone`).
3. **A server restart between re-pins**: after a restart the next re-pin closes exactly the open rows of
   the components it changes (open rows equal `assembly_refs`; no component has two open rows). Test in
   Task 1.
4. **Names unique per list only**: a component and a mate may both be called `Bracket1`, and a feature
   too; only two components (or two mates, or two features) clash. Test in Task 4.
5. **A document that already holds a per-user key** (created before this release, e.g. `mate_counter: 3`
   in its content): the client's diff never removes or rewrites it, and no operation can; a `set` of the
   whole `explode` map with `active` inside is refused, the same without `active` accepted. Test in Task 6.

---

### Task 1: The history table, its migration and its writes

**Files:**
- Create: `crates/server/migrations/sqlite/0002_assembly_ref_history.sql`,
  `crates/server/migrations/postgres/0002_assembly_ref_history.sql`
- Modify: `crates/server/src/store/{mod.rs,sql.rs,shared.rs}` (the history writes in
  `replace_assembly_refs`, the walk's read, the purge), `crates/server/src/journal.rs` (pass the record's
  seq), `crates/server/src/routes/documents.rs` (creation passes seq 0)
- Modify: `crates/server/tests/common/mod.rs` (`FlakyStore`: the new signature and method, a
  `nested_reads()` counter; a `history(server, asm)` test helper reading the table with the test's own
  database handle, as `scalar` does)
- Test: `crates/server/tests/store.rs`, `crates/server/tests/postgres.rs` (schema version 2;
  `newer_migrator` copies every real migration and adds `0003_extra.sql`; the edited-migration tests copy
  every real migration and edit `0001`), `crates/server/tests/admin.rs` and `crates/serverd/tests/cli.rs`
  (`schema 2: up to date`), `crates/server/tests/assemblies.rs` (history beside `table_matches`)

**Interfaces:**
- Produces (schema): table `assembly_ref_history (assembly_id VARCHAR(32) NOT NULL REFERENCES documents
  (id) ON DELETE CASCADE, component_id VARCHAR(200) NOT NULL, document_id VARCHAR(32) NOT NULL,
  document_seq BIGINT NOT NULL, from_seq BIGINT NOT NULL, to_seq BIGINT, PRIMARY KEY (assembly_id,
  component_id, from_seq))`, index `ix_assembly_ref_history_from ON (assembly_id, from_seq)`, text columns
  `COLLATE "C"` on PostgreSQL; backfill `INSERT INTO assembly_ref_history (...) SELECT assembly_id,
  component_id, part_id, seq, 0, NULL FROM assembly_refs`. A row holds a component's pin for the
  assembly's states `from_seq <= s < to_seq` (`to_seq` NULL: still current). `document_id` has no foreign
  key (it outlives a deleted document, as `part_id`).
- Produces (store):
  - `Tx::replace_assembly_refs(&mut self, assembly_id: &str, rows: &[AssemblyRefRow], at_seq: i64) ->
    anyhow::Result<()>`: as today, and in the same transaction compares the old `assembly_refs` rows with
    `rows` by `(component_id, part_id, seq)`: each old row not in `rows` gets `to_seq = at_seq` on its open
    history row; each new row not in the old ones gets a history row `from_seq = at_seq, to_seq = NULL`.
  - `pub struct NestedRef { assembly_id: Id, from_seq: i64, to_seq: Option<i64>, document_id: Id,
    document_seq: i64 }` (`sqlx::FromRow`, in `store/mod.rs`).
  - `Store::nested_states(&self, states: &[(Id, i64)]) -> anyhow::Result<Vec<NestedRef>>`: the history
    rows valid at any of these `(assembly, seq)` states whose `document_id` is a document of kind
    `assembly` (joined on `documents`, deleted ones included), in no particular order; at most 128 states
    per statement (`sql::NESTED_STATES` plus one `(h.assembly_id = $a AND h.from_seq <= $s AND (h.to_seq
    IS NULL OR h.to_seq > $s))` per state, joined with `OR`, built by a helper beside `in_list`).
  - `sql::PURGE_ASSEMBLY_REF_HISTORY` in `purge_document_rows`' list, after `PURGE_ASSEMBLY_REFS`, in the
    same `LIMIT $2` batch style.

- [ ] **Step 1: Failing tests** in `tests/store.rs` (run on SQLite here and on PostgreSQL by
  `tools/test_postgres_rust.py`):
  - `history_follows_every_rewrite_of_the_references`: `replace_assembly_refs(a, [c1→p@0, c2→p@0], 0)`,
    then `[c1→p@3, c2→p@0, c3→q@1]` at 5, then `[c3→q@1]` at 9 → rows exactly `(c1,p,0,0,5)`,
    `(c1,p,3,5,9)`, `(c2,p,0,0,9)`, `(c3,q,1,5,NULL)`; a rewrite with the same rows at 12 writes nothing.
  - `nested_states_reads_only_assemblies_valid_at_the_state`: rows pinning an assembly `s` and a part `p`;
    `nested_states(&[(a, 4)])` returns only the `s` row valid at 4, `(a, 5)` the one valid at 5, a deleted
    `s` still counts; 300 states in one call (more than one statement's worth) return every matching row.
  - `a_rolled_back_savepoint_leaves_no_history` (Review Focus 2): inside a savepoint, rewrite the refs at
    seq 3, roll the savepoint back, commit → history as before.
  - `purging_an_assembly_removes_its_history`: a document marked deleted and purged in batches of 1 leaves
    no `assembly_ref_history` row.
  - `the_backfill_gives_every_existing_reference_a_row_from_zero`: a database built with a migrator holding
    only `0001_init.sql` (copied to a temp dir, as `newer_migrator` does), two assemblies' `assembly_refs`
    rows inserted, then opened with the real migrations → one history row per reference, `from_seq = 0`,
    `to_seq` NULL. The same test in `tests/postgres.rs`.
- [ ] **Step 2:** Run `cargo test -p oswx-server --test store -j 2`. Expected: FAIL (no table, wrong
  signature).
- [ ] **Step 3:** Write the two migrations (identical apart from `COLLATE "C"`), the store code, the journal
  call `sp.replace_assembly_refs(&r.document, &rows, int(r.seq))` and the creation call with `0` (also when
  the assembly has no components: nothing to write then, as today). Update `FlakyStore` and the
  schema-version expectations in `store.rs`, `postgres.rs`, `admin.rs`, `cli.rs`.
- [ ] **Step 4:** Helper `history_matches(server: &TestServer, asm: &str)` in `tests/common/mod.rs`: the
  open history rows equal the store's `assembly_refs(asm)`, and no component has two open rows. In
  `tests/assemblies.rs`, call it wherever `table_matches` is called. New test `history_survives_a_restart_and_the_next_repin` (Review Focus 3): an
  assembly re-pinned live twice, `server.restart()`, re-pinned again → `history_matches`, and the closed
  rows' `to_seq` are the three re-pins' seqs.
- [ ] **Step 5:** Run `cargo test -p oswx-server -j 2` and `python tools/test_postgres_rust.py`. Expected:
  PASS (including `the_two_migrations_declare_the_same_schema`).
- [ ] **Step 6:** `CHANGELOG.md` (0.2.0, Changed: "a second migration, `0002_assembly_ref_history`").
  Commit: `server: keep the history of an assembly's references`.

### Task 2: The walk

**Files:**
- Modify: `crates/server/src/assemblies.rs` (module docs "What is checked" and a new "Nesting" section;
  `check_choices`; the walk), `crates/server/src/room/change.rs` (pass the room's document id; module doc
  step 3), `crates/server/src/routes/documents.rs` (make the new id before the check and pass it)

**Interfaces:**
- Consumes: `Store::nested_states`, `NestedRef` (Task 1).
- Produces (`crates/server/src/assemblies.rs`):
  - `pub const MAX_NESTING: usize = 16;` `pub const MAX_WALK_STATES: usize = 4096;`
  - `pub fn no_part(component: &str) -> String` now `component {c}: there is no part or assembly you can
    use at that state`; `needs_ref` says `<part or assembly document id>`.
  - `pub fn uses_this(component: &str) -> String`, `pub fn nested_too_deeply(component: &str) -> String`,
    `pub fn too_large_to_check(component: &str) -> String` (the exact messages in Global Constraints).
  - `pub struct Walk` (pure, no I/O): `pub fn new(assembly: &str, start: &[(Arc<str>, Pin)]) ->
    Result<Walk, String>` (`start`: the chosen pins whose document is an assembly, in order; `Err(uses_this)`
    when one is `assembly` itself); `pub fn wanted(&self) -> &[(Id, i64)]` (the current level, empty when
    done); `pub fn feed(&mut self, rows: &[NestedRef]) -> Result<(), String>` (the rows read for
    `wanted()`; builds the next level as in the plan rulings: a child whose document is `assembly` →
    `uses_this`; a non-empty level past 15 → `nested_too_deeply`; more than 4,096 distinct states seen →
    `too_large_to_check`; each with the offending state's tag; checked in that order per level).
  - `pub async fn check_nesting(store: &dyn Store, assembly: &str, start: &[(Arc<str>, Pin)]) ->
    anyhow::Result<Result<(), String>>`: `Walk` driven by `nested_states`, one call per level.
  - `pub async fn check_choices(store: &dyn Store, assembly: &str, org: &str, user: &str, chosen: &[(Arc<str>,
    Pin)]) -> anyhow::Result<Result<(), String>>`: accepts `kind == "part" || kind == "assembly"`, every
    other check as today; when all pass, runs `check_nesting` over the chosen pins whose row is an assembly.

- [ ] **Step 1: Failing unit tests** in `assemblies.rs` `mod tests`, feeding `Walk` from an in-memory list
  of `NestedRef`s:
  - `choosing_the_assembly_itself_is_a_cycle` (`Walk::new("X", [c1→X@3])` → `Err(uses_this("c1"))`).
  - `a_tree_that_holds_the_assembly_is_a_cycle` (Y@2 → Z@1 → X@0: `uses_this` for Y's component).
  - `fifteen_levels_pass_sixteen_do_not` (a chain of 15 assembly states passes; 16 →
    `nested_too_deeply`).
  - `the_long_way_round_counts` (Review Focus 1: Y@0 pins D@0 directly and through a chain so that D's
    subtree ends at depth 16 → refused, though D was first met at level 2).
  - `more_than_4096_states_is_too_large` (Y@0 pins Z@0 ... Z@4095 → 4,097 states → `too_large_to_check`;
    4,095 children pass).
  - `a_refusal_names_the_component_whose_tree_caused_it` (two chosen pins; only the second's tree is too
    deep → its component).
  - `rows_outside_a_state_are_ignored` (a row with `to_seq == s` or `from_seq > s` is not a child of `s`).
- [ ] **Step 2:** Run `cargo test -p oswx-server --lib assemblies -j 2`. Expected: FAIL.
- [ ] **Step 3:** Implement `Walk`, `check_nesting`, the messages and the new `check_choices`; the room
  passes `&self.doc` (`room/change.rs` `decided`), creation makes `new_id()` before the check and uses it
  for the document. Update the module docs (what may be pointed at, the walk, the limits, that undo,
  revert and restore bring back components without a walk, that the journal does not re-check).
- [ ] **Step 4:** Run the unit tests and `cargo test -p oswx-server --test assemblies -j 2`. Expected: PASS
  (the existing tests compare against `no_part(..)`, so the new wording follows).
- [ ] **Step 5:** Commit: `server: a component may point at an assembly, without cycles or deep nesting`.

### Task 3: Subassemblies over REST and live; references, used-in, deletion and the protocol

**Files:**
- Create: `crates/server/tests/subassemblies.rs` (helpers from `tests/common`: `assembly`, `component`,
  `add_component`, `World`, `Live`, `TestServer::start_flaky`, `history_matches`)
- Modify: `crates/server/src/routes/assemblies.rs` (`kind`; module docs), `crates/server/src/routes/
  {documents.rs,folders.rs,projects.rs}` (409 messages), `crates/server/tests/assemblies.rs` (the three
  409 messages)
- Modify: `docs/protocol.md` (REST rows for `/references` and `/used-in`; "Assemblies"), `CHANGELOG.md`

**Interfaces:**
- Consumes: `check_choices`, `MAX_NESTING`, `MAX_WALK_STATES`, the message functions (Task 2).
- Produces (REST): `/references` rows for an accessible document gain `"kind": "part" | "assembly"` inside
  `document` (`{"id", "name", "project_id", "kind", "accessible": true, "deleted"}`); inaccessible rows
  unchanged. `/used-in` answers for an assembly as for a part. 409 messages: `assemblies use this part or
  subassembly; remove it from them first`, `assemblies use parts or subassemblies in this folder; remove
  them from them first`, `assemblies in other projects use parts or subassemblies of this project`.

- [ ] **Step 1: Friendly tests** (`subassemblies.rs`):
  - `an_assembly_can_use_another_at_a_state`: S (one part), A created with a component on `S@0` → 201;
    live, a component re-pinned from a part to `S@0` and an insert of `S@0` are accepted; `history_matches`.
  - `references_say_what_kind_each_document_is`: A with a part and S → `kind` `part` and `assembly`;
    S edited and given a named version → A's row for S has `newer_edits`, `update_available`,
    `latest_version` as for a part; a viewer who cannot open S sees `{id, accessible: false}` and no `kind`.
  - `used_in_lists_the_assemblies_that_use_a_subassembly` (direct users only: A on S on S0, `/used-in` of
    S0 lists S, not A; an assembly the caller cannot open is left out; a caller who cannot open S gets 404
    for S's `/used-in`).
  - `a_named_version_of_a_subassembly_reaches_the_assemblies_above_it`: A open live pinning `S@0`; S gets a
    version → A's connection receives `reference.update {document: S, components: [...]}`.
  - `sixteen_levels_are_allowed`: L1 (a part) … L16 each created on the previous at seq 0 → all 201;
    live in a new X, choosing `L15@0` is accepted.
  - `an_undo_and_a_revert_bring_back_a_subassembly_without_a_walk`: A removes its S component, then
    undoes; again removes, then `change.revert` of the removal → both accepted, `flaky.nested_reads()`
    unchanged by them.
  - `a_walk_reads_the_store_a_bounded_number_of_times`: choosing `L15@0` costs at most 20
    `flaky.store_calls()`.
- [ ] **Step 2: Hostile tests** (`subassemblies.rs`):
  - `choosing_the_assembly_itself_is_refused` (live, `uses_this`).
  - `a_cycle_at_the_new_state_is_refused_and_through_an_older_state_allowed`: A pins `B@0`; B choosing
    `A@head` → `uses_this`; B choosing `A@0` (before A took B) → accepted; then A re-pinning to `B@head`
    → `uses_this`.
  - `a_three_level_cycle_is_refused` (A→B, B→C; C choosing `A@head`).
  - `concurrent_cycles_in_two_rooms_cannot_close` — four cases, each must end with both changes accepted
    (each pins the other's older state) and then each update to the other's newest state refused
    `uses_this`: (a) A→B first, (b) B→A first, both while `flaky.parts_gate` is shut so both checks read
    before either commits; (c) both orders with `flaky.commit_gate` shut so both records go to the journal
    in one batch.
  - `seventeen_levels_are_refused`: creating L17 on `L16@0` → 422 `nested_too_deeply`; live in X, choosing
    `L16@0` → `invalid` with the same message.
  - `the_long_way_round_is_refused` (Review Focus 1, server side: rows inserted with `server.sql` so that
    `Y@0` reaches `D@0` at level 2 and at level 16 → `nested_too_deeply`).
  - `a_walk_past_4096_states_is_refused`: with `server.sql`, an assembly document Z (kind `assembly`,
    `head_seq` 5000) and Y whose history rows pin `Z@0` … `Z@4095` (4,097 states with Y@0) → choosing
    `Y@0` → `too_large_to_check`.
  - `every_subassembly_one_cannot_use_says_the_same`: S in another organisation, in a project the author
    cannot open, deleted, at a seq beyond its head → each exactly `no_part(c)` (live and at creation).
  - `a_subassembly_deleted_after_the_check_refuses_the_change`: as
    `a_part_deleted_after_the_check_refuses_the_change_and_spares_the_ones_after_it` with S → `invalid`
    `no_part`; `history_matches` (Review Focus 2).
  - `a_used_subassembly_cannot_be_deleted`: deleting S → 409 with the new message and A listed; a folder
    holding S and A, deleted with `contents=delete` → 204 (the user goes with it); a folder holding only S
    → 409; S's project deleted while A in another project uses it → 409.
  - `a_purged_subassembly_is_walked_until_purged`: S deleted (A no longer uses it) still blocks a cycle
    through it; after the purge its rows are gone.
- [ ] **Step 3:** Run `cargo test -p oswx-server --test subassemblies -j 2`. Expected: FAIL only on `kind`
  and the 409 messages (Task 2 made the rest pass); fix any other failure in Task 2's code.
- [ ] **Step 4:** Implement `kind` and the messages; update `tests/assemblies.rs` expectations.
- [ ] **Step 5:** `docs/protocol.md`: REST rows (`/references`: "assembly: what each component is pinned to
  (a part or a subassembly, with its `kind`) and whether it has moved on"; `/used-in`: "part or assembly:
  the assemblies that use it directly"); "Assemblies": a component may point at an assembly of the same
  organisation; the cycle rule on pinned states (a state's tree never changes, so an older state of the
  assembly may be inside another's), the 16-level and 4,096-state limits and the four messages; `kind`;
  `reference.update` for subassemblies; deletion of a used subassembly; direct components only.
  `CHANGELOG.md` (0.2.0, Added: subassemblies).
- [ ] **Step 6:** Run the server suite, `python tools/test_postgres_rust.py`, and both convergence suites.
  Expected: PASS.
- [ ] **Step 7:** Commit: `server: subassemblies in references, used-in and deletion`.

### Task 4: Unique component and mate names, and the list in `name_taken`

**Files:**
- Modify: `crates/core/src/apply.rs` (`Rules::openswx()`, `Touched::check`), `crates/core/src/op.rs`
  (`OpError::NameTaken`), `crates/core/src/log.rs` (`Refusal::NameTaken`), `crates/core/src/wire.rs`
  (`ServerMsg::Rejected.list`), `crates/core/src/client/receive.rs` (only the new pattern in
  `taken_name`; Task 5 does the rest)
- Modify: `crates/core/tests/{apply.rs,log.rs,wire.rs,vectors.rs,protocol_doc.rs,convergence.rs}`,
  `crates/core/tests/common/sim.rs`, `crates/core/vectors/change.rejected.name_taken.json` (new, written
  by `write_vectors`)
- Modify: `crates/server/src/room/change.rs` (`refusal_message`, `answer_refused_as`), `room/history.rs`
  and `routes/history.rs` (the new pattern), every `ServerMsg::Rejected { .. }` literal in
  `crates/server/tests/`, `crates/loadgen/src/v2.rs`, `crates/core/tests/` (gain `list: None`; the
  compiler lists them)
- Test: `crates/server/tests/assemblies.rs` (live name clashes)
- Modify: `docs/protocol.md` ("Values, paths and operations" › Names; the `change.rejected` row; codes in
  "Making a change"), `CHANGELOG.md`

**Interfaces:**
- Produces (core): `Rules::openswx()` = unique `name` in `["features"]`, `["components"]`, `["mates"]`
  (doc: "the rules of an openswx document"). `OpError::NameTaken { list: Arc<str>, name: Arc<str> }`
  (Display `name {name} is taken`), `list` = the rule's list path joined by `/`. `Refusal::NameTaken { list:
  Arc<str>, name: Arc<str> }`.
- Produces (wire): `ServerMsg::Rejected { change_id, code, message, conflicts, list: Option<Arc<str>> }`;
  encoded as optional field `list` after `conflicts` (left out when `None`); decoded as an optional string
  of 1 to 200 characters. The server sets it exactly when `code` is `name_taken`. The message stays `the
  name {name} is taken`.

- [ ] **Step 1: Failing tests:**
  - `tests/apply.rs`: `component_and_mate_names_are_unique_under_openswx_rules` (inserting a second
    component `Bracket1` → `NameTaken { list: "components", name: "Bracket1" }`; a second mate
    `Coincident1` → `list: "mates"`; a feature → `"features"`); `names_are_unique_per_list_only` (Review
    Focus 4: component, mate and feature all `Bracket1` → `Ok`); duplicates already in a document are left
    alone (moving or editing one of two legacy `Bracket1` components → `Ok`).
  - `tests/log.rs`: `decide` refuses two concurrent component inserts with one name
    (`Refusal::NameTaken { list: "components", .. }`).
  - `tests/wire.rs`: round trip of `change.rejected` with `list`; `list` of 0 or 201 characters, or not a
    string, is refused by `decode_server`; absent decodes as `None`.
  - `tests/vectors.rs`: vector `change.rejected.name_taken` (`code: name_taken`, `list: "components"`).
  - `tests/protocol_doc.rs`: the `change.rejected` sample carries `list: Some("features")`.
- [ ] **Step 2:** Run `cargo test -p oswx-core -j 2`. Expected: FAIL.
- [ ] **Step 3:** Implement; write the vector with `cargo test -p oswx-core --test vectors -- --ignored
  write_vectors`. `taken_name` matches `OpError::NameTaken { name, .. }` and returns the name as now.
  The core convergence's `rejected()` and `sim.rs` follow the new shapes (rename still only features
  until Task 7).
- [ ] **Step 4: Server tests** (`tests/assemblies.rs`): `two_components_with_one_name_clash` (two clients
  insert component `Bracket1` concurrently from one base → the second `name_taken`, the raw frame's `list`
  is `components`); the same for mates (`mates`); a feature clash carries `features`; a component and a
  mate both named `Bracket1` → both accepted (Review Focus 4).
- [ ] **Step 5:** The server sets `list` from the refusal in `answer_refused_as`; run the server suite and
  both convergence suites. Expected: PASS.
- [ ] **Step 6:** `docs/protocol.md`: "Names. Feature, component and mate names must each be unique within
  their list at the end of a change … A clash is refused `name_taken` with `list` naming the list; the
  client renames and resends."; the `change.rejected` row gains `list`? ("only with `name_taken`: the list
  whose names clashed, `features`, `components` or `mates`"); `name_taken` in the codes reads "a name in
  `features`, `components` or `mates`". `CHANGELOG.md`. Commit: `core: unique component and mate names;
  name_taken says which list`.

### Task 5: The list on the engine's `NameTaken` and in the wheel

**Files:**
- Modify: `crates/core/src/client/receive.rs` (`Event::NameTaken`, `taken_name`),
  `crates/core/src/client/tests.rs`, `crates/core/tests/common/sim.rs` (the event's new field)
- Modify: `crates/core-py/src/convert.rs`, `crates/core-py/python/openswx_collab_core/__init__.pyi`
  (`NameTakenEvent.list: str`), `crates/core-py/README.md` ("Contract for the app": rename in that list),
  `crates/core-py/tests/test_engine.py`
- Modify: `CHANGELOG.md`

**Interfaces:**
- Consumes: `OpError::NameTaken { list, name }`, `ServerMsg::Rejected.list` (Task 4).
- Produces (engine): `Event::NameTaken { list: Arc<str>, name: Arc<str>, rolled_back: Vec<RolledBack>,
  before: Value }`. `fn taken_name(&self, change: &Change, message: &str, list: Option<&Arc<str>>) ->
  (Arc<str>, Arc<str>)` returns `(list, name)`: first from re-applying the change to `confirmed` with
  `Rules::openswx()`; failing that, the rejection's `list` (else `"features"`) and the name from the
  message (as now). The engine still applies everything with `Rules::default()`.
- Produces (Python): the `name_taken` event dict gains `"list": str` (`features`, `components`, `mates`).

- [ ] **Step 1: Failing tests** (`client/tests.rs`): extend
  `name_taken_reports_the_name_and_the_document_before` with `list: "features"`; new
  `name_taken_on_components_and_mates_reports_the_list` (a component, then a mate, inserted by another
  client first → `list` `components`, `mates`, found by `taken_name`); new
  `name_taken_falls_back_to_the_frames_list` (confirmed not the judged document, so the re-apply finds
  nothing; the rejection carries `list: "mates"` and message `the name Coincident1 is taken` → `("mates",
  "Coincident1")`; without `list` → `"features"`).
- [ ] **Step 2:** Run `cargo test -p oswx-core client:: -j 2`. Expected: FAIL. **Step 3:** Implement
  (`sim.rs` binds the new field; renames stay feature-only until Task 7). Run again → PASS.
- [ ] **Step 4:** Python: `test_a_name_taken_refusal` asserts `ev["list"] == "features"`; new
  `test_name_taken_carries_the_frames_list` (a `change.rejected` frame with `list="components"` → the
  event's `list` is `components`); `decode_server` of that frame keeps `list`. Implement the binding,
  `.pyi` and README. Run `maturin develop -m crates/core-py/Cargo.toml && python -m pytest
  crates/core-py/tests`. Expected: PASS.
- [ ] **Step 5:** `CHANGELOG.md` (the wheel: `name_taken` events carry `list`). Commit: `engine: name_taken
  names its list, in Rust and Python`.

### Task 6: The assembly's per-user keys

**Files:**
- Modify: `crates/core/src/op.rs` (`PROTECTED`, `PROTECTED_PATHS`, `is_protected`,
  `without_protected_paths`; `Op::from_wire`), `crates/core/src/diff.rs`, `crates/core/src/lib.rs`
  (re-exports), `crates/server/src/content.rs` (`LOCAL_ONLY`, `without_local_keys`),
  `crates/server/src/room/locks.rs` (`lockable`)
- Modify: `crates/core-py/src/lib.rs` (module constant), `.pyi`, README
- Test: `crates/core/tests/{op.rs,diff.rs}`, `crates/core/src/client/tests.rs`,
  `crates/server/tests/assemblies.rs`, `crates/server/tests/hardening.rs`, `crates/server/src/room/locks.rs`
  tests, `crates/core-py/tests/test_engine.py`
- Modify: `docs/protocol.md` ("Turning collaboration on" › per-user keys; "Assemblies"), `CHANGELOG.md`

**Interfaces:**
- Produces (core, `op.rs`):
  - `pub const PROTECTED: [&str; 10]` = today's seven plus `"large_assembly_mode"`, `"mate_counter"`,
    `"active_alternate_position"`.
  - `pub const PROTECTED_PATHS: [&[&str]; 1] = [&["explode", "active"]];`
  - `pub fn is_protected(path: &[Arc<str>]) -> bool`: the first segment is in `PROTECTED`, or the path
    starts with an entry of `PROTECTED_PATHS`.
  - `pub fn without_protected_paths(at: &[Arc<str>], value: Value) -> Value`: `value` (found at path `at`)
    with every `PROTECTED_PATHS` entry under `at` removed (a persistent update; untouched parts shared).
  - `Op::from_wire` refuses (`OpError::Invalid("{path joined by .} cannot be changed")`): a `set`, `unset`,
    `insert` (its item's path is `list` + id), `remove` or `move` whose path `is_protected`; a `set` or
    `insert` at a strict prefix of a `PROTECTED_PATHS` entry whose value holds the rest of it (`set
    ["explode"] {"steps": [], "active": true}` → `explode.active cannot be changed`).
  - `diff` leaves alone, on both sides, every key whose path `is_protected` (at any depth, not only the
    top), and passes every value it emits through `without_protected_paths`.
- Produces (server): `content::LOCAL_ONLY: [&str; 8]` = today's five plus `large_assembly_mode`,
  `mate_counter`, `active_alternate_position`; `without_local_keys` also removes `PROTECTED_PATHS`
  (`explode.active`). `lockable` refuses any path that `is_protected`.
- Produces (Python): `openswx_collab_core.PROTECTED: tuple[tuple[str, ...], ...]` — each protected key as
  a one-segment path, then `PROTECTED_PATHS` (what openswx keeps locally and never expects from the server).

- [ ] **Step 1: Failing tests:**
  - `tests/op.rs`: for each new key, `set`/`unset` refused; `set ["explode","active"]`, `unset` of it,
    `set ["explode","active","x"]` refused; `set ["explode"]` with `active` inside refused, without it
    accepted; `set ["explode","steps"]` accepted; `is_protected` true/false table.
  - `tests/diff.rs`: `diff` of `{explode: {steps: [], active: false}, mate_counter: 1}` against
    `{explode: {steps: [s], active: true}, mate_counter: 9}` writes only `explode/steps`; `diff` from a
    document without `explode` emits `set explode {"steps": [...]}` with no `active`; Review Focus 5: a
    `before` holding `mate_counter: 3` and `explode.active` and an `after` without them → no ops.
  - `client/tests.rs`: `local_change` with only per-user keys changed → `None`.
  - `locks.rs` unit test: `lockable` refuses `["mate_counter"]` and `["explode","active"]`, allows
    `["explode","steps"]`.
- [ ] **Step 2:** Run `cargo test -p oswx-core -j 2`. Expected: FAIL. **Step 3:** Implement the core part.
  Run → PASS.
- [ ] **Step 4: Server tests:** `per_user_assembly_keys_are_dropped_at_creation` (an assembly created with
  all four → `GET content` has none of them, `explode.steps` kept); hostile in `hardening.rs`:
  `a_client_cannot_write_a_per_user_key` (each new key and `explode.active`, live → `invalid`, `explode
  .active cannot be changed` and so on; a `lock.acquire` on them is denied); Review Focus 5: a document
  whose initial content was written with `mate_counter` by `server.sql` keeps it after a client's edits.
  Implement `content.rs` and `lockable`; run the server suite → PASS.
- [ ] **Step 5:** Python: `PROTECTED` contains `("mate_counter",)` and `("explode", "active")`;
  `diff({...explode.active false...}, {...explode.active true...}) == []`; `local_change` with only
  `large_assembly_mode` changed returns `None`. Implement, run the wheel's tests → PASS.
- [ ] **Step 6:** `docs/protocol.md`: per-user keys are `rollback`, `active_config`, `display_state`,
  `journal`, `name`, `large_assembly_mode`, `mate_counter`, `active_alternate_position` and the nested
  `explode.active`; stripped at creation; clients never write them, nor `next_id` and `counters`; all are
  refused in operations, including a `set` above `explode.active` that would write it. "Assemblies":
  `configurations`, `display_states`, explode steps and `alternate_positions` are shared; positions in
  `components` (`x`) and the instance components a pattern or mirror makes are shared content written by
  the client that solved them, and other clients take them as given. `CHANGELOG.md`. Run both convergence
  suites. Commit: `core: an assembly's per-user keys, nested paths included`.

### Task 7: Convergence with nested pins, re-pins and solved positions

**Files:**
- Modify: `crates/core/tests/common/sim.rs`, `crates/core/tests/convergence.rs`,
  `crates/server/tests/convergence.rs`

**Interfaces:**
- Consumes: `Event::NameTaken.list` (Task 5), unique names (Task 4), subassemblies (Tasks 2–3).
- Produces (test-only, `sim.rs`):
  - `pub type Catalogue = Vec<(Arc<str>, Seq)>` (the `(document, seq)` pins edits may choose) and `pub
    catalogue: Catalogue` on `SimClient` (empty for a part).
  - `pub fn initial_assembly_json(catalogue: &Catalogue) -> serde_json::Value`: `features: []`, three
    components `k1` (fixed, `Base1`), `k2` (`Bracket1`), `k3` (`Bracket2`) with `ref`s from the catalogue
    and float `x`, one mate `m1` (`Coincident1`, `type`, `a: "k1"`, `b: "k2"`). Mates name components by
    id in the simulation (rewriting names after a rename is openswx's, plan B).
  - `pub fn random_assembly_edit(rng: &mut Rng, client: &mut SimClient) -> (Vec<Op>, BTreeSet<Path>,
    &'static str)`, chosen by `random_edit` when `live` has a `components` keyed list; the third value is
    the command label. Edits: `drag` (a component and every component joined to it through mates, not
    fixed ones, all moved by one delta: one change writing each moved `x`); `repin` (every component with
    the same pin as a random one, set to another catalogue pin, `version` dropped); `insert_component`
    (free name `Bracket<n>` from `live`, catalogue pin); `remove_component` (only one no mate or pattern
    names); `insert_mate` (free name `Coincident<n>`, two components, reads both); `pattern` (a feature
    `{type: "ComponentPattern", name: "LocalPattern<n>", seed, count}` with `count - 1` instance
    components carrying the seed's `ref`, `x = seed.x + i`, `derived: {pattern: <feature id>}`, reading
    the seed) and `pattern_count` (sets `count`, inserting or removing instances to match).
  - `SimClient::edit(ops, reads, command: &str, offline)` (the command label is passed in; `random_turn`
    passes `edit` for a part's edits and the label above for an assembly's).
  - `SimClient::rename(list, name, before)` renames in any of `features`, `components`, `mates` (free name
    `<name>-<n>` in that list), command `rename`.

- [ ] **Step 1:** Implement the simulation pieces above, and count per client: `drags`, `stale_drags`
  (a `drag` refused `stale`), `repins`, `patterns`, `renames_by_list: HashMap<Arc<str>, usize>`.
- [ ] **Step 2:** `crates/core/tests/convergence.rs`: `run(seed, Mode)` with `Mode::{Part, Upgrade,
  Assembly}`; new test `an_assembly_with_nested_pins_converges` (catalogue `p1@0..=3`, `p2@0..=2`,
  `s1@0..=2`, `s2@0`; no reference checks in the simulated server, as today). Invariants beyond today's:
  every client's `live`, `confirmed` and the head are equal (positions, instances and pins with them);
  names unique in `components`, `mates` and `features` of the head; no change in the log whose command is
  `rename` writes a path `components/*/x` (a client never writes positions in reply to others'). The runs
  did: a drag was stale, a component was re-pinned, a component name and a mate name were taken and
  renamed, a pattern was made.
- [ ] **Step 3:** Run `cargo test -p oswx-core --test convergence -j 2`. Expected: PASS (all three tests).
- [ ] **Step 4:** `crates/server/tests/convergence.rs`: `an_assembly_over_sockets_converges` (5 seeds):
  before the run, through REST and a `Live` client, two parts edited to heads 2 and 3, a subassembly S1
  on a part re-pinned once (states 0 and 1), and S2 on `S1@1`; the catalogue is their real
  `(id, seq)`s; the assembly is created with `kind: "assembly"` and `initial_assembly_json`. Invariants as
  the existing test plus Step 2's, `history_matches` at the end, and after `server.restart()` the welcome
  carries the same document and seq. The runs did: a drag was stale, a re-pin was accepted, a name was
  taken in `components` or `mates`.
- [ ] **Step 5:** Run `cargo test -p oswx-server --test convergence -j 2` five times in a row. Expected:
  PASS every time.
- [ ] **Step 6:** Commit: `convergence: assemblies with nested pins, re-pins and solved positions`.

### Task 8: Before you finish

**Files:** none new (fixes only, in the task whose code they belong to).

- [ ] **Step 1:** `cargo fmt --check`. Expected: no output.
- [ ] **Step 2:** `cargo clippy --workspace --all-targets -j 2 -- -D warnings`. Expected: no warnings.
- [ ] **Step 3:** `cargo test --workspace -j 2`. Expected: PASS (including both doc tests and both
  convergence suites).
- [ ] **Step 4:** `python tools/test_postgres_rust.py`. Expected: PASS (the migrations, the schema
  comparison, the backfill and every subassembly test on PostgreSQL).
- [ ] **Step 5:** `maturin develop -m crates/core-py/Cargo.toml && python -m pytest crates/core-py/tests`
  (a venv with pytest and msgpack). Expected: PASS.
- [ ] **Step 6:** The performance check once, since the room's checks changed: `cargo test -p oswx-server
  --release --test performance -j 2 -- --ignored`. Expected: PASS, numbers in line with
  `bench/results/README.md`.
- [ ] **Step 7:** Read `docs/protocol.md` "Assemblies" and the `CHANGELOG.md` 0.2.0 entries once against the
  spec's "Server: subassemblies" list (subassemblies, history, walk, limits, messages, `kind`, used-in,
  `reference.update`, deletion, unique names and `list`, per-user keys, shared positions). Commit any fix:
  `docs: client 2c server notes`.
- [ ] **Step 8:** The branch is ready to publish: no push, PR or release without the owner's go-ahead.
