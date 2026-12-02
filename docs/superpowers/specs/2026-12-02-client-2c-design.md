# Client rework 2c: cloud assemblies

Date: 2026-12-02. Status: draft for the owner's approval.

Builds on `2026-11-30-client-2b-design.md` (2b, merged as openswx-collab #27 and openswx #64, #65, #67),
`2026-11-29-client-2a-design.md` and `2026-11-25-collab-rebuild-design.md`. Where this document and those
differ, this one is newer.

## Intent

2a and 2b made cloud parts work like files in a synced drive. Assemblies are still local only: openswx
refuses to share or open one (three places in `collab/commands_collab.py`), the drive skips them when a
folder moves in, and copy out skips them too. The server has had cloud assemblies since plan 1b (components
point at a part's state by `ref`), but nothing uses them, and a component cannot point at another assembly.

2c makes assemblies first-class in the Cloud: create and open them live with others, offline once opened,
components pinned to a part's (or subassembly's) state with a clear prompt when that part moves on, local
assemblies moved in with their parts, and edit in context working on the cloud part. 2c ends project 2.

## Decisions with the owner (2026-12-02)

| Topic | Decision |
|---|---|
| What a component shows | It stays **pinned** to a state of its part. When the part changes, users get an **update prompt**; nothing moves by itself. |
| The update prompt | While an assembly is open, openswx checks each component's part on open and every few minutes (`/references`). A component whose part moved on gets a marker in the FeatureManager; a banner says "N parts have newer changes" with **Review** and **Update all**. Named versions are pushed at once by the server (`reference.update`); plain edits are seen at the next check. Updating changes the assembly for everyone and can be undone. Before updating, openswx loads the newer part and shows which mates would break. |
| Subassemblies | **On the server in 2c**: a component may point at an assembly document, with a cycle check (A cannot contain B if B contains A, at any depth), pins and update prompts as for parts. Server work, done first. |
| Creating and opening | New Assembly in a cloud folder. Opens live with others, and offline if opened before (each referenced part and subassembly kept on this computer at its pinned state). Adding a component offers parts and assemblies of the same organisation, pinned to their latest state. |
| Local assembly → Cloud | A move, as for parts in 2b: the assembly and every part and subassembly it uses from the Local roots go to the Cloud folder keeping their folder layout; local files go to the trash only once the server has them; references become pins to the new cloud documents; parts an earlier move already put in the Cloud are reused (from the move records), not uploaded again; a part whose file is gone, or that came from STEP (it lives only as the embedded copy), becomes a new cloud part made from that copy. Before anything moves openswx lists what will go; other local assemblies using those parts get the existing "Copy to Cloud instead / Move anyway" question. |
| Edit in context | The edit is made on the cloud part itself. Back in the assembly, the component you edited moves to your new state as one assembly change; others get the update prompt. |
| Cloud → Local | Only a plain copy: copy out writes an `.oswasm` and its parts, as copying out a part does now. Converting back further is not in 2c. |

## Goals

1. A cloud assembly can be created (New Assembly in a cloud folder, or a local assembly moved in), opened,
   edited live by several people, and opened and edited offline once it has been opened on this computer.
2. Components point at parts or assemblies of the same organisation, each pinned to a state; subassemblies
   nest, and the server refuses a cycle or a nesting deeper than its limit.
3. When a pinned part or subassembly moves on, the people in the assembly see it (marker, banner), review it
   with the mates that would break, and update one, some or all components in one undoable change.
4. Edit in context edits the cloud part, and returning re-pins the component in one change.
5. Moving a local assembly in takes its parts and subassemblies with it, once each, reusing what earlier
   moves put in the Cloud; copying a cloud assembly out gives a working local assembly.
6. The drive shows assemblies as a kind, with sync state; Sync issues, view-only mode and the agent
   commands cover assemblies as they cover parts.
7. Project 2's release: the release gate is cleared and openswx ships with cloud parts and assemblies.

## Non-goals

- Converting a cloud assembly back to a local one beyond a plain copy (decided).
- Components following a part's latest state automatically ("live" references). Pins only (decided).
- Prompts for parts nested inside a subassembly. A subassembly is updated in its own document, which then
  has a newer state for the assemblies above it to take *(author's call; see "Updates")*.
- References across organisations, or to a document in another server.
- Shared part libraries (the enterprise plan, project 4).
- Polling assemblies that are not open: a closed assembly in the drive does not say "updates available".
  *(Author's call.)*
- SolidWorks assemblies (`.sldasm`) moving in: they are imported first, as today.

## Anti-goals

- An assembly that changes because someone else edited a part. Only an explicit update moves a pin.
- A move that loses the only copy: no local file goes to the trash before every document of that move is
  acknowledged by the server (2b's rule, widened to the whole assembly).
- A rendering loop or a runaway fetch: no state can contain itself, nesting is bounded, and the client
  fetches each `(document, seq)` once.
- Saying more about a part than the user may know: a part one cannot open is a placeholder with nothing but
  what the assembly already holds (the id and seq), whatever the reason (missing, deleted, no access).
- Network calls under `APP.lock` (2a rule), including fetching part states for a remote change.
- A second assembly model: a cloud assembly is openswx's `AssemblyDocument`, with components filled from
  pinned states instead of files.

## Constraints

As 2a and 2b: openswx is Python 3.11+, one process, `APP.lock`, a local web page in pywebview, MCP uses the
same commands, ships on Windows, macOS and Linux via PyPI and PyInstaller. The server is the Rust server and
`docs/protocol.md`; `AGENTS.md` rules hold, in particular rule 1 (the server treats documents as data: it
reads a component's `ref`, as it already does, and nothing else of an assembly), rule 2 (all or nothing),
rule 4 (a hostile test beside each friendly one), rule 6 (404 for what you cannot open) and rule 8 (a
migration for SQLite and PostgreSQL). openswx work goes on a branch from openswx main in its own worktree.

What exists today (read on 2026-12-02):

- **Server.** An assembly is a document of kind `assembly` with keyed lists `components` and `mates`; a
  component has `ref: {document, seq, version}` and no `part` copy. A change that gives a component a pin
  it did not have is checked off the room's task (`assemblies::check_choices`): the document must exist,
  not be deleted, be a `part`, be in the organisation, be one the author can open, and have that state; any
  failure is one message (`no_part`). The journal locks the chosen rows (ascending id, with the documents
  of the batch) and refuses the record if one was deleted meanwhile (`PartGone`). `assembly_refs` holds
  the current `(component, part_id, seq)` set, rewritten whole when it changes. `GET .../references`,
  `GET .../used-in`, `reference.update` on a new named version, and 409 on deleting what assemblies use
  (single document, folder with contents, project) all exist and key on the document id, not its kind.
  At most 1,024 distinct documents chosen per change, 100,000 rows per assembly.
- **openswx.** `AssemblyDocument` components carry `name`, `part` (an embedded copy), `link` (an open
  document), `file` (a path relative to the `.oswasm`), `x`, `fixed`, `derived`; subassemblies are
  components whose `part` is an assembly dict. Mates, component patterns and mirrors name components by
  `name`; none of components, mates or assembly features has an `id`. `edit_in_context` makes the part an
  open linked document that every instance of it follows. The 2a/2b client (`collab/doc.py`, `patch.py`)
  is written for `PartDocument`. The drive knows the `assembly` kind but hides New Assembly in the Cloud,
  skips assemblies on move in and copy out, and runs the assembly check on parts moving in.
  `transfers.json` records every part move with the document id it got.
- **Release.** `openswx-collab-core` and server 0.2.0 are not published; openswx CI builds the wheel from
  a pinned openswx-collab commit. Only `0001_init.sql` exists, unreleased.

## Approaches considered

### The cycle check

| | How | Trade-off |
|---|---|---|
| **On pinned states, in the room's off-task check** (chosen) | A pin is to a state, and a state never changes. Choosing `Y@s` in `X` walks the tree of states `Y@s` pins (its nested assemblies at their pinned seqs, and theirs) and refuses if `X` appears in it, or if it is too deep. Needs the refs of any past state: a new table keeps each assembly's references with the seq range they held (`assembly_ref_history`). | The answer can never go stale, so nothing is locked and the journal does not re-check; concurrent changes in two assemblies cannot make a cycle (a state can only pin states older than itself). What it guards is exactly what openswx renders. One new table. |
| On the document graph, in the journal | Walk `assembly_refs` (current heads) inside the journal transaction, under a per-organisation lock row taken after the document rows. | Racy without the lock (A→B and C→D committed together can close A→B→C→D→A with neither seeing the other); the lock serializes every subassembly choice of an organisation in the journal; and it still lets A contain an *older* A through a pinned state, which is what rendering cares about. |
| Load pinned contents to walk | No new table: read each nested state with `snapshot::state_at` while walking. | Snapshot plus replay per nested state, from storage, off-task but slow for deep trees; a cache would be needed. |

A consequence of the chosen rule, accepted: two assemblies can each hold an *older* state of the other (B
pinned A before A took B). Neither renders itself; "Used in" shows each in the other; and updating either
to the other's newer state is refused, which the review says plainly ("this newer state of B uses this
assembly").

### Loading an assembly in openswx

| | How | Trade-off |
|---|---|---|
| **Resolve the whole pinned tree first, then build** (chosen) | Fetch every `(document, seq)` the tree needs (deduplicated, a few at a time, from a cache on disk first), then fill each component's `part` with its state and hand the assembly to the existing `AssemblyDocument` code. | The solver, rendering, BOM, drawings and edit in context work unchanged on embedded-copy-shaped data; offline is "is every state in the cache". The first open of a large assembly waits for the fetch (with progress). |
| Lazy: show boxes, fill in parts as they arrive | Render placeholders and rebuild as each part lands. | Faster first paint, but every consumer of components must handle "not yet", mates solve repeatedly, and agent commands see a half-loaded model. |
| Server sends the resolved tree | One REST call returns the assembly with every part inlined. | Large responses, no reuse of the per-state cache, and the server would have to understand nesting in content (rule 1). |

## Design

### Server: subassemblies

- **What a component may point at.** `check_choices` accepts a document of kind `part` **or** `assembly`
  (today `part` only), with every other check unchanged, then runs the walk below for each chosen
  assembly. `no_part` reads "there is no part or assembly you can use at that state". Columns keep their
  names (`assembly_refs.part_id` holds either kind; renaming would need a migration for nothing).
- **History of references.** New table `assembly_ref_history (assembly_id, component_id, document_id,
  document_seq, from_seq, to_seq NULL)`: a row holds a component's pin for the assembly's states `from_seq
  <= s < to_seq` (open-ended while current). The journal writes it with the record that changes the set
  (the same `Extra::AssemblyRefs` that rewrites `assembly_refs`, in the same transaction): rows of
  components removed or re-pinned get `to_seq` = the record's seq, new pins get a row from it. Document
  creation writes rows from 0. Indexed on `(assembly_id, from_seq)`. It goes with the assembly
  (`ON DELETE CASCADE`, and in the purge's batches as `assembly_refs` does). *(Author's call: a new table
  beside `assembly_refs`, not a replacement for it, so the current queries stay as they are.)*
- **The walk** (`assemblies::check_nesting`, off the room's task, after `check_choices` passes; also in
  document creation). For a change to assembly `X` that chooses `Y@s` with `Y` an assembly: breadth-first
  over states, starting at `Y@s`; for each state `D@t`, if `D == X` the change is refused; its nested
  assemblies are the history rows valid at `t` whose document is of kind `assembly` (a join on
  `documents`); each distinct `(document, seq)` is visited once. Refused when the tree is deeper than
  allowed or has more states than allowed. Reads are batched per level, so a walk costs at most a few
  dozen queries. Only states at or before the document's durable head are ever pinned (`check_choices`
  checks `seq <= head_seq`), and their rows are committed with them, so the walk reads final data.
- **No journal check, no new lock.** A pinned state's tree never changes, so the room's answer stays true;
  the journal keeps locking the chosen rows (now parts and assemblies) against deletion, as today. Lock
  order is unchanged.
- **What is not walked.** A component an undo, revert or restore brings back as it was is not checked
  today and needs no walk: its state was walked when it was first chosen in this same assembly, and that
  answer cannot change. Parts are leaves. Rows of a deleted assembly are walked until purged
  (conservative). *(Author's call.)*
- **Limits** *(author's call)*: nesting at most **16 levels** (an assembly holding only parts is level 1;
  choosing `Y@s` needs `Y@s`'s tree to be at most 15 deep); at most **4,096 distinct assembly states** in
  one walk. The existing limits stay: 1,024 distinct documents chosen per change, 100,000 components per
  assembly.
- **Messages** (`invalid`, as other reference failures): "component c: that assembly uses this one" for a
  cycle (including choosing `X` itself), "component c: that assembly is nested too deeply to use here", and
  "component c: that assembly is too large to check" for the state bound. These come only after the access
  check passed, so they say nothing about documents the user cannot open beyond what the tree of an
  assembly they can open implies. *(Author's call: distinct messages, since the user can open `Y`.)*
- **`GET .../references`** gives accessible documents a `kind` (`part` or `assembly`); everything else is
  as today and means the same for a subassembly (its named versions, its head). A document the caller
  cannot open, or that does not exist, stays `{id, accessible: false}` with no kind; a deleted one the
  caller could open is `accessible: true, deleted: true`, as today. Fetching a deleted document's content
  is 404 either way. Direct components only.
- **`GET .../used-in`** works on assemblies as on parts: the assemblies that use it directly.
  *(Author's call: direct only; the client walks up if it ever needs more.)*
- **`reference.update`** already goes to open assemblies pinning an older state of any document that gets a
  named version, so a named version of a subassembly reaches the assemblies above it. Unchanged; documented.
- **Deleting.** A document that assemblies use cannot be deleted, already for any kind; the 409 messages
  say "part or subassembly". Deleting a folder with contents or a project still ignores users that are
  deleted with it.
- **Migration** `0002_assembly_ref_history.sql`, SQLite and PostgreSQL alike: the table, its index, and a
  backfill from `assembly_refs` with `from_seq = 0`. The backfill is exact for what matters: before this
  release no component can point at an assembly, so the walk never meets a backfilled row. *(Author's
  call: a new migration rather than editing the unreleased 0001, because test deployments run it.)*
- **Unique names.** `Rules::openswx()` (`crates/core/src/apply.rs`), which the server's `decide` judges
  with, adds unique `name` in `components` and in `mates`, as for `features`: openswx names components and
  mates and refers to components by name, so two offline users inserting `Bracket-2` must clash. *(Author's
  call.)* What that takes, all in Plan A:
  - **Wire and engine.** Today `name_taken` and the engine's `Event::NameTaken {name, ...}` mean "a
    feature name". The refusal and the event gain the list that clashed (`features`, `components` or
    `mates`): a field on the `name_taken` reject in `wire.rs`, and `list` on `Event::NameTaken`, exposed by
    the wheel. Names are the builder's; `protocol.md` says it.
  - **What the client engine applies.** The client engine applies changes with `Rules::default()` (no
    uniqueness: `client/mod.rs`, `client/receive.rs`), and that stays: the server is the judge. It uses
    `Rules::openswx()` only in `taken_name`, to recover which name clashed by re-applying the refused
    change to its confirmed document; that call now also reports the list, so `Rules::openswx()` must hold
    the new rules for the engine to find the name. Nothing else in the engine changes.
  - **The client's rename** (openswx). On `NameTaken` for a component or mate, openswx renames the item in
    `before` and makes a new change, as it does for features today, and the rename rewrites every
    reference to the old name: for a component, the mates that name it, pattern and mirror seeds,
    `configurations` (suppressed lists, per-configuration values), `display_states`, explode steps and
    `alternate_positions`; for a mate, `configurations`' `mate_values`.
- **Per-user keys in an assembly** (core and protocol, Plan A). `PROTECTED` already holds `active_config`
  and `display_state` (top-level, for every document). For assemblies the per-user handling (stripped at
  creation, never written by a client, left alone by the client's diff) extends to `large_assembly_mode`,
  `explode.active` (a nested path: the handling grows from top-level keys to a few paths, by document
  kind) and the active alternate position, a new key (today `show_alternate_position` writes components'
  `x`; in a cloud assembly the shown poses are this user's view and are not written). The contents of
  `configurations`, `display_states`, explode steps and `alternate_positions` stay shared. *(Author's
  call.)*
- **`mate_counter` stops being shared.** Two offline users would both bump it. A new mate's name takes the
  next free number among existing mate names of its type ("Coincident4" after "Coincident3"), as feature
  names do; `mate_counter` joins the per-user keys for assemblies, kept in local files for older openswx.
  A clash that still happens is a `name_taken` on `mates`, handled as above. *(Author's call.)*
- **protocol.md** ("Assemblies"): a component may point at an assembly; the cycle and depth rules and
  their messages; `kind` in `/references`; `/used-in` and deletion for subassemblies; `reference.update`
  for subassemblies; unique component and mate names and the list in `name_taken`; the assembly's
  per-user keys; that positions in `components` are shared content written by the client that solved
  them. The doc tests keep it true.
- **Hostile tests** (`crates/server/tests/`, beside the friendly ones): choosing the assembly itself;
  A→B then B→A at the new state (refused) and at a state from before (allowed, and its update refused); a
  three-level cycle; concurrent A→B and B→A in two rooms, both orders, both rooms on one node and through
  the journal at once; nesting at 16 (allowed) and 17 (refused); a walk past 4,096 states; a subassembly in
  another organisation, in a project you cannot open, deleted, at a seq beyond its head (all one message);
  a subassembly deleted between the room's check and the journal (`PartGone`); an undo and a revert that
  bring back a subassembly component; deleting a used subassembly, a folder holding both the user and the
  used one, a project; `/references` and `/used-in` for a viewer who cannot open the subassembly; a
  client writing a per-user assembly key; `name_taken` on components and on mates. Both convergence suites
  gain components that re-pin and nest, and model positions as the client does (see "Solved positions"):
  a simulated client's change writes a set of component positions and, for a pattern, its instances; a
  client applying others' changes never writes positions in reply; concurrent drags of overlapping
  components clash on what they write; and every client ends with the same positions, instances and pins.

### openswx: the cloud assembly

- **The content.** A cloud assembly is `AssemblyDocument.to_dict()` in its cloud form: components, mates
  and assembly features get an `id` (the 2a id form, made by the client), and each component carries
  `ref: {document, seq, version}` instead of `part`, `file` and `link`. A pattern or mirror instance
  carries its seed's `ref` and is still made by openswx. `AssemblyDocument` keeps ids in local `.oswasm`
  files too (made on load when missing), so one model serves both. *(Author's call.)*
- **Loading.** Opening a cloud assembly: its own content comes from the store or the welcome, as for a
  part. Then, outside `APP.lock`, the client resolves the pinned tree: every component's `(document, seq)`,
  and for each subassembly state its components, recursively, deduplicated, at most 8 fetches at a time
  (`GET /api/documents/{id}/content?seq=`), with blobs fetched as 2a does. Each state is written to the
  **state cache** on disk as it arrives. Then, under the lock, each component's `part` is filled with its
  state (a subassembly's components filled the same way) and `load_dict` runs as for a local assembly.
  Progress shows while fetching; a large assembly can open in `large_assembly_mode` as today.
- **The state cache** (per server, beside the stores): `(document, seq)` → content, immutable, so never
  refreshed. Blobs in a content-addressed folder shared by the cache. States used by an assembly that has a
  store on this computer are kept; others are trimmed oldest first past a size cap (1 GB, a Preferences
  value). *(Author's call.)* A 404 for a state removes it from the cache (access ended or the document is
  gone: as a store is removed in 2a), except for a document `/references` reports as deleted and
  accessible (below).
- **Deleted but pinned.** A component can still point at a deleted document (a revert or restore brought
  it back; deleting a used document is refused otherwise). `/references` says `deleted: true` when the
  user could open it; its content is 404. If the state is in the cache, openswx shows it from there with a
  "Deleted" marker and keeps it cached while pinned; otherwise the placeholder below. *(Author's call.)*
- **Placeholders.** A state that cannot be had (404, whatever the reason; or offline and not cached) shows
  as a placeholder component: a small marker at its transform with "Not available" and, for 404, "This part
  is not available to you"; its mates show as failing but stay; it can still be moved, renamed or removed
  (the server allows that without access). Offline-and-not-cached says "Not on this computer".
  *(Author's call.)*
- **Solved positions** *(author's call)*. A component's `x`, and the instance components a pattern or
  mirror makes, are shared content. Only the client that makes a change solves, and its change carries the
  positions that solve produced and any instances it made or removed. A client applying a remote change
  takes positions and instances as given: it does not re-solve or regenerate on its own account, so its
  document matches `live()` and its next diff sends nothing back. It solves again only when its own user
  makes a change (and that change carries what moved). A drag sends one change at its end carrying every
  position the drag's solve moved; it locks what it will write (the dragged component's `x` while
  dragging, and the change is judged on everything it writes). Mate status shown to a client that applied
  a remote change is computed from the positions as given, without moving anything.
- **Live editing.** The 2a client (`DocClient`, the hook, the applier, `patch.py`) is generalized from
  `PartDocument` to either kind: paths into `components`, `mates` and `features` patch the assembly in
  place, with positions taken as given (above). `reads`: adding or editing a mate reads the components it names; a pattern
  reads its seeds. Locks work on `["components", id]` as on features (dragging a component locks it).
  **A remote change that re-pins a component**: the network fetches the new states into the cache before
  handing the frame to the applier, as it fetches blobs (never under `APP.lock`); a rollback only goes back
  to states that were already shown, so it is always cached. Presence, the People pane, history and
  revert work as for parts.
- **Inserting a component.** Insert Component in a cloud assembly lists parts and assemblies of the same
  organisation (the drive's Cloud tree), pinned to their latest state (`head_seq` from the listing, or the
  part's confirmed seq when it is open here). It leaves out the assembly itself and, for assemblies, those
  whose latest state the client already knows uses this one; the server decides. Offline, only documents
  kept on this computer are offered, pinned at their last known confirmed state. A local file cannot be
  inserted into a cloud assembly: it says to move it to the Cloud first. *(Author's call.)*
- **A refused change** (a part one cannot use, a cycle, too deep, a name clash) rolls back as in 2a, with
  the server's message, and becomes a Sync issue like any refusal. Apply again works on assemblies (it
  diffs base → copy of the assembly's content).
- **View-only**, with 2b's banner and hidden tools: the role is viewer; the server says `read_only`; the
  assembly's format is newer; changes are held; **or a pinned state is a part or assembly of a newer
  format** ("Contains a part made with a newer openswx: update to edit"), as `has_newer_parts` does for
  local assemblies today. A viewer sees the update banner without Review and Update all.

### Updates

- **Checking.** On open, after a reconnect, and every 5 minutes while open, openswx calls `GET
  .../references` (one call, direct components only). `reference.update` triggers the same call at once.
  The call happens off `APP.lock`; the result is kept with the open assembly (and in its store, so offline
  shows the last known state with "as of <time>"). *(Author's call: 5 minutes.)*
- **Showing.** A component whose document has `newer_edits` or `update_available` gets a marker in the
  FeatureManager (a different one for a named version); the banner counts components by document: "3 parts
  have newer changes". A subassembly counts like a part. Components the user cannot open never count.
- **Target.** Update takes a component to the **latest state** (`head_seq`); Review also offers the latest
  named version where that is newer than the pin ("Rev C"), and leaving a component as it is.
  *(Author's call.)*
- **Review** (a panel beside the tree):

  ```
  ┌ Newer changes ───────────────────────────────────────────────┐
  │ ☑ Motor mount   pinned Rev A (seq 41) → latest (seq 58)      │
  │                 17 changes · by AL, SK · 2 h ago   [History] │
  │                 ⚠ 1 mate would fail: Concentric3             │
  │ ☑ Base plate    pinned seq 12 → Rev B (seq 20) ▾             │
  │                 ✓ all mates still resolve                    │
  │ ☐ Gearbox (sub) latest uses this assembly: cannot update     │
  │                                                              │
  │              [Cancel]   [Update 2 components]                │
  └──────────────────────────────────────────────────────────────┘
  ```

  Opening Review fetches each target state (as loading does, off the lock, cached), rebuilds the part,
  resolves every mate that names one of its components against the new geometry and solves; the panel
  lists mates that would fail. "History" opens `GET .../history?after=<pinned>&before=<target + 1>`.
- **Updating** is one change to the assembly: each chosen component's `ref` set to its target (`version`
  set to the version's name where the target is a named one), all instances of that document at the same
  pin together *(author's call)*. It is undoable, and goes through the engine like any edit. Mates that
  fail are left failing (as a local refresh does), never deleted. **Update all** opens the same check
  first and asks only if mates would fail; otherwise it updates at once.
- **Nested parts.** A subassembly's own components are updated in the subassembly (opened from its
  component: Open Subassembly), whose new state then shows as an update in the assemblies above it. The
  review of a subassembly shows how many of its own components have newer changes, as a hint.

### Edit in context

- `edit_in_context` on a cloud component opens the part's cloud document live (2a's `DocClient`, from the
  pinned state's document: the editor sees the part's **latest** state, with the other components around it
  at their pins) and makes it active. Edits are ordinary changes to the cloud part. A part the user may only
  view opens view-only; a subassembly is edited by opening it, as today.
- While editing, that component (and the instances pinned to the same state) shows the live part.
- `return_to_assembly` re-pins those components to the part's state that includes the user's edits: once
  the user's last change to the part is accepted, its seq (the part's confirmed head then). That is one
  assembly change, undoable; others get the update prompt in assemblies that use the part. If the edits
  are not yet accepted (offline, or waiting), the component keeps showing the live part with "Your edits
  will be used once sent", and the re-pin is made when they are accepted. No edits: nothing changes.
  *(Author's call: instances at the same pin move together, as they follow the open part today.)*
- **A pending re-pin survives closing and restarting** *(author's call)*. It is recorded in the
  assembly's store: the component ids, the part, and the local change ids of the part it waits for. It is
  made when those changes are accepted, by whichever openswx has the assembly open then (it reads the
  part's store for their seqs), or at the assembly's next open. If one of them is refused, the re-pin is
  dropped (the refusal is the part's Sync issue). If the components were removed or re-pinned by someone
  meanwhile, the re-pin is dropped for them.

### Offline and sync state

- An assembly opened once is available offline when its own store and every state of its tree are on this
  computer. Edits offline queue as for parts; re-pins offline are possible only to states in the cache
  (Update needs the server, so it is disabled offline, with a tooltip).
- Sync states in the drive and status bar, as for parts, plus **Partly on this computer** (the assembly's
  store is here but some states are not: it opens online, or offline with placeholders). *(Author's call.)*
- Sync issues cover assemblies with no new kinds: refused changes, held queues, kept copies, failed moves
  (a failed assembly move is one entry listing what was and was not created).

### The drive

- Assemblies are a kind in both roots with their own icon; New Assembly is shown in cloud folders and
  creates an empty cloud assembly there (`kind: "assembly"`) and opens it.
- Open, rename, move, delete and Recent work for cloud assemblies as for parts. Deleting a used part or
  subassembly shows the server's 409 (the assemblies one can open, and "others in projects you cannot
  open").
- A local folder moved in now moves its assemblies too (below), each part once however many assemblies in
  the folder use it. *(Author's call.)*

### Moving a local assembly in

1. **Gather.** Read the `.oswasm` (`referenced_files`, recursively for subassembly files) and its
   components: for each, the resolved `file` if it exists and lies in a Local root; else the embedded copy
   (file gone, or an imported part); a file outside the Local roots is uploaded from the file but not
   trashed. Each distinct file or copy is one document. *(Author's call for files outside the roots.)*
2. **Reuse** *(author's call, from `transfers.json`)*. A part an earlier move put in the Cloud (source path
   → document id) is reused, pinned to that document's latest state, if the document still exists and the
   user can open it; otherwise it is made again from the embedded copy. A part an earlier 2b **copy** put
   in the Cloud counts too, when the local file still has the bytes recorded at that copy (its SHA-256):
   the cloud part is reused, pinned to its latest state, and, this being a move, the local file goes to the
   trash at the end with the rest. If the file changed since the copy, openswx asks per file: **Use the
   cloud part** or **Upload this file as a new part**. Reuse pins the latest state, which may differ from
   the embedded copy (and from the file), so mates may resolve differently.
3. **Confirm.** openswx lists what will go (assembly, subassemblies, parts; which are new, reused (saying
   that a reused part comes in at its latest cloud state, which may differ from this assembly's copy), or
   made from an embedded copy; where each lands) and runs 2b's assembly check over the parts that will leave
   their files; other local assemblies using them get "Copy to Cloud instead / Move anyway". Copy keeps
   every local file, the moved assembly included. Unsaved changes to the assembly or a part it uses are
   saved first (asked). *(Author's call.)*
4. **Layout.** Files keep their layout relative to the deepest folder they share within their Local root;
   the target cloud folder stands for that folder. Files from another Local root go into a folder named
   after that root; parts made from embedded copies go beside the assembly that holds them. *(Author's
   call.)*
5. **Upload bottom-up.** Folders first; then parts (2b's path, blobs included); then subassemblies, deepest
   first, each with its components' refs set to the new or reused documents' states (seq 0 for a document
   just made); then the top assembly. Each is a record in `transfers.json` (with a hash of its content, so a
   retry adopts what a lost answer made, as 2b does), plus one record for the assembly move mapping every
   source to its document.
6. **Trash.** Only when the top assembly is acknowledged do the moved files (the assembly, its
   subassemblies, the parts that left their files) go to the system trash, together. A failure partway
   trashes nothing, leaves a failed move in Sync issues, and a retry continues from the records. An open
   assembly that was moved reopens as the cloud assembly.
7. `collab_enable` on an open assembly does the same with Copy to Cloud semantics (nothing trashed), as it
   does for parts.

### Copying a cloud assembly out

Into the chosen local folder, a new folder named after the assembly holding the `.oswasm`, each subassembly
as `.oswasm` and each part as `.oswprt`, one file per document (instances share it; two pins of one
document at different states get "(2)"), with large data restored from blobs. Components get `file`
(relative) and the embedded `part` copy, as a saved local assembly has. States come from the cache, else
the server; offline, what is cached. A state not available is left as a missing component and listed in
the result. The cloud assembly is untouched. *(Author's call: one folder, Pack and Go style.)*

### Agent commands

- The three assembly refusals in `commands_collab.py` go; `collab_enable`, `collab_open` and the status
  commands take assemblies.
- `files_move` and `files_copy` handle assemblies as above, with the `confirm_assemblies` answer extended to
  list what will go; `files_new` (or its equivalent) makes assemblies in the Cloud.
- `insert_component` and `replace_component` accept a cloud document id (with optional `seq` or
  `version`) in a cloud assembly.
- New: list the components with newer changes (the review's data, mates that would fail included), and
  update components (`all`, or names, with a target). Names are the builder's.

### Performance bounds

- At most 8 state fetches at a time per server; each `(document, seq)` fetched once per process and then
  read from the cache; the walk on the client stops at the server's limits (16 levels, 4,096 assembly
  states). *(Author's call.)*
- No network under `APP.lock`: tree resolving, the references check, review fetches and remote re-pins all
  fetch first and take the lock only to change the open assembly.
- Rebuilding parts costs what opening a local assembly with the same embedded copies costs today; each
  distinct state is rebuilt once and shared by its instances.
- One `/references` call per open assembly every 5 minutes. A target: a 300-component assembly of 60
  distinct parts opens from a warm cache as fast as the same local assembly, and from cold in under 10 s on
  a normal connection *(author's call; measured, not a gate)*.

### Review focus (risky inputs)

- Hostile refs: a `ref` naming a document in another organisation, one the author cannot open, a deleted
  one, a seq beyond the head, a negative or float seq, the assembly itself, a 33-character or zero-character
  id, more than 1,024 distinct documents: all refused, one message for the access-like ones.
- Cycles made by concurrent changes in two assemblies, in two rooms and in one journal batch; a cycle
  through an older state; a revert or restore bringing back a component (no new walk, still safe).
- Deep nesting at the limit and one past it; a walk over the state bound; a wide subassembly used many
  times (deduplicated by state).
- A part deleted or access removed mid-load (404 during the tree fetch → placeholder, no retry loop); a
  part deleted between the room's check and the journal (`PartGone`).
- Duplicate component and mate names from two offline clients (`name_taken` naming the list, renamed by
  the client with every reference rewritten); a client writing a per-user key or `mate_counter`.
- Two clients solving: a remote change applied must not make the receiver send positions back; two
  concurrent drags of components joined by mates.
- A pending re-pin across a restart, with its part edits refused, or its components removed meanwhile.
- A remote re-pin to a state the client cannot fetch (placeholder; the change still applies).
- A move in interrupted at each step (nothing trashed; retry adopts what exists, never duplicates); a part
  used by two moving assemblies (one document); a move whose reused part was deleted since.
- Edit in context offline, then return; the part refused the edits (the re-pin is not made; the issue is
  the part's).

### Tests

- **Server:** the walk's unit tests; the hostile list above; the migration on both databases (the schema
  comparison); `protocol.md`'s doc tests; both convergence suites with nesting and re-pins; the
  performance test once, since the room's checks change.
- **Engine and wheel:** the new unique-name rules in `decide`; `NameTaken` with its list for features,
  components and mates (and `taken_name` finding it); per-user assembly keys left alone by the diff and
  refused in operations; the wheel's tests.
- **openswx unit:** content round trip local ↔ cloud form (ids, refs, derived instances); tree resolving
  with dedupe, limits, 404s and offline; the state cache's keep and trim; patching assemblies; review's mate
  check; update and undo; positions taken as given (no re-solve, nothing sent back); the rename after
  `name_taken` rewriting every reference; edit in context and its delayed re-pin across a restart; move in
  with reuse of moves and of unchanged and changed copies, embedded copies,
  layout, failure at each step and retry; copy out.
- **Live** (the `collab` CI job, real Rust server): two clients editing one assembly; a re-pin seen by the
  other; a named version pushing `reference.update`; update all with a failing mate, then undo; a
  subassembly and a refused cycle; a viewer; offline open and edit; a local assembly moved in with a reused
  part; edit in context; copy out offline.
- **UI** (`tests/ui/`): the update banner and review panel, markers in the tree, placeholders, New Assembly
  in the Cloud, the move-in confirmation.

### Release

- 2c ends project 2. The release gate stands: `openswx-collab-core` and server **0.2.0** are published
  (PyPI, binaries, image) before openswx is released; then openswx drops `.github/actions/collab-core` and
  pins `openswx-collab-core>=0.2`.
- **The plans end with everything ready to publish, not published.** Publishing (server 0.2.0, the wheel
  on PyPI, binaries, the image, then openswx) is a separate step done only on the owner's go-ahead.
  openswx's release waits for all of 2c (Plans A to C). *(Author's call.)*
- **The server work of 2c goes into 0.2.0** *(author's call)*: 0.2.0 is unreleased, protocol 2 has no
  client in users' hands, and openswx 2c needs subassemblies; releasing 0.2.0 without them would make the
  first protocol 2 server one that openswx's first protocol 2 release cannot fully use.
- After the release: the Python server, its tests, CI and the `v0.1.*` path can go once openswx no longer
  installs `openswx-collab-protocol` (the owner's "clean it up afterwards").

## Plans

1. **Plan A: server, engine and wheel** (openswx-collab). Subassemblies in `check_choices`, the history
   table and its migration, the walk and its limits, messages, `/references` `kind`, deletion messages, the
   unique-name rules, the list in `name_taken` (wire, `Event::NameTaken`, `taken_name`, the wheel), the
   assembly's per-user keys and `mate_counter`, `protocol.md`, `CHANGELOG.md`, hostile and convergence
   tests (with solved positions modelled). One PR. Merged first; openswx's CI pin moves to it.
2. **Plan B: cloud assemblies in openswx.** The cloud form and ids, solved positions taken as given, mate
   names from the next free number, the rename after `name_taken`, the generalized `DocClient` and patching,
   tree resolving and the state cache, placeholders, view-only, Insert Component, the update check, markers,
   banner and review, edit in context with its recorded re-pin, the drive (New Assembly, sync states), agent commands. May land as
   two PRs (B1: open, edit, update; B2: below) if it grows.
3. **Plan C: moving in and copying out** (openswx). The assembly move with reuse, layout and records; copy
   out; folder moves with assemblies. After B, since it creates and opens cloud assemblies.
4. **Release**: on the owner's go-ahead only, publish 0.2.0 and the wheel, then openswx (after A to C).
   *(Author's call: three plans, in this order.)*

## Left to the builder

Names of commands, modules, tables' columns, frames' fields and messages beyond those fixed above; the
cache's layout; the panel's exact look; batching of the walk's reads; how `DocClient` is split between
kinds; the marker icons; whether Plan B is one PR or two.
