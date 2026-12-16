# The work queue after 0.2.0

Written 2026-12-15 from the owner's notes (plan-1c-carried, client-2a/2b/2c follow-ups, enterprise decisions,
shared part libraries, flaky CI tests), `docs/superpowers/plans/2026-11-27-enterprise-seam-gaps.md` and
`2026-11-25-rebuild-1a-carry-forward.md`, each item checked against the code at `origin/main` ccc20ca
(openswx-collab) and `origin/main` 62e190f (openswx) on that day.

Sizes: **S** an hour or two, **M** one to three days, **L** a week or more. "Planned" names the plan written in
this run; items without one wait for a plan of their own.

## Recommended order

1. **Server follow-ups** (openswx-collab; planned: `plans/2026-12-15-server-follow-ups.md`). Small, independent,
   low-risk; unblocks Dependabot (PR 35 is red), drops the last cargo-deny ignore, and removes the flakes that
   would make project 3's long tests untrustworthy.
2. **Project 3a: nodes, live leases and the Bus seam** (openswx-collab; planned: spec
   `specs/2026-12-15-several-machines-design.md`, plan `plans/2026-12-15-several-machines-3a.md`). Everything
   multi-machine stands on knowing which node is alive and on cross-node events having one path.
3. **Project 3b: forwarding and cluster-wide sign-in limits** (WebSocket and room-bound REST to the holder;
   online lists across nodes; spec D10's limits in the shared database). Plan from the same spec after 3a lands;
   D10 does not depend on 3a's forwarding and may go first as its own PR.
4. **Project 3c: drain, crash takeover, PostgreSQL Bus, journal back-off, the takeover time** checked by a
   two-node test and a loadgen run. Plan after 3b.
5. **Housekeeping: purge of single deleted documents and the unreferenced-blob sweeper** (openswx-collab). Needed
   before any storage quota (project 4) and free-edition users already pay for space they cannot free; after
   project 3 because both must be safe with several purgers running.
6. **Basic shared part libraries, server** then **openswx**. Free; after project 3 so its new org-scope
   references are built once on the multi-node room model. (Owner question 1 asks whether it should go first.)
7. **openswx client follow-ups** (openswx), one plan, whenever the openswx release is being prepared: they are
   polish, none blocks a release.
8. **Project 4** (private crate), starting with the Extensions seam gaps 1-12 in the public server, then SSO/SCIM,
   audit + console, Stripe, library extras. Needs owner answers (license keys, pricing, regions) first.

Awaiting the owner, in no order: releasing openswx; removing the Python 0.1.x line; the Pi leftovers.

## Server follow-ups (openswx-collab)

| Item | Still applies? (how checked) | Size | Deps | Planned |
|---|---|---|---|---|
| `deny.toml` ignores RUSTSEC-2026-0459 (bundled SQLite via sqlx-sqlite 0.8) | Yes: `deny.toml` still has it; `Cargo.lock` has libsqlite3-sys 0.30.1. sqlx 0.9.1 is out (MSRV 1.94; libsqlite3-sys `>=0.30.1, <0.41`, resolves 0.40.0). 0.9 makes `query*()` take `SqlSafeStr` (56 dynamic call sites, mostly tests), auto-escapes `PgConnectOptions::options` (`postgres.rs:244` escapes by hand today) and changes the `Migrate` trait | M | none | follow-ups Task 2 |
| Dependabot PR 35 (9 bumps incl. tokio-tungstenite 0.30, rustls 0.23.48) is red | Yes: CI run 49051714673 fails clippy on `tests/email.rs:781`, `rustls::crypto::ring::default_provider` deprecated in 0.23.48 ("no support for post-quantum algorithms") | S | none | follow-ups Task 1 |
| `storage_s3::an_upload_whose_parts_are_held_up_holds_no_more_than_it_is_charged` is timing-based | Yes: still counts "blocked" from a 500 ms `reserve()` timeout (`storage_s3.rs:743`) | S | none | follow-ups Task 5 |
| `email.rs` uncertain-reset test: add a `commit_then_fail` case; `fail_commit(false)` right after the confirm | Yes: `an_uncertain_reset_keeps_the_sign_in_counts` has only `fail_commit` and switches it off after a login | S | none | follow-ups Task 3 |
| `KeyedList::updated` re-allocates the key; no `items.len() == order.len()` check | Yes: `value.rs:139` builds `Arc::from(id)` | S | none | follow-ups Task 4 |
| `Index::from_wire` does not limit segment length or refuse `~` segments (1a carry-forward) | Yes: `node_from_wire` takes any string segment | S | none | follow-ups Task 4 |
| Flake: `deletion::a_big_deletion_delays_nobody_elses_journal` (1.1 s > 1 s bound, Windows, run 49044711549) | Yes: wall-clock bound `slowest < 1 s` at `deletion.rs:217` | S | none | follow-ups Task 6 |
| Flake: `hardening::a_batch_that_times_out_tells_nobody_and_the_resend_is_written` (4410 on the resend, Windows) | Yes: the journal's 300 ms batch timeout also applies to the normal batches after the hang | S | none | follow-ups Task 6 |
| Flake: `convergence::an_assembly_over_sockets_converges` seed 2, a re-pin refused `invalid` "with no cause in the log" (macOS, run 49045016028) | Yes: new since 0.2.0's branch; cause unknown (server, engine or the sim's `explained`) | M | none | follow-ups Task 7 |
| PostgreSQL-suite timing bounds (deletion 3 s marking, 2 s busy; journal `a_busy_organisation...`; the 2,200 ms serving-stop bound) | Watch only: none failed in the last 40 rust.yml runs | - | - | no (widen when one flakes) |
| Other plan-1b timing tests in flaky-ci-tests.md | Watch only: none failed since PR 29/30 | - | - | no |
| In-order answer in the duplicate-refusal path; undo answered `invalid` instead of `too_old` | **Done** in PR 27 (`room/change.rs:693` comment, 2b server plan Task 2) | - | - | - |
| 1a carry-forward server items (three-state dependencies, cost bounds, journal paths, `try_between` only, PostgreSQL baseline, `KeyedList::iter`, `Pos` property test, `path::from_wire` restating the rule, loadgen dirty flag) | **Done** (`Known::Unknown`, journal.rs "Cost bounds", `pos.rs` proptests, `bench/results/rust-0.2.0-dev-postgres/`, `loadgen` `-dirty`) | - | - | - |
| `bench/results/README.md` over-long lines | Cosmetic; tables make most of them | S | - | no |
| Per-document journal back-off (a document that keeps coming back `Unknown` reloads at once each time) | Yes: no back-off in `journal.rs`/`room/` | S | 3a | project 3c |
| Purge of single deleted documents ("lone documents": `DELETE /documents/{id}` only marks; rows and snapshots stay for ever) | Yes: the purger handles projects and organisations only (`purge.rs`) | M | 3c | own plan (5) |
| Sweeper for unreferenced blobs (seam gap 10) | Yes: nothing removes a blob no document refers to | M-L | 3c | own plan (5) |
| Per-org upload memory and the slow-hold residual | Yes (paid tier) | M | 4 | project 4 |
| 10k connections, p99 < 20 ms on PostgreSQL (SQLite 23 ms at half size) | Not measured since 0.2.0 | M | 3c | measure after 3c |
| Sign-in, OAuth-start and reset rate limits are per process (`routes/auth.rs`, `routes/oauth.rs` `Limits`) | Yes (in-memory `security::RateLimit`). Owner: not acceptable per node; cluster-wide limits per account first, per network second, spraying alarm, no lockout (spec D10) | M-L | 3a | project 3b (spec written) |
| Python 0.1.x line (`server/`, `tests/`, `protocol/`, `spike/`, Python CI, `v0.1.*` release path) | Yes; openswx no longer installs `openswx-collab-protocol` (PR 71) | M | openswx release | **awaiting owner** |
| Pi `duke@dukerpi` leftovers (oswxtest containers, volumes, 0.1.1/0.1.2 images) | Not checked (needs the Pi) | S | - | **awaiting owner** |

## openswx client follow-ups (openswx)

Checked against openswx `origin/main` 62e190f. All are polish or rare races; none blocks a release.

| Item | Still applies? (how checked) | Size |
|---|---|---|
| "out of date" in status for a diverged part | **Done** (`syncstate.word(out_of_date=...)`, `doc.py:2246`) | - |
| Refused-upload hold persisted across restarts | **Done** (`doc.py:45`: the hold is kept in meta.json) | - |
| Blob file cleanup | **Done** (`blobs.py:276`) | - |
| `collab_enable` holding `APP.lock` during uploads | **Done** (`commands_collab.share_part` uploads without the lock) | - |
| `can_undo/can_redo` from the engine | **Done** (`doc.py:2259`) | - |
| `test_collab_cloud_home.py` stop/start without `finally` | **Done** (`finally` at lines 36, 157) | - |
| SHA-1 in main-line code (session.py, recovery.py, cache.py, core/document.py) | Yes (6 uses); none is security use, but CodeQL flags them; changing cache keys invalidates caches once | S |
| `copies._safe` keeps Windows device names (`con`, `nul`, `com1`...) | Yes (`copies.py:39`) | S |
| N2: `collab_disable` with a pending re-pin keeps components on the stale copy | Not checked | S |
| Re-pin lost when the assembly's client is gone: only a log line | Not checked | S |
| Close-then-reopen races (old detach drops new socket; edit in context fails ~1 s after close; a never-pumped part never closes) | Partly fixed (26eafe8); rest not checked | M |
| `fbOpenEntry` homeHide race (product code) | Not checked | S |
| Speed: meta.json fsync per answer batch under APP.lock; `_state_here` loads a closed engine under the lock; `_missing_states` up to 5,000 checks per row | Not checked | M |
| Update marks keyed by component name; local edit-in-context uses tab names | Not checked | S |
| Small: New Assembly hidden not disabled offline; watched ids leak (cap 10,000); `edit_cloud_in_context` on a pinned non-part; conditional `collab_apply_repins` in tests | Not checked | S |
| Tests that fail only when run alone (B1 list + `test_new_assembly_in_a_live_cloud_folder...`) | Not checked | S |
| Plan C: hostile test for `data_sha`/`content_sha` from transfers.json; `files_copy` GET under APP.lock; two lost answers within FIND_SLACK adopting the earlier top; plan C Task 10 Step 1 text vs ruling 2 | Not checked (the plan text fix is in this repo: `plans/2026-12-02-client-2c-move.md`) | S-M |
| 2b: drag and drop untested on WKWebView/WebKitGTK; assemblies written by other tools during a move; narrow crash/swap races | Not checked | M |
| 2c plan A carry: a rename remade after a refused undo of a foreign item is refused `invalid` and the undo lost | Unknown: no engine test names it (`crates/core/src/client/tests.rs`); check plan B Task 6's outcome first | S |
| Engine minors from 2c A: `diff` moves another client's tied item; doomed re-pin rollback costly on a big queue | Not checked | S-M |
| Release openswx with collab 0.2 | - | **awaiting owner** |

## Project 3: several server machines (openswx-collab)

Spec: `specs/2026-12-15-several-machines-design.md` (this run). Split into three plans:

| Plan | Content | Size | Deps | Planned |
|---|---|---|---|---|
| 3a | `nodes` table and heartbeat; a node fences itself when its heartbeat lapses; leases held by a live node are refused, released on unload and stop; startup guard (one node on SQLite, or without a cluster secret); `Bus` trait, `LocalBus`, every cross-node effect through `Cluster` | L | follow-ups (flakes) | **yes** |
| 3b | Forwarding a document WebSocket to the holder (one hop, cluster secret); room-bound REST (restore, format upgrade) to the holder; online lists from other nodes; D10: sign-in, OAuth-start and reset limits in the shared database (per account, per network, consecutive-failure ceiling of 100, known networks, spraying alarm in `/metrics`) | L | 3a | no |
| 3c | `PgBus` (LISTEN/NOTIFY); drain (ready 503, release, close 4410); crash takeover test with two nodes on PostgreSQL; per-document journal back-off; purger safe on several nodes; docs and deployment (compose with two nodes behind a proxy); loadgen two-node run | L | 3b | no |

## Basic shared part libraries (free; openswx-collab then openswx)

Decided: free basic (an organisation library you can import into and reference across projects), paid extras
later. Needs its own spec (org-scope documents or a library project kind; access for every org member; assembly
references across projects; `/references` and the 404 rule across projects; bulk import in openswx). Size L
(server M-L, openswx L). Not planned in this run.

## Project 4: enterprise (private crate via `Extensions`)

| Piece | Size | Deps |
|---|---|---|
| Public seam gaps 1-12 (`plans/2026-11-27-enterprise-seam-gaps.md`): DB handle, sign-in hooks, public sessions API, request filter + handshake hook, richer refusal, hook context, more hooks, lossless audit outbox, service API, storage count + sweeper, `tick`, per-route body limits | L (each S-M) | 3c; gap 10 needs the sweeper (order 5) |
| SSO (OIDC, SAML) enforced + SCIM | L | gaps 1-6, 9; real IdP test accounts (**owner**) |
| Audit log + admin console | L | gaps 6, 8, 9 |
| Stripe billing and seats | L | gaps 1, 4, 5, 6, 11; Stripe test account (**owner**); pricing/seat model (**owner**) |
| Shared library extras (versioned releases, per-library permissions/approval, vendor-catalog bulk import) | L | basic libraries |
| Licence keys for self-host | M | mechanism (**owner**) |

## Flaky tests

Covered above (server follow-ups). openswx's `test_a_burst_that_starts_with_the_waits_re_pins_the_open_assembly`
was fixed in openswx PR 71 (merged). `wheels (aarch64)` docker tar failure was infrastructure.

## Questions only the owner can answer

Answered 2026-12-15: clocks within 1 s and a private network with a shared secret between nodes are accepted;
per-node sign-in limits are not (cluster-wide limits in 3b, spec D10); takeover stays 5 s by default and becomes a
setting, `OSWX_COLLAB_NODE_DEAD_AFTER` (spec D1 states the cost of lower values). Libraries before project 3 had
no answer, so the recorded order stands.

1. D10's new values (per network: 100 failed sign-ins per 10 min, 20 under the alarm, 20 reset requests per hour;
   the alarm at 300 failures per 10 min across the cluster; 20 known networks per account, kept 90 days) are the
   planner's: confirm or adjust.
2. A known network bypasses the per-email and consecutive-failure limits for its account, so the owner is never
   locked out; an attacker on the victim's own network (shared office, campus /24) then meets only the per-address
   limit (10 per 10 min). Acceptable?
3. Should basic shared libraries go **before** project 3? (Unanswered; the recorded order is kept.)
4. The still-open project 4 questions: licence-key mechanism, pricing and seat model, region choice.
