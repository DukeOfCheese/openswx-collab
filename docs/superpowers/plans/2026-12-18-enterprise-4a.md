# Project 4a: Seams I, the ee skeleton and the licence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Swarm execution:** tasks are grouped in waves. The tasks of one wave run in parallel, each in its own
> git worktree from the merge of the previous wave; no two tasks of a wave modify the same file. Merge every
> task of a wave (and run the whole check of both repositories on the merge) before the next wave starts.

**Goal:** The public server gains the generic seams a paid edition needs (richer refusals, a context for
every hook, its own SQL, bus messages, jobs run once per cluster, CLI commands, bounded extension routes,
account disable and enable), and the private repository becomes a Rust workspace whose binary takes a signed
licence key, shows its state, and serves an operator console shell.

**Architecture:** Public: `ext.rs` is reshaped once (wave 1) so that later tasks only fill files of their own:
`Context` and `Refusal` reach every hook, `ExtRoutes` carries a body limit and a time limit, migrations carry a
scope, and the new hooks (`on_bus`, `on_bus_gap`, `start`, `me_info`) are declared with defaults. The store
gains `ExtDb` (an extension's SQL on either dialect, and `Tx::ext()` inside the server's transaction) and job
lease rows; `jobs.rs` runs a named job on one node of a cluster under an epoch-fenced lease; `serverd` gains
`run_with(ext, commands)`. Private: a Cargo workspace (`crates/licence`, `crates/licence-tool`, `crates/ee`,
`crates/eed`) replaces the Python stub; the licence is verified offline by a pure function, its state cached in
memory and re-read from the directory scope, and the console is server-rendered HTML (maud) behind a
`__Host-` cookie, CSRF tokens and step-up.

**Tech Stack:** Rust 2024 (1.94), tokio, axum 0.8, sqlx 0.9, clap 4, ed25519-dalek 2, base64 0.23,
hmac 0.13 / sha2 0.11, maud, toml; Python 3 (the PostgreSQL test runners).

**Spec:** `docs/superpowers/specs/2026-12-18-enterprise-design.md`: "Constraints", "Design" §1 and §7,
§9 (console session), "Public and private split", "Public changes" (gaps 1, 5, 6, 7 CLI events, 9 part,
12, 13, 14, 15), "Security" (licence, console, rules 4 and 7), "Migrations" (`0005`, ee directory scope),
"Sub-projects" 4a, both "Owner decisions". Gap notes: `docs/superpowers/plans/2026-11-27-enterprise-seam-gaps.md`.

**Where:**
- Public: worktree `C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/4a`, branch `p4/4a` from
  `origin/main` (0196302); wave worktrees branch from it (`p4/4a-tN`) and merge back. One PR.
- Private: worktree `C:/Users/sjsev/Documents/GitHub/openswx-collab-ee/.claude/worktrees/4a`, branch `p4/4a`
  from the ee `main`; wave worktrees `p4/4a-tN`. The ee `main` is changed only by merging `p4/4a`.
- 4b (`2026-12-18-enterprise-4b.md`) runs alongside on its own branch; neither plan waits for the other.

## Global Constraints

- AGENTS.md rules 1-9 hold. Rule 4: every new body is `ApiJson`, `ApiPath`, `ApiQuery` or `ApiForm`; every new
  field has a type and a bound, with a hostile test beside the friendly one. Rule 7: no token, password,
  licence text, login code or document content in a log or a `Debug`; the licence id, customer and expiry may
  be logged. Rule 8: both dialects for every migration (public and ee); a released migration is never edited.
- Hooks are bounded: every hook runs through the `ext.rs` helpers under `hook_timeout`; `me_info` and
  `server_info` are synchronous, do no I/O and are caught if they panic.
- No paid logic in the public repository: every seam has a free use or is inert without an extension.
- Values (exact):
  - `ext.rs`: `USER_AGENT_MAX = 256` (characters); `CLIENT_MAX = 64` (bytes, `[A-Za-z0-9._/-]`, else
    dropped); `EXT_BODY_LIMIT_MAX = 64 << 20`; extension route timeout 1 s to 600 s; refusal status 400-499
    (anything else answers 402), code `^[a-z][a-z0-9_]{0,63}$` (else `refused`), message at most 500
    characters (cut), url at most 2,048 bytes and `http://` or `https://` (else left out).
  - Headers: `x-request-id` on every answer, 32 lowercase hex characters, generated per request (a request's
    own `x-request-id` is ignored); `x-oswx-client` read into `Context::client`.
  - `bus.rs`: `EXT_TOPIC_MAX = 64` (bytes, `^[a-z0-9_.-]+$`), `EXT_PAYLOAD_MAX = 4_096` (bytes of the
    payload's JSON text); `BusMsg::Ext` is must-arrive.
  - `jobs.rs`: `JOB_NAME_MAX = 64` (`^[a-z][a-z0-9_.]{0,63}$`), `MIN_EVERY = Duration::from_secs(1)`; a job
    lease is taken only from a holder that is not alive or released it (as `lease::acquire` judges);
    `expires_at = now + dead_after`.
  - Migrations: every public migration from `0005` starts with the line `-- scope: both`,
    `-- scope: directory` or `-- scope: region`, the same in both dialects. `0005_ext_scope_jobs` is `both`.
  - Licence (`oswx-licence`): prefix `oswx1.`; `MAX_TEXT = 4_096` bytes after trimming ASCII whitespace;
    base64url without padding; `VERSION = 1`; `GRACE_SECS = 30 * 86_400`; `MAX_TERM_SECS = 400 * 86_400`
    (`expires - not_before`); id `^[A-Za-z0-9_-]{1,64}$`; customer 1-200 characters, no control
    characters; at most 32 features, each `^[a-z][a-z0-9_]{0,63}$`, no repeats; `seats` at most
    1,000,000; kid `^[a-z0-9-]{1,32}$`; `0 <= issued <= not_before < expires`. The signature is Ed25519
    (`verify_strict`) over the ASCII bytes `oswx1.<payload>`.
  - ee runtime: `RECHECK = 3_600 s` (state recomputed, `max_seen` written), `REREAD = 300 s` (stored key read
    again), `CLOCK_BACK = 86_400 s`, bus topic `licence`. Settings `OSWX_COLLAB_LICENCE`,
    `OSWX_COLLAB_LICENCE_FILE` (both set: start refused).
  - Console: cookie `__Host-oswx_console` (`Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=28800`);
    idle `1_800 s`, absolute `28_800 s`, step-up `900 s`, `last_seen` written at most every `60 s`; body
    limit `16 * 1024`; session label `console`; CSP `default-src 'self'; frame-ancestors 'none';
    form-action 'self'; base-uri 'none'; object-src 'none'`, `X-Frame-Options: DENY`,
    `X-Content-Type-Options: nosniff`, `Referrer-Policy: same-origin`, `Cache-Control: no-store`.
    (`same-origin`, not `no-referrer`: browsers send `Origin: null` on a same-origin form POST under
    `no-referrer`, which the console's origin check would refuse.)
  - ee migrations (`(id, scope)`): `0001_licence` (directory), `0002_console_sessions` (directory).
- Build environment for every implementer: public `CARGO_TARGET_DIR=C:/Users/sjsev/Documents/GitHub/openswx-collab/.claude/worktrees/4a/target`,
  ee `CARGO_TARGET_DIR=C:/Users/sjsev/Documents/GitHub/openswx-collab-ee/.claude/worktrees/4a/target`;
  `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=line-tables-only`, `-j 2`; check `df -h /c` before a wave.
  Python: `C:/Users/sjsev/Documents/GitHub/openswx-collab/.venv/Scripts/python` (`PY` below).
- "The whole check" (public): `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D
  warnings`, `cargo clippy -p oswx-server --features testing --all-targets -j 2 -- -D warnings` (from
  Task 2 on), `cargo test --workspace -j 2`, `PY tools/test_postgres_rust.py`. "The whole check" (ee):
  `cargo fmt --check`, `cargo clippy --workspace --all-targets -j 2 -- -D warnings`, `cargo test
  --workspace -j 2`, `PY tools/test_postgres.py`. Every task ends with the check of each repository it
  touched; an ee task also builds against the public worktree as merged so far.
- The ee repository depends on `oswx-server` and `oswx-serverd` by git
  (`https://github.com/DukeOfCheese/openswx-collab`, `rev = "0196302..."` until the pin step), and a
  git-ignored `.cargo/config.toml` patches both to the public 4a worktree's crates by absolute path while 4a
  runs.
- `CHANGELOG.md`, `docs/*.md` and `AGENTS.md` (public) change only in Task 12. `.github/workflows/rust.yml`
  only in Task 2.
- Commit messages: no Claude attribution of any kind (no `Co-Authored-By`, no session trailer). No push, PR
  or release inside a task; the coordinator does those after the last wave (see "After the waves").

## Planner's calls (choices the spec leaves open)

1. **`me_info` hook (spec gap: the licence banner "in the client through `GET /api/me`" has no seam).**
   `fn me_info(&self, me: &MeView<'_>) -> serde_json::Value`, synchronous, no I/O; its keys are added to
   `/api/me` only where the server has none (the server's own keys win). `MeView` carries the user id,
   `is_server_admin` and `owns_an_org` (from the store read `orgs_of_user`).
2. **Pulled forward from later sub-projects, because the 4a console needs them:** `ApiForm` (gap 20, 4e);
   the password check of the login route as a public function and `sessions::issue` / `sessions::end`
   (part of gap 3, 4f). Console sign-in in 4a is by password only; SSO and Google/GitHub come with 4f.
3. **The console with no key, or an invalid one, is 404** like every ee route; a first key is installed by
   `OSWX_COLLAB_LICENCE(_FILE)` or `licence install`. With a key that is valid, in grace or expired, the
   operator licence page works (so a renewal can be uploaded). Any account may sign in; operator pages answer
   404 to non-admins; a signed-in non-admin sees a page saying there is nothing for them yet.
4. **Licence edge cases:** a key whose `not_before` is in the future is as no key (`NotYetValid`, logged).
   "A key for another deployment" (spec Security) is refused when it would replace an installed key of the
   other deployment that is still valid or in grace. The environment wins: `install` is refused while a key
   comes from the environment.
5. **Stored keys reach every node** by the bus (`licence` topic, from the console) and by `REREAD`
   (300 s): the CLI has no bus, so it says "running servers apply it within 5 minutes".
6. **The production public key is the owner's.** `oswx_licence::keys::BUILT_IN` starts empty; tests pass
   their own keys (`EeConfig::keys`). Before release the owner runs `licence-tool keygen` offline and adds
   the public half (see "After the waves"). No environment variable adds a trusted key.
7. **A shared `crates/licence` crate (`oswx-licence`)** holds the format, signing (feature `sign`) and
   verification, so that `licence-tool` never depends on the server.
8. **The `testing` feature** compiles the integration harness itself, `crates/server/tests/common/mod.rs`,
   as `oswx_server::testing` through `#[path]`, with `extern crate self as oswx_server;` in `lib.rs`. The
   harness's dev-dependencies become optional dependencies of the feature. No copy of the harness exists.
9. **Module slots.** Task 2 adds `pub mod accounts; pub mod ext_db; pub mod jobs;` to `lib.rs` with
   doc-only files, so that wave 2 and 3 tasks fill them without touching `lib.rs`.
10. **`Context::client`** is the request header `x-oswx-client` (bounded; else `None`), `"cli"` for commands,
    `"console"` for console requests. `session_hash` is redacted in `Debug`.
11. **Refusal bodies.** A refusal made with `Refusal::new` answers `{"detail": {"code", "message", "url"?}}`
    with its status; one made `From<String>` answers 402 `{"detail": "<message>"}` exactly as today.
12. **A bus gap is told to the extension** (`on_bus_gap`, called by `everywhere::recover`), so caches it
    keeps can be dropped; it must still poll as its own backstop.
13. **Jobs** stop with the node (aborted in `AppState::shutdown`, then `release_all`); a node that is out of
    place or draining claims nothing.
14. **Python stub:** removed from the tree in Task 3 (kept in git history; the README says which commit),
    with its egg-info and pytest cache. Its seat precedence lives on in the spec (§2) for 4d.
15. **AGENTS.md rule 9 (regions) and rule 7's audit sentence** are left to 4c and 4e, where they become true;
    Task 12 documents the 4a seams only.
16. **Templates:** maud (compile-time HTML, escaped by default; no template files).

## Review Focus

1. **An extension that misbehaves in a new hook** (`me_info` panics, `on_bus` sleeps a minute, `start`
   panics): `/api/me` still answers without the extension's keys, the bus listener applies the next message
   at once, the server serves. Tests `a_panicking_me_info_leaves_api_me_whole` (Task 1),
   `a_slow_extension_does_not_hold_up_the_bus` (Task 5), `a_panicking_start_does_not_stop_the_server`
   (Task 4).
2. **A licence pasted from an email** (surrounding spaces, a trailing CRLF, a line break inside, `=`
   padding, the standard base64 alphabet): whitespace around it is accepted; anything inside is refused with
   a message that says the text was changed. Test `pasted_text_is_trimmed_but_never_repaired` (Task 7).
3. **A server whose clock goes back** (a VM restored from a snapshot two days old): an expired key stays
   expired; a key is judged at the largest time seen. Test `a_clock_set_back_does_not_revive_an_expired_key`
   (Task 10).
4. **A job holder whose heartbeat stalls while it writes**: once another node holds the job, the stale
   holder's write fails and changes nothing. Test `a_stale_job_lease_cannot_write` (Task 9).
5. **A console form replayed after sign-out, or posted from another site**: refused, nothing changed.
   Tests `a_csrf_token_dies_with_its_session`, `a_cross_origin_post_is_refused` (Task 11).

---

## Waves

| wave | task | repo | files it owns | why independent |
|---|---|---|---|---|
| 1 | 1 The hook surface | public | `src/ext.rs`, `src/error.rs`, `src/serve.rs`, `src/admin.rs`, `src/store/{sqlite,postgres,shared}.rs` (extension migration signatures only), `src/routes/{mod,auth,blobs,documents,folders,history,lifecycle,meta,oauth,orgs,projects}.rs`, `tests/{admin,documents,errors,errors_more,folders,history,lifecycle,lifecycle_rooms,meta}.rs`; create `tests/ext_seams.rs` | the trait and its callers |
| 1 | 2 The `testing` feature and module slots | public | `crates/server/Cargo.toml`, `src/lib.rs`, `tests/common/mod.rs`, `Cargo.lock`, `.github/workflows/rust.yml`; create `src/{accounts,ext_db,jobs}.rs` (doc-only), `tests/ext_start.rs` | packaging; no hook or route |
| 1 | 3 The ee workspace; the Python stub retired | ee | everything at the ee root; create `crates/ee/*`, `crates/eed/*`, `tools/test_postgres.py`, `.github/workflows/ci.yml` | the other repository |
| 2 | 4 The extension's database: `0005`, scopes, `ExtDb`, job lease rows, `start` | public | `migrations/{sqlite,postgres}/0005_ext_scope_jobs.sql`, `src/store/*`, `src/ext_db.rs`, `src/state.rs`, `tests/common/mod.rs`; create `tests/ext_db.rs`, `tests/schema_0005.rs` | the store alone |
| 2 | 5 Extension messages on the bus | public | `src/bus.rs`, `src/pgbus.rs`, `src/everywhere.rs`, `tests/pgbus.rs`; create `tests/ext_bus.rs` | the bus alone |
| 2 | 6 Commands: `run_with`, CLI events, disable and enable | public | `crates/serverd/src/{lib,main}.rs`, `crates/serverd/tests/cli.rs`, `src/admin.rs`, `src/accounts.rs`, `src/routes/mod.rs`, `tests/admin.rs`; create `src/routes/admin_users.rs`, `tests/accounts_admin.rs` | commands and one new route file |
| 2 | 7 Sign-in seams and `ApiForm` | public | `src/routes/auth.rs`, `src/sessions.rs`, `src/error.rs`; create `tests/sign_in_seams.rs` | the login route's insides |
| 2 | 8 The licence format and `licence-tool` | ee | create `crates/licence/*`, `crates/licence-tool/*`; `Cargo.lock` | pure functions, new crates |
| 3 | 9 Jobs run once per cluster | public | `src/jobs.rs`, `src/lease.rs`, `src/state.rs`; create `tests/jobs.rs` | uses Task 4's rows |
| 3 | 10 The licence at run time, its CLI | ee | `crates/ee/{Cargo.toml,src/*}` except `src/console/`, `crates/eed/src/main.rs`; create `crates/ee/tests/{free,licence}.rs` | uses Tasks 4-8 |
| 4 | 11 The console shell and the operator licence page | ee | create `crates/ee/src/console/*`, `crates/ee/tests/console.rs`; `crates/ee/{Cargo.toml,src/lib.rs,src/migrations.rs}` | uses Task 10 |
| 4 | 12 Public docs | public | `docs/protocol.md`, `docs/self-hosting.md`, `CHANGELOG.md`, `AGENTS.md` | prose only |

(Paths under `src/`, `tests/` and `migrations/` are in `crates/server/`. Public `Cargo.lock` changes only in
Tasks 2 and 4 if at all.)

---

### Wave 1 (parallel): Tasks 1-3

### Task 1: The hook surface (gaps 5, 6, 12; the new hooks declared)

**Files:**
- Modify: `crates/server/src/ext.rs`, `src/error.rs`, `src/serve.rs`, `src/admin.rs` (`migrations_of` passes
  `Migration`s), `src/store/{sqlite,postgres,shared}.rs` (`open_with_extension`, `migrate_extension`,
  `extension_schema`, `run_extension_migrations` take `&[Migration]` and apply `m.sql`; nothing recorded yet),
  `src/routes/{mod,auth,blobs,documents,folders,history,lifecycle,meta,oauth,orgs,projects}.rs`
- Modify tests (their `impl Extensions` follow the new signatures): `tests/{admin,documents,errors,errors_more,folders,history,lifecycle,lifecycle_rooms,meta}.rs`
- Create: `crates/server/tests/ext_seams.rs`

**Interfaces:**
- Consumes: `access::CurrentUser`, `client_addr::ClientAddr`, `serve::TOO_SLOW`, `store::Store::orgs_of_user`.
- Produces (`ext.rs`):
  - `#[derive(Clone, Default, Serialize)] pub struct Context { pub actor: Option<Id>, pub session_hash:
    Option<String>, pub address: Option<String>, pub user_agent: Option<String>, pub client: Option<String>,
    pub request_id: Option<String> }`; `Debug` prints `session_hash` as `<redacted>`.
    `pub fn Context::cli() -> Context` (`client: Some("cli")`), `pub fn with_actor(self, user: &str) -> Context`.
  - `pub struct Refusal { pub status: StatusCode, pub code: String, pub message: String, pub url:
    Option<String>, /* private */ plain: bool }`; `pub fn Refusal::new(status: StatusCode, code: &str,
    message: impl Into<String>) -> Refusal`; `pub fn with_url(self, url: impl Into<String>) -> Refusal`;
    `impl From<String> for Refusal`, `impl From<&str> for Refusal` (402, `plain`).
  - `#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "lowercase")]
    pub enum Scope { Directory, Region, Both }`, `pub fn Scope::as_str(self) -> &'static str`.
  - `#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub struct Migration { pub id: &'static str, pub scope:
    Scope, pub sql: &'static str }` (replaces the `(id, sql)` alias); `MigrationsError::Scopes { id: &'static
    str, sqlite: Scope, postgres: Scope }`.
  - `pub struct ExtRoutes { pub router: axum::Router, pub body_limit: usize, pub timeout: Option<Duration> }`;
    `pub fn ExtRoutes::new(router: axum::Router) -> ExtRoutes` (`DEFAULT_BODY_LIMIT`, `None`);
    `pub fn body_limit(self, bytes: usize) -> Self`; `pub fn timeout(self, d: Duration) -> Self`.
  - `pub struct MeView<'a> { pub user: &'a Id, pub is_server_admin: bool, pub owns_an_org: bool }`.
  - Trait `Extensions` (every method defaulted): `hook_timeout`; `may_add_member(&self, ctx: &Context, org:
    &Id, current_members: usize) -> Result<(), Refusal>`; `member_added(&self, ctx: &Context, org: &Id, user:
    &Id)`; `member_removed(&self, ctx, org, user)`; `before_org_delete(&self, ctx, org) -> Result<(),
    Refusal>`; `fn routes(&self, state: AppState) -> Vec<ExtRoutes>`; `fn migrations(&self, dialect: Dialect)
    -> Vec<Migration>`; `on_event(&self, ctx: &Context, event: &Event)`; `quota(&self, ctx, org, what: Quota)
    -> Result<(), Refusal>`; `fn server_info(&self) -> Value`; `fn me_info(&self, me: &MeView<'_>) -> Value`;
    `async fn on_bus(&self, topic: &str, payload: &Value)`; `async fn on_bus_gap(&self)`; `fn start(&self,
    state: AppState)`.
  - Helpers: `check_seat(ext, ctx: &Context, org, current_members: u64)`, `check_quota(ext, ctx, org, what)`,
    `check_org_delete(ext, ctx, org)` (all `-> Result<(), ApiError>`); `notify_member_added(ext, ctx, org,
    user)`, `notify_member_removed(ext, ctx, org, user)`, `emit(ext, ctx: &Context, event: Event)`;
    `pub fn me_info(ext: &Arc<dyn Extensions>, me: &MeView<'_>) -> Value` (`catch_unwind`; a panic is logged
    and answers `{}`); `pub async fn deliver_bus(ext: &Arc<dyn Extensions>, topic: String, payload: Value)`,
    `pub async fn deliver_bus_gap(ext: &Arc<dyn Extensions>)` (both through `run`, timeout logged).
  - `Event` gains `AccountDisabled { user: Id, by: Option<Id> }`, `AccountEnabled { user: Id, by:
    Option<Id> }`, `ServerAdminGranted { user: Id, by: Option<Id> }`, `PasswordSetByOperator { user: Id }`.
- Produces (`error.rs`): `ApiError::Refused(Refusal)`: its status (clamped as Global Constraints say),
  `kind()` `"refused_by_extension"`, `detail()` the message; body as Planner's call 11.
- Produces (`routes/mod.rs`): `pub const REQUEST_ID_HEADER: &str = "x-request-id"`; `pub const
  CLIENT_HEADER: &str = "x-oswx-client"`; `pub struct RequestMeta { pub address: String, pub user_agent:
  Option<String>, pub client: Option<String>, pub request_id: String }` with `impl
  FromRequestParts<AppState>` and `pub fn context(&self, user: Option<&CurrentUser>) -> Context`; a layer
  (outermost but the panic catcher) that puts a fresh id in the request's extensions and the answer's
  header. Each extension `ExtRoutes` group gets its own body limit (bodies over 1 MiB also pass
  `few_large_bodies`) and its own time limit (`serve::within_for(Duration)`, a sibling of `within_time`).
- Produces (`routes/auth.rs`): `/api/me` merges `ext::me_info` under the server's keys.

- [ ] **Step 1: Failing tests.** `tests/ext_seams.rs` (SQLite and PostgreSQL), each with a small recording
  extension:
  - `a_refusal_answers_its_status_code_and_url`: `quota` answers `Refusal::new(FORBIDDEN, "sso_required",
    "sign in with your company").with_url("https://idp.example/start")` → `POST /api/orgs/{o}/projects` is
    403 with `detail == {"code": "sso_required", "message": "sign in with your company", "url":
    "https://idp.example/start"}`.
  - `a_plain_string_refusal_still_answers_402_text`: `Err("no more".into())` → 402 `{"detail": "no more"}`.
  - `a_refusal_out_of_bounds_is_clamped` (hostile): status 200 → 402; code `"Bad Code!"` → `"refused"`;
    a 10,000-character message → 500 characters; url `"javascript:alert(1)"` → no `url` key.
  - `hooks_see_who_acts_and_from_where`: the `quota` call for a project creation sees `actor == Some(ada)`,
    `session_hash == Some(sha256_hex(token))`, `address == Some("127.0.0.1")`, the request's `User-Agent`,
    `client == Some("openswx/0.9")` from `x-oswx-client`, and `request_id` equal to the answer's
    `x-request-id`.
  - `a_hostile_user_agent_and_client_header_are_bounded`: a 10,000-character `User-Agent` → 256 characters;
    `x-oswx-client` of 65 bytes, `"a b"` or `"a\u{7f}"` → `None`.
  - `every_answer_carries_a_request_id`: `/api/health`, an unknown path's 404 and a 413 each carry 32 hex
    characters, all different; a request sending `x-request-id: abc` gets a fresh one.
  - `events_carry_the_context`: registering emits `Registered` with `ctx.actor == Some(new id)`.
  - `extension_routes_keep_their_body_limit_and_timeout`: a group with `body_limit(2 << 20)` takes 1.5 MiB
    (200); the same body to a default group is 413 `{"detail": "too large"}`; a group with
    `timeout(1 s)` whose handler sleeps 3 s answers 503 `serve::TOO_SLOW`.
  - `me_info_adds_keys_but_never_replaces_the_servers`: the extension answers `{"licence": {"state":
    "grace"}, "email": "x"}` → `/api/me` has `licence` and the real email; `MeView` was `owns_an_org: true`
    for an org owner, `false` for a plain member, `is_server_admin` as stored.
  - `a_panicking_me_info_leaves_api_me_whole`: 200 with the server's keys only.
  - Unit (`ext.rs`): `scopes_must_match_across_dialects` → `MigrationsError::Scopes`;
    `an_extension_route_group_over_the_limit_is_refused` (`#[should_panic]` when the router is built with
    `body_limit(65 << 20)`); `context_debug_redacts_the_session`.
- [ ] **Step 2: Run, expect failures.** `cargo test -p oswx-server --test ext_seams -j 2`: does not compile
  (no `Refusal`, `Context`, `ExtRoutes`).
- [ ] **Step 3: Implement** the Interfaces above. Every route that calls a helper builds its `Context` with
  `RequestMeta::context(Some(&user))` (registration and sign-in: the account itself as actor). The default
  messages and the 409 `HOOK_FAILED` answer are unchanged. Update the existing tests' extensions to the new
  signatures without changing what they assert.
- [ ] **Step 4: Run** `cargo test -p oswx-server --test ext_seams -j 2` (PASS), then the whole check (public).
- [ ] **Step 5: Commit** `ext: Context, Refusal, ExtRoutes, scoped migrations and the new hooks`.

### Task 2: The `testing` feature and module slots

**Files:**
- Modify: `crates/server/Cargo.toml` (`[features] testing = [...]`: `tempfile`, `s3s`, `s3s-fs`, `rcgen`,
  `tokio-rustls`, `zip`, `reqwest/stream`, `tokio/test-util`, `tracing-subscriber` as optional normal
  dependencies, kept as dev-dependencies too), `crates/server/src/lib.rs`, `crates/server/tests/common/mod.rs`,
  `Cargo.lock`, `.github/workflows/rust.yml` (a `cargo clippy -p oswx-server --features testing
  --all-targets -j 2 -- -D warnings` step)
- Create: `crates/server/src/{accounts,ext_db,jobs}.rs` (one `//!` line each), `crates/server/tests/ext_start.rs`

**Interfaces:**
- Produces: `oswx_server::testing` (feature `testing`): the whole harness (`TestServer`, `World`, `Live`,
  `on_postgres`, `FlakyStore`, ...) as the tests know it. `lib.rs`: `extern crate self as oswx_server;`,
  `#[cfg(feature = "testing")] #[path = "../tests/common/mod.rs"] pub mod testing;`,
  `pub mod accounts; pub mod ext_db; pub mod jobs;`.
- Produces (`tests/common/mod.rs`): `pub async fn TestServer::start_ext(ext: Arc<dyn Extensions>, settings:
  impl FnOnce(&mut Settings)) -> TestServer`: the database opened with the extension's migrations
  (`Db::open(&settings, ext)`) and `state.ext = ext`; `restart` and `second_node` keep the extension.

- [ ] **Step 1: Failing test** `tests/ext_start.rs`: `an_extensions_migrations_are_applied_at_start`: an
  extension with one migration per dialect (`CREATE TABLE ext_probe (id VARCHAR(8) PRIMARY KEY)`) started
  with `start_ext` → `SELECT COUNT(*) FROM ext_probe` is 0 and `extension_migrations` has one row; after
  `restart` the extension is still `state.ext`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test ext_start -j 2`: FAIL (no `start_ext`).
- [ ] **Step 3: Implement** the feature, the slots and `start_ext`.
- [ ] **Step 4: Run** the test (PASS), `cargo check -p oswx-server --features testing -j 2`, then the whole
  check (public).
- [ ] **Step 5: Commit** `server: a testing feature that exports the harness; module slots`.

### Task 3: The ee workspace; the Python stub retired

**Files (all in `C:/Users/sjsev/Documents/GitHub/openswx-collab-ee`):**
- Delete (`git rm`): `openswx_collab_ee/`, `tests/`, `pyproject.toml`, `pytest.ini`; remove the untracked
  `openswx_collab_ee.egg-info/` and `.pytest_cache/`.
- Create: `Cargo.toml` (workspace, `members = ["crates/*"]`, `resolver = "3"`, edition 2024, rust-version
  1.94, `license = "LicenseRef-Proprietary"`, workspace dependencies, the public repo's `[profile.dev]`
  package opt-levels and `[profile.release]`), `crates/ee/{Cargo.toml,src/lib.rs,src/migrations.rs}`,
  `crates/eed/{Cargo.toml,src/main.rs}`, `tools/test_postgres.py` (the public `tools/test_postgres_rust.py`
  running `cargo test --workspace -j 2` in this repository), `.github/workflows/ci.yml`, `.cargo/config.toml`
  (local, git-ignored).
- Modify: `.gitignore` (add `target/`, `.cargo/config.toml`), `README.md` (rewritten: what the edition is,
  the workspace, how to build and test, the pin rule, "the Python stub is in history at 4b1b74a").
- Keep: `LICENSE`, `.gitattributes`.

**Interfaces:**
- Produces: crate `oswx-ee` (lib `oswx_ee`): `pub struct EeExtensions` (empty for now), `impl Extensions for
  EeExtensions {}` (all defaults), `pub fn migrations(dialect: Dialect) -> Vec<Migration>` (empty) used by
  `Extensions::migrations`; crate `oswx-eed` (bin `openswx-collab-server-ee`): `main` =
  `oswx_serverd::run(Arc::new(EeExtensions::default()))`. Dependencies: `oswx-server` (git, `rev`), dev
  `oswx-server` with `features = ["testing"]`, `oswx-serverd` (git, `rev`).
- CI (`ci.yml`, on push and pull request): job 1 checks out the public repo at the pinned `rev` and runs its
  `cargo test --workspace -j 2`; job 2 runs this workspace's fmt, clippy, tests on SQLite, then
  `tools/test_postgres.py` (installs `pixeltable-pgserver`).

- [ ] **Step 1: Failing test** `crates/ee/src/lib.rs` unit: `with_no_key_the_edition_is_the_free_server`:
  `server_info() == json!({})`, `migrations(Sqlite)` and `(Postgres)` empty, `check_migrations` is `Ok`.
- [ ] **Step 2: Run** `cargo test --workspace -j 2`: FAIL (no crate yet), then create the crates.
- [ ] **Step 3: Implement** the workspace as above; `.cargo/config.toml` patches
  `[patch."https://github.com/DukeOfCheese/openswx-collab"]` `oswx-server` and `oswx-serverd` to the public
  4a worktree's `crates/server` and `crates/serverd`.
- [ ] **Step 4: Run** the whole check (ee); `cargo run -p oswx-eed -- --help` lists the server's commands.
- [ ] **Step 5: Commit** (ee) `Rust workspace replaces the Python stub`.

---

### Wave 2 (parallel): Tasks 4-8

### Task 4: The extension's database: `0005`, scopes, `ExtDb`, job lease rows, `start`

**Files:**
- Create: `crates/server/migrations/sqlite/0005_ext_scope_jobs.sql`, `.../postgres/0005_ext_scope_jobs.sql`,
  `tests/ext_db.rs`, `tests/schema_0005.rs`
- Modify: `src/store/{mod,sql,shared,sqlite,postgres}.rs`, `src/ext_db.rs`, `src/state.rs`,
  `tests/common/mod.rs` (`FlakyStore`/`FlakyTx` lines)

**Interfaces:**
- Consumes: `ext::{Migration, Scope, Dialect}` (Task 1).
- Migration `0005` (both dialects; PostgreSQL text columns `COLLATE "C"`):
  `-- scope: both`; `CREATE TABLE job_leases (name VARCHAR(64) NOT NULL PRIMARY KEY, node_id VARCHAR(64) NOT
  NULL, epoch BIGINT NOT NULL, expires_at DOUBLE PRECISION NOT NULL)`; `ALTER TABLE extension_migrations ADD
  COLUMN scope VARCHAR(16) NOT NULL DEFAULT 'both'`; `CREATE TABLE server_locks (name VARCHAR(32) NOT NULL
  PRIMARY KEY)`; `INSERT INTO server_locks (name) VALUES ('seats')`.
- Produces (store): extension migrations record `scope`; `pub struct JobLeaseRow { pub name: String, pub
  node_id: String, pub epoch: i64, pub expires_at: f64 }`; `Tx::insert_job_lease(&mut self, name: &str) ->
  Result<bool>` (`node_id ''`, epoch 0, `ON CONFLICT DO NOTHING`); `Tx::lock_job_lease(&mut self, name:
  &str) -> Result<Option<JobLeaseRow>>` (`FOR UPDATE` on PostgreSQL, in `sql::dialects!`);
  `Tx::set_job_lease(&mut self, row: &JobLeaseRow) -> Result<()>`; `Tx::release_job_leases(&mut self,
  node_id: &str) -> Result<()>` (`node_id = ''`); `Store::job_lease(&self, name: &str) ->
  Result<Option<JobLeaseRow>>`; `Store::ext_db(&self) -> ExtDb`; `Tx::ext(&mut self) -> &mut dyn ExtConn`.
- Produces (`ext_db.rs`): `pub enum Value { Null, Bool(bool), Int(i64), Real(f64), Text(String),
  Bytes(Vec<u8>) }`; `pub struct Row` with `get(&self, column: &str) -> Option<&Value>`, `int`, `real`,
  `text`, `opt_text`, `bool` (0/1 or a boolean), `bytes` (each `-> anyhow::Result<_>`, erring on a missing
  column or another type); `#[async_trait] pub trait ExtConn: Send { fn dialect(&self) -> Dialect; async fn
  execute(&mut self, sql: &str, args: &[Value]) -> Result<u64>; async fn fetch_all(&mut self, sql: &str,
  args: &[Value]) -> Result<Vec<Row>>; async fn fetch_optional(&mut self, sql: &str, args: &[Value]) ->
  Result<Option<Row>> }`; `#[async_trait] pub trait ExtTx: ExtConn { async fn commit(self: Box<Self>) ->
  Result<()>; async fn rollback(self: Box<Self>) -> Result<()> }`; `#[derive(Clone)] pub struct ExtDb` with
  `dialect()`, `scope() -> Scope`, `with_scope(self, scope: Scope) -> ExtDb`, `async fn begin(&self) ->
  Result<Box<dyn ExtTx>>` (SQLite: the writer and its re-entrancy guard), `fetch_all` / `fetch_optional` (a
  reader). Arguments bind in order to `$1, $2, ...`; a `Real` that is not finite and a `Text` holding
  `'\0'` are refused before the database sees them.
- Produces (`state.rs`): `pub fn AppState::ext_db(&self, scope: Scope) -> ExtDb` (in 4a every scope is the
  one database); `app()` calls `state.ext.start(state.clone())` once, after the node and the other
  starters, inside `catch_unwind` (a panic is logged).

- [ ] **Step 1: Failing tests.**
  - `tests/schema_0005.rs`: `every_migration_from_0005_declares_its_scope` (reads both migration folders:
    from `0005` on, the first line is `-- scope: both|directory|region`, the same in both dialects);
    `server_locks_holds_the_seats_row`; `job_lease_rows_round_trip` (insert twice → `true`, `false`; lock,
    set `{node "n1", epoch 3}`, read back; `release_job_leases("n1")` → `node_id == ""`).
  - `tests/ext_db.rs` (an extension with an `ext_items (id VARCHAR(16) PRIMARY KEY, n BIGINT, r DOUBLE
    PRECISION, t TEXT, b BOOLEAN, x BLOB/BYTEA)` migration, `start_ext`):
    `an_extension_writes_and_reads_its_own_table`; `values_round_trip_on_both_databases` (`Null`,
    `Int(i64::MIN)`, `Int(i64::MAX)`, `Real(-0.5)`, `Text("Grüße 🎉")`, `Bool(true)`, `Bytes([0, 255])`);
    `a_write_in_the_servers_transaction_is_all_or_nothing` (`tx.ext().execute(INSERT ...)`, rollback →
    absent; again with commit → present); `nan_infinity_and_the_zero_character_are_refused` (hostile: each an
    error, table unchanged); `a_nested_begin_is_refused_on_sqlite` (SQLite only: `ExtDb::begin` while the
    task holds a `Tx` errs with "use savepoint()"); `the_scope_of_each_extension_migration_is_recorded`
    (`directory`, `region`, `both` read back from `extension_migrations.scope`);
    `start_is_called_once_with_the_state`; `a_panicking_start_does_not_stop_the_server` (`/api/health` 200).
- [ ] **Step 2: Run** `cargo test -p oswx-server --test schema_0005 --test ext_db -j 2`: FAIL.
- [ ] **Step 3: Implement** as the Interfaces say, adding queries the five-place way of `store/mod.rs`.
  `Row` decoding follows the column's type: PostgreSQL `BOOL`, `INT2/4/8`, `FLOAT4/8`, text types,
  `BYTEA`; SQLite by the value's storage class.
- [ ] **Step 4: Run** the tests (PASS), then the whole check (public).
- [ ] **Step 5: Commit** `store: migration 0005, scoped extension migrations, ExtDb, job lease rows`.

### Task 5: Extension messages on the bus (gap 13)

**Files:**
- Modify: `crates/server/src/bus.rs`, `src/pgbus.rs`, `src/everywhere.rs`, `tests/pgbus.rs`
- Create: `crates/server/tests/ext_bus.rs`

**Interfaces:**
- Consumes: `ext::deliver_bus`, `ext::deliver_bus_gap` (Task 1).
- Produces: `BusMsg::Ext { topic: String, payload: serde_json::Value }` (must-arrive; `Debug` shows the topic
  and the payload's length only); `pub const EXT_TOPIC_MAX: usize = 64; pub const EXT_PAYLOAD_MAX: usize =
  4_096;` (`bus.rs`); `pgbus` encodes `{"k": "ext", "topic", "payload"}` and decodes with the bounds of
  Global Constraints (and no `'\0'` in any string of the payload); `pub async fn Everywhere::ext(&self,
  topic: &str, payload: serde_json::Value) -> Result<(), BusRefused>` (`#[error]` type in `bus.rs`: a topic
  or payload out of bounds is refused before anything happens; otherwise delivered here in a task of its
  own, then published); the listener delivers a received `Ext` in a task of its own (never awaited by the
  loop); `recover` calls `deliver_bus_gap`.

- [ ] **Step 1: Failing tests.**
  - `tests/ext_bus.rs`: `an_extension_message_reaches_this_node_once` (one server; `ext("licence",
    json!({"v": 1}))` → `on_bus` called once with that topic and payload); `an_extension_message_reaches_each_node_once`
    (PostgreSQL, two nodes: published on A → A once, B once, within 2 s, and no more in the next 2 s);
    `a_bus_gap_tells_the_extension` (PostgreSQL: `pg_terminate_backend` of B's listener → B's `on_bus_gap`
    within 5 s); `a_slow_extension_does_not_hold_up_the_bus` (B's `on_bus` sleeps 60 s; a `DropSession`
    published after the `Ext` still closes B's connection within 2 s); `an_oversized_or_badly_named_topic_is_refused`
    (hostile: 65-byte topic, `"Licence"`, payload of 4,097 bytes → `Err(BusRefused)`, nothing delivered).
  - `tests/pgbus.rs`: `a_forged_ext_message_is_dropped` (hostile, raw `pg_notify`: topic too long, upper
    case, payload over 4,096 bytes, a string with `\u0000`, `topic` missing → each dropped; the good message
    after them applied).
- [ ] **Step 2: Run** `PY tools/test_postgres_rust.py --test ext_bus` and `cargo test -p oswx-server --test
  ext_bus -j 2`: FAIL.
- [ ] **Step 3: Implement** as above; the listener and `Recovery` carry `ext: Arc<dyn Extensions>`.
- [ ] **Step 4: Run** both (PASS), then the whole check (public).
- [ ] **Step 5: Commit** `bus: extension messages, and a gap told to the extension`.

### Task 6: Commands: `run_with`, CLI events, account disable and enable (gaps 7, 9 part, 15)

**Files:**
- Modify: `crates/serverd/src/lib.rs`, `crates/serverd/src/main.rs`, `crates/serverd/tests/cli.rs`,
  `crates/server/src/admin.rs`, `src/accounts.rs`, `src/routes/mod.rs` (one `.merge(admin_users::router())`
  and `pub mod admin_users;`), `tests/admin.rs`
- Create: `crates/server/src/routes/admin_users.rs`, `crates/server/tests/accounts_admin.rs`

**Interfaces:**
- Consumes: `ext::{Context, Event, emit}` (Task 1); `Tx::{lock_accounts, lock_user, active_admin_count,
  set_user_disabled, delete_user_sessions}`; `Everywhere::{drop_account_with, forget_user}`.
- Produces (`accounts.rs`): `#[derive(Debug, thiserror::Error)] pub enum AccountRefusal { NoSuchAccount,
  Yourself, LastAdmin }`; `pub async fn set_disabled(tx: &mut dyn Tx, user: &str, disabled: bool, by:
  Option<&str>) -> anyhow::Result<Result<bool, AccountRefusal>>` (locks accounts then the user; refuses
  `by == Some(user)` when disabling, and disabling the last active server admin; deletes the user's
  sessions when disabling; answers whether anything changed).
- Produces (`routes/admin_users.rs`, server admins only, else 403 `needs a server admin`):
  `GET /api/admin/users?email=<email>` → `{id, email, name, is_server_admin, disabled}` or 404 `no such
  account`; `PUT /api/admin/users/{user_id}/disabled` body `{"disabled": bool}` → `{id, disabled}`; 404 `no
  such account`, 409 `you cannot disable your own account`, 409 `the last server admin cannot be disabled`.
  After the commit (`commit_then`): `everywhere().drop_account_with(user, close::SIGN_IN, "this account is
  disabled")`, `forget_user`, `emit(AccountDisabled | AccountEnabled { by: Some(admin) })`.
- Produces (`admin.rs`): `create_admin`, `reset_password` take `&Arc<dyn Extensions>` and emit
  `ServerAdminGranted { by: None }` (when it was not one) and `PasswordSetByOperator` with `Context::cli()`;
  new `pub async fn disable_account(settings: &Settings, ext: &Arc<dyn Extensions>, email: &str) ->
  anyhow::Result<String>` and `enable_account` (same checks; `by: None`; line: `account <email> disabled;
  its sessions ended (open documents close within 30 s)`).
- Produces (`oswx_serverd`): `pub type CommandFuture = Pin<Box<dyn Future<Output = anyhow::Result<String>> +
  Send>>`; `pub struct CommandEnv { pub settings: Arc<Settings>, pub ext: Arc<dyn Extensions> }` with `pub
  async fn open(&self) -> anyhow::Result<admin::Db>`; `pub struct ExtCommand { pub command: clap::Command,
  pub run: Arc<dyn Fn(CommandEnv, clap::ArgMatches) -> CommandFuture + Send + Sync> }`; `pub fn run_with(ext:
  Arc<dyn Extensions>, commands: Vec<ExtCommand>) -> ExitCode` (a command named like a built-in panics with
  its name before anything runs); `run(ext)` = `run_with(ext, Vec::new())`; built-ins `disable-account
  <email>`, `enable-account <email>`.

- [ ] **Step 1: Failing tests.**
  - `tests/accounts_admin.rs` (SQLite and PostgreSQL): `a_server_admin_disables_and_enables_an_account` (bob
    in a document → disabled → his socket closes 4401 within 2 s, his token answers 401, `POST
    /api/auth/login` refuses him as for a wrong password; enabled → he signs in again);
    `only_a_server_admin_may` (bob → 403 on both routes); `nobody_disables_themselves_or_the_last_admin`;
    `a_hostile_disable_request_is_refused` (`{"disabled": "yes"}` and `{}` → 422; a 10,000-character
    `user_id` → 404; `email` with `\0` or over 320 characters → 422); `a_disable_on_one_node_closes_the_account_on_the_other`
    (PostgreSQL, two nodes, within 2 s); `disabling_emits_an_event_with_the_admin_as_actor`.
  - `tests/admin.rs`: `cli_commands_emit_events` (`create_admin` → `ServerAdminGranted`, `reset_password` →
    `PasswordSetByOperator`, `disable_account` → `AccountDisabled { by: None }`, each with `ctx.client ==
    Some("cli")`); `cli_disable_refuses_the_last_admin`.
  - `crates/serverd/tests/cli.rs`: `disable_and_enable_account_commands` (exit 0 and the lines);
    `an_extension_command_runs_beside_the_built_ins` (a test `ExtCommand` named `hello` prints its line;
    `db-status` still works); `an_extension_command_named_like_a_built_in_panics`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test accounts_admin --test admin -j 2` and `cargo test -p
  oswx-serverd -j 2`: FAIL.
- [ ] **Step 3: Implement** as above; the route and the CLI share `accounts::set_disabled`.
- [ ] **Step 4: Run** them (PASS), then the whole check (public).
- [ ] **Step 5: Commit** `serverd: run_with and extension commands; disable and enable accounts`.

### Task 7: Sign-in seams and `ApiForm`

**Files:**
- Modify: `crates/server/src/routes/auth.rs`, `src/sessions.rs`, `src/error.rs`
- Create: `crates/server/tests/sign_in_seams.rs`

**Interfaces:**
- Produces (`routes/auth.rs`): `pub async fn check_password(state: &AppState, address: &str, email: &str,
  password: &str) -> Result<User, ApiError>`: everything `login` does before it starts a session (bounds,
  limits, the network check, one scrypt run for every refusal, `WrongCredentials`); `login` calls it.
- Produces (`sessions.rs`): `pub async fn issue(state: &AppState, user: &str, label: &str, lifetime:
  Duration) -> anyhow::Result<String>` (its own transaction; lifetime capped at `session_days`; label cut to
  `LABEL_MAX`; answers the token); `pub async fn end(state: &AppState, token_hash: &str) ->
  anyhow::Result<()>` (deletes the row; after the commit `everywhere().drop_session_with(hash,
  close::SIGN_IN, "signed out")` and `forget_token`).
- Produces (`error.rs`): `pub struct ApiForm<T>(pub T)`, `FromRequest` for
  `application/x-www-form-urlencoded`: another content type 415, a body that does not parse or a missing
  field 422, a decoded value holding `'\0'` 422 `ZERO_CHARACTER`, over the route's limit 413 `too large`;
  every refusal `{"detail": ...}`.

- [ ] **Step 1: Failing tests.**
  - `tests/sign_in_seams.rs`: `check_password_counts_like_the_login_route` (failures through
    `check_password` and through `POST /api/auth/login` share one count: the attempt after the `L1` limit
    answers the same 429 on either); `check_password_refuses_a_disabled_account_like_a_wrong_password`;
    `an_issued_session_works_and_ends` (`issue(.., "console", 8 h)` → `/api/me` 200; the stored label is
    `console`; `end` → 401 and an open socket of that session closes 4401);
    `issue_never_outlives_session_days` (`lifetime` 400 days → `expires_at = now + session_days`).
  - Unit (`error.rs`): `a_form_body_is_read`, `a_form_of_another_type_is_415`, `a_malformed_form_is_422`
    (`a=%ZZ`, a missing field), `a_form_with_the_zero_character_is_422`, `a_form_over_the_limit_is_413`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test sign_in_seams -j 2` and `--lib error`: FAIL.
- [ ] **Step 3: Implement.** The existing sign-in tests (`accounts.rs`, `sign_in_limits.rs`, `limits.rs`)
  pass unchanged.
- [ ] **Step 4: Run** them (PASS), then the whole check (public).
- [ ] **Step 5: Commit** `auth: check_password, sessions::issue and end, ApiForm`.

### Task 8: The licence format and `licence-tool`

**Files (ee):**
- Create: `crates/licence/{Cargo.toml,src/lib.rs,src/keys.rs,tests/verify.rs}` (crate `oswx-licence`;
  feature `sign`), `crates/licence-tool/{Cargo.toml,src/main.rs,tests/cli.rs}` (bin `licence-tool`, depends
  on `oswx-licence` with `sign`, clap, `rand_core`/`getrandom` for keys)
- Modify: `Cargo.lock`

**Interfaces:**
- Produces (`oswx_licence`): `PREFIX`, `MAX_TEXT`, `VERSION`, `GRACE_SECS`, `MAX_TERM_SECS` (Global
  Constraints); `#[serde(rename_all = "snake_case")] pub enum Deployment { SelfHost, Cloud }`; `pub enum Tier
  { Team, Enterprise }`; `#[serde(deny_unknown_fields)] pub struct Payload { pub v: u32, pub id: String, pub
  customer: String, pub deployment: Deployment, pub tier: Tier, pub features: Vec<String>, pub seats: u32,
  pub issued: i64, pub not_before: i64, pub expires: i64, pub kid: String }` with `pub fn validate(&self) ->
  Result<(), LicenceError>`; `pub fn canonical(payload: &Payload) -> Vec<u8>` (sorted keys, no
  whitespace, integers only); `pub struct TrustedKey { pub kid: String, pub key: VerifyingKey }`, `pub fn
  TrustedKey::from_hex(kid: &str, hex: &str) -> Result<TrustedKey, LicenceError>`; `pub fn built_in_keys()
  -> Vec<TrustedKey>` (from `keys::BUILT_IN: &[(&str, &str)] = &[]`); `#[derive(Clone, Debug)] pub struct
  Licence { pub payload: Payload }`; `pub fn verify(text: &str, keys: &[TrustedKey]) -> Result<Licence,
  LicenceError>`; `pub enum LicenceState { NotYetValid, Valid, Grace { ends: i64 }, Expired }`, `pub fn
  Licence::state_at(&self, now: i64) -> LicenceState`; `#[cfg(feature = "sign")] pub fn sign(payload:
  &Payload, key: &SigningKey) -> Result<String, LicenceError>`; `#[derive(thiserror::Error)] pub enum
  LicenceError { TooLong, NotALicence, Encoding, NotJson, UnknownVersion(u32), NotCanonical, Field(&'static
  str), UnknownKey, BadSignature }` (messages say what to do, e.g. Encoding: "the key's text was changed:
  paste it again exactly as issued").
- Verification order: trim ASCII whitespace; `TooLong` over `MAX_TEXT`; three `.`-separated parts with
  `oswx1` first (`NotALicence`); base64url without padding (`Encoding`); JSON (`NotJson`); `v`
  (`UnknownVersion`); canonical bytes equal to the decoded ones (`NotCanonical`); `validate` (`Field`); the
  key by `kid` (`UnknownKey`); `verify_strict` (`BadSignature`).
- Produces (`licence-tool`): `keygen --kid <kid> --out <file>` (writes the 32-byte seed as 64 hex
  characters, refuses to overwrite, mode 600 on Unix; prints `<kid> <public hex>`); `sign --key <file> --kid
  <kid> --id <id> --customer <name> --deployment self_host|cloud --tier team|enterprise [--features a,b]
  [--seats N] [--days 365] [--not-before <unix>]` (prints the text); `inspect <TEXT|@FILE> [--public
  kid:hex]` (prints the payload as JSON and `verified: yes` or `verified: no (<reason>)`). Never prints a
  secret.

- [ ] **Step 1: Failing tests** `crates/licence/tests/verify.rs` (keys made in the test):
  `a_signed_key_verifies`; `a_tampered_payload_is_refused` (one character of the payload part changed →
  `BadSignature` or `NotCanonical`, never `Ok`); `an_unknown_kid_is_refused`;
  `the_right_kid_with_another_key_is_refused` (`BadSignature`); `an_unknown_version_is_refused` (`v: 2`);
  `a_payload_that_is_not_canonical_is_refused` (keys out of order; a space); `pasted_text_is_trimmed_but_never_repaired`
  (leading spaces and a trailing `\r\n` accepted; a line break inside, `=` padding, `+` or `/` → `Encoding`);
  `oversized_text_is_refused` (4,097 bytes → `TooLong`); `bad_fields_are_refused` (an unknown field and a
  float `seats` → `NotJson`; `features: ["SSO"]`, a repeated feature, 33 features, `not_before >=
  expires`, a term of 401 days, a customer with `\u0007` → `Field`); `states_follow_the_calendar`
  (`not_before - 1` NotYetValid; `expires - 1` Valid; `expires` Grace `{ends: expires + 30 days}`; `expires
  + 30 days` Expired). `crates/licence-tool/tests/cli.rs`: `keygen_sign_inspect_round_trip` (in a temp
  folder), `keygen_refuses_to_overwrite`, `inspect_says_why_a_key_does_not_verify`.
- [ ] **Step 2: Run** `cargo test -p oswx-licence -p licence-tool -j 2`: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them (PASS), then the whole check (ee).
- [ ] **Step 5: Commit** (ee) `licence: the signed key format, verification and licence-tool`.

---

### Wave 3 (parallel): Tasks 9-10

### Task 9: Jobs run once per cluster (gap 14)

**Files:**
- Modify: `crates/server/src/jobs.rs`, `src/lease.rs` (the holder judgement factored out), `src/state.rs`
  (a `JobSet` in `AppState`; `shutdown` aborts the jobs, then `release_all`)
- Create: `crates/server/tests/jobs.rs`

**Interfaces:**
- Consumes: Task 4's job lease rows; `Tx::node`; `Hub::is_out_of_place`; `cluster.draining`.
- Produces (`lease.rs`): `pub(crate) fn holder_is_alive(node: Option<&NodeRow>, now: f64) -> bool`, used
  by `acquire` and by jobs.
- Produces (`jobs.rs`): `JOB_NAME_MAX`, `MIN_EVERY`; `#[derive(Clone, Debug)] pub struct JobLease { pub
  name: String, pub node_id: String, pub epoch: i64 }`; `pub async fn JobLease::fence(&self, tx: &mut dyn
  Tx) -> anyhow::Result<()>` (locks the row; `Err(LostJobLease)` unless node and epoch match);
  `#[derive(Debug, thiserror::Error)] #[error("this node no longer holds the job {0}")] pub struct
  LostJobLease(pub String)`; `pub async fn claim(store: &dyn Store, name: &str, node_id: &str, now: f64,
  dead_after: f64) -> anyhow::Result<Option<JobLease>>` (one transaction: insert if absent, lock, take when
  the holder is this node, empty or not alive; epoch + 1 when the holder changes; `expires_at` refreshed);
  `pub async fn release_all(store: &dyn Store, node_id: &str) -> anyhow::Result<()>`; `pub struct
  Jobs<'a>`, `pub fn AppState::jobs(&self) -> Jobs<'_>`, `pub fn Jobs::run_once<F, Fut>(&self, name:
  &'static str, every: Duration, job: F) where F: Fn(AppState, JobLease) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = anyhow::Result<()>> + Send + 'static` (a name that breaks the rule, or `every <
  MIN_EVERY`, panics; a name registered twice on one node is logged and ignored; every `every` the node
  claims, and runs the job when it holds it; a run that errs or panics is logged and the next tick runs
  again; out of place or draining: no claim).

- [ ] **Step 1: Failing tests** `tests/jobs.rs`: `a_job_runs_every_tick_on_one_server` (SQLite, and
  PostgreSQL without a secret: every 1 s, at least 3 runs in 3.5 s, one epoch); `a_job_runs_on_one_node_of_two`
  (PostgreSQL, two nodes register it: over 5 s one node ran, the other never);
  `a_job_moves_when_its_node_dies` (PostgreSQL: crash the holder → the other runs within `dead_after + 2` s,
  epoch + 1); `a_job_moves_at_once_when_its_node_stops` (shutdown → the other runs within 2 s);
  `a_stale_job_lease_cannot_write` (A holds; A's node row made stale by SQL; B claims; A's `fence` in a
  transaction → `LostJobLease`, its write rolled back); `a_job_that_fails_or_panics_runs_again_next_tick`;
  `a_draining_or_out_of_place_node_runs_no_job`. Unit: `job_names_are_checked`.
- [ ] **Step 2: Run** `cargo test -p oswx-server --test jobs -j 2` and `PY tools/test_postgres_rust.py
  --test jobs`: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them (PASS), `--test takeover --test drain` on PostgreSQL (unchanged), then the whole
  check (public).
- [ ] **Step 5: Commit** `jobs: named jobs run once per cluster under an epoch-fenced lease`.

### Task 10: The licence at run time, its CLI

**Files (ee):**
- Modify: `crates/ee/Cargo.toml` (`oswx-licence`, `toml`, `chrono`), `crates/ee/src/lib.rs`,
  `crates/ee/src/migrations.rs`, `crates/eed/src/main.rs`
- Create: `crates/ee/src/licence/{mod,runtime}.rs`, `crates/ee/src/entitlements.rs`,
  `crates/ee/src/tiers.toml`, `crates/ee/src/cli.rs`, `crates/ee/tests/free.rs`, `crates/ee/tests/licence.rs`

**Interfaces:**
- Consumes: Task 1 hooks, Task 4 `AppState::ext_db(Scope::Directory)` and `start`, Task 5
  `Everywhere::ext`, Task 6 `ExtCommand`/`CommandEnv`/`run_with`, Task 8 `oswx_licence`.
- ee migration `0001_licence` (directory): `CREATE TABLE ee_licence (slot VARCHAR(16) NOT NULL PRIMARY KEY,
  licence TEXT NULL, installed_at DOUBLE PRECISION NULL, installed_by VARCHAR(32) NULL, max_seen DOUBLE
  PRECISION NOT NULL)`; `INSERT INTO ee_licence VALUES ('current', NULL, NULL, NULL, 0)` (PostgreSQL:
  `COLLATE "C"` on the text columns).
- `tiers.toml`: `[team] features = ["sso_oidc", "audit", "console", "libraries_releases",
  "libraries_permissions", "libraries_approval", "libraries_import"]`, `audit_retention_days = 90`;
  `[enterprise]` the same plus `"sso_saml", "scim", "region_choice"`, `audit_retention_days = 365`.
- Produces: `pub struct EeConfig { pub keys: Vec<TrustedKey>, pub licence_text: Option<String>, pub reread:
  Duration, pub recheck: Duration }` with `pub fn from_env() -> anyhow::Result<EeConfig>` (built-in keys;
  `OSWX_COLLAB_LICENCE` or the file named by `OSWX_COLLAB_LICENCE_FILE`, both set → error);
  `pub fn EeExtensions::new(config: EeConfig) -> EeExtensions`, `pub fn from_env() -> anyhow::Result<Self>`;
  `pub fn EeExtensions::licensing(&self) -> Arc<Licensing>`;
  `pub enum EeState { None, Invalid, NotYetValid, Valid, Grace { ends: i64 }, Expired }`;
  `pub enum Source { None, Environment, Stored }`; `#[derive(Clone)] pub struct Current { pub licence:
  Option<Licence>, pub state: EeState, pub source: Source, pub entitlements: Entitlements }`,
  `pub fn Current::paid(&self) -> bool` (Valid or Grace); `pub struct Entitlements(BTreeSet<String>)` (tier
  table ∪ the key's features; empty unless paid) with `has(&self, name: &str) -> bool`, `names(&self) ->
  Vec<&str>`; `pub struct Licensing` with `pub fn current(&self) -> Current` (memory only), `pub async fn
  reload(&self, db: &ExtDb, now: f64) -> anyhow::Result<()>`, `pub async fn install(&self, db: &ExtDb, text:
  &str, by: Option<&str>, now: f64) -> Result<Licence, InstallError>` (`InstallError`: the `LicenceError`,
  `FromEnvironment`, `OtherDeployment { installed: Deployment }`); `pub fn commands(ext: &EeExtensions) ->
  Vec<ExtCommand>` (`licence install <TEXT|@FILE|->`, `licence show`); `cli::install(env: &CommandEnv,
  licensing: &Licensing, text: &str) -> anyhow::Result<String>` and `cli::show(...)` for tests.
- Hooks: `server_info` → `{"edition": "ee", "features": [sorted names]}` when paid, `{"edition": "ee",
  "features": []}` when Expired, `{}` otherwise; `me_info` → `{"licence": {"state": "grace"|"expired",
  "expires": <unix>, "grace_ends": <unix>}}` for a server admin or org owner in Grace or Expired, `{}`
  otherwise; `on_bus("licence", _)` → `reload`; `on_bus_gap` → `reload`; `start` keeps the state and spawns
  the loop (reload at once; reload every `reread`; every `recheck` write `max_seen = max(max_seen, now)`);
  every other hook as `NoExtensions`. A state change is logged at info with id, customer and expiry.
  Judging time: `now` unless `now < max_seen - CLOCK_BACK`, then `max_seen` (logged at warn once).
- `eed/src/main.rs`: `oswx_serverd::run_with(Arc::new(ext), oswx_ee::commands(&ext))` with `ext =
  EeExtensions::from_env()` (an error ends with exit code 2 and the message).

- [ ] **Step 1: Failing tests** (`oswx_server::testing::TestServer::start_ext`, keys made in the test):
  - `crates/ee/tests/free.rs`: `no_key_is_exactly_the_free_server` (server_info has no `edition`; `/api/me`
    has no `licence`; `/admin` answers the same 404 body as `/no-such-path`; a `World` document opens and
    edits).
  - `crates/ee/tests/licence.rs`: `a_valid_key_from_the_environment_switches_on_the_edition` (features hold
    `console` for Team); `grace_shows_a_banner_to_admins_and_owners_only`; `an_expired_key_turns_paid_features_off_and_touches_no_data`;
    `a_tampered_or_unknown_key_is_as_no_key`; `a_key_not_yet_valid_is_as_no_key`;
    `a_clock_set_back_does_not_revive_an_expired_key` (`max_seen` set two days past `expires + 30 days`; the
    manual clock at `expires - 1 day` → Expired); `a_stored_key_is_read_again` (`reread` 1 s: a key written
    by `install` on one server's database is in effect within 2 s); `a_key_installed_on_one_node_reaches_the_other`
    (PostgreSQL, two nodes, `install` then `everywhere().ext("licence", {})` → within 2 s);
    `the_environment_wins_over_a_stored_key`; `install_refuses_a_key_of_the_other_deployment_while_one_is_valid`;
    `install_and_show_on_the_command_line` (`cli::install` with a test key → its line; `cli::show` names id,
    customer, tier, state, source and never prints the text); `a_hostile_install_is_refused` (5,000
    characters; text with `\0`; `@` a missing file → error lines, nothing stored);
    `the_ee_migrations_keep_the_rule` (`check_migrations` Ok; both dialects applied).
- [ ] **Step 2: Run** `cargo test --workspace -j 2` (ee): FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the whole check (ee) (PASS).
- [ ] **Step 5: Commit** (ee) `ee: licence states, entitlements, banner and the licence commands`.

---

### Wave 4 (parallel): Tasks 11-12

### Task 11: The console shell and the operator licence page

**Files (ee):**
- Create: `crates/ee/src/console/{mod,session,csrf,pages}.rs`, `crates/ee/tests/console.rs`
- Modify: `crates/ee/Cargo.toml` (`maud`, `hmac`, `sha2`, `subtle`, `hex`), `crates/ee/src/lib.rs` (`routes`),
  `crates/ee/src/migrations.rs` (`0002_console_sessions`)

**Interfaces:**
- Consumes: Task 7 `check_password`, `sessions::{issue, end}`, `ApiForm`; Task 4 `ExtDb`; Task 1
  `ExtRoutes`, `RequestMeta`, `emit`; Task 10 `Licensing::{current, install}`; Task 5 `Everywhere::ext`.
- ee migration `0002_console_sessions` (directory): `CREATE TABLE ee_console_sessions (token_hash
  VARCHAR(64) NOT NULL PRIMARY KEY REFERENCES sessions (token_hash) ON DELETE CASCADE, user_id VARCHAR(32) NOT
  NULL, signed_in_at DOUBLE PRECISION NOT NULL, last_seen DOUBLE PRECISION NOT NULL)`.
- Produces: `pub fn console::routes(state: AppState, licensing: Arc<Licensing>) -> ExtRoutes` (body limit
  16 KiB); constants of Global Constraints; `pub fn csrf_token(raw_token: &str, form: &str) -> String` (hex
  HMAC-SHA256 keyed with the raw session token, over `"oswx-console-csrf\0" + form`).
- Routes: `GET /admin` (302 to `/admin/licence` for a signed-in server admin, to `/admin/sign-in`
  otherwise); `GET`/`POST /admin/sign-in` (`ApiForm { email, password }`; `check_password` with the client
  address; `sessions::issue(.., "console", 8 h)`; the ee row; `Set-Cookie`; `emit(SignedIn)` with `client:
  "console"`); `POST /admin/sign-out` (CSRF; `sessions::end`; cookie cleared with `Max-Age=0`); `GET`/`POST
  /admin/confirm?next=<path>` (password again; `signed_in_at = now`; `next` only a path under `/admin/`, else
  `/admin`); `GET`/`POST /admin/licence` (server admins, else 404; shows id, customer, deployment, tier,
  entitlements, seats, not before, expires, state, source, never the text; upload `ApiForm { licence, csrf }`
  needs `signed_in_at` within 900 s, else 303 to `/admin/confirm?next=/admin/licence`; on success `install`
  with `by`, then `everywhere().ext("licence", {})`).
- Every console path answers the server's 404 body unless the licence state is Valid, Grace or Expired
  (Planner's call 3). Every POST needs `Origin` (or, without it, `Referer`) of `public_url`'s origin, else
  403; every POST of a signed-in form needs its CSRF token, else 403. A GET never changes anything. Every
  answer carries the security headers. A request reads only the cookie named exactly `__Host-oswx_console`;
  a session whose `last_seen` is over 1,800 s old, or that has no ee row, is ended and sent to sign-in;
  `last_seen` is written when 60 s old or more.

- [ ] **Step 1: Failing tests** `crates/ee/tests/console.rs` (a test key; `public_url` `http://testserver`;
  requests set `Origin: http://testserver` unless the test says otherwise):
  `an_operator_signs_in_sees_the_licence_and_signs_out`; `the_console_is_404_without_a_key`;
  `the_cookie_is_host_prefixed_httponly_secure_strict`; `a_post_without_or_with_a_wrong_csrf_token_is_refused`;
  `a_csrf_token_dies_with_its_session`; `a_cross_origin_post_is_refused` (`Origin: https://evil.example`,
  and no `Origin` nor `Referer`, on sign-in and on upload → 403, nothing changed);
  `a_get_never_changes_anything` (`GET /admin/sign-out` → 405; `GET /admin/licence?licence=...` installs
  nothing); `idle_and_absolute_expiry_sign_out` (manual clock: 31 min idle → sign-in page and the
  `sessions` row gone; a request every 20 min until 8 h + 1 min → signed out);
  `uploading_a_key_needs_a_recent_sign_in` (16 min after sign-in → 303 to confirm; after confirm the upload
  works); `confirm_redirects_only_inside_the_console` (`next=https://evil.example`, `next=//evil.example`,
  `next=/api/me` → `/admin`); `a_non_admin_sees_no_operator_page`; `a_cookie_under_another_name_is_ignored`;
  `hostile_forms_are_refused` (17 KiB → 413; `\0` → 422; a missing field → 422; a licence of 4,097+ bytes →
  the page says too long, nothing stored); `console_answers_carry_the_security_headers`;
  `a_wrong_password_counts_against_the_sign_in_limits` (the same 429 as the API after `L1`);
  `signing_in_emits_an_event_with_the_console_client`; `a_key_uploaded_on_one_node_is_used_by_the_other`
  (PostgreSQL, two nodes, within 2 s).
- [ ] **Step 2: Run** `cargo test -p oswx-ee --test console -j 2`: FAIL.
- [ ] **Step 3: Implement** with maud; no inline script or style attribute (the CSP forbids them).
- [ ] **Step 4: Run** the whole check (ee) (PASS).
- [ ] **Step 5: Commit** (ee) `console: sign-in, session, CSRF, step-up and the operator licence page`.

### Task 12: Public docs

**Files:**
- Modify: `docs/protocol.md` (refusal bodies and statuses; `x-request-id`, `x-oswx-client`; the admin users
  routes; `/api/me` may carry extension keys), `docs/self-hosting.md` (the `disable-account` and
  `enable-account` commands; extension commands), `CHANGELOG.md` (Unreleased: the seams, the admin users
  routes and commands, migration `0005`), `AGENTS.md` (the new modules `ext_db.rs`, `jobs.rs`,
  `accounts.rs`, `routes/admin_users.rs`; the `testing` feature and its clippy line in "Before you finish";
  the `-- scope:` rule beside rule 8; that `ext.rs` hooks take a `Context` and refuse with `Refusal`)

**Interfaces:** consumes the merged Tasks 1-9.

- [ ] **Step 1:** Write the changes; every route, header, status and code named in the docs is checked
  against the code (grep) before it is written.
- [ ] **Step 2: Run** `cargo test -p oswx-server --lib protocol_doc -j 2` and `cargo test -p oswx-core
  --test protocol_doc -j 2` (PASS), then the whole check (public).
- [ ] **Step 3: Commit** `docs: the 4a seams`.

---

## After the waves (coordinator and owner)

1. Coordinator: whole check of both repositories on the merged branches; a whole-branch review of each.
2. Coordinator, with the owner's go: push `p4/4a` (public), open the PR, merge when the five checks pass
   (`gh pr merge --squash`).
3. Coordinator: in the ee branch set `rev` to the public merge commit, delete the local `.cargo/config.toml`
   patch, run the whole check (ee) and let ee CI pass; merge `p4/4a` into ee `main` with the owner's go.
4. Owner, offline, before any key is issued: `licence-tool keygen --kid <kid> --out <offline place>`; add
   the printed public key to `crates/licence/src/keys.rs` (`BUILT_IN`) in an ee commit. The secret never
   enters a repository, CI or a deployed host.
