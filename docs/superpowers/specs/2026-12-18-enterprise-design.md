# Project 4: Enterprise (design)

Date: 2026-12-18. Status: proposed. Builds on the rebuild design (`2026-11-25-collab-rebuild-design.md`,
"Enterprise"), the several-machines design (`2026-12-15-several-machines-design.md`), the seam-gap note
(`plans/2026-11-27-enterprise-seam-gaps.md`) and the code at 0196302 (3c merged). The owner's answers of
2026-12-18 (two rounds) are binding and are summarised under "Owner decisions" at the end. The builder check
(`.claude/p4-builder-check.md`) items 1, 3, 5, 6 and 9 are settled here as **(my call)**. Calls the owner did not make are
marked **(my call)**. Seam gaps are numbered as in the project 4 survey (1 to 17); this design adds 18 to 21.

## Intent

openswx-collab is free and open source. Project 4 adds what an organisation pays for: identity it controls
(SSO, SCIM), evidence (an audit log), administration (a web console), billing and seats, and shared part
libraries with release control. It also adds data residency for the hosted Cloud. Two buyers:

- **Cloud**, hosted by us: self-serve Team, sales-led Enterprise, and a small free plan.
- **Licensed self-host**: the same binary, switched on by a yearly signed licence key.

Why now: the collaboration core, the client and several machines (projects 1 to 3) are done. Without a paid tier
there is no way to fund the work. The seams in `ext.rs` were designed for this but have gaps that only show once
paid code is written against them.

## Goals

1. One private crate, `openswx-collab-ee`, builds one binary and one public image. With no key it is exactly the
   free server. A key switches on paid features. Cloud and self-host differ only in key and configuration.
2. SSO: OIDC and SAML per organisation, enforceable for the org's projects. A verified email domain makes the org
   the owner of those accounts. On self-host, one server-wide identity provider is an option.
3. SCIM 2.0: provision, update and deprovision accounts and groups.
4. An audit log of sign-in and access, admin, role and sharing changes, and document opens and downloads. It is
   kept 90 days (Team) or 1 year (Enterprise), can be downloaded as JSON or CSV, and is tamper-evident (a hash
   chain).
5. A web admin console, served by the server, covering identity, seats, billing, audit and library permissions.
6. Stripe billing for Cloud. Editors are paid seats and viewers are free. Two tiers (Team, Enterprise) plus a
   free Cloud plan. Prices are Stripe configuration, never code.
7. Shared part libraries:
   - free: a project flagged as a library, usable by every project of its org;
   - paid: versioned releases, per-library permissions and approval, and bulk import of vendor catalogs
     (converted by the desktop client).
8. Regions: a global account directory with each org pinned to one region. Document content, blobs and the
   journal stay in the org's region. One region live at launch (US), and the directory is in the US too. More
   regions come later without a data migration.
9. Cloud runs from Compose files, documented settings and a step-by-step runbook (section 11). There is no
   infrastructure as code, and the provider, domain and Stripe account are chosen at deploy time.

## Non-goals (first paid release)

- Audit streaming (webhook, bucket, SIEM). It comes after the release, Enterprise only.
- Vendor catalog connectors (McMaster-Carr, TraceParts). Only the customer's own files are imported.
- Libraries shared across organisations; public catalogs.
- Moving an org from one region to another (an operator export and import, later).
- More than one live region at launch.
- Infrastructure as code, or a chosen hosting provider.
- Keeping an org's audit log or billing records after the org is deleted (section 12).
- SOC 2, FedRAMP, ITAR claims; customer-managed encryption keys.
- An SPA console, or a console inside the desktop app.
- Usage reporting or phone-home from licensed servers.

## Anti-goals

- **No paid code in the public repository**, and no public behaviour that only makes sense for the paid build.
  Seams are generic.
- **No visible difference between Cloud and self-host** in anything a user sees, beyond what configuration
  chooses (the region picker and billing pages exist only where configured).
- **A licence lapse or an unpaid bill never deletes or hides data.** Export always works.
- **No geometry in the server** (rule 1). Bulk import converts in the client.
- **No DRM theatre.** The licence check stops honest mistakes; the contract stops the rest. No obfuscation, no
  phone-home.

## Constraints

- **AGENTS rules 1 to 8 hold as written.** Where this design touches them:
  - Rule 2 (all or nothing): audit and directory updates are written to an **outbox in the same transaction**
    as the change (gap 8). They are never sent after the commit on a best-effort basis.
  - Rule 4 (never trust a field): every new body comes through `ApiJson`, `ApiPath`, `ApiQuery`, or a new
    `ApiForm` (console forms). SAML XML and SCIM JSON get their own bounded parsers (see Security). Each new
    route has a hostile test beside the friendly one.
  - Rule 6 (a project you cannot open does not exist for you): applies to restricted libraries, the console and
    region routing.
  - Rule 7 (tokens hashed, no secrets in logs): applies to SCIM tokens, SSO client secrets, the licence and
    console cookies. The audit log is the one place an IP address is stored in clear; rule 7 gains a sentence
    saying so.
  - Rule 8 (migrations for both dialects): applies to the public and the extension migrations. Extension
    migrations also gain a **scope** (directory or region).
- **Rule 9 is out of date.** At 0196302 it already describes several nodes on one PostgreSQL database (3c). It
  does not describe regions. Proposed text, replacing the rule:

  > 9. **One node holds a document, and one cluster holds a region.** An open document, its locks, presence
  > and recent change ids live in the memory of the node that holds its lease (`room_leases`, checked by epoch
  > in every journal write). Several processes on one PostgreSQL database form a cluster (a cluster secret;
  > never on SQLite). Another process sees or changes a node's memory only through the bus (at most once; the
  > access recheck is the backstop) and the database. Anything another node must act on goes through
  > `AppState::everywhere()`, never straight to the hub or the session cache. A node takes a lease only from a
  > node that is not alive or that released it, and fences itself when its heartbeat lapses. A request that
  > proves the cluster secret is never relayed or forwarded again. **A region is one cluster on its own
  > database. Accounts, sessions and sign-in live in the directory, reached only through `AccountStore`. In a
  > single-database server the directory is the same database. A node never reads another region's database,
  > and nothing is relayed between regions. What another region must act on goes through `directory_events`.**
  > Do not add anything that assumes another process can see or change that memory.

- **Several nodes everywhere.** Every paid feature works on a cluster:
  - caches are invalidated through the bus (gap 13);
  - background jobs run once per cluster under a job lease (gap 14);
  - nothing keeps per-org state in one node's memory except the existing room state.
- **Portable hosting.** PostgreSQL, S3-compatible storage and a load balancer. No managed-service lock-in, and
  Stripe is the only third-party service Cloud needs.
- **Hooks are bounded.** Every ee hook runs under `hook_timeout`. Hooks on hot paths (WebSocket join, request
  filter, editor grant) **do no I/O of their own**: they read in-memory state (entitlement caches) and the
  figures the public code passes in. When a hook needs a count, the public code reads it from the local database
  inside its own transaction and passes it in (section 2) **(my call)**.

## Approaches considered

**A. Regions (the owner chose a global directory; how to build it):**

1. *A directory service.* A separate HTTP service holds accounts. Regions call it for sessions, and it calls
   regions for membership changes. Clean boundaries, but it is a second program with its own API, auth between
   services, and an availability tier of its own.
2. *A directory database (picked).* The directory is a PostgreSQL database that every region's nodes connect
   to, as a second pool, through one narrow `AccountStore` interface:
   - Account routes (sign-in, SSO, sessions, `/api/me`) run on any node of any region.
   - Org data stays in the region database.
   - Effects that cross regions (end a session, disable an account) are rows in `directory_events`. Each
     region tails them under a job lease and replays them on its own bus.

   No new program, no service-to-service API, and the code path is the same in a single-database server.
   Costs:
   - a sign-in from a far region pays cross-region round trips (sessions are cached 30 s, as now);
   - every region holds credentials to the directory, so a compromised region reaches every account (accepted:
     we run every region).
3. *Signed session tokens checked offline per region.* Fewer directory reads, but revocation needs a push
   anyway and token formats become a protocol. Not worth it at our scale.

**B. Admin console.** Server-rendered HTML from Rust (maud or askama, plain forms, a little vanilla JS, strict
CSP) **(my call)**, against an SPA. Reasons: no Node toolchain or front-end supply chain, one language, and the
rule-4 extractors apply to forms. An SPA can replace pages later if the console outgrows forms.

**C. SAML.**

1. `samael` with its xmlsec (libxml2) backend in strict single-signature mode **(my call, to verify)**.
2. A pure-Rust crate (`saml-rs`, `opensaml`): young and unaudited.
3. A broker (Keycloak, Dex) in front: a second service for every self-hoster.

Picked: (1), isolated in its own crate behind a cargo feature, with the validation rules in Security, XSW test
vectors, a fuzz target and an external review before the release. The builder must first confirm that the
crate's licence and its single-signature mode are as the research says (both unverified).

**D. Licence format.** A plain Ed25519 signature over canonical JSON **(my call)**, against a JWT: no algorithm
field to confuse and fewer dependencies.

**E. Audit storage.** The audit tables live in the org's region database, filled from the outbox by a
once-per-cluster drainer that builds the hash chain **(my call)**. Rejected: a separate log store, which is one
more thing to run, and hashing in the request path, which would serialise every org's writes on its chain head.

## Design

### 1. Editions, tiers, entitlements

- **One binary**, `openswx-collab-server-ee`, built by `openswx-collab-ee`. Its `main` is
  `oswx_serverd::run_with(EeExtensions::from_env(), ee_commands())`.
- With no valid key, `EeExtensions` answers every hook as `NoExtensions` does, and every ee route answers 404.
- **The key decides the deployment.** A licence carries `deployment: cloud | self_host`. Cloud is a Cloud
  licence plus Stripe settings, so a self-hoster cannot switch Cloud mode on with an environment variable.
- **Entitlements** are named flags, such as `sso_oidc`, `sso_saml`, `scim`, `audit`, `audit_retention_days`,
  `console`, `libraries_releases`, `libraries_permissions`, `libraries_approval`, `libraries_import` and
  `region_choice`. Each **tier** is a table of entitlements kept in configuration that ships with the binary
  and that the Cloud licence can override. Changing what a tier includes is configuration, not code.
- **Starting tier contents (my call; configuration):**

  | | Free (Cloud) | Team | Enterprise |
  |---|---|---|---|
  | Collaboration, basic libraries | yes | yes | yes |
  | Editors | small cap (config) | paid seats | paid seats |
  | Viewers | cap (config) | free, no cap | free, no cap |
  | OIDC SSO, enforcement, domain verification | - | yes | yes |
  | SAML, SCIM | - | - | yes |
  | Audit log, retention | - | 90 days | 1 year |
  | Audit streaming (later) | - | - | yes |
  | Console | members only | yes | yes |
  | Library releases, permissions, approval, bulk import | - | yes | yes |
  | Region choice | default region | default region | any live region |

  OIDC is in Team to avoid an "SSO tax" on small teams; SAML and SCIM are Enterprise, per the owner.
- **Self-host** takes its tier and features from the key (Team or Enterprise), and its seat cap is the key's.
  Without a key it is free and has no limits beyond the free server's.
- **When a paid plan ends** (owner decision). This covers a self-host licence after its 30 days of grace, and a
  Cloud subscription that lapses or downgrades (Enterprise to Team, or paid to free).
  - A fixed **keep-running set** stays on, whatever the tier:
    - sign-in through the org's existing SSO connections, OIDC and SAML alike;
    - domain-owned (managed) accounts: password sign-in stays refused for them;
    - audit recording.
  - Everything else the old tier had and the new one lacks switches off. Examples: SCIM answers 403
    `plan_required`, audit search and export stop, library extras become read-only (published releases stay
    pinned and readable), and new SSO connections cannot be added.
  - What the keep-running set needs in order to work stays available in the console **(my call)**. That
    covers:
    - "require SSO" enforcement for the org's projects;
    - updating an existing connection's certificates or metadata, so an IdP key rotation does not lock people
      out;
    - disabling and enabling managed accounts;
    - break-glass owners.
  - Audit retention follows the current tier. With no audit entitlement left, the last paid tier's retention
    applies **(my call)**.
  - Data is never touched, and it all comes back when a plan with the feature is bought again.
  - The keep-running set is a fixed list in code, not tier configuration, because it protects access to data
    (the anti-goal).

### 2. Seats

- **An editor** of an org is a member whose org role is admin or owner, or who holds editor or owner in any live
  project of the org, libraries included. Every other member is a **viewer** and is free.
- **Public part (gap 7, extended).** The public server decides when a write would make a non-editor an editor:
  - an invite accepted with editor roles;
  - an org role raised to admin;
  - a project member set to editor or owner;
  - a project created (its creator becomes owner);
  - a group sync that grants a role.

  Then, **inside the write's own transaction**, it locks the org row. The org queue is per process, so it
  is not enough on a cluster; the row lock is what serialises nodes. Still in the transaction, it counts the
  org's editors (and, when the extension asks for a server-wide scope, every editor on the server) and calls
  `before_editor_grant(ctx, org, user, editors_after, server_editors_after)` **(my call)**.
  - The hook does no I/O. It compares the figures with the cap in its entitlement cache and answers at once.
  - So the hook runs while the row lock is held, and the "no I/O on hot paths" rule keeps that short. A hook
    that times out refuses, and the transaction rolls back.
  - Counts are exact on a cluster: two nodes granting in one org at once are serialised by the row lock.
  - For the server-wide count (the self-host licence cap), the transaction also locks one row of a new
    `server_locks` table (`name = 'seats'`). Editor grants are rare, so that lock costs nothing that matters.
- **Cloud.** The seat cap of an org is, in order: a manual operator figure, the Stripe subscription quantity,
  the plan default (precedence carried over from the Python stub).
  - At the cap, the grant is refused with 402 `seat_limit` and a URL to the console's billing page.
  - Admins raise the quantity in the console (Stripe prorates). A decrease applies at renewal.
- **Self-host.** The key's cap counts distinct editors across the whole server, exactly, through the
  `server_locks` row.
- **A Cloud org with more editors than its plan allows**, after a lapse or a downgrade (owner decision):
  - for 14 days, editing continues, new editor grants are refused, and a banner shows;
  - after that, the org is **read-only**: `before_join` caps every role at viewer, and REST writes answer 402
    `plan_limit`;
  - connections that are already joined are re-checked at once (section 3a);
  - export and the console keep working;
  - it lifts as soon as editors fit the plan or payment resumes.
- **Creating orgs on Cloud** (owner decision). Any signed-in account with a verified email may create orgs, but
  owns **at most one free org**.
  - `before_org_create` counts the orgs the account owns that are on the free plan, from `account_orgs` and
    `ee_org_plans` in the directory.
  - A further org is created in the state `awaiting_payment` **(my call)**: its owner can open the console's
    billing page and nothing else, and project creation answers 402 `plan_limit` with the checkout URL.
  - It becomes usable when its subscription is active. An `awaiting_payment` org unpaid after 14 days is
    deleted.
  - The same one-free-org rule applies when ownership of a free org is transferred to an account that already
    owns one **(my call)**.
  - Self-host keeps today's rule (server admins, or `open_registration`).
- **Lapsed licence:** see sections 1 and 7.

### 3. Regions and the directory

**What lives where.**

| Directory (global) | Region (the org's) |
|---|---|
| `users` (authoritative), `oauth_identities`, `sessions`, `login_codes`, `oauth_states`, `password_resets`, `rate_counts`, `sign_in_networks` | `users` as a **projection** (id, email, name, disabled, deleted_at: the target of the region's foreign keys) |
| `session_sso` (a session's SSO proofs, one per org: section 4) | |
| `org_directory` (org id, region, name, state), `account_orgs` (user, org, role: the "my orgs" index), `account_regions` (the regions an account has a projection in) | `orgs`, `org_members`, `invites`, `projects`, `project_members`, `folders`, `documents`, `changes`, `snapshots`, `versions`, assembly tables, blobs (the region's bucket) |
| `regions` (id, name, `api_base`, accepting new orgs) | `nodes`, `room_leases`, `job_leases`, PgBus channel |
| `directory_events` (cross-region effects, and audit events bound for a region), `region_cursors` (how far each region has read) | `event_outbox`, `directory_cursor` |
| ee: licence, plans and Stripe state, SSO connections, verified domains, SAML replay cache | ee: audit log, SCIM tokens, groups, library settings, releases, import jobs |

- **The residency promise.** Document content, history, versions, blobs, exports, project and folder names, and
  the org's audit log stay in the region.
- **What is global.** Account identity (email, name, credentials), sessions, SSO configuration, the org's
  name and region, and billing state.
- **Location** (owner decision): the directory and the first region (`us-1`) are both in the US. The DPA says
  that account identity is held in the US for every customer, whatever their org's region.

**Single database: self-host, and tests.** `OSWX_COLLAB_DIRECTORY_DATABASE_URL` is empty, so `AccountStore`
uses the same pool and the region's `users` table *is* the authoritative one. No `regions` rows exist, so
`region` and `api_base` are `null` in answers and no `directory_events` are written. This is today's server.

**Split (Cloud).** Both databases must be PostgreSQL. `OSWX_COLLAB_REGION` names this node's region and
`OSWX_COLLAB_DIRECTORY_DATABASE_URL` points at the directory.

- **At launch the directory and the first region are separate databases**, even with one region live (they may
  share a PostgreSQL server). Adding a region therefore needs no data move.

**Migration scopes (my call).**
- Every migration from 0005 on, public or ee, declares a scope: `directory`, `region` or `both`. A public file
  starts with a `-- scope:` line that the runner reads. An ee pair carries the scope in its struct.
- **The released migrations 0001 to 0004 are `both`, and run unchanged on both databases** (rule 8 forbids
  editing them).
  - The directory then has empty org, project and document tables.
  - The region has empty account tables (`sessions`, `login_codes`, `oauth_*`, `password_resets`,
    `rate_counts`, `sign_in_networks`) beside its `users` projection.
  - No data step is needed, because Cloud starts split and empty.
- **The empty tables are dead by construction.**
  - Code reaches account tables only through `AccountStore`. The region store's trait has no session, code,
    reset or limit methods.
  - In split mode `AccountStore` holds the directory pool, and the region pool is never given to it.
  - A split-mode test runs the server suite and then checks that the region database's account tables and the
    directory's org tables are still empty.
- **The schema tests compare dialects per scope.** In each dialect, the schema of a fresh single database
  equals the union of a fresh directory and a fresh region (the same tables, since 0001 to 0004 are in both).
- The `migrate` command takes `--scope directory|region|all`. In a single database the default is `all`; in
  split mode it is the node's role, and the directory is migrated once from any node with
  `--scope directory`.

**How a request finds its region.**

- `GET /api/server` lists `regions: [{id, name, api_base}]` (empty on self-host).
- `GET /api/orgs` (from `account_orgs`) and `GET /api/me` give each org its `region` and `api_base`.
- The client sends account routes to its configured server URL. Everything org-scoped (projects, documents,
  WebSockets, blobs, invites, the console) goes to the org's `api_base`. This is an openswx client change. It
  ships before a second region opens, and while one region is live every `api_base` is the same host.
- **A misrouted request.**
  - A project, document or invite id the region does not hold answers 404. Ids carry no region, and this
    gives nothing away (rule 6).
  - An org id the caller is a member of, held by another region, answers 421 `wrong_region` with `api_base`.
    Any other org id answers 404.
  - Nothing is relayed between regions.
- Invite links and console links are built on the org's `api_base`.

**Creating an org.**

1. The client posts `POST /api/orgs {name, region?}` to that region's `api_base`. The region must be in
   `regions` and accepting new orgs. `before_org_create(ctx, region)` applies section 2's Cloud rules (a
   verified email, one free org per account), and a region other than the default needs `region_choice`.
2. The node writes `org_directory(state = creating)` in the directory, then creates the org in its region
   database, then marks the directory row `active`.
3. A once-per-region reconciler removes `creating` rows older than 10 minutes that have no org in the region.

**Keeping the directory's index true.** Region writes that change `account_orgs` or `org_directory` (member
added, removed, role changed, org renamed or deleted) write an outbox row in the same transaction. The outbox
drainer applies them to the directory idempotently. The "my orgs" list is eventually consistent (seconds);
access decisions are always made by the region.

**Accounts seen by a region.**

- A region upserts its `users` projection row when an account first acts there: an invite is accepted, or a
  session is validated for an org route.
  - The same transaction writes an outbox row that adds `(user, region)` to `account_regions` in the
    directory.
  - `directory_events` of kind `user_changed` and `user_disabled` keep the projection current.

**Account export and deletion across regions (my call).** Under rule 9, no node reads another region's
database.
- **Export.** `GET /api/me/export` on any host answers with what the directory holds about the account:
  account, identities, sessions, `account_orgs`, and SSO proofs without tokens. It adds
  `regions: [{id, api_base}]` from `account_regions`.
  - `GET /api/me/export/region` on each `api_base` answers with that region's part: projects, versions you
    named, changes you made, as today's export does.
  - The openswx client and the console gather all the parts into one file. In a single database
    `GET /api/me/export` returns everything, as today, and `regions` is empty.
- **Deletion.** `DELETE /api/me` runs in the directory:
  1. it checks `account_orgs` for orgs where the account is the only owner (refused 409, as today);
  2. it empties the account row as today ("Deleted user": email, name and credentials cleared, the id kept),
     deletes sessions and identities, and writes a `user_deleted` directory event.
  - Each region's tail then **empties its projection the same way**, keeping the id for history pages, and
    removes the account's org and project memberships in one transaction. Nothing personal is left in any
    region, and history still says "Deleted user".
  - The race with a region that is making the account an owner at that moment: a region refuses to make an
    account an owner when the directory's `users.deleted_at` is set, which it reads in the request.
  - If the event still finds the account to be an org's only owner (the region committed first), the region
    promotes the longest-standing admin to owner. If there is none, it flags the org "ownerless" for the
    operator console. Both outcomes are audited.

**Sessions across regions.**

- Any node validates a token through `AccountStore`, with the existing 30 s trust cache.
- Ending a session or an account does three things:
  1. writes `directory_events` in the same directory transaction;
  2. applies `everywhere()` locally at once;
  3. lets each other region's tail job (once per region, polling about every second) replay the event on its
     own bus.

  Delay is bounded by the poll, or by the 30 s trust window if a region is behind.
- **The tail job.**
  - It reads `directory_events` addressed to all regions or to its own (column `region`, null for all).
  - It applies each event in a region transaction that also advances `directory_cursor`, so each event is
    applied once. Audit events become `event_outbox` rows keyed by the directory event id (section 6).
  - It writes its position back to `region_cursors` in the directory. Rows that every live region has passed
    are pruned after 7 days.
- **Directory unavailable.**
  - Open documents keep working.
  - Sessions already cached stay trusted for up to `OSWX_COLLAB_DIRECTORY_GRACE` (default 300 s) **(my call)**.
  - Sign-in and new tokens answer 503 `busy`.

**How it fits 3c.** Each region is a 3c cluster:
- its own `nodes`, leases, PgBus, drain and takeover;
- the cluster secret is per region;
- the HMAC key of `rate_counts` and `sign_in_networks` must be the same in every region (they live in the
  directory), so it comes from a directory-wide secret, `OSWX_COLLAB_DIRECTORY_SECRET`, when split.

Metrics are per region.

**Launch topology (Cloud).** This is the topology of section 11:
- the directory database and region `us-1` (its database, bucket, nodes and proxy at `us-1.<domain>`), all in
  the US;
- the global host `api.<domain>` points at `us-1`'s proxy, and account routes and Stripe webhooks use it;
- a second region adds a database, a bucket, nodes, a `regions` row, and the global host's routing to any
  healthy region.

### 3a. Changes that reach connections already joined (my call)

Read-only, suspension and SSO enforcement must also apply to people who are already in a document.

- **Public: `BusMsg::RecheckOrg { org }`**, sent through `everywhere()`. Every node that holds a room of the
  org re-runs, for each joined connection, the same check a join runs: role from `access.rs`, then
  `before_join`. The result:
  - **role lowered** (read-only, or a lost project role): close 4403 "your access changed". The client
    reconnects and joins as a viewer;
  - **SSO now required** and the session has no proof for the org: an `error` frame `sso_required {org, url}`,
    then close 4401;
  - **suspended**: close 4423.
- **What sends it:**
  - the ee code, after any change to an org's plan state (read-only on or off), suspension, "require SSO", an
    SSO connection or a managed account's status;
  - a change that starts in the directory (a Stripe webhook, SSO settings) reaches the org's region as a
    `directory_events` row (`recheck_org`), and its tail publishes the message.
- **The backstop.** The hub's existing access recheck (every 30 s per room) calls `before_join` too, so a lost
  bus message costs at most 30 s.
- **Tests (4d and 4f):**
  - on two nodes, an editor joined on node B is closed 4403 within 2 s when the org turns read-only on node
    A, and rejoins as a viewer;
  - the same with the bus message dropped, within 30 s;
  - a non-SSO session already joined gets `sso_required` and 4401 when enforcement is switched on;
  - a suspended org's connections close 4423 on the holder and on a forwarding relay.

### 4. SSO

**Connections.**
- An org has up to 4 connections **(my call)**. Each is OIDC (issuer and discovery, client id, client secret)
  or SAML (IdP metadata: entity id, SSO URL, signing certificates). They are stored in the directory, with the
  client secret encrypted (see Security).
- On self-host, the server admin may set one **server-wide connection** (same shape, no org), from the console
  or settings.

**SSO is per org, and a session can hold proofs for several orgs** (owner decision).
- A session is still one token for one account. It holds **SSO proofs** in the directory table
  `session_sso(token_hash, org_id, connection_id, proven_at, expires_at)`, one row per org (`org_id = '*'` for
  the server-wide connection on self-host).
- Signing in by SSO starts a session with one proof. Adding a proof for another org does not change the token.
- A proof expires on its own, after its org's "maximum session length" (default 14 days) **(my call)**. The
  session goes on, but that org asks for its sign-in again.
- Ending a session deletes its proofs. Removing an org's connection deletes the proofs made through it and
  re-checks the org (section 3a).
- The session cache holds the proofs with the session (30 s trust, as now), and a proof change sends
  `ForgetToken` everywhere.

**Flow** (reuses the loopback flow of `routes/oauth.rs`):
1. The client opens one of these in the browser:
   - `GET /api/sso/start?org=<id>&challenge=…`, which **chooses the connection by org**. This is the URL that
     `sso_required` gives. If the org has several connections, a chooser page lists their display names.
   - `GET /api/sso/start?email=…&challenge=…`, which chooses by the email's verified domain, for a first
     sign-in, or the server-wide connection on self-host. An unknown domain gives a neutral page that does not
     reveal whether the domain is claimed.
   - An org id that is unknown or has no connection gets the same neutral page.
2. Authentication against the IdP:
   - OIDC: authorisation code with PKCE, `state` and `nonce`; `iss`, `aud`, `exp` and `nonce` are checked;
     JWKS is cached; algorithms are allow-listed.
   - SAML: an SP-initiated AuthnRequest, then a POST to the ACS (body limit 256 KiB, gap 12).
3. The flow ends in a **one-time login code** (gap 3: `login_code::issue` made public) that names the account
   the IdP proved and the org. The app trades it at the existing `POST /api/auth/exchange {code, verifier}`:
   - **without** an `Authorization` header: a new session (`method = sso`) with that org's proof;
   - **with** the app's current session: the proof is **added to that session**, provided the code's account
     is the session's account. A different account is refused with 409 `different_account`, and nothing
     changes.
4. **Which account the IdP proves.**
   - It is found by `(connection, subject)` in `oauth_identities`.
   - Failing that, it is found by the email, **only on a verified domain of the connection's org**.
   - Failing that, it is created just in time, again on that org's verified domains only. Elsewhere the person
     must be invited first.
   - An identity whose email is outside the connection's domains is linked only from a signed-in session
     (step 3 with a header): the person links it themselves, as they link Google today. One org's IdP can never
     claim another org's account by asserting its email.
5. The console uses the same flow, ending in a console cookie instead of a code, and its session holds proofs
   the same way.

IdP-initiated SAML is off **(my call)**.

**Enforcement (per org).** With "require SSO" on:
- the org's projects, documents and console answer only to a session that holds a **live proof for that org**
  (or the server-wide proof on self-host);
- any other session of a member gets 403 `sso_required {org, url}` (REST), or an `error` frame
  `sso_required {org, url}` then close 4401 (WebSocket);
- this is applied by the request filter and the join hook (gap 4), on the node that holds the document and on a
  forwarding node alike, and to connections already joined (section 3a);
- non-members still get 404.

**Several orgs** (owner decision). Enforcement is per org, so an account in two orgs that both require SSO
signs in to each.
- The first sign-in gives a session with one proof.
- Opening the second org's project returns `sso_required` for that org, and the client then gets that org's
  proof added to the same session.
- An account managed by org A's domain signs in through A's IdP. In org B, which requires SSO, it also needs
  B's proof: B's IdP must know the person (for example as a guest), and the first time the person links it
  from their signed-in session (step 4).
- Requiring SSO in one org therefore adds a sign-in in that org; it never removes access in another.

**Client impact (openswx).**
- It keeps one token, as now.
- On `sso_required` (a 403 body, or the `error` frame before 4401), it does **not** discard the token. It
  opens `url` in the browser, waits for the loopback code, trades it **with its current token**, and retries
  the request or the join.
- A 4401 without `sso_required` still means "sign in again".
- "Sign in with SSO" on the sign-in screen uses the email form.
- The account menu lists the orgs whose proofs are live.
- The client needs a test of a session going through two orgs' proofs in turn, and the wheel's engine needs a
  test that a 4401 with `sso_required` keeps the offline queue and the token.

**Domain ownership.**
- An org admin adds a domain, puts the DNS TXT record `openswx-verify=<token>` in place, and the server checks
  it, then re-checks it daily (a once-per-cluster job).
- A domain is claimed by at most one org (first verified). Free-mail and public-suffix domains are refused (PSL
  plus a list) **(my call)**.
- Accounts whose verified email is on the domain become **managed** (`users.managed_by_org`):
  - password sign-in, password reset and Google or GitHub sign-in are refused with 403 `managed_account` and
    the SSO URL (gap 2's refusing hooks);
  - the console can disable them, and SCIM can deprovision them;
  - their memberships in other orgs remain: they sign in through their own org's IdP, plus any other org's
    SSO that org requires;
  - existing accounts are told by email when they become managed;
  - losing the domain (the daily check fails 7 days running, or an admin removes it) releases them, and they
    reset a password to sign in again.
- **Break-glass.** Up to 2 named owners per org keep password sign-in despite enforcement, each sign-in audited
  **(my call)**. On self-host, the server-wide connection likewise leaves server admins able to use a password.
  The CLI `sso reset` (gap 15) turns enforcement off for an org whose IdP is broken.

### 5. SCIM 2.0

- **Served on the org's region host**, at `/scim/v2/` (one base URL per region). A bearer token picks the org.
  The token is random, 256 bits, with the prefix `oswx_scim_`, stored as SHA-256 and shown once. At most 2 are
  active per org (rotation); each has an optional expiry and a last-used time.
- **Resources:**
  - `Users`: create, get, list, filter, replace, PATCH and delete. Delete and `active: false` disable the
    account if the org manages it; otherwise they remove the membership.
  - `Groups`: maps to org groups.
  - `ServiceProviderConfig`, `ResourceTypes`, `Schemas`.
  - No `/Bulk`, and no sort **(my call)**.
  - Filters: only `userName eq`, `externalId eq`, `emails[type eq "work"].value eq` and `displayName eq`.
    Anything else is 400 `invalidFilter`.
  - PATCH follows RFC 7644, plus the documented Entra quirks; the builder tests against Okta's and Entra's
    validators.
- **What SCIM may touch:**
  - It creates accounts only on the org's verified domains. Other emails become an invite.
  - It acts through `Service` (gap 9): it adds and removes members and disables accounts, and every action
    goes through the same checks as a route (seats, the last owner).
  - It cannot remove or demote the org's last owner or a break-glass owner, and cannot make server admins.
  - Account changes go to the directory; membership changes stay in the region.
  - Deprovisioning ends sessions everywhere (section 3).
- **Groups grant access.** The console maps a group to:
  - project roles, materialised as `project_members` rows marked `managed`, which project-membership routes
    refuse to change (409 `managed_by_directory`);
  - library permissions (section 8).

  A group change re-materialises its grants in one org-queue transaction.

### 6. Audit log

**Capture (public, gap 8).** Every audited event goes into `event_outbox` **in the transaction of the change**
it records. Events that have no transaction of their own get a small transaction of their own, written before
the answer is sent: failed sign-ins, document opens, downloads. Each event carries the context of gap 6:
- actor id;
- session token hash, as a key and never the token;
- client address and user agent (truncated to 256);
- request id (a new `x-request-id`, generated and echoed);
- target ids;
- result.

Events never carry names, emails, tokens or content (as today).

**Coverage (first release).**
- **Sign-in and access:**
  - sign-in (any method), and a failed sign-in for an existing account;
  - sign-out, session ended (expiry, admin, revocation), SSO sign-ins and refusals;
  - managed-account refusals, break-glass use.
- **Administration:**
  - account disable and enable, server-admin changes, CLI commands (gap 7);
  - SSO, domain, SCIM-token and licence changes;
  - plan, seat and billing changes.
- **Roles and sharing:** org and project roles, invites, groups and their grants, library permissions, releases
  and approvals.
- **Documents:**
  - **open**: a WebSocket join or a content read, coalesced to one event per (account, document, session) per
    hour **(my call)**;
  - **download**: document content at a seq or version, history pages, blob GET, org and account exports.

Per-change edits stay in document history, not in the audit log.

**Storage (ee, region scope).** A once-per-cluster drainer (gap 14) reads the outbox in id order:
- an org event becomes the next row of that org's chain:
  `ee_audit_events(org, seq, at, action, actor, target, context, result, prev_hash, hash)`, with
  `hash = SHA-256(prev_hash ‖ canonical JSON of the row without hash)`;
- a server-level event goes to the server chain (org empty);
- an org without the `audit` entitlement has its rows dropped.

The drainer then deletes the outbox rows. It is idempotent: the outbox id is stored and duplicates are skipped.

**Events that start in the directory (my call).** In split mode, these happen on any node and are written to
the directory, not to a region:
- sign-ins (any method) and their failures, session ends;
- SSO connection, domain, managed-account and break-glass changes;
- plan, seat-cap and billing changes (Stripe webhooks).

Rule 2 holds for them as for regions: each is written **in the directory transaction of the change it
records**, as a row of `directory_events` with kind `audit` and `region` set to the org's region (from
`org_directory`). The region's tail job copies it into its own `event_outbox`, keyed by the directory event id,
in the transaction that advances its cursor. From there the region drainer chains it like any other event, so
every org has **one chain, in its region**. In a single database the event goes straight into `event_outbox`.

Which chain gets an account-level event:
- **an SSO sign-in, or a proof added**: the chain of the connection's org;
- **any sign-in or failed sign-in of a managed account**: the managing org's chain;
- **other account events** (a password sign-in of an unmanaged account; a failure on an account in several
  orgs): the **directory's own chain**, which lives in the directory and is kept 1 year **(my call)**. It is
  not fanned out to every org the account belongs to: that would copy one person's activity into orgs that do
  not own the account. Operators see the directory's chain; on self-host it is the server chain.

**Tamper evidence.**
- Once a day, and on every export, the drainer writes a **checkpoint**: the org's head seq and hash, signed with
  the deployment's audit key. The key is Ed25519, from `OSWX_COLLAB_AUDIT_KEY` (or generated and kept outside
  the database); a self-host without one gets a warning in the console.
- Exports carry the chain fields and the checkpoints, and the ee CLI (`audit verify`) checks a file offline.
- The application has no path that updates or deletes an audit row except **retention**. Retention deletes
  whole days older than the org's retention period and records the last deleted hash as the chain's new
  anchor.
- On PostgreSQL the docs give an optional grant that makes the table insert-and-delete only for the server's
  role.

**Access.** Org admins search by time, actor, action and target in the console, and download JSON Lines or CSV
for a range: streamed, at most 1 year, one export at a time per org. Operators see the server chain.

### 7. Licence

- **Format:** `oswx1.<base64url(payload)>.<base64url(signature)>`. The payload is canonical JSON (sorted keys,
  no floats) with these fields:
  - `v`, `id`, `customer`;
  - `deployment` (`self_host` | `cloud`), `tier`, `features[]`, `seats`;
  - `issued`, `not_before`, `expires`, `kid`.

  Signed with Ed25519. Verified against public keys built into the binary, chosen by `kid` (several, for
  rotation). At most 4 KiB, and an unknown `v` is refused.
- **Install:**
  - from `OSWX_COLLAB_LICENCE` (or `OSWX_COLLAB_LICENCE_FILE`), or uploaded in the console or by
    `licence install` (gap 15);
  - an uploaded key is stored in the directory scope, and the environment wins when set;
  - every node verifies at start and hourly, offline;
  - a new key is announced on the bus (gap 13) and re-read by every node.
- **States:**
  - `valid`;
  - `grace`: from `expires` for **30 days**, a banner for server admins and org owners, in the console and in
    the client through `GET /api/me`;
  - `expired`: paid features off, except the keep-running set;
  - `invalid`: as no key.
- **What "paid features off" means** (owner decision): the keep-running set of section 1 stays on, which is
  SSO sign-in, domain-owned accounts and audit recording. Everything else paid switches off, and data is never
  touched.
- **Clock.** The largest time seen is kept in the database. A clock set back more than a day is ignored for
  expiry and logged.
- **Distribution.** The ee image is public on GHCR and does nothing paid without a key. The signing key lives
  only with the offline `licence-tool` (never deployed, never in CI).

### 8. Libraries

**Free (public).**
- `projects.kind = 'library'`, set at creation or by an owner (gap 16).
- A library's org members can view it **without** a `project_members` row: `access.rs` gives every org member
  `viewer` on a library whose `org_visible` is true (the default). Viewers stay free seats.
- Editing needs a project role, as for any project.
- `GET /api/orgs/{id}/libraries` lists the org's libraries.
- Assemblies in any project of the org reference library parts (already possible within an org). `used-in`
  already works across the org and hides what the caller cannot see.
- Import is a part at a time or a folder through the client's existing move-in.
- Client: a "Libraries" section in the cloud browser, a library picker when placing a component, and "used in".

**Paid (ee).**
- **Versioned releases.**
  - A release is a numbered, named set of `(document, seq)` items of one library.
  - Releases are immutable once published.
  - A library with releases switched on offers consumers its **latest published release** as the update target,
    instead of its latest named version. This needs a public seam, `Extensions::released_seq(document)` (gap
    19), read by `routes/assemblies.rs`.
  - Publishing pushes `reference.update` through `Service::notify_reference_update` (gap 9).
- **Per-library permissions.**
  - View: all org members by default, or **restricted** to listed users and groups. Restricted sets the public
    flag `projects.org_visible = false` and materialises viewers as managed `project_members` rows.
  - Edit: project roles, as today.
  - Publish and approve: ee roles per library.
  - A restricted library is a 404 for everyone else (rule 6), and its name is hidden in `used-in`.
- **Approval.**
  - A release moves draft → submitted → approved → published.
  - The approver must not be the submitter **(my call)**, and a library may require 1 or 2 approvals.
  - Approval gates releases, not edits. Edits go through rooms as always, and consumers that use releases only
    see published ones.
- **Bulk import (vendor catalogs, as copies).**
  - The desktop client converts the customer's files (STEP and the like, a folder or zip), uploads blobs,
    and creates documents through the public routes.
  - It registers the run as an **import job** (`POST /api/ee/libraries/{p}/imports`): a manifest of up to
    10,000 items, each with a path, a name, the source file's SHA-256 and metadata (vendor, part number,
    description; bounded).
  - The job gives resume after interruption, skips items already imported (by source hash), records each
    item's document and metadata, can end in a draft release, and emits one audit event per job.
  - The server never parses geometry. Free users can script the public routes; what is paid is the job, the
    metadata and the release flow.
  - The client hides the feature unless `GET /api/server` lists `libraries_import`.

### 9. Admin console

- **Where and what.**
  - Served by the ee binary under `/admin` on any host. Org pages redirect to the org's `api_base`, where its
    data lives.
  - Server-rendered, with forms. CSP `default-src 'self'`, no inline script. Usable at 1,024 px and up.
- **Org area** (org admins and owners):
  - members and roles, invites, seats, groups;
  - SSO connections, domains, enforcement, break-glass;
  - SCIM tokens;
  - audit search and export;
  - billing (Stripe checkout and portal links), plan and usage;
  - library permissions, approvers and releases.

  Project content and project membership stay in the desktop app, except group-managed grants.
- **Operator area:**
  - self-host: server admins;
  - Cloud: operators, who are server admins of the directory;
  - covers all orgs (from `org_directory`), comp seats and manual plans, suspend and unsuspend (423
    `org_suspended`, close 4423), licence state and upload, the server-wide connection (self-host), region
    list, and usage.
- **Console session.**
  - Browser sign-in by password, SSO or Google/GitHub, as allowed for the account.
  - Gives a `sessions` row with label `console` and a cookie: `__Host-` prefix, HttpOnly, Secure,
    SameSite=Strict.
  - Expires after 30 minutes idle or 8 hours **(my call)**.
  - Every form carries a CSRF token: an HMAC of the session and form.
  - Destructive actions need a sign-in within the last 15 minutes: deleting a connection or domain, rotating a
    SCIM token, disabling enforcement, changing the plan, changing break-glass.
- **Usage figures** come from `Service` usage queries (gap 17): editors, viewers, projects, documents, stored
  bytes (gap 10), and accounts active in the last 30 days. They are never metrics labels.

### 10. Billing (Cloud)

- Stripe sits behind a trait, using `async-stripe` (pinned) or a small `reqwest` client. The webhook signature
  is verified, events are stored by id so each is handled once, and the webhook endpoint is on the global host.
- **Per org:** a customer and one subscription with a per-editor price for Team or Enterprise (monthly or
  yearly). Price ids are mapped to tiers in configuration.
- **Flow:**
  - Checkout and the customer portal are links from the console.
  - Webhooks update plan state in the directory. A change is announced to the org's region through
    `directory_events` (`plan_changed`, then `recheck_org`), and regions cache entitlements per org.
  - A daily reconcile job compares with Stripe.
- **Status:** `active`, `trialing` and `past_due` count as paid. After that, sections 1 and 2 apply (the
  keep-running set; read-only after 14 days when over the cap). A downgrade from Enterprise to Team, or to free,
  follows the same rules.
- An org cannot be deleted while it has a live subscription: `before_org_delete` returns 409 with the portal
  URL.
- Enterprise contracts are manual plans set by operators.

### 11. Cloud deployment (owner decision: Compose and a runbook, no infrastructure as code)

These live in the ee repository under `deploy/cloud/` **(my call)**. The provider, the domain and the Stripe
account are chosen when deploying; nothing in the files names them.

- **Files:**
  - `compose.region.yml`, one region:
    - N ee nodes (the public image plus the key);
    - a TLS proxy (Caddy) for `us-1.<domain>` and `api.<domain>`, with health checks on `/api/ready`;
    - optional PostgreSQL and Garage services, for a provider with no managed PostgreSQL or S3.
  - `compose.directory.yml`: the directory PostgreSQL, for a provider with no managed PostgreSQL. It may share
    a host with the region's at launch.
  - `cloud.env.example`, every setting with its meaning:
    - `OSWX_COLLAB_REGION=us-1`;
    - the region and directory database URLs, `OSWX_COLLAB_DIRECTORY_SECRET`, `OSWX_COLLAB_CLUSTER_SECRET`,
      `OSWX_COLLAB_NODE_ADDRESS`;
    - the S3 settings, `OSWX_COLLAB_LICENCE` (a Cloud key), `OSWX_COLLAB_SECRETS_KEY`,
      `OSWX_COLLAB_AUDIT_KEY`;
    - the Stripe secret key, webhook secret and price-to-tier map;
    - mail, the public URLs, `OSWX_COLLAB_DIRECTORY_GRACE`.
  - `RUNBOOK.md`.
  - `tools/check_deploy_cloud.py`, which checks the files as `check_deploy_rust.py` does.
- **Runbook steps**, each with a check that it worked:
  1. **Choose and provision**, all in the US:
     - two PostgreSQL databases (directory, `us-1`) with daily backups and point-in-time recovery;
     - one S3 bucket with versioning;
     - two or more VMs for nodes, on a private network;
     - DNS for `api.<domain>` and `us-1.<domain>`.
  2. **Generate secrets** (each with the command that makes it) and issue a Cloud licence with
     `licence-tool`, offline.
  3. **Migrate:** `migrate --scope directory` once, then `migrate --scope region` against `us-1`. Add the
     region with `region add us-1 --api-base https://us-1.<domain>`.
  4. **Start** the nodes with `compose.region.yml`, and check `/api/ready` on each and through the proxy.
  5. **Create the operator account** with `create-admin` against the directory, and sign in to `/admin`.
  6. **Set up Stripe** in test mode first: products and prices for Team and Enterprise (monthly and yearly),
     the webhook to `https://api.<domain>/api/ee/stripe/webhook`, the customer portal, then the price map.
  7. **Smoke test**, following a checklist:
     - register, verify email, create a free org;
     - a second org is refused until checkout;
     - test-card checkout;
     - an editor beyond the cap is refused;
     - open a document from the client;
     - audit shows the open.
  8. **Go live:** switch Stripe to live keys and repeat the payment steps of the smoke test with a real card,
     then refund.
  9. **Operations:**
     - add a node; deploy with drain (3c);
     - restore drill: restore both databases to a point in time on a spare host and start a node against
       them;
     - rotate secrets and the audit key;
     - renew the Cloud licence yearly.
- **Adding a region later:** the same `compose.region.yml` with a new `OSWX_COLLAB_REGION`, its own database
  and bucket in that region, `region add`, and routing the global host to any healthy region.

### 12. Deleting an org (owner decision)

Deleting an org deletes its audit log and its billing records with it, as today's purge deletes everything else.
- The region's ee tables reference `orgs` with `ON DELETE CASCADE`, or are cleared by the purger, so they go
  when `purge.rs` removes the org row last.
- The org's directory rows (`org_directory`, `account_orgs`, plan, Stripe ids, SSO connections, domains,
  proofs) are deleted when the region's outbox reports the org deleted. The domains' managed accounts are
  released.
- The audit events recording the deletion itself go to the directory's chain, so the deletion stays on record
  after the org is gone.
- **Trade-off.**
  - Nothing personal outlives the org, and there is no retention store to secure or answer requests about.
  - But the customer loses the evidence they paid for, and a malicious owner can erase the record of what
    they did.
  - Mitigations: the console's delete page offers an audit export first and says it is the last chance; the
    deletion needs a recent sign-in.
  - Invoices and payments stay in Stripe, under its own retention, so deleting our rows loses no accounting
    record.

## Public and private split

**Public (`openswx-collab`, Apache-2.0):**
- every seam listed below;
- the outbox and its drainer;
- `Service`;
- account disable and enable (route and CLI);
- the stored-bytes count and the blob sweeper;
- the directory split (`AccountStore`, scopes, `org_directory`, `account_orgs`, `regions`, `directory_events`,
  `api_base`, `wrong_region`);
- basic libraries;
- the protocol doc for every new code and field;
- a `testing` feature that exports `TestServer` and `World` for the ee tests.

None of it is paid logic: each piece is generic and has a free use. For example, the directory split is
inert in a single-database server **(my call)**.

**Public (`openswx`, the client):**
- libraries;
- "Sign in with SSO";
- honouring `api_base` per org;
- the bulk import UI (shown when the server lists the feature);
- licence and plan banners from `/api/me`;
- handling `sso_required`, `managed_account`, `seat_limit`, `plan_limit`, `org_suspended` and `wrong_region`.

**Private (`openswx-collab-ee`):** a Cargo workspace that replaces the Python stub (kept in history). It depends
on `oswx-server` and `oswx-serverd` by git at a pinned commit of the public repo **(my call)**.

```
crates/ee/         lib oswx_ee: EeExtensions; licence/, plans/, billing/, sso/ (oidc, domains, enforce),
                   scim/, audit/, libraries/, console/; migrations/{sqlite,postgres} with scopes; tests/
crates/ee-saml/    SAML SP (samael), behind feature "saml"; fuzz/ target
crates/eed/        bin openswx-collab-server-ee
crates/licence-tool/  bin, offline only: key pair, sign, inspect
deploy/            Dockerfile.ee, compose for self-host and for a Cloud region + directory
```

The ee licence is proprietary **(my call)**.

## Public changes (seam gaps that matter)

| Gap | Change | For | Sub-project |
|---|---|---|---|
| 1 | `ExtDb`: an extension's own SQL on either dialect, by scope; `Tx::ext()` to write in the server's transaction | all | 4a |
| 5 | `Refusal { status, code, message, url }`; `From<String>` keeps old hooks at 402; codes in `docs/protocol.md` | all refusals | 4a |
| 6 | `Context { actor, session_hash, address, user_agent, client, request_id }` to every hook and event; `x-request-id` | audit, seats, SSO | 4a |
| 7 | `before_org_create(ctx, region)`; `before_editor_grant(ctx, org, user, editors_after, server_editors_after)`, called in the write's transaction after the org row lock (and the `server_locks` row when asked), with no I/O in the hook; events from CLI commands | seats, regions, audit | 4a, 4d |
| 9 (part) | Account disable/enable route and CLI (free) | console, SCIM | 4a |
| 12 | Extension routes declare their own body limit and timeout | SAML, SCIM, imports | 4a |
| 13 | `BusMsg::Ext { topic, payload }` with `Extensions::on_bus` | licence, plan and SSO caches | 4a |
| 14 | `job_leases` (epoch-fenced, like `room_leases`) and `Jobs::run_once(name, every, f)` for extensions | drainers, reconcilers | 4a |
| 15 | `run_with(ext, commands)`: extension CLI commands | `licence`, `sso reset`, `audit verify` | 4a |
| 16 | `projects.kind`, `projects.org_visible`; org-wide viewer on libraries; library list | basic libraries | 4b |
| 18 (new) | Directory split: `AccountStore`, migration scopes (0001 to 0004 in both), `migrate --scope`, `org_directory`, `account_orgs`, `account_regions`, `regions`, `directory_events` (with audit rows) and its tail job, `region_cursors`, users projection, per-region account export, deletion through the projection, `region`/`api_base`, 421 `wrong_region`, `OSWX_COLLAB_DIRECTORY_*`, `OSWX_COLLAB_REGION` | regions | 4c |
| 8 | `event_outbox` in the change's transaction; at-least-once drain to `on_event`; the missing events (failed sign-ins, opens, downloads, session ends, disable, admin changes, CLI) | audit, directory index | 4c (outbox), 4e (events) |
| 10 | Per-org stored bytes kept by upload and purge; unreferenced-blob sweeper | quotas, usage | 4d |
| 17 | `Service` usage queries | console, seats | 4d |
| 4 | Request filter `before_request(ctx, org)` and join hook `before_join(ctx, doc, project, role) -> Allow \| AsViewer \| Refuse`, on holder and forwarder alike; close 4423; `BusMsg::RecheckOrg` re-runs it for joined connections (section 3a) | read-only orgs, suspension, SSO | 4d |
| 9 | `Service`: create, disable, enable and delete users; add and remove members; set roles; managed project members; `notify_reference_update` | SCIM, console, libraries | 4e, 4g |
| 2 | Refusing hooks `before_sign_in`, `before_register`, `before_password_reset`, `before_provider_sign_in` | managed accounts | 4f |
| 3 | `login_code::issue` and `sessions::issue` public; `sessions.method`; `session_sso` proofs, one per org, in the session cache; `POST /api/auth/exchange` with a current session adds a proof (409 `different_account`) | SSO | 4f |
| 20 (new) | `ApiForm` extractor (bounded, like `ApiJson`) | console | 4e |
| 19 (new) | `Extensions::released_seq(document)`, read by references and `update_available` | releases | 4h |
| 21 (new) | `project_members.managed`; routes refuse to change a managed row | groups | 4g |

Gap 11 (licence checks while running) is covered by 14: licence checks are a job. AGENTS.md gets rule 9's new
text and rule 7's sentence on audit IP addresses. `docs/self-hosting.md` gets the new settings.

## Security

- **SAML.**
  - Require a signed **Assertion** (a signed Response alone is not enough), exactly one Assertion, and
    verification in single-signature mode.
  - Read every value only from the verified node.
  - Refuse DTDs and entities. Limit XML size to 256 KiB and depth to 64.
  - Check `Destination`, `Recipient`, `Audience`, `InResponseTo` (against the stored request, which is used
    once), `NotBefore` and `NotOnOrAfter` with 60 s skew.
  - Pin IdP certificates from metadata, with two at once for rotation.
  - Allow-list algorithms: RSA-SHA256 and up, ECDSA; no SHA-1.
  - Keep a replay cache of assertion ids until `NotOnOrAfter`, in the directory, so it holds cluster-wide.
  - Before release: XSW vectors (wrapped Assertion, comment-split NameID, duplicate ids), a fuzz target, and an
    external review.
- **OIDC.** PKCE, `state` and `nonce` are each used once and stored hashed. Exact redirect URI. `iss` and `aud`
  match. Allow-listed algorithms; `none` and HMAC are refused when the IdP uses keys. JWKS is refetched once on
  an unknown `kid`, at most once a minute.
- **Secrets at rest.**
  - SSO client secrets and, where needed, Stripe ids are encrypted with XChaCha20-Poly1305 under
    `OSWX_COLLAB_SECRETS_KEY` (32 bytes; required to configure SSO) **(my call)**.
  - SCIM tokens, console sessions and login codes are SHA-256, as rule 7 says.
  - `Debug` redacts all of them, and no assertion, ID token, SCIM body or licence text is ever logged (the
    licence id, customer and expiry may be).
- **SCIM tokens.**
  - Bound to one org, and constant-time by construction (looked up by hash).
  - 600 requests a minute per token **(my call)**, and every body bounded (1 MiB).
  - Creation, rotation and revocation are audited.
  - A token never reaches accounts outside the org's verified domains or other orgs.
- **Licence.**
  - Signing key offline.
  - Verification is a pure function with fixed limits, tested with tampered payloads, a wrong `kid`, an
    expired key, a `not_before` in the future, a key for another deployment, and oversized input.
- **Audit integrity.**
  - Chain and signed checkpoints, with the key outside the database.
  - No update path, and retention keeps an anchor.
  - The export verifier is in the CLI.
  - Admins cannot delete events.
- **Rule 4.** Every new field has a type and a bound, with hostile tests: SAML (above), SCIM (filters, PATCH
  paths, oversized values, control characters), console forms (`ApiForm`), the import manifest, the licence
  text and the region field.
- **Rule 6.**
  - Restricted libraries are 404 and hidden in `used-in`.
  - `wrong_region` is given only to members.
  - SSO start does not say whether a domain is claimed.
  - Console audit search is limited to the org.
  - Refusals never name a project to anyone who cannot open it.
- **Rule 7.**
  - Audit rows hold client addresses and user agents in clear, because the customer needs them. They are
    personal data, kept only for the retention period. The account id stays in the chain after the account
    is deleted; it has no name or email.
  - Failed sign-ins are audited only for existing accounts, and never with the email typed.
- **Console.** `__Host-` cookie, CSRF on every form, step-up for destructive actions, clickjacking protection
  (`frame-ancestors 'none'`), and no state change on GET.
- **Regions.** The directory credentials are per region and least-privilege: a region role cannot drop tables
  or read ee billing secrets **(my call)**. Cross-region traffic is TLS to PostgreSQL only.

## Migrations

Both dialects for every step; each step says its scope.

**Public (`crates/server/migrations`), in sub-project order:**
- `0001` to `0004` (released): scope `both`, unchanged (section 3, "Migration scopes").
- `0005_ext_scope_jobs` (4a, both): `job_leases(name PK, node_id, epoch, expires_at)`;
  `extension_migrations.scope`; `server_locks(name PK)` with the row `seats`.
- `0006_libraries` (4b, region): `projects.kind VARCHAR(16) NOT NULL DEFAULT 'project'`,
  `projects.org_visible BOOLEAN NOT NULL DEFAULT TRUE`.
- `0007_outbox_directory` (4c). The two files differ only in the outbox id column (SQLite `INTEGER PRIMARY KEY`,
  PostgreSQL `BIGINT GENERATED ALWAYS AS IDENTITY`).
  - Region: `event_outbox(id, created_at, org_id NULL, kind, payload TEXT ≤ 16 KiB, source_id NULL UNIQUE)`
    (`source_id`: the directory event it came from), `directory_cursor(last_id)`.
  - Directory: `org_directory`, `account_orgs`, `account_regions`, `regions`,
    `directory_events(id, region NULL, kind, payload, created_at)`, `region_cursors(region PK, last_id)`.
  - A data step fills `org_directory` and `account_orgs` from existing orgs, so an existing database becomes
    a valid directory plus region.
- `0008_usage` (4d, region): `orgs.stored_bytes BIGINT NOT NULL DEFAULT 0`, filled by a data step; whatever
  the sweeper needs.
- `0009_sessions_sso` (4f, directory): `sessions.method`;
  `session_sso(token_hash REFERENCES sessions ON DELETE CASCADE, org_id, connection_id, proven_at, expires_at,
  PRIMARY KEY (token_hash, org_id))`; `login_codes.sso_org`, `login_codes.sso_connection`;
  `users.managed_by_org VARCHAR(32) NULL` (no foreign key: orgs may be in another database).
- `0010_managed_members` (4g, region): `project_members.managed BOOLEAN NOT NULL DEFAULT FALSE`.

**ee (`(id, sql)` pairs, same ids on both):**
- Directory scope:
  - `ee_licence`;
  - `ee_org_plans` (tier, manual seats, subscription seats, status, Stripe ids, `lapsed_at`) and
    `ee_stripe_events`;
  - `ee_sso_connections` (org NULL for server-wide, kind, config JSON, encrypted secret, enforce flags) and
    `ee_break_glass`;
  - `ee_domains` (domain UNIQUE, org, token hash, verified_at, last_check, failures);
  - `ee_saml_requests` and `ee_saml_replay`;
  - `ee_audit_*` for the directory's own chain (the server chain on self-host).
- Region scope:
  - `ee_audit_events`, `ee_audit_checkpoints`, `ee_audit_anchor`;
  - `ee_scim_tokens`;
  - `ee_groups`, `ee_group_members`, `ee_group_grants`;
  - `ee_library_settings`, `ee_library_roles`;
  - `ee_releases`, `ee_release_items`, `ee_release_approvals`;
  - `ee_import_jobs`, `ee_import_items`.

The schema tests compare dialects for ee as for public. Splitting an existing single-database Cloud is not
needed: Cloud starts split (section 3).

## Sub-projects

Each ends in something usable. 4b runs alongside 4a; the rest is in order. Every sub-project runs the AGENTS
"Before you finish" list in both repositories (the ee CI runs the public suite at the pinned commit, then its
own on SQLite and PostgreSQL).

- **4a: Seams I, the ee skeleton, licence (M-L).**
  - Public: gaps 1, 5, 6, 7 (events from CLI commands), 12, 13, 14, 15, account disable and enable, the
    `testing` feature.
  - Private: the Rust workspace, `licence-tool`, verification, licence states and banner, ee CLI
    (`licence install|show`), and a console shell (sign-in, session, CSRF, operator licence page).
  - Retire the Python ee.
  - *Usable:* a self-host server takes a key and shows its state; any server admin can disable an account.
  - *Verify:* licence tests (tampered, expired, grace, wrong `kid`, clock back); a hook on a two-node
    PostgreSQL cluster sees a bus message once per node; a job lease runs once across two nodes and moves on
    a kill; console CSRF and cookie hostile tests.
- **4b: Basic libraries, free (M).**
  - Public: gap 16, a protocol doc row, and a server release.
  - openswx: libraries in the browser, the picker, "used in", and import by move-in.
  - *Usable:* every user can share parts across projects of an org.
  - *Verify:* access tests (an org member views without a row; a non-member gets 404; viewing costs no seat);
    an assembly in project A pins a library part and gets `update_available`; a hostile `kind` value is
    refused.
- **4c: The directory split and the outbox (L).**
  - Public: gap 8's outbox and drainer (with `on_event` moved onto it), gap 18 in full.
  - openswx: `api_base` per org.
  - Public also: migration scopes and `migrate --scope`, per-region account export, deletion through the
    projection.
  - Deploy (ee): `deploy/cloud/` of section 11 (compose files, `cloud.env.example`, the runbook's steps 1 to 5
    and 9, and `check_deploy_cloud.py`).
  - *Usable:* a US staging Cloud with the directory and `us-1`, built by following the runbook on a provider
    chosen then. It is the final topology of section 11, running the free plan. Self-host is unchanged.
  - *Verify:*
    - the whole server suite on a split pair of PostgreSQL databases as well as on one;
    - a session ended in "region A" drops a connection in "region B" (two clusters in one test) within 2 s;
    - `wrong_region` for members only;
    - an org half-created is reconciled;
    - directory down: open rooms continue and cached sessions hold for the grace period;
    - outbox rows survive a crash between commit and drain (at-least-once, no duplicates applied);
    - a directory audit row reaches the region's outbox exactly once across a tail-job kill;
    - after the suite in split mode, the region's account tables and the directory's org tables are empty;
    - account export gathered from two regions; deletion empties the projection in both, keeps history
      readable as "Deleted user", and promotes an admin when the race leaves an org ownerless.
- **4d: Seats and billing (L).**
  - Public: gaps 4, 7 (`before_editor_grant`, `before_org_create`), 10, 17.
  - Public also: `BusMsg::RecheckOrg` and `server_locks`.
  - Private: plans, entitlements, the keep-running set, the seat rules and org-creation rules of section 2,
    Stripe (checkout, portal, webhook, reconcile), the self-host seat cap, console members, seats and billing
    pages, operator plans and suspension. Runbook steps 6 to 8.
  - *Usable:* Cloud sells Team seats self-serve on the US staging deployment; operators set Enterprise plans;
    self-host enforces its cap.
  - *Verify:*
    - every path to editor is checked (invite, role, project member, project create, library);
    - Stripe test mode end to end with a recorded webhook set;
    - forged and replayed webhooks are refused;
    - lapse to read-only and back, and a downgrade (Enterprise to Team, paid to free) keeps the keep-running
      set on;
    - two nodes granting editor in one org at once: exactly the cap, never more; the same for the server-wide
      cap across two orgs;
    - a second free org is refused for one account, and an `awaiting_payment` org becomes usable on checkout;
    - joined connections re-checked (section 3a), with and without the bus message;
    - suspension closes 4423 on holder and forwarder.
- **4e: Audit log and console v1 (L).**
  - Public: gap 8's missing events and context, gap 20, gap 9 (`Service` for console actions).
  - Private: the drainer to the chains, checkpoints, retention, search, JSON and CSV export, `audit verify`,
    and console audit pages.
  - *Usable:* an org admin sees and exports who did what, including who opened which document.
  - *Verify:*
    - every listed event appears once, with context, including after a node kill mid-drain;
    - an edited, deleted or reordered row is caught by `audit verify`;
    - retention keeps the chain verifiable;
    - export bounds and the one-at-a-time limit hold;
    - no token, email, name or content appears in any event (a test scans payloads).
- **4f: OIDC SSO, domains, enforcement (L).**
  - Public: gaps 2, 3.
  - Private: OIDC connections, domain verification and its daily check, managed accounts, enforcement on
    REST and join, break-glass, the self-host server-wide connection, `sso reset`, and console pages.
  - openswx: "Sign in with SSO", `sso_required` handling (keep the token, add a proof, retry), and the list
    of orgs with live proofs.
  - *Usable:* Google Workspace, Entra and Okta through OIDC, with password sign-in refused on the domain.
  - *Verify:*
    - a mock IdP in tests: nonce, state and code replay, wrong `aud`/`iss`, `alg: none`;
    - a non-SSO session refused on the org's document (4401 + `sso_required`), on holder and forwarder;
    - one session gains proofs for two orgs that both require SSO, and each proof expires on its own;
    - adding a proof for another account is refused 409 `different_account`;
    - org B's IdP asserting an email of org A's domain does not reach A's account without a signed-in link;
    - `?org=` start with an unknown org gives the neutral page;
    - a managed account refused on password, reset and Google;
    - break-glass works and is audited;
    - a domain lapse releases accounts;
    - the unclaimed-domain answer is the same as the claimed one.
- **4g: SAML and SCIM (L).**
  - Public: gap 9 (user lifecycle, managed members), gap 21.
  - Private: `ee-saml`, the SCIM server, groups and their grants, and console token and group pages.
  - *Usable:* full enterprise identity on Enterprise.
  - *Verify:*
    - XSW vectors, the fuzz target run in CI for a fixed time, certificate rotation;
    - Okta and Entra SCIM validators pass (recorded);
    - deprovision ends sessions everywhere, including another region;
    - SCIM cannot touch other domains or the last owner;
    - hostile filters and PATCH paths are refused.
- **4h: Library extras (M-L).**
  - Public: gap 19.
  - Private: releases, approval, restricted libraries, roles, import jobs.
  - openswx: the release picker, approval UI, and bulk import.
  - *Usable:* a team publishes approved library releases and imports a vendor catalog of its own files.
  - *Verify:*
    - consumers see only published releases;
    - an approver cannot be the submitter;
    - a restricted library is 404 and hidden in `used-in`;
    - an import of 2,000 parts resumes after a kill and skips done items;
    - a hostile manifest is refused.
- **4i: First paid release (M).**
  - Packaging (public ee image, self-host compose), `docs/self-hosting.md` and an ee section, the finished
    Cloud runbook, and production Cloud in the US by the runbook (live Stripe).
  - A loadgen run with ee hooks on: join, editor grant and the request filter, against 3c's numbers (no
    regression beyond 5% at p99) **(my call)**.
  - The SAML external review closed, a security review of all ee routes, then the release.
  - *Usable:* the first paid release, on Cloud and as a licensed self-host build.

**After the release:** audit streaming (signed webhook, then S3 bucket, then SIEM); a second live region
(configuration and the global host's routing only); vendor connectors; moving an org between regions; directory
read replicas per region if far-region sign-in is slow.

## Left to the builder

- Exact table columns, indexes and the `Service` method list, within the shapes above.
- Whether `async-stripe` 1.0 is stable enough, or a small `reqwest` client.
- Confirming `samael`'s licence, its single-signature mode, and that its xmlsec build works in the Linux image.
  SAML may be CI and Docker only on Windows development machines.
- The PSL and free-mail list source; the DNS resolver (one that does not cache negative answers too long).
- Console page design, within the security rules.
- The polling interval and batch size of the outbox drainer and the `directory_events` tail; the job lease
  timings, matching 3c's `DEAD_AFTER`.
- The chooser page for an org with several connections.

## Owner decisions (2026-12-18)

1. Buyers: hosted Cloud and a licensed self-host build. A key switches on the private crate
   `openswx-collab-ee`, which depends on the public `crates/server`.
2. First paid release: SSO (OIDC and SAML, enforced), SCIM, audit log and admin console, Stripe billing and
   seats, shared part libraries (a free basic version; paid releases, per-library permissions and approval,
   vendor-catalog bulk import).
3. Seats: editors are paid, viewers free. Team and Enterprise tiers (Enterprise: SAML, SCIM, audit streaming,
   regions). A small free Cloud plan. Prices are Stripe configuration.
4. SSO:
   - per-org enforcement for the org's projects;
   - a verified domain makes the org own those accounts (no password sign-in; SCIM can disable them);
   - self-host may set one server-wide IdP.
5. Licence:
   - a yearly Ed25519-signed key, checked offline, with no phone-home;
   - 30 days of grace with a banner, then paid features off, and data never touched;
   - the paid image is public and useless without a key.
6. Libraries: a project flagged as a library, usable by any project in the same org. Vendor catalogs are
   imported as copies.
7. Bulk import: the desktop client converts and uploads the customer's own files; the server stays without a
   geometry kernel. Connectors later.
8. Audit:
   - sign-in and access, admin, role and sharing changes, document opens and downloads;
   - kept 1 year (Enterprise) or 90 days (Team);
   - JSON and CSV download first, streaming later;
   - a hash chain.
9. Regions: a global account directory with each org pinned to a region. Self-host is a single region with no
   directory. One live region at launch is acceptable.
10. Admin console: a web console served by the server, on Cloud and self-host, for identity, seats, billing,
    audit and library permissions. Project work stays in the desktop app.

## Owner decisions (2026-12-18, second round)

11. The directory and the first region are both in the US.
12. When a paid plan ends (a self-host licence after its grace, or a Cloud subscription that lapses or
    downgrades), SSO sign-in, domain-owned accounts and audit recording keep running, and the other paid
    features switch off. A Cloud org with more editors than the free cap goes read-only after 14 days.
13. SSO is per org. A session can hold SSO proofs for several orgs, and opening an org's project asks for
    that org's sign-in if it has not been done yet.
14. Cloud infrastructure is Compose files, settings and a step-by-step runbook for a US region and the
    directory. No infrastructure as code; the provider, domain and Stripe account are chosen at deploy time.
15. Deleting an org deletes its audit log and billing records with it.
16. On Cloud, any signed-in account with a verified email may create orgs, but owns at most one free org;
    further orgs must be paid.

## Open questions for the owner

None.
