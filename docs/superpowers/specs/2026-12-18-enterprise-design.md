# Project 4: Enterprise (design)

Date: 2026-12-18. Status: proposed. Builds on the rebuild design (`2026-11-25-collab-rebuild-design.md`,
"Enterprise"), the several-machines design (`2026-12-15-several-machines-design.md`), the seam-gap note
(`plans/2026-11-27-enterprise-seam-gaps.md`) and the code at 0196302 (3c merged). The owner's answers of
2026-12-18 are binding and are summarised under "Owner decisions" at the end. Calls the owner did not make are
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
   journal stay in the org's region. One region live at launch, more later without a data migration.

## Non-goals (first paid release)

- Audit streaming (webhook, bucket, SIEM). It comes after the release, Enterprise only.
- Vendor catalog connectors (McMaster-Carr, TraceParts). Only the customer's own files are imported.
- Libraries shared across organisations; public catalogs.
- Moving an org from one region to another (an operator export and import, later).
- More than one live region at launch.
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
  filter, editor grant) read in-memory state and never call the network.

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

### 2. Seats

- **An editor** of an org is a member whose org role is admin or owner, or who holds editor or owner in any live
  project of the org, libraries included. Every other member is a **viewer** and is free.
- **Public part (gap 7, extended).** The public server decides when a write would make a non-editor an editor:
  - an invite accepted with editor roles;
  - an org role raised to admin;
  - a project member set to editor or owner;
  - a project created (its creator becomes owner);
  - a group sync that grants a role.

  It then asks `before_editor_grant(ctx, org, user)`. The question runs inside the org queue (one write at a
  time per org), so counts are exact within an org. Counts come from a `Service` usage query (gap 17).
- **Cloud.** The seat cap of an org is, in order: a manual operator figure, the Stripe subscription quantity,
  the plan default (precedence carried over from the Python stub).
  - At the cap, the grant is refused with 402 `seat_limit` and a URL to the console's billing page.
  - Admins raise the quantity in the console (Stripe prorates). A decrease applies at renewal.
- **Self-host.** The key's cap counts distinct editors across the whole server. The check is per org queue, so
  concurrent grants in different orgs can overshoot by a few. An hourly job recounts and warns in the console,
  and further grants are refused until the server is back under the cap **(my call)**.
- **Lapsed Cloud subscription** (canceled or unpaid after Stripe's dunning), with more editors than the free
  plan allows **(my call; owner question 3)**:
  - for 14 days, editing continues, new editor grants are refused, and a banner shows;
  - after that, the org is **read-only**: `before_join` caps every role at viewer, and REST writes answer 402
    `plan_limit`;
  - export and the console keep working;
  - it lifts as soon as editors fit the plan or payment resumes.
- **Lapsed licence:** see section 7.

### 3. Regions and the directory

**What lives where.**

| Directory (global) | Region (the org's) |
|---|---|
| `users` (authoritative), `oauth_identities`, `sessions`, `login_codes`, `oauth_states`, `password_resets`, `rate_counts`, `sign_in_networks` | `users` as a **projection** (id, email, name, disabled, deleted_at: the target of the region's foreign keys) |
| `org_directory` (org id, region, name, state), `account_orgs` (user, org, role: the "my orgs" index) | `orgs`, `org_members`, `invites`, `projects`, `project_members`, `folders`, `documents`, `changes`, `snapshots`, `versions`, assembly tables, blobs (the region's bucket) |
| `regions` (id, name, `api_base`, accepting new orgs) | `nodes`, `room_leases`, `job_leases`, PgBus channel |
| `directory_events` (cross-region effects) | `event_outbox`, `directory_cursor` |
| ee: licence, plans and Stripe state, SSO connections, verified domains, SAML replay cache | ee: audit log, SCIM tokens, groups, library settings, releases, import jobs |

- **The residency promise.** Document content, history, versions, blobs, exports, project and folder names, and
  the org's audit log stay in the region.
- **What is global.** Account identity (email, name, credentials), sessions, SSO configuration, the org's
  name and region, and billing state.
- Where the directory database itself lives is owner question 1.

**Single database: self-host, and tests.** `OSWX_COLLAB_DIRECTORY_DATABASE_URL` is empty, so `AccountStore`
uses the same pool and the region's `users` table *is* the authoritative one. No `regions` rows exist, so
`region` and `api_base` are `null` in answers and no `directory_events` are written. This is today's server.

**Split (Cloud).** Both databases must be PostgreSQL. `OSWX_COLLAB_REGION` names this node's region and
`OSWX_COLLAB_DIRECTORY_DATABASE_URL` points at the directory.

- Migrations run per scope: public and ee migrations each say `directory`, `region` or `both`.
- **At launch the directory and the first region are separate databases**, even with one region live (they may
  share a PostgreSQL server). Adding a region therefore needs no data move.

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
   `regions` and accepting new orgs. A region other than the default needs `region_choice`, asked through
   `before_org_create(ctx, region)`.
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
- `directory_events` of kind `user_changed`, `user_disabled` and `user_deleted` keep the projection current.
  On deletion the region deletes the projection, and memberships cascade.
- Account deletion is checked against `account_orgs` (sole owner). The builder must close the race against a
  region that is just making the account an owner, for example by having the region refuse a new owner whose
  projection is marked deleting.

**Sessions across regions.**

- Any node validates a token through `AccountStore`, with the existing 30 s trust cache.
- Ending a session or an account does three things:
  1. writes `directory_events` in the same directory transaction;
  2. applies `everywhere()` locally at once;
  3. lets each other region's tail job (once per region, polling about every second) replay the event on its
     own bus.

  Delay is bounded by the poll, or by the 30 s trust window if a region is behind.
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

**Launch topology (Cloud).**
- Directory database, plus region one: its database, bucket, nodes and load balancer at `<region>.<domain>`.
- The global host `api.<domain>` points at region one's load balancer. Account routes and Stripe webhooks use
  it.
- A second region adds a database, a bucket, nodes, a `regions` row, and the global host's routing to any
  healthy region.

### 4. SSO

**Connections.**
- An org has up to 4 connections **(my call)**. Each is OIDC (issuer and discovery, client id, client secret)
  or SAML (IdP metadata: entity id, SSO URL, signing certificates). They are stored in the directory, with the
  client secret encrypted (see Security).
- On self-host, the server admin may set one **server-wide connection** (same shape, no org), from the console
  or settings.

**Flow** (reuses the loopback flow of `routes/oauth.rs`):
1. The client's "Sign in with SSO" asks for an email address and opens `GET /api/sso/start?email=…&challenge=…`
   in the browser. The connection is found from the email's verified domain or, on self-host, the server-wide
   connection. An unknown domain gives a neutral page that does not reveal whether the domain is claimed.
2. Authentication against the IdP:
   - OIDC: authorisation code with PKCE, `state` and `nonce`; `iss`, `aud`, `exp` and `nonce` are checked;
     JWKS is cached; algorithms are allow-listed.
   - SAML: an SP-initiated AuthnRequest, then a POST to the ACS (body limit 256 KiB, gap 12).
3. The account is found by `(connection, subject)` in `oauth_identities`, or by the email on a verified domain
   of the connection's org. If none exists, it is created just in time (on a verified domain only; elsewhere
   the person must be invited first).
4. The flow ends in a **one-time login code** (gap 3: `login_code::issue` made public) that the app trades at
   the existing `POST /api/auth/exchange`.
   - The session gets `method = sso`, `sso_connection` and `sso_org`.
   - A session's lifetime is capped by the org's "maximum session length" (default 14 days) **(my call)**.
5. The console uses the same flow, ending in a console cookie instead of a code.

IdP-initiated SAML is off **(my call)**.

**Enforcement (per org).** With "require SSO" on:
- the org's projects, documents and console answer only to a session whose `sso_org` is the org, or one from
  the server-wide connection on self-host;
- any other session of a member gets 403 `sso_required` with the start URL (REST), or close 4401 after an
  `error` frame `sso_required {url}` (WebSocket);
- this is applied by the request filter and the join hook (gap 4), on the node that holds the document and on a
  forwarding node alike;
- non-members still get 404;
- the account's other orgs are unaffected.

**Domain ownership.**
- An org admin adds a domain, puts the DNS TXT record `openswx-verify=<token>` in place, and the server checks
  it, then re-checks it daily (a once-per-cluster job).
- A domain is claimed by at most one org (first verified). Free-mail and public-suffix domains are refused (PSL
  plus a list) **(my call)**.
- Accounts whose verified email is on the domain become **managed** (`users.managed_by_org`):
  - password sign-in, password reset and Google or GitHub sign-in are refused with 403 `managed_account` and
    the SSO URL (gap 2's refusing hooks);
  - the console can disable them, and SCIM can deprovision them;
  - their memberships in other orgs remain (they just sign in by SSO);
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
Events about an account that are global (a password sign-in with no org) go to the server chain on self-host
and to the directory's chain on Cloud. An SSO sign-in through an org's connection is an org event, so it lands
in the org's region.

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
  - `expired`: paid features off;
  - `invalid`: as no key.
- **What "paid features off" means (my call; owner question 2):**
  - consoles, SCIM, audit search and export, library extras and new SSO configuration switch off;
  - **sign-in through existing SSO connections, domain enforcement and audit recording keep running**, so
    managed accounts are not locked out and evidence is not lost;
  - releases stay pinned and readable;
  - data is never touched.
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
  - Webhooks update plan state in the directory. A change is announced to every region through
    `directory_events`, and regions cache entitlements per org.
  - A daily reconcile job compares with Stripe.
- **Status:** `active`, `trialing` and `past_due` count as paid; then section 2's lapse rules apply.
- An org cannot be deleted while it has a live subscription: `before_org_delete` returns 409 with the portal
  URL.
- Enterprise contracts are manual plans set by operators.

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
| 7 | `before_org_create(ctx, region)`, `before_editor_grant(ctx, org, user)`; events from CLI commands | seats, regions, audit | 4a, 4c |
| 9 (part) | Account disable/enable route and CLI (free) | console, SCIM | 4a |
| 12 | Extension routes declare their own body limit and timeout | SAML, SCIM, imports | 4a |
| 13 | `BusMsg::Ext { topic, payload }` with `Extensions::on_bus` | licence, plan and SSO caches | 4a |
| 14 | `job_leases` (epoch-fenced, like `room_leases`) and `Jobs::run_once(name, every, f)` for extensions | drainers, reconcilers | 4a |
| 15 | `run_with(ext, commands)`: extension CLI commands | `licence`, `sso reset`, `audit verify` | 4a |
| 16 | `projects.kind`, `projects.org_visible`; org-wide viewer on libraries; library list | basic libraries | 4b |
| 18 (new) | Directory split: `AccountStore`, migration scopes, `org_directory`, `account_orgs`, `regions`, `directory_events` and its tail job, users projection, `region`/`api_base`, 421 `wrong_region`, `OSWX_COLLAB_DIRECTORY_*`, `OSWX_COLLAB_REGION` | regions | 4c |
| 8 | `event_outbox` in the change's transaction; at-least-once drain to `on_event`; the missing events (failed sign-ins, opens, downloads, session ends, disable, admin changes, CLI) | audit, directory index | 4c (outbox), 4e (events) |
| 10 | Per-org stored bytes kept by upload and purge; unreferenced-blob sweeper | quotas, usage | 4d |
| 17 | `Service` usage queries | console, seats | 4d |
| 4 | Request filter `before_request(ctx, org)` and join hook `before_join(ctx, doc, project, role) -> Allow \| AsViewer \| Refuse`, on holder and forwarder alike; close 4423 | read-only orgs, suspension, SSO | 4d |
| 9 | `Service`: create, disable, enable and delete users; add and remove members; set roles; managed project members; `notify_reference_update` | SCIM, console, libraries | 4e, 4g |
| 2 | Refusing hooks `before_sign_in`, `before_register`, `before_password_reset`, `before_provider_sign_in` | managed accounts | 4f |
| 3 | `login_code::issue` and `sessions::issue` public; `sessions.method`, `sso_connection`, `sso_org`, `max_age` | SSO | 4f |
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
- `0005_ext_scope_jobs` (4a, both): `job_leases(name PK, node_id, epoch, expires_at)`;
  `extension_migrations.scope`.
- `0006_libraries` (4b, region): `projects.kind VARCHAR(16) NOT NULL DEFAULT 'project'`,
  `projects.org_visible BOOLEAN NOT NULL DEFAULT TRUE`.
- `0007_outbox_directory` (4c). The two files differ only in the outbox id column (SQLite `INTEGER PRIMARY KEY`,
  PostgreSQL `BIGINT GENERATED ALWAYS AS IDENTITY`).
  - Region: `event_outbox(id, created_at, org_id NULL, kind, payload TEXT ≤ 16 KiB)`,
    `directory_cursor(last_id)`.
  - Directory: `org_directory`, `account_orgs`, `regions`, `directory_events(id, kind, payload, created_at)`.
  - A data step fills `org_directory` and `account_orgs` from existing orgs, so an existing database becomes
    a valid directory plus region.
- `0008_usage` (4d, region): `orgs.stored_bytes BIGINT NOT NULL DEFAULT 0`, filled by a data step; whatever
  the sweeper needs.
- `0009_sessions_sso` (4f, directory): `sessions.method`, `sessions.sso_connection`, `sessions.sso_org`,
  `sessions.max_age`; the same on `login_codes`; `users.managed_by_org VARCHAR(32) NULL` (no foreign key:
  orgs may be in another database).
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
  - `ee_audit_*` for the directory's own chain.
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
  - Deploy: compose for directory plus one region.
  - *Usable:* Cloud (free plan) runs on its final topology with one live region; self-host is unchanged.
  - *Verify:*
    - the whole server suite on a split pair of PostgreSQL databases as well as on one;
    - a session ended in "region A" drops a connection in "region B" (two clusters in one test) within 2 s;
    - `wrong_region` for members only;
    - an org half-created is reconciled;
    - directory down: open rooms continue and cached sessions hold for the grace period;
    - outbox rows survive a crash between commit and drain (at-least-once, no duplicates applied).
- **4d: Seats and billing (L).**
  - Public: gaps 4, 7 (`before_editor_grant`, `before_org_create`), 10, 17.
  - Private: plans, entitlements, the seat rules of section 2, Stripe (checkout, portal, webhook, reconcile),
    the self-host seat cap, console members, seats and billing pages, operator plans and suspension.
  - *Usable:* Cloud sells Team seats self-serve; operators set Enterprise plans; self-host enforces its cap.
  - *Verify:*
    - every path to editor is checked (invite, role, project member, project create, library);
    - Stripe test mode end to end with a recorded webhook set;
    - forged and replayed webhooks are refused;
    - lapse to read-only and back;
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
  - openswx: "Sign in with SSO".
  - *Usable:* Google Workspace, Entra and Okta through OIDC, with password sign-in refused on the domain.
  - *Verify:*
    - a mock IdP in tests: nonce, state and code replay, wrong `aud`/`iss`, `alg: none`;
    - a non-SSO session refused on the org's document (4401 + `sso_required`), on holder and forwarder;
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
  - Packaging (public ee image, self-host compose), `docs/self-hosting.md` and an ee section, Cloud runbook.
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
- The account-deletion race across regions (section 3).
- Whether the self-host seat overshoot needs a server-wide lock (measure first).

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

## Open questions for the owner

1. **Where does the directory database live, and which region is live first?** It holds account emails, names,
   credentials, sessions, SSO configuration and billing state for every region. This decides the launch
   deployment and what the DPA says about transfers. Recommended: the EU, as the first region and the home of
   the directory.
2. **After a licence's grace ends, do SSO sign-in, domain enforcement and audit recording keep running?**
   Switching SSO off would lock managed accounts that have no password out of their data, and switching audit
   off loses evidence. Recommended: keep these three running and switch off the rest (section 7).
3. **A Cloud org whose subscription ends with more editors than the free plan allows: read-only after 14 days
   (as designed), or keep editing and only refuse new editors?** Recommended: read-only after 14 days.
