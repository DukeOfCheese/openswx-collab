# Project 4c, part 3: The client's regions and the Cloud files Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** openswx sends each organisation's requests to that organisation's region, and the private repository
has the files and the runbook to start a Cloud with a directory and the region `us-1`.

**Architecture:** In openswx one new module, `collab/regions.py`, knows which address holds which organisation,
project and document, and the shared HTTP client asks it for every request; the signed-in server stays the
identity of everything saved. In openswx-collab-ee, the pin moves to the merged 4c2 and `deploy/cloud/` gets
Compose files, a settings example, a runbook and a checker.

**Tech Stack:** Python 3.11+, httpx, websockets, pytest (openswx); Rust, Docker Compose, Caddy, Python (ee).

**Spec:** `docs/superpowers/specs/2026-12-18-enterprise-design.md` (openswx-collab): "Design" §3 ("How a request
finds its region", "Export"), §11, "Security" (Regions), "Sub-projects" 4c.

**Needs:** `2026-12-23-enterprise-4c2-directory.md` merged. The two tasks are in different repositories and run
in parallel. Each is one PR.

## Global Constraints

- openswx: a server without `regions` (0.3.0 and older) and a server with one database behave exactly as today.
  Merging openswx needs the owner's go each time. Never touch the main checkout's working tree: use a worktree.
- **The session token goes only to** the server that was signed in to, and to an `api_base` that server itself
  lists in `GET /api/server`, over `https://` (or `http://` on a loopback host).
- ee: the pin moves in one commit (`rev` twice in `Cargo.toml`, `PUBLIC_REV` in `ci.yml`), to a commit on the
  public `main`. No secret, key, domain or provider name in any file. Nothing here starts a real deployment,
  and nothing costs money.
- Commit messages carry no Claude attribution. No push, PR or release inside a task.

## Planner's calls

1. **The routing sits under the HTTP client, not in the commands.** About forty call sites use
   `auth.shared(server)`; a transport that rewrites the address by path covers them and any added later.
2. **`client.server` stays the signed-in server.** It keys the saved parts, Recent and the ids. Only the
   address a request is sent to changes, so nothing saved has to move.
3. **What was learned is saved** beside the sign-in, so a cloud part opened from Recent goes to the right region
   without listing the organisations first.
4. **Billing and audit settings in `cloud.env.example`** (Stripe, `OSWX_COLLAB_AUDIT_KEY`,
   `OSWX_COLLAB_SECRETS_KEY`) are left out until the code that reads them exists (4d to 4f). The spec lists
   them for the finished file; a setting nothing reads would mislead.

## Review Focus

1. The server names a region address that is not in its own list, or a plain `http://` one: the token is not
   sent there. (Task 1)
2. An organisation's address changes: the 421 answer corrects the saved one, and the request succeeds once
   repeated. (Task 1)
3. A saved upload or a non-repeatable request gets a 421: it is sent again whole, not half. (Task 1)
4. A cloud part is opened from Recent with no connection: it opens from this computer as today. (Task 1)
5. The operator follows the runbook with a mistake (two databases the same, a region not added): the step's own
   check shows it. (Task 2)

---

### Task 1: openswx sends requests to the organisation's region

**Where:** a worktree of openswx outside its main checkout, branch `collab/regions` from `origin/main`.

**Files:**
- Create: `openswx/collab/regions.py`, `tests/test_collab_regions.py`
- Modify: `openswx/collab/{auth,net,blobs,commands_collab}.py`, `openswx/files/cloud.py`,
  `openswx/web/js/collab.js` (a region line in the organisation's details, only when there are several),
  `CHANGELOG.md`

**Interfaces, produced:**

```python
# collab/regions.py
class Regions:
    def __init__(self, server: str): ...            # loads what was saved for this server
    def allow(self, listed: list[dict]) -> None     # `regions` of GET /api/server
    def learn_orgs(self, orgs: list[dict]) -> None  # GET /api/orgs: id, api_base
    def learn_project(self, project: str, org: str) -> None
    def learn_document(self, document: str, project: str) -> None
    def base_for(self, path: str) -> str            # the address for a request path; the server's own if unknown
    def moved(self, path: str, api_base: str) -> bool  # after a 421: True if allowed and different
def of(server: str) -> Regions                      # one per server, thread-safe
class RegionTransport(httpx.BaseTransport): ...     # rewrites the address, repeats once after a 421
```

`auth.shared` and `auth.http` use `RegionTransport`. `net.ws_url(regions.of(server).base_for(path), doc)` for
WebSockets, and the same for the async blob client. `net.default_token` accepts the saved server or an allowed
region of it. `/api/me`, `/api/auth/*`, `/api/server`, `/api/orgs` (the list) always go to the signed-in server.

- [ ] **Step 1: Write the failing tests** in `tests/test_collab_regions.py`, with two fake servers

```python
def test_each_organisations_requests_go_to_its_region(): ...
    # projects, documents, blobs and the WebSocket of org B reach server B; /api/me and /api/orgs reach A
def test_a_token_is_never_sent_to_an_address_the_server_did_not_list(): ...
    # api_base "https://evil.example", "http://us-1.example.com", "https://us-1.example.com.evil.example",
    # "https://us-1.example.com@evil.example": the request goes to A, no Authorization seen elsewhere
def test_a_421_corrects_the_address_and_repeats_once(): ...
    # a POST with a body arrives whole at B, once; a second 421 is reported, not followed
def test_a_streamed_upload_after_a_421_is_sent_whole(): ...
def test_what_was_learned_survives_a_restart(): ...   # open from Recent goes straight to B
def test_a_server_without_regions_is_as_before(): ... # no api_base, no regions: every request to A
def test_offline_open_does_not_need_the_regions(): ...
def test_an_invite_for_another_region_is_accepted_after_sign_in(): ...
def test_signing_out_forgets_the_regions(): ...
```

- [ ] **Step 2: Run them.** `python -m pytest tests/test_collab_regions.py`. Expected: FAIL, no module `regions`.
- [ ] **Step 3: Implement `regions.py`,** then its use in the four modules. Compare addresses by scheme, host and
  port after `auth.normalise`, never by prefix. Creating an organisation where several regions accept asks
  which (`collab_create_org(name, region=None)`); with one region it does not. The account export command, if
  there is one by then, gathers `/api/me/export` and each region's part into one file; there is none today, so
  nothing is added for it.
- [ ] **Step 4: Run the client's checks.** `python -m pytest tests -k "collab or cloud or files"`, then the whole
  suite. Then live: the public server started split with two regions on this computer, one organisation in
  each; open a part in both, edit each from a second client, and see both arrive.
- [ ] **Step 5: Commit** `collab: each organisation's requests go to its region`

---

### Task 2: The Cloud files (openswx-collab-ee)

**Where:** a worktree of `C:/Users/sjsev/Documents/GitHub/openswx-collab-ee`, branch `p4/4c` from `origin/main`.

**Files:**
- Modify: `Cargo.toml`, `Cargo.lock`, `.github/workflows/ci.yml`, `crates/ee/src/**` and
  `crates/ee/tests/**` where the public API moved, `tools/test_postgres.py` (`--split`)
- Create: `deploy/Dockerfile.ee`, `deploy/cloud/{compose.region.yml,compose.directory.yml,Caddyfile,cloud.env.example,RUNBOOK.md}`,
  `tools/check_deploy_cloud.py`

- [ ] **Step 1: Move the pin to the merged 4c2 commit and make ee build.** `on_event` takes a `Delivery`; the
  licence commands and the console use the directory's `ExtDb` and `state.accounts`. Run the ee check, and
  `PY tools/test_postgres.py --split`. Expected: all pass, and the ee tables are in the directory only.
  Commit `Move to the public server with the directory split`.
- [ ] **Step 2: Write `tools/check_deploy_cloud.py` first,** in the manner of the public
  `check_deploy_rust.py`. It fails if: a Compose file does not parse or names an unknown
  `OSWX_COLLAB_*` setting; `cloud.env.example` lacks one the Compose files need, or has a value for a secret; a
  node is reachable other than through the proxy; `stop_grace_period` is under the drain plus the shutdown
  time; the proxy does not check `/api/ready`; a file contains a private key, or a domain other than
  `example.com`. With `--docker` it starts a directory and `us-1` with two nodes, runs the runbook's steps 3 to
  5, registers, creates an organisation, edits a document from two clients, stops the holding node and sees the
  edit go on, and removes everything it started.
- [ ] **Step 3: Run it.** Expected: FAIL, no `deploy/cloud`.
- [ ] **Step 4: Write the files.** Compose as spec §11: nodes from `Dockerfile.ee`, Caddy for the region's and
  the global name, PostgreSQL and Garage as optional profiles. `RUNBOOK.md`: spec §11's steps 1 to 5 and 9,
  each with the command, what it prints when it worked, and what to do when it did not; step 1 has the SQL for
  the region's role in the directory (read and write rows, no `CREATE`, `DROP` or `ALTER`, and which role runs
  `migrate --scope directory` instead); steps 6 to 8 say they come with billing. Step 9 includes a restore
  drill for both databases, and what follows when the two are restored to different moments (the index is
  repaired by the region's outbox only from then on, so restore both to the same moment).
- [ ] **Step 5: Run** `PY tools/check_deploy_cloud.py`, then `--docker` on the Pi (`duke@dukerpi`, port 18788;
  leave its other services and port 8787 alone). Expected: both pass.
- [ ] **Step 6: Follow `RUNBOOK.md` by hand once,** on the Pi, as someone who has not read this plan would.
  Correct every step that needed something it did not say.
- [ ] **Step 7: Commit** `deploy/cloud: a directory and us-1, with a runbook`

## After the tasks

Two PRs: openswx (merge on the owner's go) and openswx-collab-ee. A real staging Cloud needs a provider, a
domain and a licence key, which are the owner's to choose; the runbook is what they follow. Then plan 4d.
