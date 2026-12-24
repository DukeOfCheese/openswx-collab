# Protocol (version 2)

For whoever writes a client (the openswx module, first of all). This is the contract with the Rust server
(`crates/server`). The messages are defined in `crates/core/src/wire.rs` (`oswx_core::wire`) and the
operations in `crates/core/src/op.rs`. `crates/core/tests/protocol_doc.rs` fails when a message, a field, a
structure, an operation or a code is missing from the tables here (it does not notice one the tables name
that the code no longer has), and a test in the server (`crates/server/src/protocol_doc.rs`) fails when a
close code or an `error` code it sends has no row. Wire test vectors (bytes in, bytes out) are in
`crates/core/vectors/`.

Version 2 is a clean break from version 1 (the Python server's JSON messages): a version 1 client is closed
with 4426, and `GET /api/server` says `"protocol": 2`.

## REST (JSON, `Authorization: Bearer <token>`)

Every error answers `{"detail": "<message>"}` (a few 409s, and the refusals of an extension, carry an object
in `detail`; they say so below). Times are float seconds since the epoch; ids are 32 lower-case hex characters.

| | |
|---|---|
| `GET /api/health` | `{"ok": true}` while the process serves; a few connections are kept for it alone when the server is full |
| `GET /api/ready` | 200 `{"ok": true}` when the database and the storage answer and the journal writer runs, else 503 `{"ok": false}`. A [split server](#a-split-server-regions) adds `directory` (`true` or `false`: whether its directory answers), which does not decide the status |
| `GET /api/server` | `{name, version, protocol, registration, oauth, email, edition, regions}`: registration mode (`first_user`, `invite`, `open`), sign-in providers, whether it can send email, protocol version (2); an extension may add fields, and its keys win over these (`edition` is `core` without one). `regions` is `[{id, name, api_base, accepting}]` on a [split server](#a-split-server-regions) and `[]` with one database; `accepting` is `false` for a region that takes no new organisations |
| `GET /metrics` | Prometheus text, only with `Authorization: Bearer <OSWX_COLLAB_METRICS_TOKEN>` (401 without it); 404 when no token is set |
| `POST /api/auth/register` `{email, password, name, invite?}` | → `{token, user}`; a [split server](#a-split-server-regions) may add `"joined": false` |
| `POST /api/auth/login` `{email, password}` · `POST /api/auth/logout` · `GET/PATCH /api/me` | `GET /api/me` may carry keys an extension adds (a client ignores keys it does not know); the server's own keys are never replaced by them. `GET /api/me` (not `PATCH`) has `orgs`, the list `GET /api/orgs` answers |
| `GET /api/admin/users?email=<email>` | server admins: `{id, email, name, is_server_admin, disabled}` of the account with that address; 404 `no such account`, 422 `not an email address` |
| `PUT /api/admin/users/{user_id}/disabled` `{disabled: bool}` | server admins: disable or enable an account → `{id, disabled}`. A disabled account cannot sign in, its sessions end and its open documents close 4401. Asking for what already is is not an error. 404 `no such account`; 409 `you cannot disable your own account` or `the last server admin cannot be disabled`. Both admin routes answer 403 `needs a server admin` to anyone else |
| `DELETE /api/me` `{current_password?}` | delete your account (password, or a sign-in from the last 10 minutes); refused (409) while you are an organisation's only owner or the server's last admin |
| `GET /api/me/export` | everything the server holds about you, as JSON: `{account, organisations, regions, sessions, projects, versions_you_named, changes_you_made, exported_at}`; an organisation is `{id, name, role, since}` and `regions` is `[]`. A split server answers less, and the rest region by region: see [Exporting an account](#exporting-an-account) |
| `GET /api/me/export/region` | what this database holds about your work: `{organisations, projects, versions_you_named, changes_you_made, exported_at}` (`HEAD` is 405); see [Exporting an account](#exporting-an-account) |
| `POST /api/auth/password-reset` `{email}` | emails a link to `/reset-password/<token>` (a page that sets the password); 202 for any well-formed request (whether or not there is such an account, and when the request was limited), 501 when the server cannot send email |
| `POST /api/auth/password-reset/confirm` `{token, password}` | sets it, signs out everywhere, and lifts the sign-in limits (429) that count against the account: the hourly sign-in limit (L2) on its email address, its ceiling on failed sign-ins from new networks, and the ten-minute limit for the client that completes the reset. Other clients' ten-minute counts, and the per-network ones, expire within ten minutes |
| `GET /api/auth/oauth/{google\|github}/start?redirect_uri=http://127.0.0.1:<port>/…&code_challenge=&invite=` | browser sign-in; ends on the loopback address with `?code=` or `?error=` |
| `POST /api/auth/exchange` `{code, code_verifier}` | → `{token, user}` |
| `POST /api/auth/oauth/{google\|github}/link` `{redirect_uri, code_challenge}` | signed in: add a provider to this account; returns `{url}` to open in the browser |
| `POST /api/auth/oauth/link/finish` `{code, code_verifier}` | finishes a `link` |
| `GET /api/me/providers` · `POST /api/me/providers/{name}/unlink` | the providers on your account; remove one |
| `GET/POST /api/orgs` · `PATCH /api/orgs/{id}` · `GET /api/orgs/{id}/members` · `PATCH/DELETE …/members/{user}` | the list is `[{id, name, role, members, region, api_base}]` (`region` and `api_base` are `null` with one database; `api_base` is also `null` for an organisation whose region the directory no longer lists). `POST` takes `{name, region?}` → `{id, name, role, members}`; 422 `no such region` (with one database, for any), 409 `this region does not take new organisations`, 421 for [another region](#a-split-server-regions) |
| `DELETE /api/orgs/{id}` `{confirm_name, current_password?}` | owners: delete the organisation and everything in it |
| `GET /api/orgs/{id}/export` | owners: a zip of every document (content, history, versions), the members and the blobs (`HEAD` is 405) |
| `GET/POST /api/orgs/{id}/invites` · `DELETE …/invites/{id}` · `POST /api/invites/accept` `{token}` | an invite with an `email` is emailed when the server can (`send_email: false` to skip); the answer says `emailed` (see below). An organisation has at most 1,000 open (unused, unexpired) invites: one more is 409 |
| `GET/POST /api/orgs/{id}/projects` · `PATCH/DELETE /api/projects/{id}` · `GET …/members` · `PUT/DELETE …/members/{user}` | a project is `{id, name, org_id, role, kind, org_visible}` (`role` is the caller's); see [Libraries](#libraries). `POST` takes `{name, kind?}` and `PATCH` `{name?, kind?}` (owners; `null` is not given; neither is 422 `nothing to change`) |
| `GET /api/orgs/{id}/libraries` | the libraries of the organisation the caller can open, by name, each as above (404 `no such organisation` for a non-member); see [Libraries](#libraries) |
| `POST /api/projects/{id}/copy` `{name, kind?}` | a project copied as a new one in the same organisation; see [Copying a project](#copying-a-project) |
| `GET/POST /api/projects/{id}/folders` · `PATCH/DELETE /api/folders/{id}` | folders, nested at most 32 deep; `{name, parent_id?}`; deleting one moves what was in it to its parent, or with `?contents=delete` (project owners only) deletes the folder, the folders inside it and every document in them, all or nothing (open connections close 4404; 409 as for a single document when assemblies elsewhere use a part in it); any other `contents` value is 400 |
| `POST /api/projects/{id}/blobs/missing` `[sha256…]` · `PUT/GET /api/projects/{id}/blobs/{sha256}` | large data, by the SHA-256 of its raw bytes; at most 2,000 hashes a call (400 beyond, 422 for one that is not a hash) |
| `GET/POST /api/projects/{id}/documents` `?folder=<id>\|root` | create = turn collaboration on for a file (`{name, content, kind?, folder_id?}`, at most 8 MB); the list gives each document `online: [{name, colour}]` (who has it open now, one entry per person, in the order they joined, at most 8) and `online_count` (all of them) |
| `GET/PATCH/DELETE /api/documents/{id}` | `PATCH` takes `name` and/or `folder_id` (`null`: the top of the project) |
| `GET /api/documents/{id}/content?seq=\|version=` | `{document, seq, content}`: the document at any point (backups, pinned versions) |
| `GET /api/documents/{id}/history?before=&after=&limit=` | newest first, at most `limit` and 16 MiB of operations a page; page on with `before=<the last seq>` until a page is empty |
| `GET/POST /api/documents/{id}/versions` · `DELETE …/versions/{id}` | named versions |
| `POST /api/documents/{id}/restore` `{seq \| version}` | one new change that makes the document what it was; 409 `{code: "locked", message, conflicts}` while someone else holds a lock; 409 `{code: "invalid", ...}` for a state from before the document's format was upgraded; 503 while the document is open on another server and could not be forwarded to it, or this server is shutting down or lost its place while the document loaded (try again; nothing was done); 504 `{code: "outcome_unknown", message}` when it was forwarded and the holder did not answer in time or the connection failed after the request was sent (the restore may have been done: reload the document before trying again) |
| `GET /api/documents/{id}/references` | assembly: what each component is pinned to (a part or a subassembly, with its `kind`) and whether it has moved on |
| `GET /api/documents/{id}/used-in` | part or assembly: the assemblies that use it directly |
| `WS /api/documents/{id}/ws` | live editing (below) |

Headers. Every answer but a panic's 500 carries `x-request-id`: 32 lower-case hex characters, made by the server for each
request (an `x-request-id` the request came with is ignored). Quote it in a report; the server's extensions
see it too. A client may say which program it is in `x-oswx-client` (`openswx/0.9`): 1 to 64 bytes of
`A-Z a-z 0-9 . _ / -`, otherwise it is dropped. The server passes it, and the `User-Agent` (at most 256
characters, control characters removed), to its extensions as information, never as proof of anything.

Browser sign-in: the app makes up a random `code_verifier` (43+ characters), sends its SHA-256 in lower-case
hex as `code_challenge`, and sends the verifier itself with the code. Errors it can get back on the loopback
address: `invite_required`, `account_exists_use_password` (an account with that address exists and nobody
ever confirmed the address is its owner's: sign in with the password, then add the provider with `link`),
`identity_in_use`, `no_verified_email`, `provider_refused`, `provider_unreachable`, `cancelled`,
`server_error`.

Roles. Organisation: owner > admin > member. Project: owner > editor > viewer. Organisation owners and
admins own every project. **A project you are not in answers 404**, exactly like one that does not exist
(so do its documents, folders and blobs).

### A split server (regions)

A server may be split: accounts and sessions are in one **directory**, and organisations with their documents
are in **regions**, each reached at its own address, its `api_base`. One token works in every region. With one
database there are no regions: `regions` is `[]`, `region` and `api_base` are `null`, and nothing answers 421.

- **Where to send a request.** `GET /api/orgs` (and `orgs` in `GET /api/me`) lists your organisations of
  every region. Send what is about one (its projects, documents, invites and WebSockets) to its `api_base`.
  A region shows its own organisations at once; what changed in another region may take about a second to
  show in its list.
- **421 `wrong_region`.** Every `/api/orgs/{org_id}` route answers a member of an organisation of another
  region with

  ```json
  {"detail": {"code": "wrong_region", "message": "this organisation is in another region",
              "api_base": "https://eu.collab.example.org"}}
  ```

  Send the request there. Anyone else gets 404, as for an organisation that does not exist. (For about a
  second after they were removed, or it was deleted, another region may still answer a former member 421.)
  Project, folder, document and invite ids of another region are 404.
- **Creating an organisation.** `region` is an `id` from `regions`; without it, the region of the server you
  asked. A region that takes no new organisations (`accepting` `false`: do not offer it) is 409, also when you
  named none. For another region than
  the server's, `POST /api/orgs` answers 421 with the message `organisations of that region are created
  there`: send the same request to its `api_base`.
- **Invites.** An invite's link is on the `api_base` of its organisation's region, and only that region knows
  it: accept it, or register with it, there. Elsewhere it is as if there were no invite (registration and
  browser sign-in go on without it, or are refused where only invited people may register).
- **`"joined": false`.** Registering with an invite can answer 201 with `"joined": false`: the account and its
  token were made, but the invite was not accepted. Read `GET /api/orgs`, and if the organisation is not
  there, accept the invite with `POST /api/invites/accept` at its address. (A browser sign-in in the same
  case signs in and says nothing: the list shows whether you joined.)
- Making a member an owner whose account has been deleted is 409 `that account has been deleted`.

**When the directory is down.** A request the server cannot answer without it is 503 `the server is busy; try
again`, usually within about 10 seconds, and a WebSocket gets `error` `busy` and close 4408. **Neither is a sign-out:** keep the token and
retry, with back-off. Open documents go on, and roles are still checked. A session the server saw confirmed
recently (within its grace, 5 minutes unless set otherwise) still works for requests about this region's
projects and documents. Signing in, registering, the lists of organisations (`/api/me`, `/api/orgs`),
`/api/server` and changes to accounts answer 503.

#### Exporting an account

With one database `GET /api/me/export` holds everything. On a split server it answers what the directory
holds, `{account, organisations, regions, sessions, exported_at}`: an organisation of the region you asked
has `since`, one of another region does not, and `regions` is `[{id, api_base}]`, the regions that hold more
about you. Then ask each of those for `GET /api/me/export/region`. To put the parts together, merge
`organisations` by `id`, a region's own entry winning. When the directory cannot be read,
`GET /api/me/export` is 503 and nothing is recorded. Both routes count as your one export at a time (429).

### What the status codes mean

| | |
|---|---|
| 400 | the request is wrong; for a blob upload also: the bytes do not match the hash, the upload stalled (no byte for 60 s), it was slower than the minimum rate (`the upload was too slow and was given up on`), or it ran past its time limit (`the upload took too long and was given up on`). Nothing was stored |
| 401 | sign in first, or a wrong address or password |
| 402 | an extension refused (a seat limit, a plan's quota); `detail` says why. Show it; trying again will not help. See "Refusals by an extension" below: the status may be another 4xx and `detail` an object |
| 403 | you are in the organisation or project but your role is too low |
| 404 | not there, or not yours to see (the same answer) |
| 409 | a conflict the message names (a name taken, the last owner leaving, a part still used by assemblies). Also **`another request changed the same thing at the same moment; try again`**: the database put this request behind another one (or waited 5 s for its lock) and nothing was written; send it again. And 409 `the server could not check this with its extensions in time; try again` when an extension did not answer within 5 s |
| 413 | the body is too large (1 MiB for most routes, 8 MB to create a document, `max_blob_bytes` for a blob) |
| 421 | a [split server](#a-split-server-regions) only: another region serves what you asked for; `detail` is `{"code": "wrong_region", "message", "api_base"}` |
| 422 | the body has the wrong shape or fails a check (text holding the zero character is refused everywhere) |
| 429 | too many attempts: the answer is `too many attempts; try again in a few minutes` with a `Retry-After: <seconds>` header (the wait after which the attempt is let in). Sign-in: 10 in 10 minutes for one email address from one client address, 100 in an hour for one email address from anywhere, and 100 failures in 10 minutes from one network (20 while the server's sign-in alarm is on). OAuth start and link: 600 in 10 minutes for one client address. An IPv6 client counts as its /64, a network is an IPv4 /24 or an IPv6 /64. A successful sign-in clears the counts of the address and its client; a completed password reset lifts what is described at `password-reset/confirm`. A password sign-in can also be refused with `too many failed sign-ins: reset your password, or sign in from a network you have used before` (an account with 100 failed sign-ins from networks it has not signed in from; **no `Retry-After`**, waiting does not help; a sign-in from a network the account used in the last 90 days, or a completed reset, ends it). The limits are shared by every server on the database. A database error while counting refuses the request (500, or the error's own status), never lets it through. Or as many of this as the server does at once for you: blob uploads of your account (4) or organisation (8), exports (one per account; two organisation exports and two account exports per server, `max_exports`) |
| 500 | the server failed; logged on the server. Rare; something unexpected, such as a database refusing a duplicate the route did not foresee |
| 503 | the server could not get to the request; **nothing was done**, send it again later. `the server is busy; try again` (no database connection came free, the organisation already has 64 requests queued or one waited 10 s for its turn, a statement ran out of time), `the request took too long; try again` (no answer within the request time limit, 60 s), a blob upload that found no room in the server's upload memory, or too many large bodies being read at once. On a split server also `the server is busy; try again` while the directory does not answer: it is not a sign-out |
| 504 | `{"detail": {"code": "outcome_unknown", "message": "the restore may have been done; reload the document"}}`: the request was passed on to another server (a restore of a document it holds) that may have done it, and no answer came back in time. **It may have been done**: reload before trying again |

#### Refusals by an extension

An extension (a paid edition; the open server has none) may refuse a request before it is carried out: when
an invite is made or accepted, when a project, a document or a blob is created, and when an organisation is
deleted. Nothing was done. The refusal is one of two shapes:

- 402 `{"detail": "<message>"}`: the plain refusal.
- A status from 400 to 499 and `{"detail": {"code": "<code>", "message": "<message>", "url": "<link>"}}`.
  `code` is `^[a-z][a-z0-9_]{0,63}$` (`refused` when the extension gave another), `message` is at most 500
  characters, `url` is left out unless it is `http://` or `https://` and at most 2,048 bytes. A status
  outside 400 to 499 is answered 402.

Show `message`, and `url` as a link when there is one. A client must read `detail` as a string or as an
object, and ignore keys it does not know: later versions may add keys to the object (a second link, say).
Which codes exist is the extension's to say; `refused` is the only one the open server names. A hook that
does not answer within its time limit (5 s unless the extension sets another) or panics is 409 `the server
could not check this with its extensions in time; try again`.

Requests that change an organisation's data run one at a time for that organisation, in the order they
arrive.

`emailed: false` in an invite's answer means the email was not confirmed sent within 10 seconds: it may
have failed, the server may have been sending as many emails as it sends at once, it may still be on its
way, or it was not sent because the organisation (50 an hour) or the account (200 a day) has had as many
invites emailed as it may. The invite exists either way and its link is in the answer: show the link when `emailed` is
false.

Deleting a project or an organisation answers at once: from that moment it is gone for everyone (404, its
open documents closed with 4404, its name free). The server removes its rows and files in the background
afterwards.

## Turning collaboration on

1. Take `doc.to_dict()`. Turn long strings (imported bodies) into blob references,
   `{"$blob": "<sha256 of the raw bytes>", "len": n}` (the server does not check `len`); ask `blobs/missing`
   which to upload; `PUT` those (raw bytes, streamed).
2. `POST /api/projects/{id}/documents` with `{name, content}` (and `kind: "assembly"` for an assembly).
   That content is state 0. In it, every non-empty list of maps with distinct string `id`s, at any depth,
   becomes a **keyed list** (below); `features` (and `components`, `mates` in an assembly) must be such
   lists or absent (missing ones are filled in as empty).
3. Open the WebSocket.

Per-user keys are `rollback`, `active_config`, `display_state`, `journal`, `name`, `large_assembly_mode`,
`mate_counter`, `active_alternate_position` and the nested `explode.active`. They are stripped when a
document is created, and clients keep them locally and never write them (nor `next_id` and `counters`).
An operation that writes one is refused, and so is a `set` (or `insert`) above `explode.active` whose value
holds it (`set ["explode"] {"steps": [], "active": true}`): the frame is answered `error`
`bad_message` (`explode.active cannot be changed`) and nothing is written. They cannot be locked either.
`unset ["explode"]` and `set ["explode"] {"steps": []}` are allowed, and remove an `explode.active` the
stored document holds: only a document stored before `explode.active` was protected can hold one (creation
strips it).
REST shows content as plain JSON: keyed lists come back as ordinary lists in their order.

## The WebSocket

Frames are **binary MessagePack maps**; the string field `t` says which message it is. A text frame is
answered `error` (`bad_message`). Unknown fields are ignored; a known field given twice is refused. An
optional field may be absent or `nil`; the server leaves out optional fields it has no value for. NaN and
infinity are refused everywhere, and so are binary and extension values.

A client frame may hold at most 1,000,000 values (every scalar, key and container counts) and be nested at
most 136 containers deep. Only a `change` may be longer than 512 KiB (another one is answered `error`
`too_large`, and the connection kept); no frame may be longer than `max_change_bytes` + 64 KiB (8 MiB +
64 KiB by default): just over that it is closed with 1009, far over it with 1002.

### Values, paths and operations

A document is a tree of maps, lists and scalars. A **keyed list** is a list whose items are maps with
distinct string ids; it is addressed by id at any depth, and its order is kept by a **position** per item.
On the wire a keyed list is `{"$list": [[pos, item], ...]}`; a plain list of maps with distinct ids sent
in an operation is refused (send `$list`), and `$list` is never a map key, path segment or id. Other lists
are plain lists, replaced whole. Integers, floats and booleans are different values (`1`, `1.0`, `true`).
Map keys beginning `~` hold derived data each client recomputes (solver output): written last-writer-wins,
never a conflict, never lockable.

A **path** is a list of 1 to 64 segments, each a map key or a keyed-list item id: 1 to 200 characters, not
`$list`. A **position** is 1 to 1,024 base-62 digits (`0-9A-Za-z`, ordered as bytes) not ending in `0`;
equal positions are ordered by id. Values nest at most 64 levels.

| `op` | fields | |
|---|---|---|
| `set` | `path`, `value` | put a value at a map key (creating it) |
| `unset` | `path` | remove a map key |
| `insert` | `list`, `item`, `pos` | add `item` (a map with a string `id`) to the keyed list at `list`, at `pos` |
| `remove` | `list`, `id` | remove an item |
| `move` | `list`, `id`, `pos` | give an item a new position |

What an operation **writes**, for conflicts: `set`/`unset` their path; `insert` the new item's path;
`remove` the item's path (so it conflicts with any concurrent edit inside it); `move` the item's position
only. Two inserts never conflict. Some paths are **one value for conflicts**: a write at or under one counts
as a write of that whole path. The only such path is a component's `ref` (`["components", "<id>", "ref"]`):
a `set` of `ref/seq` alone and a `set` of `ref/document` alone, made from the same base, conflict, so two
re-pins of one component never mix into a pin neither chose. What is applied is unchanged.

**Ids.** Every new id, at any depth (features, sketch entities, dimensions, components, mates), is
`<user id>.<client id>.<counter>`, where `<user id>.<client id>` is `welcome.you.client_id` and the counter
never goes backwards for that client id. Ids of another form are legacy ids, allowed only in a document's
initial content. An id may be put back by anyone at the path where its removal is still remembered (undoing
a removal, restoring someone's deleted item); an item moved to another list by `remove` and `insert` needs
new ids at every depth; ids already under a `set`'s path may be rearranged within that `set`.

**Names.** Feature, component and mate names must each be unique within their list at the end of a change
(not after each operation, so one change can swap two names). Only two features, two components or two
mates clash: a component and a mate may both be called `Bracket1`. Duplicates a document already holds are
left alone until a change gives one of them a new name. A clash is refused `name_taken` with `list` naming
the list; the client renames and resends.

### Messages a client sends

| `t` | fields | |
|---|---|---|
| `hello` | `protocol`, `token`, `client_id`, `format_version`?, `last_seq`?, `app`? | the first frame, within 15 s. `protocol` is 2; `token` 1 to 512 characters; `client_id` 8 to 64 characters of `[A-Za-z0-9_-]`; `app` at most 100 characters |
| `change` | `change_id`, `base_seq`, `ops`, `reads`?, `depends`?, `undo_of`?, `command`?, `format_version`? | `change_id` 1 to 64 characters; 1 to 10,000 `ops`; at most 1,000 `reads` (paths); at most 64 distinct `depends` (change ids); `command` at most 200 characters (history keeps 100); `format_version`, an integer from 1 to 2^31 − 1, makes it an upgrade (see "Upgrading a document's format") |
| `change.revert` | `request_id`, `seq` | revert anyone's change from history (editors); `request_id` at most 64 characters |
| `lock.acquire` | `request_id`, `paths` | 1 to 256 paths |
| `lock.release` | `paths` | 1 to 256 paths; no answer |
| `presence` | `data` | a map of at most 16 KB, relayed as it is |
| `draft` | `data` | a map of at most 128 KB, or `nil` to clear |
| `rebuild.report` | `seq`, `errors` | `errors`: feature id → message, at most 500 entries, keys at most 200 characters, messages at most 500 |
| `ping` | | answered `pong` |

### Messages the server sends

| `t` | fields | |
|---|---|---|
| `welcome` | `seq`, `project_id`, `role`, `read_only`, `read_only_reason`?, `format_version`?, `upgradable`?, `you`, `peers`, `locks`, `broken`, `content`?, `changes`? | see "Joining"; `format_version` is the document's (absent when it has none), `upgradable` only when true |
| `error` | `code`, `message`, `request_id`? | a refusal that is not an answer to a change |
| `change.accepted` | `change_id`, `seq` | your change is durable at `seq` |
| `change.rejected` | `change_id`, `code`, `message`, `conflicts`, `list`? | your change was not stored; `conflicts` lists what was in the way; `list` only with `name_taken`: the list whose names clashed, `features`, `components` or `mates` (1 to 200 characters) |
| `change` | `seq`, `client_id`, `author`, `author_name`, `change_id`, `ops`, `command`, `undo_of`?, `reverts`? | a durable change (see "Changes from others") |
| `change.revert.result` | `request_id`, `ok`, `seq`?, `ops`, `code`?, `message`? | the answer to `change.revert` |
| `lock.result` | `request_id`, `granted`, `denied` | the answer to `lock.acquire`, path by path |
| `lock.changed` | `locks`, `released` | locks new or changed (detached, attached again), and paths no longer locked |
| `peer.joined` | `peer` | |
| `peer.left` | `client_id` | |
| `presence` | `client_id`, `data` | |
| `draft` | `client_id`, `data` | `data` `nil`: the peer's draft is cleared |
| `presence.batch` | `presence`, `drafts` | several peers' latest presence and drafts in one frame |
| `peer.list` | `peers` | every peer as it is now (see "Falling behind") |
| `rebuild.status` | `seq`, `broken` | |
| `version.created` | `id`, `name`, `seq` | |
| `reference.update` | `document`, `components` | |
| `pong` | `seq` | the durable seq |

Structures inside them:

| | fields | |
|---|---|---|
| peer | `client_id`, `user_id`, `name`, `colour`, `read_only`?, `presence`?, `draft`? | `read_only` only when true |
| lock | `path`, `client_id`, `user_id`, `name`, `detached` | `detached`: the holder's connection is gone; the lock waits for it |
| denied | `path`, `why`, `holder`? | `holder` (a lock) exactly when `why` is `held` |
| broken | `error`, `by_seq`?, `by_user`?, `by_name`?, `command`?, `since_seq`? | the blame fields all present or all absent; the break came in somewhere in `since_seq..=by_seq` |
| conflict | `path`, `seq`, `by`, `kind` | `kind`: `written`, `removed`, `read`, `locked` (`by` is the holder's client id, `seq` 0) |

`presence.batch`: `presence` is a map client id → data, `drafts` client id → data or `nil`; 2 to 256 entries
in all, each client at most once per kind, client ids at most 129 characters (user id, a dot, the hello's
client id). Apply each entry as the `presence` or `draft` message it stands for. The server relays presence
and drafts at most every 50 ms per document, each peer's latest only: a lone entry comes as `presence` or
`draft`, several as `presence.batch`. A client never gets its own back.

`peer.list` and `welcome.peers` name at most 65,536 peers, each `client_id` once.

### Joining

`client_id` is one random string per installation of the app (8 to 64 characters of `[A-Za-z0-9_-]`): make
it once and keep it across runs, so a queue of changes made offline and saved to disk still carries the
ids it was made with after a restart. Never have two running connections of one document with one
`client_id`. The server knows you as `<your user id>.<client_id>`: that is
`welcome.you.client_id`, and the form every other message uses (peers, locks, presence, the `client_id` on
changes). Use it to recognise yourself. Two connections with the same `client_id` replace each other: the
older one is closed with 4409.

A refused `hello` is answered `error` and closed; after the `welcome`, the last two codes below are answered
with the connection kept. Every `code` an `error` frame carries:

| `code` | close | |
|---|---|---|
| `bad_hello` | 4400 | the first frame was late, text, not a `hello`, or malformed |
| `protocol` | 4426 | `protocol` is not 2 |
| `unauthorized` | 4401 | the token is not a live session |
| `too_many_connections` | 4429 | your account has 64 document connections open already (`max_connections_per_user`); close one, reconnecting will not help |
| `server_full` | 4429 | the server holds as many document connections as it may (`max_connections` less an eighth, and less at least 256, kept for REST); sent at once, before the `hello` is read. Try again later, with back-off |
| `not_found` | 4404 | the document does not exist, was deleted, or is not yours to open (the same answer) |
| `busy` | 4408 | the server could not take the join in time, or (a [split server](#a-split-server-regions)) its directory did not answer; reconnect. Not a sign-out |
| `moved` | 4410 | the document is open on another server and could not be relayed to it (the holder is unreachable, or the request came from another server), or this server is stopping (it drains) or has lost its place in the cluster; see 4410 below: reconnect at once |
| `shutting_down` | 1001 | |
| `server_error` | 1011 | try again |
| `bad_message` | none | after the `welcome`: a text frame, or one that is not a valid message; it was ignored |
| `too_large` | none | after the `welcome`: a frame other than a `change` over 512 KiB; it was ignored |

`welcome` carries `seq` (the durable head), the `project_id` (blobs are fetched through it), your `role`,
whether you are `read_only` and why (`read_only_reason`), `you`, the other `peers` (with their last presence
and draft), all `locks`, `broken` features, and either `content` (the whole document, in the wire form) or,
when `last_seq` was within the last 500 changes (`catchup_limit`), `changes` since then (change events,
including your own: `client_id` + `change_id` identify them). You are read-only when you are a viewer, or
when your `format_version` differs from the document's. `format_version` is the document's format version
(its top-level `version`), when it has one. `upgradable: true` (absent otherwise) says you may move the
document to your newer format: your `hello`'s `format_version` is greater than the document's (and at most
2^31 − 1, the most an upgrade can name) and you are an editor or the owner (you are then also `read_only`);
see "Upgrading a document's format".

After the `welcome`, a malformed frame is answered `error` (`bad_message`) and the connection kept; a second
`hello` is ignored.

### Making a change

Keep two things: `confirmed`, the document as the server has it, and the live document (confirmed plus your
changes the server has not answered yet, in order).

1. Apply the command locally; `diff(before, after)` gives the operations, and keep their inverse.
2. Send `change {change_id, base_seq, ops, reads, depends, command}`. `base_seq` is the last seq you have
   applied. Do not wait: further changes can go out straight away with the same `base_seq`.
   - `reads`: paths the change relies on existing without writing them (a feature's sketch, a mate's
     components).
   - `depends`: your own unanswered changes whose writes or removals overlap this change's writes,
     removals or reads (or which created something it touches).
3. `change.accepted {change_id, seq}` → apply the ops to `confirmed`, set your seq.
4. `change.rejected {change_id, code, message, conflicts, list?}` → the change was not stored. Roll it back
   together with every pending change that depends on it, newest first, using the inverses you kept. Codes:
   - `stale` — another client wrote what this change writes (or removed something it reads) after its
     `base_seq`; `conflicts` says what and who
   - `locked` — another client holds a lock on it; `conflicts` names the locks
   - `dependency` — a change in `depends` was refused (or answered `server_error`)
   - `name_taken` — a name in `features`, `components` or `mates` would repeat; `list` says which list,
     the message is `the name <name> is taken`
   - `id_taken` — an item id would repeat
   - `invalid` — it does not apply, breaks a rule (an id not yours, `base_seq` ahead of
     the server, a component pinned to a part or state you cannot use, …), or is too large for the server
   - `missing_blob` — upload the blob first, then resend
   - `read_only` — you may only look
   - `too_old` — `base_seq` is older than the history the server keeps for judging; reload and redo it
   - `server_error` — **the server did not store it; send it again** (with the same `change_id`). A change
     that depends on it is refused `dependency` meanwhile and rolled back with it.

A change answered `server_error` is judged afresh when it is resent.

Only an upgrade (below) may write the top-level `version`: any other change whose operations write it, or
anything under it, is `invalid`; so is a revert or restore that would.

Two changes conflict only if one writes a path that the other wrote, a prefix of it, or a path under it
(after the other's base), or removes what the other reads. Edits to different features, or to different
parameters of one feature, from the same base both go in. Accepted changes are applied to the current
document, not their base: one that no longer applies is `invalid`.

**Resending is safe.** A `change_id` the server already holds is answered with the seq it got
(`change.accepted`), however old. So a `change_id` must never be used twice for different changes by the
same client id: the server keeps them in the history for good. Use a UUID.

**Answers are idempotent on your side too.** An `accepted` for a change id you have already settled (a
resend after a reconnect, or one whose event you already applied) is a no-op: never apply it again, and
never move your seq backwards (an `accepted` whose `seq` is at or below the seq you have applied changes
nothing in the document). If its change id is still pending, though (a whole-document `welcome` already
holds the change), the change leaves the pending queue.

### Upgrading a document's format

A client whose app speaks a newer format than the document's (its `welcome` said `upgradable`) may move the
document there, once it has no change waiting for an answer: it migrates the document locally and sends the
whole difference as one `change` carrying `format_version`, its own (the one its `hello` gave), with the
new `version` in the document. It may send this although it is read-only. The upgrade is accepted only when:

- the connection's `welcome` said `upgradable` (a viewer is refused `read_only`, anyone else `invalid`);
- `format_version` equals the `hello`'s and is greater than the document's format version (else `invalid`);
- the document its operations make has that `format_version` as its top-level integer `version` (else
  `invalid`);
- nothing changed since its `base_seq` (else `stale`, whatever the other change wrote).

Once it is durable, the document's format version is the new one (`GET /api/documents/{id}` says so), the
upgrader's connection may edit, and every other connection of the document is closed with 4403 (it usually
hears of the change first, but may not): each reconnects, catches up, and is welcomed at the new format
(read-only, if its app is older). A change of a client at the old format decided after the upgrade is
refused `read_only` (as is a revert it asks for); one decided before it makes the upgrade `stale`. Of two upgrades made on the same seq, one is
accepted and the other is `stale` (its connection is then closed with the others). A refused upgrade can
be made again, on the document as it now is, while the connection's `welcome` offer stands (a reconnect
asks again). An upgrade resent after it was accepted is answered like any resend (`change.accepted` with
its seq), whatever the new `welcome` offers. An upgrade cannot be undone or reverted.

### Changes from others

`change {seq, client_id, author, author_name, change_id, ops, command, undo_of?, reverts?}` → apply to
`confirmed`, rebuild the live document (confirmed plus what is still pending). Events arrive in seq order.
`author` is the user id; a change the server made (a restore, a revert from history) has `client_id`
`~server` and an empty `change_id`.

A change from someone else that writes a component's `ref` (or anything under it, or the component
itself, or removes it) dooms every pending change of yours that writes in that `ref`: the server judges
yours later, on an older base, and refuses it `stale` (a `ref` is one value for conflicts). Take such a
change, and what depends on it, out of the live document at once, as if refused, rather than show its
fields merged over the other change's pin (a pin nobody chose); the later `stale` then settles nothing
more. The reference engine does this, with a `Refused` event (`stale`) after the `Remote` one; and at a
welcome carrying the whole document, for a pending change writing in a `ref` whose value there is neither
the one it had confirmed nor one its own pending changes gave it.

You do not receive your own change back while you wait for its answer: you get `change.accepted`. Every seq
reaches you, as a `change` event or a `change.accepted`, before any later seq does, whatever order you sent
or resent your changes in (an answer to a resend may repeat a seq you have already had). You do
receive it as an event in a reconnect catch-up (`welcome.changes`), and also live when it became durable
before you resent it on a new connection (after a reconnect or a takeover, the change of your client id
that the old connection had sent arrives as an ordinary `change` event, in seq order, carrying your
`client_id` and its `change_id`): mark that change answered when it arrives, and treat the later `accepted`
for its resend as already settled.

When a peer's change arrives, clear that peer's draft yourself (see "Presence and previews").

### Limits

Feature ids, names and types: at most 200 characters. Nesting: at most 64 levels. One change: 8 MB (bigger
data goes in blobs); at most 4,096 distinct blob references in it. A connection may have at most **2,000
unanswered changes** in flight: one more closes it with 4408. When you replay an offline queue, keep at most
about 1,000 in flight and send the next as answers come. While one of a connection's messages waits for work
the server does off to the side (a blob check, a journal lookup for an old change id, a large change being
judged, a revert), its later messages wait behind it in order; more than **1,024** waiting messages, or
more than 4 × `max_change_bytes` of them (32 MiB by default), also close it with 4408. Presence and drafts
(which never wait): at most 60 a second per connection together (`presence_rate`), more are dropped
silently.

### Locks

`lock.acquire {request_id, paths}` when a sketch or a feature's panel opens; `lock.release {paths}` when it
closes. Any path that resolves in the document can be locked (a map key, an item, a list), and a single
top-level key that does not exist yet; not a path with a `~` segment or under a key the server owns. A lock
is in the way of another client's lock **at, under or above** it, with one exception: a lock on a list
itself and locks on its items do not exclude each other (hold `["features"]` to delete or reorder while
others hold single features). A component's `ref` is one value for locks too: a lock at or under it is in
the way of another client's lock at or under it, and stops their changes anywhere at or under it (a lock
on `ref/seq` stops a `set` of `ref/document`). The lock keeps the path it was asked for.

`lock.result` grants path by path; a denied path says `why`: `held` (with the `holder`), `not_lockable`,
`quota` (256 locks a client, 1,024 a user, 8,192 a document), `rate` (lock requests are paid per path from a
bucket of 512 refilling at 64 a second; an acquire it cannot pay is denied whole), `read_only`. Everyone gets
`lock.changed`. A lock stops other clients' changes to what it covers (`locked`); a lock on a list stops
inserting, removing, replacing or moving its items but not edits inside one.

Send `ping` every 15 s: a connected client silent for `lock_ttl` (45 s) loses its locks. After a disconnect
locks are kept, `detached`, for `lock_grace` (60 s) and handed back when the same client id returns; a
takeover by the same client id keeps them. A connection closed because its access ended (4401, 4403, 4404),
including a session that expired while connected, has its locks released at once. A server restart, or the
document unloading, drops all locks: take them again after reconnecting.

A `lock.changed` or `lock.result` may name a `client_id` you were never told about, or one that has left,
when you fell behind on peer messages (see "Falling behind"): show the lock anyway, with the name the lock
carries, and do not expect the peer to be in your list.

### Undo and revert

**Undo** of your own change is an ordinary `change` with `undo_of` set to the change id being undone and the
inverse you kept as its `ops`. The server judges it with the inverse it stored itself (never what you sent
for ids), against the older of your base and the undone change's seq: it is `stale` when someone else has
written the same thing since. A change is undone once (`invalid` the second time); redo is an undo of the
undo. Its event carries `undo_of` (the change id) and `reverts` (the undone seq). openswx's own
whole-document undo must be off for cloud documents. Undoing a change older than the history the server
keeps is refused `invalid` ("that change is too old to take back"), not `too_old`; so is reverting one. An
undo of a change the history still holds, sent with a `base_seq` older than that history, is `too_old`:
reload and undo again.

**Revert** from history, `change.revert {request_id, seq}` (editors): the server applies the change's stored
inverse as a change it makes for you and answers `change.revert.result {request_id, ok: true, seq, ops}`;
apply `ops` yourself (you get no `change` event for it; everyone else does). Failure: `ok: false` with `code`
one of `read_only`, `not_found`, `already_reverted`, `stale`, `locked`, `invalid`, `name_taken`, `id_taken`,
`server_error` (try again), and a `message`.

### Presence and previews

`presence {data}` and `draft {data}` are relayed to everyone else (the server checks their size and that
they are plain data, and does not look inside), at most every 50 ms per document with each peer's latest
only, and never stored. Suggested `presence.data`: `pointer` (3D point + persistent face name), `selection`
(persistent names), `tool`, `camera`. `draft {data: nil}` clears a preview. A draft from a connection that
may only look is dropped. openswx also sends `pointer.plane: true` when the pointer is over empty
background: the point is then where the ray meets a plane through the view's centre, facing the viewer, and
is drawn without hiding it behind the model.

**Late drafts.** Presence and drafts can arrive up to a tick (50 ms) after a later message of the same peer
that is never delayed: a draft cleared just after its change was committed may come after that change, and
so may a draft the peer sent just before it. When a peer's `change` arrives, clear that peer's draft
yourself; a draft that still comes within the tick is applied as it says, and the peer's own clear follows
it.

**Treat presence and drafts as hostile input.** They come from other people (any project member, viewers
included) and the server passes them on unchecked. A client must never run what a draft names: to preview
someone's unfinished feature, accept only the commands that create features, with plain data arguments,
and nothing that reads or writes files, runs scripts or acts on documents. Check every number before using
it (a camera or point can be enormous), cap how much work previews cause (one in flight per person, a time
limit), and escape every string before it reaches a page. The same goes for names, messages and anything
else other people chose, in every message type.

### Falling behind

What the server sends is of two kinds:

- **Soft frames**: `peer.joined`, `peer.left`, `presence`, `draft` and `presence.batch`. For a client that
  does not read fast enough (more than 64 of them, or 1 MiB, waiting) they are **dropped**, and it is not
  closed for them. Once it has read everything the server had for it, it is sent `peer.list {peers}` (at
  most once a second), which **replaces** what it knew of the others:
  - it names **every** peer as it is now, **the recipient included** (one list is shared by every client
    caught up at once): skip the entry whose `client_id` is your own;
  - it carries **no drafts** (`draft` is absent): forget the drafts you had; each peer's current draft
    follows, as a `draft` message, after the list;
  - it carries the peers' presence up to **1 MiB** of it in all, in the order they joined; a peer past that
    comes **without** `presence` (absent does not mean it has none), and its presence follows after the
    list, in `presence` or `presence.batch` messages like any other.
- **Everything else** (answers, changes, lock messages, `welcome`, `error`, `rebuild.status`, …) is never
  dropped. A client too slow for those is closed with 4408: more than 2,000 frames waiting, or more than
  four times `max_change_bytes` (32 MiB) waiting behind the frame being written (one big frame by itself,
  such as a welcome with a large document, never is).

A client that stays behind on the soft frames while it reads nothing at all is **frozen** and closed with
4408: when it has been behind for 30 s, its socket has not finished what it was handed for that long, and
that long has also passed since a 16 KiB/s link would have read everything it was sent (soft frames
included). A slow link taking a big welcome, a big change or a batch of drafts is not closed for it.
That allowance is never more than 256 s (4 MiB at 16 KiB/s) after it stopped taking frames, plus the time
of what it was handed since: a client that read quickly and then stopped reading is closed at most
30 s + 4 MiB / 16 KiB/s (under 5 minutes) after it stopped taking frames, plus the time of anything it was
handed since.

### Rebuild reports

After applying a change and rebuilding, send `rebuild.report {seq, errors: {feature id: message}}`. The
server pins new failures on the change at `seq` and tells everyone
`rebuild.status {seq, broken: {feature id: broken}}`. The first report after the document is opened on the
server only sets the baseline: failures already there are listed without a cause. Reports from read-only
connections, for a `seq` beyond the head, or not newer than the last one processed, are ignored.

### Access while connected

The server closes a connection when its access ends: 4401 when the session ends or the account is
deleted or disabled (a password change closes that account's connections at once, and a session that
expires while connected is closed by the document's next sweep), 4403 when the account's role in the
project went or changed (reconnect to get the new one; this includes the end of the organisation's view of a library that became a project) or another client upgraded the document's format,
4404 when the document, its project or its organisation was deleted. Sessions and roles are also checked
against the database every 30 s.

On a split server a session that ends, or an account that is disabled or deleted, in another region closes
this region's connections within about a second. While the directory is down, open documents go on and roles
are still checked here; what happened to accounts in other regions arrives when it is back.

### Several servers

In a cluster (the server runs with `OSWX_COLLAB_CLUSTER_SECRET`) a client may connect to any server. When
the document is open on another one, the server the client reached **relays** the connection to the holder:
the client sees one WebSocket and the same messages as on a direct connection, and the holder checks
the session and role again. Nothing in a client changes. (Each region of a
[split server](#a-split-server-regions) is a cluster of its own: nothing is relayed between regions.) What a
client can notice:

- The `hello` is carried to the holder as it came in. The `welcome` is the holder's, and goes out first;
  everything after it follows, and a client that reads slowly is treated as the holder treats any slow
  client (soft frames dropped, then closed 4408 (too slow), or the connection closed when `write_timeout` passes
  with nothing of what it was sent read).
- A close from the holder reaches the client with its code and reason (a reason is cut at 123 bytes, the
  most a close frame holds); a close from the client reaches the holder the same way. A client frame that
  cannot be read (too large, malformed) closes with 1002; through the relay that includes a frame just over the limit, which a direct connection closes with 1009.
- A holder that cannot be reached within 5 s, sends no `welcome` within the `hello` timeout, goes silent
  for 8 s after it (the server pings it when nothing has come from it for 2 s; a holder whose queue for the
  document is full stops answering pings, so a relayed client may be closed after 8 s where a direct one
  would wait), or drops the connection without a close frame, or is no longer alive (its heartbeat
  lapsed), ends the connection with **4410** and the reason `the document is open on another server;
  reconnect`. Reconnect at once: the next connection lands on whichever server holds the document by then.
- A server that is stopping hands its documents over: for the drain grace it serves what it holds and
  answers a document it does not hold `error` `moved` and closes 4410 with the reason `this server is
  stopping; reconnect`; then each room closes its clients with the same code and reason once its snapshot
  is written and its lease released (a relayed client too). Reconnect at once: the document is free.
- A server that has lost its place in the cluster (its heartbeat failed for too long, so another server
  may hold its documents) closes what it holds and refuses a document it does not hold with `error` `moved`
  and 4410, reason `this server lost its place; reconnect`, until it is back. It was 1011 `server_error`
  before. As for any 4410, reconnect at once and resend what was not acknowledged: a resend that was stored
  is answered with its seq.
- One hop: a request that proves the cluster secret (another server's) is never relayed again, and a
  server without a cluster secret relays nothing. In both cases a document held elsewhere is answered
  `error` `moved` and closed 4410 as before.

`POST /api/documents/{id}/restore` is forwarded likewise: the server that is not the holder sends the
client's `Authorization` (and nothing else of its headers) to the holder, with its own `Content-Type` (the body is encoded again), the cluster secret and the client's address, and passes the
answer back with its status and body unchanged, including its refusals (409 `locked` with its conflicts, 404,
422) and its `Content-Type` and `Retry-After`. The forward follows no redirect and takes at most 0.8 times
`request_timeout`. A holder that cannot be reached, an address that cannot be used, or a request from
another server (or any request on a server without a cluster secret) for a document held elsewhere is 503
`busy`: nothing was done. A holder that does not answer in time, drops the connection after the request was
sent, redirects, answers with something that is not an HTTP response, or answers with more than 1 MiB is
**504** `outcome_unknown` (`{"detail": {"code": "outcome_unknown", "message": "the restore may have been
done; reload the document"}}`): the holder may have done the restore, so reload the document (and look at
its history) before trying again.

Who is online (`online` in `GET /api/projects/{id}/documents` and the document list) covers documents held by
other servers too: each server publishes its rooms' lists to the others (names cut to 64 characters, at most
once a second per room, every list again every 30 s, retracted when the server stops), and drops those of a
server that is no longer alive. A list may be up to a second or two behind. Without a cluster secret nothing is published.

### Reconnecting

Reconnect with `last_seq`. Apply `welcome.changes` (or replace everything with `welcome.content`), then
resend every unanswered change with its original `change_id`, `base_seq` and `depends` (keeping at most
about 1,000 in flight). Each resend is answered once: `accepted` with its seq if it was stored (or when it
is), otherwise judged now. Some may come back `stale`: show the conflict (keep mine as a copy / discard /
compare).

## Assemblies

Create one with `kind: "assembly"`. Besides `features`, an assembly has two more keyed lists, `components`
and `mates`, edited and locked like any other (`["components", "<id>"]`). Every entry needs an `id` the
client makes (in the id form above). In a part, a change that writes `components` or `mates` is `invalid`.

A component does not carry a copy of what it uses. It points at a part or at another assembly of the same
organisation (a subassembly), the same way:

```
{"id": "...", ..., "ref": {"document": "<part or assembly document id>", "seq": 42, "version": "Rev A"}}
```

For conflicts, a component's `ref` is one value: a change writing any field of it conflicts with any
concurrent change writing any field of the same component's `ref` (the second is `stale`), whichever
fields each wrote; writes elsewhere in the component (its position, its name) do not.

`seq` is what counts; `version` is a label for display that the server does not check (`GET
.../references` reports the real versions, in `pinned.versions`: **prefer `pinned.versions` over
`ref.version`**). The document must be a part or an assembly in the same organisation, the person making
the change must be able to open it, and it must have that state; otherwise the change is `invalid`, with
one message whatever failed: `component <id>: there is no part or assembly you can use at that state`. To
show the assembly, load each document with `GET /api/documents/{document}/content?seq=<seq>` (a subassembly
state's own components point further down).

**Subassemblies and cycles.** A state of a document never changes, so neither does the tree under an
assembly state: its components at their pinned states, theirs, and so on down to parts. Choosing the
assembly state `Y@s` in the assembly `X` (a new component, or another pin) is checked on that tree, and
refused (`invalid`, or 422 when creating the assembly) with, for the component that chose it:

- `component <id>: that assembly uses this one` when `Y` is `X`, or `Y@s`'s tree holds any state of `X`.
  The rule is on pinned states: an older state of `X` may well be inside `Y` (it holds nothing of `Y`
  then); `X` just cannot use a state of `Y` that holds `X`. So two changes made at once in two
  assemblies cannot close a cycle;
- `component <id>: that assembly is nested too deeply to use here` when nesting would pass **16 levels**
  (an assembly holding only parts is one level, so `Y@s`'s tree may be at most 15 deep);
- `component <id>: that assembly is too large to check` when the tree holds more than **4,096** distinct
  assembly states.

These three come only after the access check passed, so a caller learns only the depth, size and cycle
status of an assembly they can open. A component that an undo, a revert or a restore brings back as it was
is not checked again (its state was checked when it was first chosen in this assembly, and that answer
cannot change). A deleted assembly's tree is still walked until its rows are
purged with its project.

**What is shared.** `configurations`, `display_states`, explode steps (`explode.steps`) and
`alternate_positions` are shared content. So are the positions in `components` (`x`) and the instance
components a pattern or a mirror makes: they are written by the client that solved them, and other clients
take them as given, without solving again. What is one person's own (large-assembly mode, the mate counter,
the active alternate position, whether the explode is shown) is a per-user key and never travels (see
"Turning collaboration on").

Editing a part or a subassembly never changes an assembly. When one gets a new named version, everyone in
an assembly that uses an older state of it receives `reference.update {document, components}` (nothing
more: not everyone in the assembly may be allowed to know about the document). The server may send
several `reference.update` messages for one new version, each with some of the components: take each as
adding its components to the ones that have an update available, never as the whole list. Each message
stands alone, and the server's bus between its nodes carries a message at most once, so one of several
can be lost while the others arrive; the check a client makes from time to time with `GET .../references`
makes it good (and is what finds an update announced while the client was away). And `GET .../references`
reports `update_available`, `latest_version`, `newer_edits` and `changes_since_pinned` per component, and
the document's `kind` (`part` or `assembly`) for each one the caller can open (a document the caller
cannot open, or that does not exist, is `{"id", "accessible": false}`, with no `kind`). Only direct
components are reported, and `GET .../used-in` lists only the assemblies that use a document directly: a
client walks further itself if it needs to. To update, change the component's `ref` like any other edit
(it can be undone); choosing a document, or another state of one, needs access to that document, while
moving, removing or restoring a component that already uses it does not. Before doing so the client should
load the newer state, check which mates still resolve, and show the result;
`GET /api/documents/{document}/history?after=<pinned>&before=<newer + 1>` lists what changed in between. A
part or subassembly that assemblies use cannot be deleted (409 with the list: `assemblies use this part or
subassembly; remove it from them first`); nor can a folder holding one (unless the assemblies using it are
in the folder too and go with it), nor a project whose parts or subassemblies assemblies of other projects
use.

## Libraries

A project has a `kind`: `project` (the default) or `library`, and `org_visible` (a boolean, `true` unless an
operator set it otherwise; no route sets it, and a client's `org_visible` is ignored). Both appear in every
answer that shows a project (`GET/POST /api/orgs/{id}/projects`, `PATCH /api/projects/{id}`,
`GET /api/orgs/{id}/libraries`). The server treats a library as a project in everything else: its folders,
documents, history, blobs, members and quotas (a library counts as a project against `Quota::Projects`).

- **`kind` in a request** (`POST` and `PATCH`) is exactly `"project"` or `"library"`; `null` or absent is not
  given. Any other value, of any type, is 422 `kind must be "project" or "library"` (checked before the
  caller's access, as the rename's body is).
- **The access rule.** A member of the organisation (any organisation role) who has no role row in a library
  with `org_visible` opens it as `viewer`: its documents, content, history and `used-in`, over REST and the
  WebSocket (`welcome.role` is `viewer`, `read_only` is true), at no seat and no quota, and without a row
  being made. A role row wins over this view (a row of `editor` is an editor), and organisation owners and
  admins own every project as before. The rule applies to a library only: a plain project is reached through
  its role rows, whatever its `org_visible`. A library that is not `org_visible` is opened by those with a
  row (and the owners and admins) only. Whoever cannot open a library gets the answers for a project that does
  not exist (404 `no such project`, never 403). The rule is applied wherever access is decided: the role of an
  account in a project, the check inside a write's transaction, the list of projects, the WebSocket join, the
  periodic access check, and the parts and subassemblies an assembly may choose.
- **`GET /api/orgs/{id}/libraries`** lists the libraries the caller can open (those with a row and, for
  members, the visible ones), each with the caller's `role` (`viewer` for the organisation's view). A library
  with a row is listed once, with the row's role. The same libraries are among the answer of
  `GET /api/orgs/{id}/projects`, in the same order (by name, then id).
- **`PATCH /api/projects/{id}` with `kind`** (project owners). It answers the project as it now is. A `kind`
  equal to the current one changes nothing and announces nothing. With a `name` too, both are done or neither
  (the rename is announced first).
  - Project to library: nobody is disconnected.
  - Library to project: members who could open it only through the organisation lose it. Their open
    connections are closed 4403 `your access changed` on every server (never 4404), and what they ask next is
    answered as for a project that does not exist. Members with a role row, and the organisation's owners and
    admins, keep their access and their connections.
  - Library to project is refused with 409 while assemblies in other projects use its parts or
    subassemblies, as the deletion of such a project is: `detail` is `{message, assemblies: [{id, name}],
    in_projects_you_cannot_open, copy_instead: true}` and nothing is changed (a `name` in the same request is
    not applied). `assemblies` names only what the caller can open; `in_projects_you_cannot_open` says whether
    there are others. `POST /api/projects/{id}/copy` (below) makes a project from it instead.
  - Restores are not walked: a restore, revert or undo of an assembly may bring back a pin into a library that
    has become a project since (as into a document deleted since), because such a change is not checked again.
    Those components then fail to load for people who no longer open that project: openswx shows them as "Not
    available".

### Copying a project

`POST /api/projects/{project}/copy` with `{name, kind?}` makes a new project in the source's organisation
(`kind` is `project`, the default, or `library`; `null` is not given) from the source's folders and live
documents. It is useful for any project, and it is what to do with a used library the owner wants as a project
(the 409 above says `copy_instead`).
- **Who.** Whoever opens the source (viewer is enough, so a member with no row in a visible library may copy
  it; for anyone else 404 `no such project`) and is a member of the organisation. The caller owns the copy and
  is its only member: rows, history, named versions, locks and presence are not copied.
- **What.** The same folder tree (new ids) and every live document, with its name, kind and format version, as
  one new snapshot at seq 0 holding the content of the source's durable head (read from the store, so the same
  on every node, whoever has the document open). Each document is copied as it was when it was read, not all
  at one instant. Blobs stay where they are and are shared by hash, so nothing is stored twice and deleting
  the source never removes them.
- **Pins.** A component of an assembly that is pinned to a source document at exactly the seq that was copied
  is pinned to that document's copy at seq 0 (its `version` label is kept). Every other pin is left as it was:
  an older state, a document of another project, a deleted document. So each state an assembly of the copy
  names renders as it did in the source. **One exception: a pin into a project the caller cannot open is
  dropped.** If the pinned document belongs to a project (other than the source) in which the caller has no
  role (and which is no visible library, and the caller is no organisation owner or admin), the component
  stays in the copy with everything it had except its `ref`: a component with no pin, which openswx shows as
  "Not available" and which has no `assembly_refs` row. So the copy holds no reference into that project, and
  its owner can still delete it. Such a component is an ordinary one for editing: it can be moved, renamed,
  written with the whole `components` list, removed, and put back by an undo or a revert, as long as it stays
  without a pin. Nothing else may leave a component without a `ref`: a new component, or one that had a pin,
  needs one (refused as `invalid`, "needs ref"), and giving the bare component a `ref` is a new pin like any
  other (the usual checks). Access is read once for the whole copy, with the caller's roles at that
  moment. A pin to a document that does not exist any more is kept.
- **The answer** is 201 `{project: {id, name, org_id, role, kind, org_visible}, from, documents, folders,
  pins_to_source, pins_dropped}`. `pins_to_source` counts the pins kept into the source's project, deleted
  documents included (the deletion of a project counts those too): when it is above 0 the copy uses the
  source as the source's other users do. `pins_dropped` counts the pins dropped as above; nothing else
  about them is said, in the answer or in any error (the caller must not learn which projects there are).
- **Order of checks and refusals.** The body (422); the source (404); a permit, at most 2 copies run on a
  server at once and at most 1 for an organisation (429 `too many copies are running; try again in a moment`);
  the extensions' quota for one more project (402, or the refusal's own status); the caps, 1000 documents,
  1000 folders and 512 MiB of encoded snapshots, checked on two counts before anything is read and again on
  the rows listed and while copying (422 `the project is too large to copy (at most 1000 documents, 1000
  folders and 512 MiB)`); the extensions' quota for the copy's documents (as for the first); a folder or
  document that went while it was being copied (409 `the project changed while it was being copied; try
  again`). It is all or nothing: a refused or
  dropped copy leaves no project and no stored snapshot. It runs under the normal request time limit.
- **Editions.** A copy emits `ProjectCreated` then `ProjectCopied {org, project, from, documents, by}`, and asks
  `quota` for `Quota::Projects` and then for `Quota::MoreDocuments(n)`, `n` the documents it will hold (never
  more than 1000: a project over the caps is refused before the second is asked).

## Close codes

| code | meaning | what the client does |
|---|---|---|
| 1000 | a normal close: the connection left the room (its client closed it) | nothing; reconnect if the app did not mean to close |
| 1001 | the server is shutting down | reconnect after a moment |
| 1002 | a frame far over the size limit, or not a WebSocket frame | fix the client; do not resend the same frame |
| 1008 | the client kept sending change ids the journal already held under other changes | fix the client |
| 1009 | a frame just over the size limit | put the data in blobs |
| 1011 | the server failed | reconnect and resend |
| 4400 | bad hello | fix the client |
| 4401 | sign in again | ask for a sign-in; locks were released |
| 4403 | your access changed | reconnect to get the new role (or the new format, after another client upgraded the document); locks were released |
| 4404 | the document is gone (or not yours) | close it; locks were released |
| 4408 | too slow, or the server could not take you now | reconnect at once and resend |
| 4409 | the same client id connected again | do not reconnect from this connection (another one of yours has the document) |
| 4410 | **moved / reconnect**: the document was reloaded (the journal could not say whether a change was stored, the server lost the document's lease, its room stopped unexpectedly, it had to start the join again), or it is open on another server that the relay could not reach or that went quiet (see [Several servers](#several-servers)), or, without a cluster secret or on a request from another server, it is open elsewhere and was not relayed, or the server is stopping and hands its documents over (reason `this server is stopping; reconnect`), or it lost its place in the cluster (reason `this server lost its place; reconnect`; it was 1011 before) | reconnect at once and resend everything unanswered; resends that were stored are answered with their seq |
| 4426 | protocol version | update the app |
| 4429 | too many document connections for this account (`error` `too_many_connections`), or on this server (`server_full`) | for the account: close another; reconnecting at once will not help (a reconnect that races its own old connection at the cap can get it too: try again after a moment). For the server: try again later, with back-off |

The close reason is a short text (at most 120 bytes) for logs; branch on the code.
